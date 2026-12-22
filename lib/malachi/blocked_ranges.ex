defmodule Malachi.BlockedRanges do
  @moduledoc """
  Seals a range that refuses writes because too few replicas of its active segment are left, on an operator's order.
  The one path behind `POST /api/v1/topics/:topic/ranges/:range/seal` (`Malachi.Console.Mutations.SealRange`) and
  `mix malachi.range seal`. Which ranges qualify, where one may be sealed and what that gives up is
  `Malachi.Cluster.BlockedRange`'s to say.

  Both functions run on the node that leads the topic's vnode, whichever node is asked: `inspect_range/4` shows what a
  seal would do and touches nothing, and `seal/4` does it.

  ## The order of a seal

    1. The range is inspected again, from a linearizable read of the vnode and a fresh question to every replica. It
       is refused when it no longer reads as the operator saw it (`t:view/0`'s `:fingerprint`), or when a loss it
       implies was not accepted.
    2. The intent is written to the audit log. A seal that cannot be audited does not happen.
    3. The time the caller gave is checked. This is the last way out that leaves nothing behind.
    4. The primary is fenced first, when it answers: from then on nothing more is acknowledged, and a primary that
       moved since step 1 refuses before any other copy is touched. The other copies follow.
    5. The control plane records the seal (`:seal_blocked_segment`), tried a few times.
    6. The outcome is audited, a failure included.

  A fence cannot be undone, so a seal that fails after step 4 leaves the range blocked with fenced copies, and says so:
  `{:seal_interrupted, cause}`, or `{:control_plane_unavailable, :outcome_unknown}` when the vnode never answered the
  command, which may have been recorded all the same. Repeating the inspection and the seal finishes it, and so does
  the heal pass once enough replicas are back, or by itself when the primary proves that nothing acknowledged is lost.

  The work runs in a task of `Malachi.TaskSupervisor`, so a client that gives up does not leave it half done.

  ## What it cannot do

  The seal is recorded by the vnode's Raft group. When that lost its majority as well (two of three nodes gone), it is
  refused as `{:control_plane_unavailable, reason}` and nothing is fenced: a node has to come back first.

  A replica that does not answer is not a dead one. Across a partition it may go on acknowledging writes, which the
  seal discards. The view names every silent replica for that reason.
  """

  alias Malachi.AdminCall
  alias Malachi.BrokerServer
  alias Malachi.Cluster.BlockedRange
  alias Malachi.Cluster.BoundedFanout
  alias Malachi.Cluster.Failover
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Metadata
  alias Malachi.Text

  @command {:seal_blocked_segment, 8}
  @machine_version 18

  # How long a seal may take to reach its first fence, and how long the caller waits for the whole of it.
  @decide_ms 15_000
  @call_ms 50_000

  # The bound on each question to the vnode, a replica or the leader election.
  @step_ms 2_000

  @submit_attempts 3
  @submit_pause_ms 200

  @typedoc "Which range, and where to seal it: at the furthest surviving end when `:offset` is `nil`."
  @type request :: %{topic: Metadata.topic_name(), range: non_neg_integer(), offset: non_neg_integer() | nil}

  @typedoc """
  What a seal would do. `:offset` is where it closes the range, `:evidence` what each replica answered, and
  `:fingerprint` the state it depends on, for `seal/4` to compare. A primary that only grew by records nobody was
  promised keeps the same fingerprint, since a producer that retries would change it all the time. `:live` is the
  brokers the membership counted alive at that moment.
  """
  @type view :: %{
          topic: Metadata.topic_name(),
          range: non_neg_integer(),
          root: non_neg_integer(),
          segment: Metadata.segment_meta(),
          live: MapSet.t(Metadata.broker()),
          evidence: %{Metadata.broker() => BlockedRange.evidence()},
          assessment: BlockedRange.assessment(),
          offset: non_neg_integer(),
          fingerprint: term()
        }

  @typedoc "What the operator takes responsibility for: a loss nobody can measure, and the groups past its ceiling."
  @type acceptance :: %{unknown_loss: boolean(), groups_beyond: [Metadata.group()]}

  @type reason ::
          :invalid_topic
          | {:topic_not_found, Metadata.topic_name()}
          | {:range_not_found, Metadata.topic_name(), non_neg_integer()}
          | :not_blocked
          | :no_survivor
          | :legal_hold
          | {:offset_not_accepted, non_neg_integer()}
          | {:insufficient_replicas, non_neg_integer(), pos_integer()}
          | {:insufficient_domains, non_neg_integer(), pos_integer()}
          | {:loss_not_accepted, %{unknown: boolean(), groups_beyond: non_neg_integer()}}
          | {:unsupported_command, term(), non_neg_integer(), non_neg_integer() | nil}
          | {:mutations, :audit_unavailable}
          | :seal_state_changed
          | {:seal_interrupted, :copy_changed | :segment_changed | :legal_hold}
          | {:control_plane_unavailable, atom()}

  # What the service needs of the node, replaceable by a test through the `:blocked_ranges` env or the options. They
  # cross to the leader, so each is an external capture.
  @seams [
    locate: &Malachi.Application.topic_vnode/1,
    live_brokers: &Malachi.Application.live_brokers/0,
    replica_floor: &Malachi.Application.replica_floor/0,
    check_placement: &Malachi.Application.check_placement/2,
    apply_command: &__MODULE__.submit_command/1
  ]

  @doc "What sealing the range would do, or why it cannot be sealed. Changes nothing."
  @spec inspect_range(Metadata.topic_name(), non_neg_integer(), non_neg_integer() | nil, keyword()) ::
          {:ok, view()} | {:error, reason()}
  def inspect_range(topic, range, offset, opts \\ []) do
    request = %{topic: topic, range: range, offset: offset}
    on_leader(request, :inspect_here, [], @decide_ms, :no_answer, opts)
  end

  @doc """
  Seals the range as `view` (from `inspect_range/4`) showed it, for `actor`, who accepts what `acceptance` says.
  Answers the view the seal was performed on.

  Options: `:audit_id`, the id of the request's own audit entry, which the entries written here repeat.
  """
  @spec seal(view(), acceptance(), AdminCall.actor(), keyword()) :: {:ok, view()} | {:error, reason()}
  def seal(view, acceptance, actor, opts \\ []) do
    order = %{
      fingerprint: view.fingerprint,
      acceptance: acceptance,
      actor: actor,
      audit_id: Keyword.get(opts, :audit_id),
      # A duration and not a time of day: the leader has a clock of its own.
      decide_ms: Keyword.get(opts, :decide_ms, @decide_ms)
    }

    on_leader(Map.take(view, [:topic, :range, :offset]), :seal_here, [order], @call_ms, :outcome_unknown, opts)
  end

  @doc """
  A consumer group's name as a terminal can show it: as it is when it is safe text, escaped otherwise, since the
  consumer chose its bytes. `seal/4` accepts a group by this name too.

      iex> Malachi.BlockedRanges.group_label("billing")
      "billing"
      iex> Malachi.BlockedRanges.group_label("a\\e[2J")
      ~S("a\\e[2J")
  """
  @spec group_label(Metadata.group()) :: String.t()
  def group_label(group), do: if(AdminCall.safe_text?(group), do: group, else: inspect(group))

  @doc """
  A short code for what `view` shows, the same as long as `seal/4` would still take it, for a caller that shows the plan
  and is asked to seal by a later command (`mix malachi.range`).
  """
  @spec plan_code(view()) :: String.t()
  def plan_code(%{fingerprint: fingerprint}) do
    digest = :crypto.hash(:sha256, :erlang.term_to_binary(fingerprint, [:deterministic]))
    digest |> binary_part(0, 6) |> Base.encode16(case: :lower)
  end

  @doc "A refusal as text that starts with its name, for the CLI and the audit log."
  @spec reason_string(reason()) :: String.t()
  def reason_string({:topic_not_found, topic}), do: "topic_not_found: #{topic}"
  def reason_string({:range_not_found, topic, range}), do: "range_not_found: #{topic} has no range #{range}"

  def reason_string(:not_blocked),
    do:
      "not_blocked: enough replicas of the range count as alive for the cluster to seal it, or it is sealed already; " <>
        "if one of them does not answer, stop its node and look again"

  def reason_string(:no_survivor), do: "no_survivor: no replica answered with an intact copy"

  def reason_string({:offset_not_accepted, accept}),
    do: "offset_not_accepted: the furthest surviving end is #{accept}, the offset to seal at"

  def reason_string({:insufficient_replicas, live, needed}),
    do: "insufficient_replicas: #{live} live brokers, and the next segment needs #{needed}"

  def reason_string({:insufficient_domains, covered, needed}),
    do: "insufficient_domains: the live brokers cover #{covered} failure domains, and the next segment needs #{needed}"

  def reason_string({:loss_not_accepted, %{unknown: unknown, groups_beyond: groups}}),
    do: "loss_not_accepted: unknown loss to accept: #{unknown}, consumer groups past the ceiling to accept: #{groups}"

  def reason_string({:mutations, :audit_unavailable}),
    do: "audit_unavailable: the seal could not be audited, so nothing was done"

  def reason_string(:seal_state_changed),
    do: "seal_state_changed: the range is no longer as it was shown; look at it again before sealing"

  def reason_string({:seal_interrupted, cause}),
    do:
      "seal_interrupted: some copies were fenced before the seal stopped (#{cause}); look at the range again, and " <>
        "seal it again if it is still blocked"

  def reason_string({:control_plane_unavailable, :outcome_unknown}),
    do:
      "control_plane_unavailable: outcome_unknown; the seal may have happened, or have left fenced copies: look at " <>
        "the range again, and seal it again if it is still blocked"

  def reason_string({:control_plane_unavailable, reason}),
    do: "control_plane_unavailable: #{reason}; look at the range again before retrying"

  def reason_string(reason), do: AdminCall.reason_string(reason)

  # ---- to the leader --------------------------------------------------------------------------------------

  defp on_leader(%{topic: topic} = request, function, args, timeout, silence, opts) do
    seams = seams(opts)

    with :ok <- AdminCall.check_topic(topic),
         {:ok, {vnode, location}} <- locate(seams, topic),
         {:ok, {_vnode, leader}} <- RaCluster.leader(location, @step_ms) do
      call_leader(leader, function, [vnode, request] ++ args ++ [seams], timeout, silence)
    else
      {:error, :invalid_topic} = refused -> refused
      {:error, reason} when is_atom(reason) -> {:error, {:control_plane_unavailable, reason}}
      {:error, _reason} -> {:error, {:control_plane_unavailable, :no_topology}}
    end
  end

  defp locate(seams, topic), do: seams[:locate].(topic)

  defp seams(opts) do
    @seams
    |> Keyword.merge(Application.get_env(:malachi, :blocked_ranges, []))
    |> Keyword.merge(Keyword.take(opts, Keyword.keys(@seams)))
  end

  defp call_leader(leader, function, args, timeout, silence) do
    :erpc.call(leader, __MODULE__, function, args, timeout)
  catch
    # A leader of a release from before the seal. Its vnode cannot record one either.
    :error, {:exception, :undef, [{__MODULE__, ^function, _args, _location} | _stack]} ->
      {:error, {:unsupported_command, @command, @machine_version, nil}}

    :error, {:erpc, _timeout_or_noconnection} ->
      {:error, {:control_plane_unavailable, silence}}

    # A broker or a membership that died under the call.
    :exit, _reason ->
      {:error, {:control_plane_unavailable, silence}}
  end

  # ---- on the leader -------------------------------------------------------------------------------------

  @doc false
  @spec inspect_here(atom(), request(), keyword()) :: {:ok, view()} | {:error, reason()}
  def inspect_here(vnode, %{topic: topic, range: range} = request, seams) do
    server_id = {vnode, node()}

    with {:ok, metadata} <- read(server_id),
         {:ok, segment} <- active_segment(metadata, topic, range),
         :ok <- check_hold(metadata, topic),
         :ok <- check_version(MachineVersion.effective_version(server_id)),
         live = MapSet.new(seams[:live_brokers].()),
         evidence = ask(segment, live),
         :ok <- check_blocked(segment, live, evidence),
         :ok <- check_successor(metadata, topic, live, seams),
         :ok <- check_supported(evidence),
         {:ok, assessment} <- assess(metadata, segment, evidence, request.offset) do
      offset = request.offset || assessment.accept

      view = %{
        topic: topic,
        range: range,
        root: Metadata.binding(metadata, topic).root,
        segment: segment,
        live: live,
        evidence: evidence,
        assessment: assessment,
        offset: offset
      }

      {:ok, Map.put(view, :fingerprint, fingerprint(view))}
    end
  end

  defp read(server_id) do
    case MetadataServer.query(server_id, & &1, @step_ms) do
      {:ok, metadata} -> {:ok, metadata}
      {:error, _reason} -> {:error, {:control_plane_unavailable, :no_quorum}}
    end
  end

  defp active_segment(metadata, topic, range) do
    range_id = {topic, range}

    cond do
      Metadata.get_topic(metadata, topic) == nil ->
        {:error, {:topic_not_found, topic}}

      Map.has_key?(metadata.migrating, topic) ->
        {:error, {:control_plane_unavailable, :migrating}}

      Metadata.get_range(metadata, range_id) == nil ->
        {:error, {:range_not_found, topic, range}}

      true ->
        case Enum.find(Metadata.segments_of_range(metadata, range_id), &(&1.state == :active)) do
          nil -> {:error, :not_blocked}
          segment -> {:ok, segment}
        end
    end
  end

  # The vnode refuses a held topic as well. Refused here so that nothing is fenced for a seal it would not record.
  defp check_hold(metadata, topic), do: if(Metadata.legal_hold(metadata, topic), do: {:error, :legal_hold}, else: :ok)

  defp check_version(nil), do: {:error, {:control_plane_unavailable, :no_quorum}}
  defp check_version(effective) when effective >= @machine_version, do: :ok
  defp check_version(effective), do: {:error, {:unsupported_command, @command, @machine_version, effective}}

  # A replica on a node that is neither counted alive nor connected is not dialled, which would hold the seal for as
  # long as the network takes to give up. One the view lost but that is still connected may answer.
  defp ask(segment, live) do
    connected = [node() | Node.list()]
    {reachable, gone} = Enum.split_with(segment.replica_set, &(MapSet.member?(live, &1) or on_node?(&1, connected)))

    answers =
      BoundedFanout.map(
        reachable,
        @step_ms,
        fn replica -> {replica, ask_replica(replica, segment)} end,
        fn replica -> {replica, :unanswered} end
      )

    Map.new(answers ++ Enum.map(gone, &{&1, :down}))
  end

  defp on_node?({_name, node}, nodes), do: node in nodes
  defp on_node?(_pid_or_name, _nodes), do: true

  defp ask_replica(replica, %{id: id, start_offset: start_offset}) do
    case ReplicationServer.seal_evidence(replica, [{id, start_offset}], @step_ms) do
      {:ok, evidence, _unmeasured} -> evidence |> Map.get(id, :unmeasured) |> BlockedRange.evidence()
      {:error, _reason} = error -> BlockedRange.evidence(error)
    end
  end

  # Blocked by both accounts: the membership's, which is what the heal pass acts on, and the replicas' own, since
  # enough of them answering means a pass can seal the segment with proof.
  defp check_blocked(segment, live, evidence) do
    failed = for {replica, :failed} <- evidence, into: MapSet.new(), do: {segment.id, replica}
    answered = Enum.count(evidence, &match?({_replica, {:ok, _copy}}, &1))

    if BlockedRange.blocked?(segment, live, failed) and not Failover.seal_quorum?(answered, segment.replica_set),
      do: :ok,
      else: {:error, :not_blocked}
  end

  # Sealing a range that cannot open its next segment gives data up and restores nothing. The broker refuses to open
  # one below the replica floor, and under a hard placement policy below its failure domains.
  defp check_successor(metadata, topic, live, seams) do
    needed = seams[:replica_floor].() || 1

    if MapSet.size(live) >= needed,
      do: seams[:check_placement].(MapSet.to_list(live), Metadata.topic_policy_name(metadata, topic)),
      else: {:error, {:insufficient_replicas, MapSet.size(live), needed}}
  end

  # A replica too old to say what it holds is one that could not be fenced on a condition either.
  defp check_supported(evidence) do
    if Enum.any?(evidence, &match?({_replica, :unsupported}, &1)),
      do: {:error, {:unsupported_command, @command, @machine_version, nil}},
      else: :ok
  end

  defp assess(metadata, %{range_id: range_id} = segment, evidence, offset) do
    positions = metadata |> BlockedRange.positions([Metadata.get_range(metadata, range_id)]) |> Map.get(range_id, [])

    case BlockedRange.assess(segment, evidence, positions, offset) do
      :no_survivor -> {:error, :no_survivor}
      {:ok, %{accept: accept, lowest: lowest}} when offset != nil and offset not in lowest..accept//1 -> refuse(accept)
      {:ok, assessment} -> {:ok, assessment}
    end
  end

  defp refuse(accept), do: {:error, {:offset_not_accepted, accept}}

  defp fingerprint(%{segment: segment, assessment: assessment, offset: offset} = view) do
    replicas = for replica <- segment.replica_set, do: {replica, seen(view.evidence[replica], offset)}
    {view.root, segment.id, offset, assessment.lost_end, assessment.acknowledged_loss, replicas}
  end

  # Only the primary can end past an accepted offset, and only by records it may be cut of.
  defp seen({:ok, copy}, offset), do: {min(copy.end_offset, offset), copy.fenced}
  defp seen(reason, _offset), do: reason

  @doc false
  @spec seal_here(atom(), request(), map(), keyword()) :: {:ok, view()} | {:error, reason()}
  def seal_here(vnode, request, order, seams) do
    deadline = now() + order.decide_ms

    Malachi.TaskSupervisor
    |> Task.Supervisor.async_nolink(fn -> perform(vnode, request, order, deadline, seams) end)
    |> Task.await(:infinity)
  end

  defp perform(vnode, request, order, deadline, seams) do
    case inspect_here(vnode, request, seams) do
      {:ok, view} -> view |> carry_out(order, deadline, seams) |> conclude(audited(view, order), order)
      {:error, _reason} = refused -> conclude(refused, Map.put(request, :audit_id, order.audit_id), order)
    end
  end

  defp carry_out(view, order, deadline, seams) do
    with :ok <- check_fingerprint(view, order),
         :ok <- check_acceptance(view.assessment, order.acceptance),
         :ok <- audit_intent(view, order),
         :ok <- check_deadline(deadline),
         {:ok, answers} <- fence(view),
         :ok <- record(view, answers, seams[:apply_command]),
         do: {:ok, view}
  end

  defp check_fingerprint(%{fingerprint: same}, %{fingerprint: same}), do: :ok
  defp check_fingerprint(_view, _order), do: {:error, :seal_state_changed}

  defp check_acceptance(assessment, acceptance) do
    unknown? = assessment.acknowledged_loss == :unknown and not acceptance.unknown_loss
    beyond = Enum.count(assessment.groups_beyond, fn {group, _offset} -> not accepted?(group, acceptance) end)

    if unknown? or beyond > 0,
      do: {:error, {:loss_not_accepted, %{unknown: unknown?, groups_beyond: beyond}}},
      else: :ok
  end

  # By the name it is shown under too: a consumer chooses its group's bytes, and one that no request can carry would
  # otherwise keep the range from ever being sealed.
  defp accepted?(group, %{groups_beyond: names}),
    do: Enum.any?([group, Text.printable(group), group_label(group)], &(&1 in names))

  defp check_deadline(deadline),
    do: if(now() < deadline, do: :ok, else: {:error, {:control_plane_unavailable, :deadline}})

  # The primary first and alone, then the rest at once.
  defp fence(%{segment: %{replica_set: [primary | followers]} = segment, evidence: evidence} = view) do
    held = for replica <- followers, {:ok, copy} <- [evidence[replica]], do: {replica, copy}

    primary_answers =
      case evidence[primary] do
        {:ok, copy} ->
          condition = primary_condition(copy, view)
          [{primary, ReplicationServer.seal_if(primary, segment.id, segment.start_offset, condition)}]

        _silent ->
          []
      end

    with {:ok, first} <- fenced(primary_answers, %{}),
         do: held |> fence_followers(view) |> fenced(first)
  end

  # A primary that ends short of the seal, because a follower holds more, is closed where it ends, as a follower is.
  defp primary_condition(%{end_offset: held}, %{offset: offset}) when held < offset, do: {:exactly, held}
  defp primary_condition(_copy, %{offset: offset}), do: {:down_to, offset}

  defp fence_followers(held, view) do
    BoundedFanout.map(
      held,
      @step_ms,
      fn {replica, copy} -> {replica, fence_follower(replica, copy, view)} end,
      fn {replica, _copy} -> {replica, {:error, :unreachable}} end
    )
  end

  # With no acknowledged record at stake, the fenced primary vouches that whatever a follower holds past the seal was
  # never acknowledged. Otherwise a copy that is not what the operator saw is left as it is.
  defp fence_follower(replica, _copy, %{assessment: %{acknowledged_loss: :none}, segment: segment} = view),
    do: ReplicationServer.seal_at(replica, segment.id, segment.start_offset, view.offset, @step_ms)

  defp fence_follower(replica, copy, %{segment: segment}),
    do: ReplicationServer.seal_if(replica, segment.id, segment.start_offset, {:exactly, copy.end_offset}, @step_ms)

  # The copies fenced so far, or a refusal: a copy that would not be fenced is not what it was a moment ago, it moved,
  # it failed or it went away. Whether anything was fenced decides which refusal, since only one with nothing fenced may
  # say that nothing was done.
  defp fenced(answers, already) do
    {closed, refused} = Enum.split_with(answers, &match?({_replica, {:ok, _end_offset, _sizes, _dropped}}, &1))

    done =
      for {replica, {:ok, end_offset, sizes, _dropped}} <- closed, into: already, do: {replica, {end_offset, sizes}}

    cond do
      refused == [] -> {:ok, done}
      done == %{} and Enum.all?(refused, &left_open?/1) -> {:error, :seal_state_changed}
      true -> {:error, {:seal_interrupted, :copy_changed}}
    end
  end

  # The answers that say the copy was left as it was. A server that did not answer may still close it when it gets to
  # the request, and one whose storage failed may have closed it on disk.
  defp left_open?({_replica, {:error, {:moved, _end_offset}}}), do: true
  defp left_open?({_replica, {:error, reason}}), do: reason in [:missing, :unknown_call]

  # By now copies are fenced, so nothing is asked that a silent membership could refuse: who is alive only breaks a tie
  # for the head, and the view the seal was decided on answers that.
  defp record(%{segment: segment} = view, answers, apply_command) do
    {head, {_end_offset, sizes}} = Failover.head_holder(answers, view.live)

    command =
      {:seal_blocked_segment, segment.id, segment.replica_set, head, view.offset, view.assessment.lost_end, sizes,
       System.system_time(:millisecond)}

    submit(command, apply_command, @submit_attempts)
  end

  defp submit(command, apply_command, attempts) do
    case AdminCall.call(fn -> apply_command.(command) end) do
      :ok ->
        :ok

      {:error, refusal} when refusal in [:no_such_segment, :replica_set_changed] ->
        {:error, {:seal_interrupted, :segment_changed}}

      {:error, {:already_sealed, _length}} ->
        {:error, {:seal_interrupted, :segment_changed}}

      {:error, :legal_hold} ->
        {:error, {:seal_interrupted, :legal_hold}}

      {:error, _no_answer} when attempts > 1 ->
        Process.sleep(@submit_pause_ms)
        submit(command, apply_command, attempts - 1)

      # An attempt that timed out may have been recorded, or be recorded later.
      {:error, _no_answer} ->
        {:error, {:control_plane_unavailable, :outcome_unknown}}
    end
  end

  @doc false
  # Through this node's broker, as the heal pass submits its seals, so that its cache follows.
  @spec submit_command(Metadata.command()) :: :ok | {:error, term()}
  def submit_command(command), do: BrokerServer.apply_heal(Malachi.LogBroker, [command])

  # ---- audit ----------------------------------------------------------------------------------------------

  defp audit_intent(view, order) do
    case AdminCall.audit_durably(:range_seal_started, order.actor, "seal_blocked_range", :ok, audited(view, order)) do
      {:ok, _event_id} -> :ok
      {:error, :audit_unavailable} -> {:error, {:mutations, :audit_unavailable}}
    end
  end

  defp conclude(result, metadata, order) do
    AdminCall.audit(:range_sealed, order.actor, "seal_blocked_range", result, metadata, &reason_string/1)

    AdminCall.log(result, :blocked_range_sealed,
      topic: metadata.topic,
      range: metadata.range,
      actor: order.actor,
      offset: metadata.offset,
      lost: Map.get(metadata, :offsets_declared_lost)
    )

    result
  end

  defp audited(%{assessment: assessment} = view, order) do
    {records, relation} = assessment.records

    %{
      topic: view.topic,
      range: view.range,
      segment: Metadata.segment_seq(view.segment.id),
      offset: view.offset,
      next_offset: assessment.lost_end,
      offsets_declared_lost: assessment.lost_end - view.offset,
      records_lost: %{count: records, relation: relation},
      acknowledged_loss: assessment.acknowledged_loss,
      groups_beyond: length(assessment.groups_beyond),
      replicas: Map.new(view.evidence, fn {ref, seen} -> {Metadata.broker_ref_string(ref), audited_copy(seen)} end),
      audit_id: order.audit_id
    }
  end

  defp audited_copy({:ok, copy}), do: copy.end_offset
  defp audited_copy(reason), do: reason

  defp now, do: System.monotonic_time(:millisecond)
end
