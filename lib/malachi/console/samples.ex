defmodule Malachi.Console.Samples do
  @moduledoc """
  The named reads of costly or hot state the console takes through `Malachi.Console.Sampler`, in one place
  so two routes that need the same state share its sample instead of each reading it.

  Each answers `{:ok, sample}`, `{:error, :unavailable}` when it could not be read and there is no earlier
  sample, or `:none` when this node does not run what it reads (a node measured in memory, with no
  `:log_cluster`, has no membership; an unsharded control plane has no ring).
  """

  alias Malachi.Auth.AclStore
  alias Malachi.Auth.LockoutManager
  alias Malachi.Auth.UserStore
  alias Malachi.Broker
  alias Malachi.BrokerServer
  alias Malachi.Cluster.Membership
  alias Malachi.Cluster.MembershipServer
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.Scrubber
  alias Malachi.Console.MetadataMirror
  alias Malachi.Console.Sampler
  alias Malachi.Console.Serving
  alias Malachi.Console.TopicsView
  alias Malachi.Consumer.GroupCoordinator
  alias Malachi.DataPlaneRouter
  alias Malachi.Metadata
  alias Malachi.ProducerDirectory

  # How long a read may take before the sample answers with what it had: under the second a console request
  # can reasonably wait, and well under a client's own timeout.
  @read_timeout_ms 1_000
  @sample_opts [timeout_ms: @read_timeout_ms]

  @times_interval_ms 10_000

  # Longer than a fan-out waits for a silent node (`Malachi.Console.Fanout`), which says who did not answer.
  @standing_timeout_ms 3_000
  @ready_ms 1_000

  # What the signals are classified from scans every segment or asks several processes, and changes slowly: once in
  # this long, or in the sampling interval when that is longer.
  @signals_interval_ms 15_000

  # How long one listing may hold a replication server (`replica_ends/2`).
  @evidence_budget_ms 200

  # Where the copies of blocked ranges end is read for the listing at most once in this long, or in the sampling
  # interval when that is longer: anyone who may look at the listing can ask for it, and each read holds replication
  # servers on the produce path. A seal and a topic's delete read at the sampling interval, or directly.
  @listing_interval_ms 15_000

  @typedoc "A sampled read."
  @type result :: {:ok, Sampler.sample()} | {:error, :unavailable} | :none

  @doc """
  The broker's merged metadata on this node (`Malachi.BrokerServer.metadata/1`): every topic, range and
  segment, as this node's cache of the control plane holds it. The broker is asked only for what changed
  (`Malachi.Console.MetadataMirror`).

  Every caller gets a copy of all of it, so a request that needs less asks for less: `topics/0`, `structure/0` or
  `topic_segments/1`, each worked out from it once for however many ask, and again only when it changed.
  """
  @spec metadata() :: result()
  def metadata, do: with_broker(fn -> Sampler.fetch(:metadata, &read_metadata/1, @sample_opts) end)

  # How old the metadata sample is and which one it is, without a copy of it.
  defp metadata_head, do: with_broker(fn -> Sampler.head(:metadata, &read_metadata/1, @sample_opts) end)

  defp read_metadata(known), do: MetadataMirror.read(known, @read_timeout_ms)

  defp with_broker(sample), do: if(Process.whereis(Malachi.LogBroker), do: sample.(), else: :none)

  @doc "Every topic's summary (`Malachi.Console.TopicsView.topics/1`)."
  @spec topics() :: result()
  def topics, do: derived(:topics, &TopicsView.topics/1, [])

  @doc "The metadata without its segments: topics, ranges, and what the consumer groups committed."
  @spec structure() :: result()
  def structure, do: derived(:structure, &%{&1 | segments: %{}, range_segments: %{}}, [])

  @doc "The metadata with the ranges and segments of `topic` alone."
  @spec topic_segments(Metadata.topic_name()) :: result()
  def topic_segments(topic), do: derived({:topic_segments, topic}, &only_topic(&1, topic), expire_ms: 60_000)

  defp only_topic(metadata, topic) do
    ranges = Metadata.ranges_of_topic(metadata, topic)
    ids = Enum.map(ranges, & &1.id)
    segments = Enum.flat_map(ids, &Metadata.segments_of_range(metadata, &1))

    %Metadata{
      topics: Map.take(metadata.topics, [topic]),
      ranges: Map.new(ranges, &{&1.id, &1}),
      segments: Map.new(segments, &{&1.id, &1}),
      topic_ranges: Map.take(metadata.topic_ranges, [topic]),
      range_segments: Map.take(metadata.range_segments, ids)
    }
  end

  # What `work_out` makes of the metadata, kept until the metadata is another. It is as old as the metadata it was made
  # from, which is the sample's own age when that is the one of now.
  defp derived(key, work_out, opts) do
    with {:ok, %{version: version, sampled_at: at, stale: stale}} <- metadata_head() do
      read = fn _known ->
        with {:ok, %{value: metadata, version: version}} <- metadata(), do: {:ok, work_out.(metadata), version}
      end

      case Sampler.fetch({:derived, key}, read, [version: version] ++ opts ++ @sample_opts) do
        {:ok, %{version: ^version} = sample} -> {:ok, %{sample | sampled_at: at, stale: stale}}
        {:ok, sample} -> {:ok, %{sample | stale: sample.stale or stale}}
        unavailable -> unavailable
      end
    end
  end

  @doc """
  Where each range this node leads ends for its readers, for the topics some consumer group committed on
  (`Malachi.BrokerServer.range_ends/2`). One sample for the node, whatever the topics asked about, so the process
  that appends answers it once per interval. Only the first data plane shard is asked: consumer groups are
  coordinated there alone (`Malachi.DataPlaneRouter`).
  """
  @spec range_ends() :: result()
  def range_ends do
    if Process.whereis(Malachi.LogBroker),
      do:
        Sampler.fetch(
          :range_ends,
          fn -> {:ok, BrokerServer.range_ends(Malachi.LogBroker, @read_timeout_ms)} end,
          @sample_opts
        ),
      else: :none
  end

  @doc """
  What `read` finds of how far behind some groups of `topic` are, the `chunk` of them `group` is in, by group: each a map
  with the `positions` it was measured from. It goes over every segment of the topic, and each open Consumers screen asks
  for every group in view one by one, so this node works a chunk out once per interval however many ask for its groups,
  or again once `group` has committed.
  """
  @spec group_standings(Metadata.topic_name(), non_neg_integer(), {Metadata.group(), map()}, (-> {:ok, map()})) ::
          result()
  def group_standings(topic, chunk, {group, positions}, read) do
    Sampler.fetch({:group_standings, topic, chunk}, read,
      current?: &match?(%{^group => %{positions: ^positions}}, &1),
      timeout_ms: @standing_timeout_ms,
      expire_ms: 6 * @times_interval_ms
    )
  end

  @doc """
  What `read` finds of how old the first record `group` has not read of `topic` is
  (`Malachi.Consumer.Lag.of_group/5`). It reads stored records, in the read turns record searches take,
  so this node takes it once in ten seconds for a group and topic however many ask, and bounded at `timeout_ms`.
  """
  @spec group_times(Metadata.group(), Metadata.topic_name(), (-> {:ok, term()}), pos_integer()) :: result()
  def group_times(group, topic, read, timeout_ms) do
    Sampler.fetch({:group_times, group, topic}, read,
      interval_ms: @times_interval_ms,
      timeout_ms: timeout_ms,
      expire_ms: 6 * @times_interval_ms
    )
  end

  @doc """
  This node's SWIM view (`Malachi.Cluster.MembershipServer.view/2`). Whether the node runs a membership is
  its configuration (`:log_cluster`, set on every node that runs a control plane, a node alone included),
  not whether the process is registered at this instant: a membership server that is restarting is
  unavailable, not absent, so a fan-out asking for the cluster's nodes knows it could not learn them.
  """
  @spec membership() :: result()
  def membership do
    cond do
      Application.get_env(:malachi, :log_cluster) == nil ->
        :none

      Process.whereis(Malachi.LogMembership) ->
        Sampler.fetch(
          :membership,
          fn -> {:ok, MembershipServer.view(Malachi.LogMembership, @read_timeout_ms)} end,
          @sample_opts
        )

      true ->
        {:error, :unavailable}
    end
  end

  @doc """
  The state of a replicated store this node is a member of (`Malachi.LogRing`, `Malachi.LogLease`), by a
  consistent query to its leader.
  """
  @spec replicated(atom()) :: result()
  def replicated(cluster) do
    if RaCluster.local_member?({cluster, node()}),
      do: Sampler.fetch(cluster, fn -> RaCluster.query({cluster, node()}, @read_timeout_ms) end, @sample_opts),
      else: :none
  end

  @doc """
  What the consumer group coordinator registered as `name` on this node holds
  (`Malachi.Consumer.GroupCoordinator.describe/2`). The coordinator serves its members' joins, heartbeats and
  commits, so it is read through the sampler, once per interval however many look.
  """
  @spec group_coordinator(atom()) :: result()
  def group_coordinator(name) do
    if Process.whereis(name),
      do:
        Sampler.fetch(
          {:group_coordinator, name},
          fn -> {:ok, GroupCoordinator.describe(name, @read_timeout_ms)} end,
          @sample_opts
        ),
      else: :none
  end

  @doc """
  The producer streams open on this node, as their connections describe them
  (`Malachi.ProducerDirectory.list/1`, which asks each connection between its frames and waits at most
  `timeout_ms`). The connections are the produce path itself, so they are asked once per interval however
  many operators page through the listing.
  """
  @spec producers(non_neg_integer()) :: result()
  def producers(timeout_ms),
    do: Sampler.fetch(:producers, fn -> {:ok, ProducerDirectory.list(timeout_ms)} end, @sample_opts)

  @doc """
  The accounts locked out across the cluster, from this node's replica of the lockout store
  (`Malachi.Auth.LockoutManager.locked_accounts/0`): a query to the replica's own process, so it is bounded
  here rather than waited for.
  """
  @spec lockouts() :: result()
  def lockouts, do: Sampler.fetch(:lockouts, &LockoutManager.locked_accounts/0, @sample_opts)

  @doc """
  Whether this node's broker has read every metadata vnode (`Malachi.BrokerServer.metadata_ready?/2`), asked at
  most once a second. The interval is fixed: an orchestrator acts on the answer, so raising
  `MALACHI_CONSOLE_SAMPLE_MS` must not make it older.
  """
  @spec ready() :: result()
  def ready do
    read = fn -> {:ok, BrokerServer.metadata_ready?(Malachi.LogBroker, @ready_ms)} end
    Sampler.fetch(:ready, read, interval_ms: @ready_ms, timeout_ms: @ready_ms)
  end

  @doc """
  Every account with its grants and when it was created, from this node's replicas of the user and ACL stores.
  Either one unread is an error, never an account with nothing.
  """
  @spec users() :: result()
  def users do
    Sampler.fetch(
      :users,
      fn ->
        with {:ok, users} <- UserStore.fetch_users(),
             {:ok, created_at} <- UserStore.created_at(Enum.map(users, & &1.username)),
             {:ok, grants} <- AclStore.fetch_all() do
          {:ok, %{users: users, created_at: created_at, grants: Enum.group_by(grants, &elem(&1, 0))}}
        end
      end,
      @sample_opts
    )
  end

  @doc """
  How many segments of each topic span too few failure domains (`Malachi.Broker.domain_violations_of/2`), or `:off`
  when no such policy is configured, which is told without reading the metadata. The broker is asked for the policy
  alone; the count is made here, over the metadata sample. A count that could not be made, a storage policy that could
  not be read included, or one made of a stale sample, is stale or unavailable, never 0.
  """
  @spec domain_violations() :: result()
  def domain_violations do
    sampled = with_broker(fn -> Sampler.fetch(:domain_violations, &read_domain_violations/0, @sample_opts) end)

    with {:ok, %{value: value} = sample} when value != :off <- sampled,
         {:ok, %{stale: stale}} <- metadata_head(),
         do: {:ok, %{sample | stale: sample.stale or stale}}
  end

  defp read_domain_violations do
    case BrokerServer.failure_domains(Malachi.LogBroker, @read_timeout_ms) do
      nil -> {:ok, :off}
      domains -> over_metadata(&Broker.domain_violations_of(&1, domains))
    end
  end

  # What `count` answers of the metadata sample. For the sampler's task, which takes the sample itself: a read that held
  # the metadata would copy it to the sampler, and again to its task, on every refresh and for whoever joins one.
  defp over_metadata(count) do
    case metadata() do
      {:ok, %{value: metadata}} -> count.(metadata)
      _unread -> {:error, :unavailable}
    end
  end

  @doc """
  The segments with fewer live replicas than the replication factor asks, given the `alive` nodes
  (`Malachi.Console.TopicsView.under_replicated/3`). It scans every segment, so it is taken once in
  #{div(@signals_interval_ms, 1_000)} seconds, and again when the nodes alive change.
  """
  @spec under_replicated([node()], pos_integer()) :: result()
  def under_replicated(alive, replication_factor) do
    with {:ok, %{stale: stale}} <- metadata_head() do
      read = fn -> over_metadata(&{:ok, {TopicsView.under_replicated(&1, alive, replication_factor), alive}}) end

      case Sampler.fetch(:under_replicated, read, signals_opts(current?: fn {_segments, of} -> of == alive end)) do
        {:ok, %{value: {segments, of}} = sample} ->
          {:ok, %{sample | value: segments, stale: sample.stale or stale or of != alive}}

        unavailable ->
          unavailable
      end
    end
  end

  @doc """
  What this node reports for the signals (`Malachi.Console.Reads.signals/0`), read by `read` once in
  #{div(@signals_interval_ms, 1_000)} seconds however many operators watch.
  """
  @spec signals((-> {:ok, term()})) :: result()
  def signals(read), do: Sampler.fetch(:signals, read, signals_opts(timeout_ms: 2_000))

  # How long a process may take to say how it stands. Longer than a console request waits, since nothing waits for this
  # one: a process that is only busy is not to pass for one that stopped.
  @standing_ms 4_000

  @doc """
  The checks this node fails (`Malachi.Console.Serving`), but for the one the reader of the overview makes: taken once
  in #{div(@signals_interval_ms, 1_000)} seconds however many operators watch. It can take several seconds when a
  process does not answer, so nothing that must not wait calls it.
  """
  @spec serving() :: result()
  def serving,
    do: Sampler.fetch(:serving, fn -> {:ok, read_serving()} end, signals_opts(timeout_ms: 3 * @standing_ms))

  defp read_serving do
    shards = for index <- 0..(DataPlaneRouter.shard_count() - 1), do: DataPlaneRouter.shard_name(index)
    segments = if led_writable?(), do: [], else: ["active_segments"]
    Serving.of_brokers(Enum.map(shards, &standing/1)) ++ segments
  end

  defp standing(shard) do
    BrokerServer.standing(shard, @standing_ms)
  catch
    :exit, _unanswered -> :unanswered
  end

  defp led_writable? do
    with {:ok, %{value: metadata}} <- metadata(),
         led = Serving.led(metadata, &local?/1),
         {:ok, alive?} <- alive(),
         {:ok, failed} <- led |> Enum.map(fn {primary, id, _replicas} -> {primary, id} end) |> failed_of(@standing_ms) do
      Serving.all_writable?(led, failed, alive?)
    else
      _unread -> false
    end
  end

  # Which replicas are on a node that is alive, by this node's membership. With no membership this node is all there is.
  # An old view is not one: the nodes in it may have died since the membership server stopped answering.
  defp alive do
    case membership() do
      {:ok, %{value: view, stale: false}} ->
        nodes = MapSet.new(Membership.alive_members(view), fn {_name, node} -> node end)
        {:ok, &(local?(&1) or (match?({_name, _node}, &1) and MapSet.member?(nodes, elem(&1, 1))))}

      :none ->
        {:ok, &local?/1}

      _stale_or_unavailable ->
        {:error, :unavailable}
    end
  end

  defp signals_opts(opts),
    do: Keyword.merge([interval_ms: max(@signals_interval_ms, Sampler.interval_ms())] ++ @sample_opts, opts)

  @doc """
  The segments this node's scrubber found damaged (`Malachi.Cluster.Scrubber.damaged/1`). The scrubber
  verifies a whole segment inside its own process, so the call can wait behind a scan: the sample is
  bounded, and an overrun keeps the last list.
  """
  @spec damaged() :: result()
  def damaged do
    if Process.whereis(Malachi.LogScrubber),
      do: Sampler.fetch(:damaged, fn -> {:ok, Scrubber.damaged(Malachi.LogScrubber)} end, @sample_opts),
      else: :none
  end

  @doc """
  The segments whose copy on this node failed in storage and will never be written again
  (`Malachi.Cluster.ReplicationServer.failed_segments/3`, a lookup in the failure latch with no disk
  access), asked of each replication server of this node about the segments it holds by the metadata.

  The list is only as current as this node's metadata it asked about: a segment registered after that
  metadata was never asked about, and a copy of it that failed would be missing from the list. So a list built
  from another metadata sample than this node's current one counts as old and is taken again, on the
  sampler's usual terms (once per interval, not again soon after a read that failed), and a list that does
  not match the current metadata, or a metadata sample that is stale, is answered stale, which the console
  shows as a copy whose state is unknown rather than as a healthy one. A console on another node renders
  segments from its own metadata, which this does not compare against.
  """
  @spec failed() :: result()
  def failed do
    case metadata_head() do
      {:ok, %{version: basis, stale: metadata_stale}} ->
        read = fn ->
          with {:ok, %{value: %Metadata{} = metadata, version: built_from}} <- metadata(),
               {:ok, failed} <- read_failed(metadata),
               do: {:ok, {failed, built_from}}
        end

        current? = fn {_failed, built_from} -> built_from == basis end

        :failed
        |> Sampler.fetch(read, Keyword.put(@sample_opts, :current?, current?))
        |> current_as_of(basis, metadata_stale)

      other ->
        other
    end
  end

  @doc """
  What the replication servers of this node hold of some segments
  (`Malachi.Cluster.ReplicationServer.seal_evidence/4`), by segment id: the blocked ones, for the listing of blocked
  ranges, and the active ones of a topic about to be deleted. `copies` names each server with the segments to ask it
  about. The servers are the produce path, so a set of copies is asked about once per interval however many operators
  look, and each is held for #{@evidence_budget_ms} ms and one copy more at most: a copy it did not get to is
  `:unmeasured`.

  `opts` may give `:interval_ms` in place of the sampling interval (`listing_interval_ms/0` for the listing). The sample
  is shared by the set of copies it names, and each caller judges its age by its own interval, so a caller that asks
  for a young sample reads again after one the listing took.
  """
  @spec replica_ends([{term(), [{term(), non_neg_integer()}]}], keyword()) :: result()
  def replica_ends(copies, opts \\ []) do
    Sampler.fetch(
      {:replica_ends, copies},
      fn -> read_evidence(copies) end,
      @sample_opts |> Keyword.put(:expire_ms, 60_000) |> Keyword.merge(Keyword.take(opts, [:interval_ms]))
    )
  end

  @doc """
  How old a sample of where the copies of blocked ranges end the listing accepts: #{@listing_interval_ms} ms, or the
  sampling interval when that is longer.
  """
  @spec listing_interval_ms() :: pos_integer()
  def listing_interval_ms, do: max(@listing_interval_ms, Sampler.interval_ms())

  defp read_evidence(copies) do
    Enum.reduce_while(copies, {:ok, %{}}, fn {ref, segments}, {:ok, acc} ->
      case ReplicationServer.seal_evidence(ref, segments, @read_timeout_ms, @evidence_budget_ms) do
        {:ok, evidence, unmeasured} ->
          {:cont, {:ok, acc |> Map.merge(evidence) |> Map.merge(Map.new(unmeasured, &{&1, :unmeasured}))}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
  end

  # A list built from other metadata than the caller's (an older sample, or a read another caller started
  # and this one joined) does not answer about the caller's segments.
  defp current_as_of({:ok, %{value: {failed, built_from}} = sample}, basis, metadata_stale),
    do: {:ok, %{sample | value: failed, stale: sample.stale or metadata_stale or built_from != basis}}

  defp current_as_of({:error, :unavailable} = unavailable, _basis, _metadata_stale), do: unavailable

  defp read_failed(metadata) do
    metadata.segments
    |> Map.values()
    |> Enum.flat_map(fn segment -> for ref <- segment.replica_set, local?(ref), do: {ref, segment.id} end)
    |> failed_of(@read_timeout_ms)
  end

  # Those of some segments that failed, given with the replication server to ask about each.
  defp failed_of(copies, timeout_ms) do
    copies
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.reduce_while({:ok, MapSet.new()}, fn {ref, ids}, {:ok, acc} ->
      case ReplicationServer.failed_segments(ref, ids, timeout_ms) do
        {:ok, failed} -> {:cont, {:ok, MapSet.union(acc, failed)}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  # A replica reference that names a replication server on this node.
  defp local?({_name, node}) when is_atom(node), do: node == node()
  defp local?(pid) when is_pid(pid), do: node(pid) == node()
  defp local?(_other), do: false
end
