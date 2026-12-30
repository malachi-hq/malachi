defmodule Malachi.Console.Mutations.DeleteTopic do
  @moduledoc """
  `POST /api/v1/topics/:topic/delete`, and its `dry_run`: deletes a topic with its ranges, its segments and its
  consumer groups' positions (`Malachi.Topics`), under the contract of `Malachi.Console.Mutation`.

  The body is empty, plus `expected` on the apply.

  `expected` holds the topic's root range, how many ranges and segments it has, the records and bytes of its sealed
  segments, and its consumer groups as a count and a digest. The root range tells the topic from one deleted and created
  again under its name, and the vnode checks it in the same command that deletes (machine version 20). The rest is
  compared before the command is submitted. On a topic being written to it changes every time a segment rolls or
  expires, and the apply is then refused with `409`: stop the producers first.

  What the active segments hold is in the plan and not in `expected`, where every write would change it. `plan.records`
  adds to the sealed records where the furthest copy of each active segment ends: `"eq"` when every replica said so, as
  of up to a second earlier, and `"gte"` when one did not, named in `plan.silent_replicas`. `plan.bytes` counts the sealed
  segments only, the logical size of one copy, so it is `"gte"` whenever a segment is active. The result of an apply and
  the audit entries say `"gte"` for the records of a topic with an active segment, since writes may land up to the commit.

  The active segments are not sealed first, and every other node goes on answering from its cached view for up to about
  `views_refresh_ms`, longer while the vnode does not answer it: a write acknowledged until then goes with the topic.
  What is granted by name stays, and covers a topic created later under it: `plan.acls_kept` counts those grants, `null`
  when they could not be read.

  A dry run changes nothing in the control plane. Asking a replica where its copy ends opens the copy, and one found
  damaged is reported to the heal pass, as any other read of it would.

  An apply refused for a legal hold, a migration or the machine version leaves the topic where it was. One answered
  `404 errors.topics.not_found`, or `409` because the root range differs, says that the topic it was for is gone, and
  this same request may have deleted it: when the member of the vnode it was sent to goes down, the command is sent to
  another, which then finds it done. Any other failure of the apply is `errors.cluster.control_plane_unavailable` with
  the reason `outcome_unknown`: the topic may be gone, so look again.

  ## Cost

  Each plan, the apply's included, is one read of the vnode (`Malachi.Topics`), one count of the grants, and one sampled
  question to each node with a copy of an active segment (`Malachi.Console.Samples.replica_ends/1`). That question is
  answered by the replication servers, the produce path: each appends nothing meanwhile, for 200 ms and one copy more at
  most. It is longest right after a restart, when a copy not opened yet has its file scanned.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.AdminCall
  alias Malachi.Auth.AclStore
  alias Malachi.BrokerServer
  alias Malachi.Console.BlockedListing
  alias Malachi.Console.BlockedView
  alias Malachi.Metadata
  alias Malachi.Text
  alias Malachi.Topics

  @impl true
  def name, do: "topics.delete"

  @impl true
  def parse([topic], body) when body == %{} do
    with :ok <- AdminCall.check_topic(topic), do: {:ok, %{topic: topic}}
  end

  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def plan(%{topic: topic}) do
    with {:ok, view} <- Topics.inspect_topic(topic) do
      plan = plan_body(view)

      {:ok,
       %{
         target: %{"topic" => topic},
         expected: expected(view),
         plan: plan,
         extra: %{"views_refresh_ms" => BrokerServer.default_brokers_refresh_interval_ms()},
         command: view,
         audit: %{
           target: topic,
           root: view.root,
           ranges: view.ranges.total,
           segments: view.segments.total,
           records: at_commit(view, plan["records"]["count"]),
           bytes: plan["bytes"],
           groups: Map.take(view.groups, [:count, :digest])
         }
       }}
    end
  end

  defp expected(view) do
    %{
      "root" => view.root,
      "ranges" => view.ranges.total,
      "segments" => view.segments.total,
      "sealed" => %{"records" => view.sealed.records, "bytes" => view.sealed.bytes},
      "groups" => %{"count" => view.groups.count, "digest" => view.groups.digest}
    }
  end

  defp plan_body(%{topic: topic} = view) do
    {records, silent} = records(view)

    %{
      "state_machines" => ["metadata"],
      "changes" => [
        %{"object" => "topic:#{topic}", "field" => "state", "from" => Atom.to_string(view.state), "to" => nil}
      ],
      "segments_sealed" => [],
      "copies_fenced" => [],
      "cursors_moved" => [],
      "topics" => %{"count" => 1, "names" => [topic]},
      "ranges" => counts(view.ranges),
      "segments" => counts(view.segments),
      "records" => records,
      "bytes" => at_commit(view, view.sealed.bytes),
      "groups" => %{"count" => view.groups.count, "names" => Enum.map(view.groups.names, &Text.printable/1)},
      "silent_replicas" => silent,
      "acls_kept" => acls_kept(topic)
    }
  end

  defp counts(%{active: active, total: total}), do: %{"active" => active, "total" => total}

  # A count as of the plan, for something that happens later: a floor, since an active segment may be written to until
  # the delete commits.
  defp at_commit(view, count), do: %{"count" => count, "relation" => if(view.active == [], do: "eq", else: "gte")}

  # The sealed records and those of the active segments, with the nodes whose copy of one could not be measured.
  defp records(%{active: active, sealed: sealed}) do
    fanout =
      active
      |> Enum.map(&%{segment: &1})
      |> BlockedListing.replica_ends(Application.get_env(:malachi, :console_fanout, []))

    {count, silent} =
      Enum.reduce(active, {sealed.records, []}, fn segment, {count, silent} ->
        {measured, unmeasured} =
          segment
          |> BlockedView.evidence(fanout, MapSet.new())
          |> Enum.split_with(&match?({_replica, {:ok, _copy}}, &1))

        ends = for {_replica, {:ok, copy}} <- measured, do: copy.end_offset
        held = Enum.max([segment.start_offset | ends]) - segment.start_offset
        {count + held, Enum.map(unmeasured, fn {replica, _reason} -> Metadata.broker_ref_string(replica) end) ++ silent}
      end)

    relation = if silent == [], do: "eq", else: "gte"
    {%{"count" => count, "relation" => relation}, silent |> Enum.uniq() |> Enum.sort()}
  end

  defp acls_kept(topic) do
    case AclStore.count_covering(topic) do
      {:ok, count} -> %{"count" => count}
      {:error, :unavailable} -> nil
    end
  end

  @impl true
  def apply(%{topic: topic}, %{command: view} = plan, actor, audit_id) do
    case Topics.delete(topic, view.root, actor, audit_id: audit_id) do
      :ok ->
        {:ok,
         Map.merge(plan.target, %{
           "root" => view.root,
           "ranges" => view.ranges.total,
           "segments" => view.segments.total,
           "records" => at_commit(view, plan.plan["records"]["count"]),
           "bytes" => plan.plan["bytes"],
           "groups" => %{"count" => view.groups.count},
           "views_refresh_ms" => plan.extra["views_refresh_ms"]
         })}

      {:error, reason} ->
        {:error, refusal(reason)}
    end
  end

  # What the vnode answered is passed on, though a topic it no longer has may be gone by this very request. Whatever
  # else stopped the delete may have done so after it was submitted.
  defp refusal(reason) when reason in [:legal_hold, :topic_changed, :no_such_topic], do: reason
  defp refusal(:migrating), do: {:control_plane_unavailable, :migrating}
  defp refusal({:unsupported_command, _command, _introduced, _effective} = refused), do: refused
  defp refusal({:unknown_command, _command, _effective} = refused), do: refused
  defp refusal(_no_answer), do: {:control_plane_unavailable, :outcome_unknown}

  # The name passed `Malachi.AdminCall.check_topic/1`.
  @impl true
  def audit_request(%{topic: topic}), do: %{target: topic}

  @impl true
  def stale?(reason), do: reason in [:topic_changed, :no_such_topic]

  # The topic the delete was for is gone, whether nothing is under its name now or a topic created since (another
  # root): the refusal may be its own command, sent again to another member after the first committed it.
  @impl true
  def reached?(%{topic: topic}, _plan, {:error, {:topic_not_found, topic}}), do: true
  def reached?(_request, %{command: %{root: root}}, {:ok, %{command: %{root: other}}}) when other != root, do: true
  def reached?(_request, _plan, _replan), do: false
end
