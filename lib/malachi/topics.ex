defmodule Malachi.Topics do
  @moduledoc """
  The administrative entry point for deleting a topic: what it holds (`inspect_topic/2`), and the delete itself
  (`delete/4`), which is audited and logged. `POST /api/v1/topics/:topic/delete`
  (`Malachi.Console.Mutations.DeleteTopic`) offers both, the first as its dry run.

  A delete removes the topic, its ranges, its segments and its consumer groups' positions from the control
  plane, in one command: it goes whole, or not at all. The replicas' directories become orphans that
  `Malachi.Retention.OrphanSweeper` reclaims. A topic under a legal hold (`Malachi.LegalHold`) is refused by its
  vnode itself, so the refusal holds whichever node the request reaches, and it is audited like any other.

  The active segments are not sealed first. A seal cannot be undone, so a delete refused after it would leave a topic
  that lives on with its segments closed, and the records it would save go with the topic all the same.

  ## The same name again

  The name is a label. A topic created later under it is another topic: its ranges are numbered above every
  range the deleted one had, so a segment, a file on disk, a position token or a checkpoint of the old topic
  names nothing in the new one. It starts with no data, no policy, no legal hold and no group position, and a
  group still connected from before is refused at its old generation and opens again. What is granted by name
  stays by name: an ACL on the topic's name covers the new topic too. This holds for a topic deleted at machine
  version 14 or later: one an earlier build deleted left its groups' positions behind, and its range numbers
  are used again.

  Another node answers from its cached view until it next reads the topic's vnode, which it tries every
  `:brokers_refresh_interval` (1 s by default), and while the vnode does not answer it keeps the view it has.
  Until then it can still accept a write for the deleted topic, which goes with that topic.

  ## What a look costs

  `inspect_topic/2` reads the vnode on the node that leads it, and only the summary crosses the network. The read copies
  the vnode's whole state to the process that sums it, as each broker's refresh does once a second, and grows with the
  segments the vnode has. The summing runs at low priority; the copy is made by the vnode's own process, at its own.
  """

  alias Malachi.AdminCall
  alias Malachi.BrokerServer
  alias Malachi.Cluster.VnodeLeader
  alias Malachi.DataPlaneRouter
  alias Malachi.Log.Holes
  alias Malachi.Metadata

  @command {:retire_topic, 3}

  # How long the leader has to answer.
  @inspect_ms 15_000

  # The most consumer groups a view names; the rest are counted.
  @max_named_groups 100

  # What the service needs of the node, replaceable by a test through the `:topic_deletes` env or the options.
  @seams [locate: &Malachi.Application.topic_vnode/1, delete: &__MODULE__.submit_delete/2]

  @typedoc """
  What a topic holds. `:sealed` is what its sealed segments hold, in records and in the logical bytes of one copy, and
  `:active` the segments still written to, whose replicas alone know where they end. `:groups` are the consumer groups
  with a position on it: how many, a digest of their names, and the first #{@max_named_groups} of them, by the bytes
  each one named itself with.
  """
  @type view :: %{
          topic: Metadata.topic_name(),
          root: non_neg_integer(),
          state: atom(),
          ranges: %{active: non_neg_integer(), total: pos_integer()},
          segments: %{active: non_neg_integer(), total: non_neg_integer()},
          sealed: %{records: non_neg_integer(), bytes: non_neg_integer()},
          active: [%{id: Metadata.segment_id(), start_offset: non_neg_integer(), replica_set: [Metadata.broker()]}],
          groups: %{count: non_neg_integer(), digest: String.t(), names: [Metadata.group()]}
        }

  @typedoc "Why a topic cannot be deleted now, as `inspect_topic/2` finds it."
  @type refusal :: {:topic_not_found, Metadata.topic_name()} | :legal_hold | VnodeLeader.error()

  @typedoc "Why a delete was refused. `reason_string/1` renders every one of them."
  @type reason :: :invalid_topic | :no_such_topic | :topic_changed | :legal_hold | :migrating | :timeout | term()

  @doc """
  What deleting `topic` would remove, read linearizably from its vnode, or why the delete would be refused. Changes
  nothing.
  """
  @spec inspect_topic(Metadata.topic_name(), keyword()) :: {:ok, view()} | {:error, refusal()}
  def inspect_topic(topic, opts \\ []) do
    leader = [locate: seams(opts)[:locate], command: @command, timeout: @inspect_ms, silence: :no_answer]
    VnodeLeader.call(topic, {__MODULE__, :inspect_here, [topic]}, leader)
  end

  @doc false
  # On the leader, in a process of its own, which does not have the priority of the request that asked.
  @spec inspect_here(atom(), Metadata.topic_name()) :: {:ok, view()} | {:error, refusal()}
  def inspect_here(vnode, topic) do
    Process.flag(:priority, :low)
    server_id = {vnode, node()}

    with {:ok, metadata} <- VnodeLeader.read(server_id),
         {:ok, record} <- find(metadata, topic),
         :ok <- if(Metadata.legal_hold(metadata, topic), do: {:error, :legal_hold}, else: :ok),
         :ok <- VnodeLeader.check_command(server_id, @command),
         do: {:ok, view(metadata, record)}
  end

  defp find(metadata, topic) do
    cond do
      Map.has_key?(metadata.migrating, topic) -> {:error, {:control_plane_unavailable, :migrating}}
      record = Metadata.get_topic(metadata, topic) -> {:ok, record}
      Metadata.ceded_topic?(metadata, topic) -> {:error, {:control_plane_unavailable, :split_in_progress}}
      true -> {:error, {:topic_not_found, topic}}
    end
  end

  defp view(metadata, %{name: topic} = record) do
    ranges = Metadata.ranges_of_topic(metadata, topic)
    segments = Enum.flat_map(ranges, &Metadata.segments_of_range(metadata, &1.id))
    {active, sealed} = Enum.split_with(segments, &(&1.state == :active))
    groups = Metadata.group_names(metadata, topic)

    %{
      topic: topic,
      root: Metadata.root_seq(ranges),
      state: record.state,
      ranges: %{active: Enum.count(ranges, &(&1.state == :active)), total: length(ranges)},
      segments: %{active: length(active), total: length(segments)},
      sealed: %{
        records: Enum.sum_by(sealed, &Holes.held(&1.length, Metadata.lost(&1))),
        bytes: Enum.sum_by(sealed, & &1.byte_size)
      },
      active: Enum.map(active, &Map.take(&1, [:id, :start_offset, :replica_set])),
      groups: %{count: length(groups), digest: digest(groups), names: Enum.take(groups, @max_named_groups)}
    }
  end

  # Over the encoded list and not the names joined: a group's name is whatever bytes its client chose, so no
  # separator is safe.
  defp digest(groups),
    do: :crypto.hash(:sha256, :erlang.term_to_binary(groups, [:deterministic])) |> Base.encode16(case: :lower)

  @doc """
  Deletes, on behalf of `actor`, the topic `topic` whose root range is `root` (`Malachi.Metadata.root_seq/1`): a topic
  created since under the same name has another root and is refused as `:topic_changed`, by the command itself. Audited
  either way.

  Options: `:audit_id`, the id of the request's own audit entry, which the entry written here repeats.
  """
  @spec delete(String.t(), non_neg_integer(), AdminCall.actor(), keyword()) :: :ok | {:error, reason()}
  def delete(topic, root, actor, opts \\ []) when is_integer(root) and root >= 0 do
    result =
      with :ok <- AdminCall.check_topic(topic) do
        AdminCall.call(fn -> seams(opts)[:delete].(topic, root) end)
      end

    metadata = %{topic: AdminCall.describe_topic(topic), root: root, audit_id: Keyword.get(opts, :audit_id)}
    AdminCall.audit(:topic_deleted, actor, "delete_topic", result, metadata, &reason_string/1)
    AdminCall.log(result, :topic_deleted, topic: topic, actor: actor)
    result
  end

  @doc false
  # Through this node's broker, so that its own view follows at once.
  @spec submit_delete(Metadata.topic_name(), non_neg_integer()) :: :ok | {:error, term()}
  def submit_delete(topic, root), do: BrokerServer.delete_topic(DataPlaneRouter.shard_for(topic), topic, root)

  defp seams(opts) do
    @seams
    |> Keyword.merge(Application.get_env(:malachi, :topic_deletes, []))
    |> Keyword.merge(Keyword.take(opts, Keyword.keys(@seams)))
  end

  @doc """
  A refusal as the audit log records it.

      iex> Malachi.Topics.reason_string(:topic_changed)
      "topic_changed: the topic of that name is not the one the request was about; it was created since"
  """
  @spec reason_string(reason()) :: String.t()
  def reason_string(:topic_changed),
    do: "topic_changed: the topic of that name is not the one the request was about; it was created since"

  # `ra` sends a command again to the next member when the one it asked goes down, so the first try may have applied.
  def reason_string(:no_such_topic),
    do: "no_such_topic: the topic was gone when the delete was applied, possibly deleted by this same request"

  def reason_string(reason), do: AdminCall.reason_string(reason)
end
