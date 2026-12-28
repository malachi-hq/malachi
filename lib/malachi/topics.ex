defmodule Malachi.Topics do
  @moduledoc """
  The administrative entry point for deleting a topic. It audits and logs each request.

  A delete removes the topic, its ranges, its segments and its consumer groups' positions from the control
  plane, and the replicas' directories become orphans that `Malachi.Retention.OrphanSweeper` reclaims. A topic under a legal hold
  (`Malachi.LegalHold`, #307) is refused by its vnode itself, so the refusal holds whichever node the
  request reaches, and it is audited like any other.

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

  No wire key, CLI or dashboard route calls this yet: a console mutation (`Malachi.Console.Mutation`) is
  where it will be offered, with a dry run. It exists so the delete has one place that audits it.
  """

  alias Malachi.AdminCall
  alias Malachi.BrokerServer
  alias Malachi.DataPlaneRouter

  @typedoc "Why a delete was refused. `reason_string/1` renders every one of them."
  @type reason :: :invalid_topic | :no_such_topic | :topic_changed | :legal_hold | :migrating | :timeout | term()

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
        AdminCall.call(fn -> BrokerServer.delete_topic(DataPlaneRouter.shard_for(topic), topic, root) end)
      end

    metadata = %{topic: AdminCall.describe_topic(topic), root: root, audit_id: Keyword.get(opts, :audit_id)}
    AdminCall.audit(:topic_deleted, actor, "delete_topic", result, metadata, &reason_string/1)
    AdminCall.log(result, :topic_deleted, topic: topic, actor: actor)
    result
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
