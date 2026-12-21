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

  @typedoc "Why a delete was refused. `Malachi.AdminCall.reason_string/1` renders every one of them."
  @type reason :: :invalid_topic | :no_such_topic | :legal_hold | :migrating | :timeout | term()

  @doc "Deletes `topic` on behalf of `actor`. Audited either way."
  @spec delete(String.t(), AdminCall.actor()) :: :ok | {:error, reason()}
  def delete(topic, actor) do
    result =
      with :ok <- AdminCall.check_topic(topic) do
        AdminCall.call(fn -> BrokerServer.delete_topic(DataPlaneRouter.shard_for(topic), topic) end)
      end

    AdminCall.audit(:topic_deleted, actor, "delete_topic", result, %{topic: topic})
    AdminCall.log(result, :topic_deleted, topic: topic, actor: actor)
    result
  end
end
