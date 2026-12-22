defmodule Malachi.Console.Mutations.SealRange do
  @moduledoc """
  `POST /api/v1/topics/:topic/ranges/:range/seal`, and its `dry_run`: seals a blocked range at an offset the operator
  states (`Malachi.BlockedRanges`), under the contract of `Malachi.Console.Mutation`.

  The body is `{"offset": N}`, plus `expected` on the apply. The offset is the furthest end among the copies that
  answered, `accept_offset` in `GET /api/v1/ranges/blocked`. With the primary among them a lower one is taken as well,
  down to where nothing was acknowledged and no follower holds a record that may have been, so that an apply is not
  refused because producers retried since the dry run. Any other is refused with `accept_offset`.

  Two more members say what the operator takes responsibility for. The dry run answers without them, and the apply is
  refused as `errors.ranges.loss_not_accepted`, before anything is fenced:

    * `"accept_unknown_loss": true` when `plan.acknowledged_loss` is `"unknown"`: records acknowledged by the replicas
      that are gone may be lost, and nobody left can say how many;
    * `"accept_groups_beyond": ["name", ...]`, every consumer group of `plan.groups_beyond`, whose position is past
      everything the seal declares lost.

  `plan.records` is a floor (`"gte"`) when the loss is unknown: how far past the seal some consumer group had read.
  `plan.offsets_declared_lost` is the ceiling, the offsets that are never issued again.

  `expected` holds the topic's root range, the segment, the offset, where the next segment starts and what each replica
  answered, silent ones included. A silent replica may be alive on the other side of a partition and still
  acknowledging writes the seal would discard, so sending `expected` back is also saying which ones are given up. A
  primary that keeps growing by records it could not get acknowledged does not change `expected`; its real end is in
  `replicas`.

  An apply refused as `errors.mutations.state_changed` did nothing. One that failed after it fenced a copy, which has no
  way back, is `errors.ranges.seal_interrupted` instead, or `errors.cluster.control_plane_unavailable` with the reason
  `outcome_unknown`: the range has to be looked at again, and sealed again if it is still blocked.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.AdminCall
  alias Malachi.BlockedRanges
  alias Malachi.Console.BlockedView
  alias Malachi.Metadata

  @members ["offset", "accept_unknown_loss", "accept_groups_beyond"]

  @impl true
  def name, do: "ranges.seal"

  @impl true
  def parse([topic, range], %{"offset" => offset} = body) when is_integer(offset) and offset >= 0 do
    unknown_loss = Map.get(body, "accept_unknown_loss", false)
    groups = Map.get(body, "accept_groups_beyond", [])

    with [] <- Map.keys(body) -- @members,
         :ok <- AdminCall.check_topic(topic),
         {range, ""} when range >= 0 <- Integer.parse(range),
         true <- is_boolean(unknown_loss) and is_list(groups) and Enum.all?(groups, &is_binary/1) do
      acceptance = %{unknown_loss: unknown_loss, groups_beyond: groups}
      {:ok, %{topic: topic, range: range, offset: offset, acceptance: acceptance}}
    else
      _invalid -> {:error, :invalid_request}
    end
  end

  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def plan(%{topic: topic, range: range, offset: offset}) do
    with {:ok, view} <- BlockedRanges.inspect_range(topic, range, offset) do
      target = %{"topic" => topic, "range" => range}

      {:ok,
       %{
         target: target,
         expected: expected(view),
         plan: plan_body(view),
         extra: %{"replicas" => replicas(view, & &1)},
         command: view,
         audit: %{target: "#{topic}/#{range}", offset: offset, records: records(view)}
       }}
    end
  end

  defp expected(%{segment: segment, assessment: assessment} = view) do
    %{
      "root" => view.root,
      "segment" => Metadata.segment_seq(segment.id),
      "accept_offset" => view.offset,
      "next_offset" => assessment.lost_end,
      "acknowledged_loss" => Atom.to_string(assessment.acknowledged_loss),
      "replicas" => replicas(view, &%{&1 | end_offset: min(&1.end_offset, view.offset)})
    }
  end

  defp replicas(%{segment: segment, evidence: evidence}, shown) do
    for replica <- segment.replica_set do
      case Map.fetch!(evidence, replica) do
        {:ok, copy} -> BlockedView.replica(replica, {:ok, shown.(copy)}, segment)
        reason -> BlockedView.replica(replica, reason, segment)
      end
    end
  end

  defp plan_body(%{segment: segment, assessment: assessment, topic: topic} = view) do
    seq = Metadata.segment_seq(segment.id)
    fenced = for {replica, {:ok, _copy}} <- view.evidence, do: Metadata.broker_ref_string(replica)
    silent = for {replica, reason} <- view.evidence, is_atom(reason), do: Metadata.broker_ref_string(replica)
    object = "segment:#{topic}/#{view.range}/#{seq}"

    %{
      "state_machines" => ["metadata"],
      "changes" => [%{"object" => object, "field" => "state", "from" => "active", "to" => "sealed"}],
      "segments_sealed" => [%{"topic" => topic, "range" => view.range, "segment" => seq, "offset" => view.offset}],
      "copies_fenced" => Enum.sort(fenced),
      "cursors_moved" => [],
      "topics" => %{"count" => 1, "names" => [topic]},
      "records" => records(view),
      "acknowledged_loss" => Atom.to_string(assessment.acknowledged_loss),
      "offsets_declared_lost" => assessment.lost_end - view.offset,
      "silent_replicas" => Enum.sort(silent),
      "groups_ahead" => BlockedView.groups(assessment.groups_ahead),
      "groups_beyond" => BlockedView.groups(assessment.groups_beyond, :infinity)
    }
  end

  defp records(%{assessment: %{records: {count, relation}}}),
    do: %{"count" => count, "relation" => Atom.to_string(relation)}

  @impl true
  def apply(%{acceptance: acceptance}, %{command: view} = plan, actor, audit_id) do
    with {:ok, sealed} <- BlockedRanges.seal(view, acceptance, actor, audit_id: audit_id) do
      {:ok,
       Map.merge(plan.target, %{
         "segment" => Metadata.segment_seq(sealed.segment.id),
         "sealed_at_offset" => sealed.offset,
         "next_offset" => sealed.assessment.lost_end,
         "offsets_declared_lost" => sealed.assessment.lost_end - sealed.offset,
         "acknowledged_loss" => Atom.to_string(sealed.assessment.acknowledged_loss),
         "records" => records(sealed)
       })}
    end
  end

  @impl true
  def stale?(reason), do: reason == :seal_state_changed
end
