defmodule Malachi.Test.SealMutation do
  @moduledoc """
  A mutation shaped like the manual seal of a blocked range, for the conformance test of
  `Malachi.Console.Mutation`: it names a range and the offset its copies accepted, and its dry run says
  which segment it seals, which copies it fences and how many records it discards, as a floor (`gte`)
  when copies that would say exactly are out of reach. Its state is the calling test process's own
  (`put_state/1`), so the test drives what the plan reads and what the apply finds.
  """

  @behaviour Malachi.Console.Mutation

  @doc "Sets the range state the plan reads: `%{accepted: offset, reachable: boolean}`."
  def put_state(state), do: Process.put({__MODULE__, :state}, state)

  @doc "Sets what the apply does with the state: a function of it answering `{result, new_state}`."
  def on_apply(fun), do: Process.put({__MODULE__, :apply}, fun)

  @doc "The priority the last plan ran at, as `{:priority, level}`."
  def planned_at, do: Process.get({__MODULE__, :planned_at})

  @doc "How many times `apply/4` ran."
  def applied, do: Process.get({__MODULE__, :applied}, 0)

  defp state, do: Process.get({__MODULE__, :state})

  @impl true
  def name, do: "ranges.seal"

  @impl true
  def parse([range], %{"offset" => offset} = body) when is_integer(offset) and offset >= 0 and map_size(body) == 1,
    do: {:ok, %{range: range, offset: offset}}

  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def plan(%{range: "missing"}), do: {:error, :no_such_topic}

  def plan(%{range: range, offset: offset}) do
    Process.put({__MODULE__, :planned_at}, Process.info(self(), :priority))
    %{accepted: accepted, reachable: reachable} = state = state()
    plan_for(state, range, offset, accepted, reachable)
  end

  # A state that says the plan is refused, as a re-plan after a stale apply can be.
  defp plan_for(%{plan_error: reason}, _range, _offset, _accepted, _reachable), do: {:error, reason}

  defp plan_for(_state, range, offset, accepted, reachable) do
    {:ok,
     %{
       target: %{"range" => range, "offset" => offset},
       expected: %{"range" => %{"accepted_offset" => accepted}},
       command: accepted,
       plan: %{
         "state_machines" => ["metadata"],
         "changes" => [%{"object" => "range:#{range}", "field" => "state", "from" => "blocked", "to" => "sealed"}],
         "segments_sealed" => ["#{range}/7"],
         "copies_fenced" => ["node-b"],
         "cursors_moved" => [],
         "topics" => %{"count" => 1, "names" => ["orders"]},
         "records" => %{"count" => max(accepted - offset, 0), "relation" => if(reachable, do: "eq", else: "gte")}
       },
       audit: %{target: range}
     }}
  end

  @impl true
  def apply(_request, plan, _actor, audit_id) do
    Process.put({__MODULE__, :applied}, applied() + 1)
    fun = Process.get({__MODULE__, :apply}, fn state -> {:ok, state} end)

    if state().accepted == plan.command do
      {result, new_state} = fun.(state())
      put_state(new_state)

      case result do
        :ok -> {:ok, %{"sealed" => true, "audit_id_seen" => audit_id}}
        {:error, reason} -> {:error, reason}
      end
    else
      {:error, :range_changed}
    end
  end

  @impl true
  def stale?(reason), do: reason == :range_changed
end
