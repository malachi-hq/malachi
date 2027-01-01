defmodule Malachi.Console.Mutations.EnableFlag do
  @moduledoc """
  `POST /api/v1/flags/:flag/enable`, and its `dry_run`: switches a cluster flag on, or resumes a paused one
  (`Malachi.Flags`), under the contract of `Malachi.Console.Mutation`.

  The body is `{"accept_floor": "0.30.0"}`, plus `expected` on the apply. `accept_floor` is the plan's `rollback_floor`:
  the oldest release that may run on this cluster's data directories from then on. The dry run answers without it, and
  the apply is refused as `errors.flags.floor_not_accepted`, which carries it. A flag whose `rollback_floor` is `null`
  needs none.

  The result says whether the node that served the request acts on the flag already (`"adoption": "adopted"`) or will on
  its next pass (`"pending"`). The flag is recorded either way.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.Console.Mutations.FlagChange

  @impl true
  def name, do: "flags.enable"

  @impl true
  def parse([flag], body) when body == %{}, do: {:ok, %{flag: flag, accept_floor: nil}}

  def parse([flag], %{"accept_floor" => floor} = body) when is_binary(floor) and map_size(body) == 1,
    do: {:ok, %{flag: flag, accept_floor: floor}}

  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def plan(%{flag: flag}), do: FlagChange.plan(:enable, flag)

  @impl true
  def apply(%{accept_floor: floor}, plan, actor, audit_id), do: FlagChange.apply(plan, floor, actor, audit_id)

  @impl true
  def stale?(reason), do: reason == :flag_changed
end
