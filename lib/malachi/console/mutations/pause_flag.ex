defmodule Malachi.Console.Mutations.PauseFlag do
  @moduledoc """
  `POST /api/v1/flags/:flag/pause`, and its `dry_run`: pauses a cluster flag (`Malachi.Flags`), under the contract of
  `Malachi.Console.Mutation`. The body is empty, but for `expected` on the apply.

  New work stops using the feature and what was already written stays. The rollback floor does not move. A flag with no
  older behaviour to go back to is refused as `errors.flags.not_pausable`, and one that is off as
  `errors.flags.not_enabled`.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.Console.Mutations.FlagChange

  @impl true
  def name, do: "flags.pause"

  @impl true
  def parse([flag], body) when body == %{}, do: {:ok, %{flag: flag}}
  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def plan(%{flag: flag}), do: FlagChange.plan(:pause, flag)

  @impl true
  def apply(_request, plan, actor, audit_id), do: FlagChange.apply(plan, nil, actor, audit_id)

  @impl true
  def stale?(reason), do: reason == :flag_changed
end
