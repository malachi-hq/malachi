defmodule Malachi.Test.RefusingLiftMachine do
  @moduledoc """
  A metadata machine whose group refuses to lift a migration fence (`:end_migration`). Everything else is
  the real `Malachi.Cluster.MetadataMachine`. Used to show a split's rollback that cannot lift a fence is
  not reported complete, which would leave the topic refusing writes with nothing left to lift it.
  """

  @behaviour :ra_machine

  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Metadata

  @impl true
  def init(_config), do: Metadata.new()

  @impl true
  def apply(_meta, {:end_migration, _name}, state), do: {state, {:error, :refused}}
  def apply(meta, command, state), do: MetadataMachine.apply(meta, command, state)
end
