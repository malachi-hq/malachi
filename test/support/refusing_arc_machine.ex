defmodule Malachi.Test.RefusingArcMachine do
  @moduledoc """
  A metadata machine whose group refuses both the ceding of an arc and its return, and records neither, as a
  source does while a ceding it did not confirm is still on its way to the log: a read of it shows no arc.
  Everything else is the real `Malachi.Cluster.MetadataMachine`.
  """

  @behaviour :ra_machine

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Metadata

  @impl true
  def init(_config), do: Metadata.new()

  @impl true
  def version, do: MachineVersion.version()

  @impl true
  def which_module(_version), do: __MODULE__

  @impl true
  def apply(_meta, {command, _arc}, state) when command in [:cede_arc, :reclaim_arc], do: {state, {:error, :refused}}
  def apply(meta, command, state), do: MetadataMachine.apply(meta, command, state)
end
