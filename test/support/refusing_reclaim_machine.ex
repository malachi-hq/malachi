defmodule Malachi.Test.RefusingReclaimMachine do
  @moduledoc """
  A metadata machine whose group refuses to take back the arc a vnode split took. Everything else is the real
  `Malachi.Cluster.MetadataMachine`. Used to leave the rollback of a split incomplete at its last step.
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
  def apply(_meta, {:reclaim_arc, _arc}, state), do: {state, {:error, :refused}}
  def apply(meta, command, state), do: MetadataMachine.apply(meta, command, state)
end
