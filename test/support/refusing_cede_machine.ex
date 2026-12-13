defmodule Malachi.Test.RefusingCedeMachine do
  @moduledoc """
  A metadata machine whose group records the arc a vnode split takes and answers a refusal, as a command that
  landed with its answer lost does. Everything else is the real `Malachi.Cluster.MetadataMachine`.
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
  def apply(meta, {:cede_arc, _arc} = command, state),
    do: {elem(MetadataMachine.apply(meta, command, state), 0), {:error, :refused}}

  def apply(meta, command, state), do: MetadataMachine.apply(meta, command, state)
end
