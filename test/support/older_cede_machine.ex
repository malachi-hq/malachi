defmodule Malachi.Test.OlderCedeMachine do
  @moduledoc """
  A metadata machine whose group runs at the machine version before the arc a vnode split cedes, so it
  refuses both commands as a group in an upgrade that is not finalized does. It is the real
  `Malachi.Cluster.MetadataMachine` at that version.
  """

  @behaviour :ra_machine

  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Metadata

  @impl true
  def init(_config), do: Metadata.new()

  @impl true
  def version, do: 12

  @impl true
  def which_module(_version), do: __MODULE__

  @impl true
  def apply(meta, command, state), do: MetadataMachine.apply(meta, command, state)
end
