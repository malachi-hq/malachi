defmodule Malachi.Test.RefusingMoveMachine do
  @moduledoc """
  A metadata machine whose group refuses every topic insert and every extract, so a topic fenced on it
  can neither leave nor come back. Everything else is the real `Malachi.Cluster.MetadataMachine`. Used to
  leave a split's rollback with a topic on the new vnode while its source still holds a fenced copy.
  """

  @behaviour :ra_machine

  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Metadata

  @impl true
  def init(_config), do: Metadata.new()

  @impl true
  def apply(_meta, {:insert_topic, _export}, state), do: {state, {:error, {:unsupported_export_format, 1, 0}}}
  def apply(_meta, {:extract_topic, _name}, state), do: {state, {:error, :refused}}
  def apply(meta, command, state), do: MetadataMachine.apply(meta, command, state)
end
