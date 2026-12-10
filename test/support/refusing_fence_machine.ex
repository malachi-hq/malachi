defmodule Malachi.Test.RefusingFenceMachine do
  @moduledoc """
  A metadata machine whose group refuses to fence a topic for migration (`:begin_migration`). Everything
  else is the real `Malachi.Cluster.MetadataMachine`. Used to fail a split before any topic is sent.
  """

  @behaviour :ra_machine

  alias Malachi.Cluster.MetadataMachine
  alias Malachi.Metadata

  @impl true
  def init(_config), do: Metadata.new()

  @impl true
  def apply(_meta, {:begin_migration, _name}, state), do: {state, {:error, :refused}}
  def apply(meta, command, state), do: MetadataMachine.apply(meta, command, state)
end
