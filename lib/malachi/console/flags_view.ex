defmodule Malachi.Console.FlagsView do
  @moduledoc """
  The body of `GET /api/v1/flags` from `Malachi.Flags.overview/1`. Pure, so every shape is tested without a cluster.

  A node is `adopted` for a flag once its own processes act on it, which a node does on its own next pass after the flag
  was switched on. Only nodes that answered are listed under `nodes`; the others are named by the fan-out's members.
  """

  alias Malachi.Console.Fanout
  alias Malachi.Console.TopicsView

  @doc "The body of `GET /api/v1/flags`."
  @spec render(Malachi.Flags.overview()) :: map()
  def render(%{flags: flags, fanout: fanout, rollback_floor: rollback_floor, segments: segments}) do
    %{
      "node" => Atom.to_string(node()),
      "flags" => Enum.map(flags, &render_flag(&1, fanout.answers)),
      "rollback_floor" => rollback_floor,
      "segments" => segments && TopicsView.render_formats(segments),
      "nodes" => Enum.map(fanout.answers, &render_node/1)
    }
    |> Map.merge(Fanout.members(fanout))
  end

  defp render_flag(flag, answers) do
    name = Atom.to_string(flag.name)

    %{
      "name" => name,
      "state" => Atom.to_string(flag.state),
      "pausable" => flag.pausable,
      "accept_floor" => flag.floor,
      "unsupported_nodes" =>
        if(flag.unsupported == :unknown, do: nil, else: Enum.map(flag.unsupported, &Atom.to_string/1)),
      "adopted_nodes" => for({node, %{enabled: enabled}} <- answers, name in enabled, do: Atom.to_string(node))
    }
  end

  defp render_node({node, answer}) do
    %{
      "name" => Atom.to_string(node),
      "flags_read" => answer.read,
      "enabled" => answer.enabled,
      "paused" => answer.paused,
      "format" => Map.new(answer.format, fn {key, value} -> {Atom.to_string(key), value} end)
    }
  end
end
