defmodule Malachi.Console.Mutations.SessionEffects do
  @moduledoc """
  What the two mutations that revoke sessions (`Malachi.Console.Mutations.RevokeSession` and
  `Malachi.Console.Mutations.RevokeUserSessions`) say alike in their plans: a session is held by one node's memory,
  so revoking it goes through no state machine, and seals, fences, moves and discards nothing.
  """

  @doc "The plan body for `changes`, which close `connections` wire connections."
  @spec plan([map()], non_neg_integer()) :: map()
  def plan(changes, connections) do
    %{
      "state_machines" => [],
      "changes" => changes,
      "segments_sealed" => [],
      "copies_fenced" => [],
      "cursors_moved" => [],
      "topics" => %{"count" => 0, "names" => []},
      "records" => %{"count" => 0, "relation" => "eq"},
      "connections_closed" => connections
    }
  end

  @doc "The change revoking the session named `digest` makes."
  @spec change(String.t()) :: map()
  def change(digest),
    do: %{"object" => "session:#{digest}", "field" => "state", "from" => "active", "to" => "revoked"}
end
