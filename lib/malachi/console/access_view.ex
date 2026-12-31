defmodule Malachi.Console.AccessView do
  @moduledoc """
  The Access view's users, sessions and lockouts (section 6.10 of `docs/design/operator-interfaces.md`), for
  `GET /api/v1/users`, `GET /api/v1/sessions` and `GET /api/v1/lockouts`, all at the `admin` role since they
  name users, what they may do and the addresses they come from.

  **Sessions** are per node: each node keeps its own, so the listing gathers every alive node's
  (`Malachi.Console.Reads.sessions/0`). A session is named by its digest
  (`Malachi.Console.Access.session_digest/1`), never by any part of its token, which would hand a live
  session to whoever reads the listing.

  **Users and grants** are replicated too, and both come from the replicas of the node that answers.

  **Lockouts** are replicated: every node's replica of the lockout store holds the whole cluster's
  (`Malachi.Auth.LockoutManager.locked_accounts/0`), so the node that answers reads its own.
  """

  alias Malachi.Auth.AclRegistry
  alias Malachi.Console.Access
  alias Malachi.IPAddress
  alias Malachi.Text

  @doc "A session as JSON. Its times are Unix seconds in the store, rendered as ISO 8601."
  @spec render_session(map()) :: map()
  def render_session(session) do
    %{
      "session" => session.session,
      "node" => session.node,
      "username" => Text.printable(session.username),
      "ip" => session.ip,
      # a node of a release before this one does not say, and had no terminals to sign in
      "via" => session |> Map.get(:via, :login) |> Atom.to_string(),
      "ip_binding" => not session.ip_binding_disabled,
      "created_at" => iso8601(session.created_at, :second),
      "last_activity" => iso8601(session.last_activity, :second),
      "expires_at" => iso8601(session.expires_at, :second)
    }
  end

  @doc """
  A lockout as JSON. Its times are Unix milliseconds in the store. `locked_at` is `null` when it is no longer known
  (`Malachi.Auth.LockoutRegistry.locked_at/2`), as in a lockout more than an hour old.
  """
  @spec render_lockout(map()) :: map()
  def render_lockout(lockout) do
    %{
      "username" => Text.printable(lockout.username),
      "ip" => IPAddress.format(lockout.ip),
      "attempts" => lockout.attempt_count,
      "locked_at" => iso8601(lockout.locked_at, :millisecond),
      "locked_until" => iso8601(lockout.locked_until, :millisecond),
      "remaining_ms" => lockout.time_remaining_ms
    }
  end

  @doc """
  An account as JSON, from the sample of `Malachi.Console.Samples.users/0`: its console role as stored
  (`role`) and as it adds up with its wire permissions (`effective_role`), and every grant it holds.
  """
  @spec render_user(map(), map()) :: map()
  def render_user(user, %{created_at: created_at, grants: grants}) do
    effective = Access.effective_role(user.permissions, user.role)

    %{
      "username" => Text.printable(user.username),
      "permissions" => Enum.map(user.permissions, &Atom.to_string/1),
      "role" => user.role && Atom.to_string(user.role),
      "effective_role" => effective && Atom.to_string(effective),
      "created_at" => iso8601(created_at[user.username], :millisecond),
      "acls" =>
        for {_username, operation, resource} <- Enum.sort(Map.get(grants, user.username, [])) do
          %{
            "operation" => Atom.to_string(operation),
            "resource" => resource |> AclRegistry.render_resource() |> Text.printable()
          }
        end
    }
  end

  @doc "A stored Unix `time` in `unit` as ISO 8601, `nil` for none."
  @spec iso8601(integer() | nil, :second | :millisecond) :: String.t() | nil
  def iso8601(nil, _unit), do: nil
  def iso8601(time, unit), do: time |> DateTime.from_unix!(unit) |> DateTime.to_iso8601()
end
