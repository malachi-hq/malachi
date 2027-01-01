defmodule Malachi.Console.Mutations.RevokeUserSessions do
  @moduledoc """
  `POST /api/v1/users/:username/sessions/revoke`, and its `dry_run`: revokes every login session of a user, on every
  node (`Malachi.Sessions`), under the contract of `Malachi.Console.Mutation`.

  The body is `{}`, plus `expected` on the apply. It reaches what `GET /api/v1/sessions` no longer lists: a wire
  connection whose session logged out or expired goes on working, and is closed here. The user does not have to
  exist any more. It stops nobody from logging in again, so a leaked password is changed first; API tokens are
  credentials of their own and are not touched.

  The plan's `sessions` is `{count, items}`, the first 100 of them, oldest first. `expected` is only
  `{has_sessions, unreached_nodes}`: "every session" includes one created after the dry run, and an account whose
  clients reconnect all the time, or whose password an attacker holds, could otherwise never be revoked.

  A node that does not answer does not stop the others. It is named in `unreached_nodes`, which sending `expected` back
  accepts, and the result says `"complete": false` with every node whose sessions may be left. Only a membership that
  cannot be read, which leaves those nodes without a name, is refused, as `errors.http.unavailable`.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.AdminCall
  alias Malachi.Console.AccessView
  alias Malachi.Console.Mutations.SessionEffects
  alias Malachi.Sessions

  @listed 100

  @impl true
  def name, do: "users.revoke_sessions"

  @impl true
  def parse([username], body) when map_size(body) == 0,
    do: if(AdminCall.name?(username), do: {:ok, %{username: username, own: nil}}, else: {:error, :invalid_request})

  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def with_caller(request, subject), do: %{request | own: subject.session}

  @impl true
  def plan(%{username: username, own: own}) do
    with {:ok, view} <- Sessions.locate_user(username) do
      unreached = Enum.map(view.unreached, &Atom.to_string/1)
      count = length(view.sessions)
      listed = Enum.take(view.sessions, @listed)

      body =
        listed
        |> Enum.map(&SessionEffects.change(&1.session))
        |> SessionEffects.plan(view.connections)
        |> Map.put("sessions", %{"count" => count, "items" => Enum.map(listed, &item/1)})

      {:ok,
       %{
         target: %{"username" => username},
         expected: %{"has_sessions" => count > 0, "unreached_nodes" => unreached},
         plan: body,
         extra: %{"own_session" => own?(view, own)},
         command: view,
         audit: %{target: username, sessions: count, unreached_nodes: unreached}
       }}
    end
  end

  defp item(session) do
    %{
      "session" => session.session,
      "node" => Atom.to_string(session.node),
      "created_at" => AccessView.iso8601(session.created_at, :second)
    }
  end

  defp own?(view, own), do: Enum.any?(view.sessions, &(&1.session == own))

  @impl true
  def apply(%{username: username, own: own}, %{command: view}, actor, audit_id) do
    {:ok, revoked} = Sessions.revoke_user(username, view, actor, audit_id: audit_id)

    {:ok,
     %{
       "sessions_revoked" => revoked.sessions_revoked,
       "connections_closed" => revoked.connections_closed,
       "complete" => revoked.unreached == [],
       "unreached_nodes" => Enum.map(revoked.unreached, &Atom.to_string/1),
       "own_session" => own?(view, own)
     }}
  end

  @impl true
  def stale?(_reason), do: false
end
