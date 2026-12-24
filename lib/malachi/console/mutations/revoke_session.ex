defmodule Malachi.Console.Mutations.RevokeSession do
  @moduledoc """
  `POST /api/v1/sessions/:digest/revoke`, and its `dry_run`: revokes the login session `GET /api/v1/sessions` names
  `:digest`, on the node that holds it (`Malachi.Sessions`), under the contract of `Malachi.Console.Mutation`.

  The body is `{}`, plus `expected` on the apply. A revoked session is refused from its next request on, its wire
  connection is closed, and its event streams end within 10 seconds.

  `expected` is `{"session": {username, node, created_at}}`, or `{"session": null}` when no node has the session. What
  moves with every request (`last_activity`) is left out. So a session that ended since the dry run is refused
  as `errors.mutations.state_changed`, while revoking one that was never there changes nothing and is `200`, with
  `"revoked": false`.

  "No node has it" is only said when every node answered. Otherwise both routes answer `errors.http.unavailable`
  with `unanswered_nodes` and `unsupported_nodes`. A node lost while it revokes is
  `errors.sessions.node_unavailable`: the session has to be looked at again.

  Revoking the session the request itself came with is allowed, and `own_session` says so in the dry run and
  in the result: the next request needs a new login.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.Console.AccessView
  alias Malachi.Console.Mutations.SessionEffects
  alias Malachi.Sessions
  alias Malachi.Text

  @impl true
  def name, do: "sessions.revoke"

  @impl true
  def parse([digest], body) when map_size(body) == 0,
    do: if(Sessions.digest?(digest), do: {:ok, %{digest: digest, own: false}}, else: {:error, :invalid_request})

  def parse(_params, _body), do: {:error, :invalid_request}

  @impl true
  def with_caller(request, subject), do: %{request | own: subject.session == request.digest}

  @impl true
  def plan(%{digest: digest, own: own}) do
    with {:ok, session} <- Sessions.locate(digest) do
      {:ok,
       %{
         target: %{"session" => digest},
         expected: %{"session" => expected(session)},
         plan: SessionEffects.plan(changes(digest, session), if(session, do: session.connections, else: 0)),
         extra: %{"own_session" => own},
         command: session,
         audit: %{target: digest, own_session: own}
       }}
    end
  end

  defp expected(nil), do: nil

  defp expected(session) do
    %{
      "username" => Text.printable(session.username),
      "node" => Atom.to_string(session.node),
      "created_at" => AccessView.iso8601(session.created_at, :second)
    }
  end

  defp changes(_digest, nil), do: []
  defp changes(digest, _session), do: [SessionEffects.change(digest)]

  @impl true
  def apply(%{own: own}, %{command: nil}, _actor, _audit_id), do: {:ok, result(false, 0, own)}

  def apply(%{digest: digest, own: own}, %{command: session}, actor, audit_id) do
    with {:ok, %{connections_closed: closed}} <- Sessions.revoke(digest, session, actor, audit_id: audit_id),
         do: {:ok, result(true, closed, own)}
  end

  defp result(revoked, closed, own), do: %{"revoked" => revoked, "connections_closed" => closed, "own_session" => own}

  @impl true
  def stale?(reason), do: reason == :session_changed
end
