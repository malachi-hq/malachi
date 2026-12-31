defmodule Malachi.Console.Users do
  @moduledoc """
  User and ACL management over HTTP, on the replicated user and ACL stores. Every route requires the console
  `:admin` role (`Malachi.Console.Access`).

  | Route | Body |
  |---|---|
  | `GET /users` | |
  | `POST /users` | `username`, `password`, and optionally `permissions` and `role` |
  | `DELETE /users/:u` | |
  | `PUT /users/:u/password` | `password` |
  | `PUT /users/:u/role` | `role`, `null` to remove it |
  | `GET /users/:u/acls` | |
  | `POST /users/:u/acls`, `DELETE /users/:u/acls` | `operation`, `pattern` |

  A write proves where it came from like any mutation (`Malachi.Console.RequestGuard`), so every one of them,
  a `DELETE` with no body included, is sent as `application/json`. Passwords arrive in the clear, so the
  endpoint belongs behind TLS in production.

  Each operation answers `{:ok, status, body}` or `{:error, reason}`, a reason
  `Malachi.HTTP.Problem.from_error/1` classifies.
  """

  alias Malachi.Auth
  alias Malachi.Auth.AclRegistry
  alias Malachi.Auth.AclStore
  alias Malachi.Auth.ConsoleRole
  alias Malachi.Auth.UserStore
  alias Malachi.Console.Access
  alias Malachi.Console.RequestBody
  alias Malachi.Console.RequestGuard
  alias Malachi.Console.Response
  alias Malachi.Text

  @typedoc "What an operation answers."
  @type result :: {:ok, pos_integer(), map()} | {:error, term()}

  @doc """
  Answers a request under `/users`, for `subject` (already admitted). `path` holds the decoded segments after
  `/users`.
  """
  @spec call(Plug.Conn.t(), String.t(), [String.t()], Access.subject()) :: Plug.Conn.t()
  def call(conn, "GET", [], _subject), do: respond(conn, list())
  def call(conn, "GET", [username, "acls"], _subject), do: respond(conn, list_acls(username))

  def call(conn, method, path, subject) do
    with :ok <- RequestGuard.check(conn, subject),
         {:ok, body, conn} <- RequestBody.read_json(conn) do
      respond(conn, write(method, path, body, Access.caller(subject)))
    else
      {:error, reason, %Plug.Conn{} = conn} -> Response.problem(conn, reason)
      {:error, reason} -> Response.problem(conn, reason)
    end
  end

  defp respond(conn, {:ok, status, body}), do: Response.json(conn, status, body)
  defp respond(conn, {:error, reason}), do: Response.problem(conn, reason)

  @doc "Applies a write: `method` on the segments after `/users`, with the decoded `body`, as `actor`."
  @spec write(String.t(), [String.t()], term(), Auth.actor()) :: result()
  def write("POST", [], body, actor), do: create(body, actor)
  def write("DELETE", [username], _body, actor), do: username |> Auth.remove_user(actor) |> done()

  def write("PUT", [username, "password"], %{"password" => password}, actor),
    do: username |> Auth.change_password(password, actor) |> done()

  def write("PUT", [username, "role"], %{"role" => raw}, actor) do
    case ConsoleRole.parse(raw) do
      {:ok, role} -> username |> Auth.set_role(role, actor) |> done()
      :error -> {:error, :invalid_role}
    end
  end

  def write("POST", [username, "acls"], body, actor),
    do: with_acl(body, &(username |> Auth.grant_acl(&1, &2, actor) |> done(201)))

  def write("DELETE", [username, "acls"], body, actor),
    do: with_acl(body, &(username |> Auth.revoke_acl(&1, &2, actor) |> done()))

  def write(_method, _path, _body, _actor), do: {:error, :invalid_request}

  defp create(%{"username" => username, "password" => password} = body, actor)
       when is_binary(username) and is_binary(password) do
    with {:permissions, {:ok, permissions}} <-
           {:permissions, Auth.parse_permissions(Map.get(body, "permissions", ["produce", "consume"]))},
         {:role, {:ok, role}} <- {:role, ConsoleRole.parse(Map.get(body, "role"))} do
      username |> Auth.add_user(password, permissions, role, actor) |> done(201)
    else
      {:permissions, :error} -> {:error, :invalid_permissions}
      {:role, :error} -> {:error, :invalid_role}
    end
  end

  defp create(_malformed, _actor), do: {:error, :invalid_request}

  defp with_acl(%{"operation" => operation, "pattern" => pattern}, fun) when is_binary(pattern) do
    case Auth.parse_acl_operation(operation) do
      {:ok, operation} -> fun.(operation, pattern)
      :error -> {:error, :invalid_operation}
    end
  end

  defp with_acl(_malformed, _fun), do: {:error, :invalid_request}

  defp done(result, status \\ 200)
  defp done(:ok, status), do: {:ok, status, %{"s" => "ok"}}
  defp done({:error, reason}, _status), do: {:error, reason}

  @doc """
  Every user with its wire permissions and console role, never a password hash. `:users_unavailable` when the accounts
  could not be read, rather than an empty list.
  """
  @spec list() :: result()
  def list do
    case UserStore.fetch_users() do
      {:ok, users} -> {:ok, 200, %{"s" => "ok", "users" => Enum.map(users, &render_user/1)}}
      {:error, _reason} -> {:error, :users_unavailable}
    end
  end

  defp render_user(%{username: username, permissions: permissions, role: role}) do
    %{
      "username" => Text.printable(username),
      "permissions" => Enum.map(permissions, &to_string/1),
      "role" => role && to_string(role)
    }
  end

  @doc "The grants `username` holds, or `:users_unavailable` when they could not be read."
  @spec list_acls(String.t()) :: result()
  def list_acls(username) do
    case AclStore.fetch_grants(username) do
      {:ok, grants} -> {:ok, 200, %{"s" => "ok", "acls" => Enum.map(grants, &render_grant/1)}}
      {:error, _reason} -> {:error, :users_unavailable}
    end
  end

  defp render_grant({operation, resource}),
    do: %{
      "operation" => to_string(operation),
      "resource" => resource |> AclRegistry.render_resource() |> Text.printable()
    }
end
