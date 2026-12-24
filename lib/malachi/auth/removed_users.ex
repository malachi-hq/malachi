defmodule Malachi.Auth.RemovedUsers do
  @moduledoc """
  Ends what a removed user left open: on every node, their login sessions and the wire connections those opened.
  Both live on the node that made them and validate against nothing but themselves, so without this a removed
  account, an administrator's included, would go on working on them.

  It takes two paths. The node that removes the user ends theirs before the removal answers, and tells the other
  nodes, which do the same as soon as they hear (`removed/3`). And every node looks for itself, every 10 seconds, for
  sessions and connections of users its replica of the user store no longer has (`sweep/1`). The second one is
  what makes it certain: a node cut off when the others were told finds out once its replica catches up, and so
  does one that let a login in against a replica that was behind. Until a replica hears of the removal its node
  still knows the user, and lets them log in as well.

  A user created again under the same name is another user. Every session carries when the user who opened it was
  created, and the sweep ends those whose user is not the one that has the name now, and no other.

  A replica that cannot be read says nothing about anyone, and nothing is ended on its word.
  """

  use GenServer
  require Logger

  alias Malachi.AdminCall
  alias Malachi.Auth.SessionManager
  alias Malachi.Auth.UserStore
  alias Malachi.I18n

  @default_sweep_ms 10_000

  @doc "Starts the sweeper of this node. Options: `:name`, and `:sweep_ms` (`:infinity` never sweeps by itself)."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  Ends the sessions and connections of `username`, just removed from the user store: here before it returns, and on
  the connected nodes as soon as they hear. `actor` removed them, and `answering` is the process that asked: if it is
  a connection of this very user, it is left to send the answer (`Malachi.ConnectionRegistry.close_answered/2`).
  """
  @spec removed(String.t(), String.t(), pid()) :: :ok
  def removed(username, actor, answering) do
    :abcast = GenServer.abcast(Node.list(), __MODULE__, {:removed, username, actor})
    username |> SessionManager.revoke_user_sessions(answering) |> record(username, actor)
  end

  @doc "Looks for sessions and connections of removed users now, and ends them."
  @spec sweep(GenServer.server()) :: :ok
  def sweep(server \\ __MODULE__), do: GenServer.call(server, :sweep)

  @impl true
  def init(opts) do
    interval = Keyword.get(opts, :sweep_ms, Application.get_env(:malachi, :removed_users_sweep_ms, @default_sweep_ms))
    schedule(interval)
    {:ok, interval}
  end

  @impl true
  def handle_call(:sweep, _from, interval) do
    look()
    {:reply, :ok, interval}
  end

  @impl true
  def handle_cast({:removed, username, actor}, interval) do
    username |> SessionManager.revoke_user_sessions() |> record(username, actor)
    {:noreply, interval}
  end

  @impl true
  def handle_info(:sweep, interval) do
    look()
    schedule(interval)
    {:noreply, interval}
  end

  def handle_info(_other, interval), do: {:noreply, interval}

  defp schedule(:infinity), do: :ok
  defp schedule(interval), do: Process.send_after(self(), :sweep, interval)

  defp look do
    openers = SessionManager.openers()

    with [_ | _] = usernames <- openers |> Enum.map(&elem(&1, 0)) |> Enum.uniq(),
         {:ok, created} <- UserStore.created_at(usernames) do
      for {username, user_created_at} = opener <- openers, gone?(created[username], user_created_at) do
        opener |> SessionManager.revoke_opened_by() |> record(username, nil)
      end
    end

    :ok
  end

  defp gone?(nil, _user_created_at), do: true
  defp gone?(created_at, user_created_at), do: created_at != user_created_at

  # `actor` is nil when the sweep found them: the node was not told who removed the user.
  defp record(ended, username, actor) do
    if ended != %{sessions_revoked: 0, connections_closed: 0} do
      metadata = %{
        session_count: ended.sessions_revoked,
        connections_closed: ended.connections_closed,
        removed_by: actor,
        node: Atom.to_string(node())
      }

      Malachi.AuditLog.log_event(:session_revoked, %{username: username}, "revoke_all_sessions", :success, metadata)

      Logger.info(
        I18n.t(:removed_user_sessions_ended,
          username: AdminCall.describe_text(username, AdminCall.max_name_bytes()),
          sessions: ended.sessions_revoked,
          connections: ended.connections_closed
        )
      )
    end

    :ok
  end
end
