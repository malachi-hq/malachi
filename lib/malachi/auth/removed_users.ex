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

  A user created again under the same name is another user. The sweep remembers when each user it watches was
  created, and ends what was opened before the name changed hands.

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
  a connection of this very user, it has time to send the answer (`Malachi.ConnectionRegistry.close/2`).
  """
  @spec removed(String.t(), String.t(), pid()) :: :ok
  def removed(username, actor, answering) do
    :abcast = GenServer.abcast(Node.list(), __MODULE__, {:removed, username, actor})
    end_all(username, actor, answering)
  end

  @doc "Looks for sessions and connections of removed users now, and ends them."
  @spec sweep(GenServer.server()) :: :ok
  def sweep(server \\ __MODULE__), do: GenServer.call(server, :sweep)

  @impl true
  def init(opts) do
    interval = Keyword.get(opts, :sweep_ms, Application.get_env(:malachi, :removed_users_sweep_ms, @default_sweep_ms))
    schedule(interval)
    {:ok, %{interval: interval, known: %{}}}
  end

  @impl true
  def handle_call(:sweep, _from, state), do: {:reply, :ok, look(state)}

  @impl true
  def handle_cast({:removed, username, actor}, state) do
    end_all(username, actor)
    {:noreply, state}
  end

  @impl true
  def handle_info(:sweep, state) do
    state = look(state)
    schedule(state.interval)
    {:noreply, state}
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp schedule(:infinity), do: :ok
  defp schedule(interval), do: Process.send_after(self(), :sweep, interval)

  # `known` is when each user with something open here was created, as the last look found it.
  defp look(state) do
    with [_ | _] = usernames <- SessionManager.usernames(),
         {:ok, created} <- UserStore.created_at(usernames) do
      for username <- usernames, gone?(created[username], state.known[username]), do: end_all(username, nil)
      %{state | known: created}
    else
      [] -> %{state | known: %{}}
      {:error, _unreadable} -> state
    end
  end

  defp gone?(nil, _known), do: true
  defp gone?(created_at, known), do: known not in [nil, created_at]

  # `actor` is nil when the sweep found them: the node was not told who removed the user.
  defp end_all(username, actor, answering \\ nil) do
    ended = SessionManager.revoke_user_sessions(username, answering)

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
