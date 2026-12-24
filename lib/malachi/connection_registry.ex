defmodule Malachi.ConnectionRegistry do
  @moduledoc """
  Tracks active client connections, for graceful shutdown and for ending the ones a revoked session opened.
  Uses ETS for fast concurrent access.

  A connection that authenticated is linked here to its session: the username, the session's digest (never
  its token) and when the session was created. The link is kept apart from the session itself because it has
  to outlive it: a logout or an expiry removes the session while the connection, which validated once, works
  on. `sessions_of/1` and `close/1` find such a connection all the same. The links live as long as this
  process: after a restart of the registry, connections opened before it are no longer known.
  """
  use GenServer
  require Logger
  alias Malachi.I18n

  @table :malachi_connections
  @links :malachi_connection_sessions

  @typedoc "Which connections: those of one session, by its digest, or all of one user's."
  @type owner :: {:session, String.t()} | {:user, String.t()}

  @type link :: %{pid: pid(), username: String.t(), session: String.t(), created_at: integer()}

  @doc "Starts the registry: a named, ETS-backed `GenServer` (started once for the node)."
  def start_link(_opts) do
    GenServer.start_link(__MODULE__, [], name: __MODULE__)
  end

  @doc """
  Register a client connection with its socket, transport and canonical client address.

  The address is passed in rather than read here: the acceptor has already read the peer to key the
  connection limiter (`Malachi.TCPAcceptor`), and reading it a second time would both cost a second
  `getpeername` per connection and let the registry record `"unknown"` for a live connection whose
  socket died in between. Use `Malachi.IPAddress.from_socket/2` to produce it.
  """
  @spec register(pid(), :gen_tcp.socket() | :ssl.sslsocket(), :gen_tcp | :ssl, String.t()) ::
          :ok
  def register(pid, socket, transport, client_ip) when is_binary(client_ip) do
    entry = {pid, socket, transport, System.monotonic_time(:millisecond), client_ip}
    # Register through the GenServer so Process.monitor/1 runs in the registry process, not the caller.
    # Otherwise the :DOWN would be delivered to the connection handler and the entry would never be pruned.
    GenServer.call(__MODULE__, {:register, entry})
  end

  @doc """
  Unregister a client connection.
  """
  def unregister(pid) do
    :ets.delete(@table, pid)
    :ets.delete(@links, pid)
    :ok
  end

  @doc """
  Links the calling connection to the session it is authenticating with. Called **before** the session is
  validated: a revocation that runs in between either makes the validation fail or finds the link.
  """
  @spec authenticated(pid(), String.t(), String.t(), integer()) :: :ok
  def authenticated(pid, username, session, created_at) do
    :ets.insert(@links, {pid, username, session, created_at})
    :ok
  end

  @doc "The authenticated connections of `owner`."
  @spec sessions_of(owner()) :: [link()]
  def sessions_of(owner) do
    for {pid, username, session, created_at} <- :ets.match_object(@links, link_pattern(owner)) do
      %{pid: pid, username: username, session: session, created_at: created_at}
    end
  end

  @doc "The users with an authenticated connection, each once for every connection."
  @spec usernames() :: [String.t()]
  def usernames, do: :ets.select(@links, [{{:_, :"$1", :_, :_}, [], [:"$1"]}])

  @doc """
  Ends the authenticated connections of `owner`, returning how many. The connection process is stopped, which
  closes its socket: the client reads a closed connection, with no notice before it. A request the connection had
  queued behind one still running, such as a `commit_offsets` or a `leave_group`, was never answered and is not
  run, since the session it came with is over: its records are delivered again, as after a crash.
  """
  @spec close(owner()) :: non_neg_integer()
  def close(owner) do
    links = sessions_of(owner)

    for %{pid: pid} <- links do
      Process.exit(pid, :shutdown)
      # not left to the :DOWN, so a read that follows this call does not still see it
      :ets.delete(@links, pid)
    end

    length(links)
  end

  defp link_pattern({:session, session}), do: {:_, :_, session, :_}
  defp link_pattern({:user, username}), do: {:_, username, :_, :_}

  @doc """
  Get count of active connections.
  """
  def count do
    :ets.info(@table, :size)
  end

  @doc """
  Close all active connections gracefully.
  Called during application shutdown.
  """
  def close_all do
    connections = :ets.tab2list(@table)
    Logger.info(I18n.t(:closing_connections, count: length(connections)))

    for entry <- connections do
      # matched in the body, not in the generator, where a row of another shape would be skipped silently
      {pid, socket, transport, _connected_at, _ip} = entry
      # Send shutdown notification to client
      try do
        shutdown_msg = Jason.encode!(%{"shutdown" => true, "reason" => "server_restart"})

        case transport do
          :ssl -> :ssl.send(socket, shutdown_msg <> "\n")
          :gen_tcp -> :gen_tcp.send(socket, shutdown_msg <> "\n")
        end

        # Give client time to receive the message
        Process.sleep(50)

        # Close the socket
        case transport do
          :ssl -> :ssl.close(socket)
          :gen_tcp -> :gen_tcp.close(socket)
        end
      rescue
        _ -> :ok
      catch
        _, _ -> :ok
      end

      # Stop the handler process
      Process.exit(pid, :shutdown)
    end

    :ets.delete_all_objects(@table)
    :ets.delete_all_objects(@links)
    :ok
  end

  # GenServer callbacks

  @impl true
  def init(_opts) do
    for table <- [@table, @links] do
      :ets.new(table, [
        :named_table,
        :public,
        :set,
        read_concurrency: true,
        write_concurrency: true
      ])
    end

    {:ok, %{}}
  end

  @impl true
  def handle_call({:register, {pid, _socket, _transport, _connected_at, _ip} = entry}, _from, state) do
    :ets.insert(@table, entry)
    Process.monitor(pid)
    {:reply, :ok, state}
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    unregister(pid)
    {:noreply, state}
  end

  @impl true
  def handle_info(_msg, state) do
    {:noreply, state}
  end
end
