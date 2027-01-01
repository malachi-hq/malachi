defmodule Malachi.ConnectionRegistry do
  @moduledoc """
  Tracks active client connections, for graceful shutdown and for ending the ones a revoked session opened.
  Uses ETS for fast concurrent access.

  A connection that authenticated is linked here to its session: the username and when that user was created,
  the session's digest (never its token) and when the session was created. The link is kept apart from the session itself because it has
  to outlive it: a logout or an expiry removes the session while the connection, which validated once, works
  on. `sessions_of/1` and `close/2` find such a connection all the same.

  The tables belong to the supervisor, which creates them when it starts this process, so a crash of the registry
  forgets no connection: the next one takes them as they are and watches the connections in them.
  """
  use GenServer
  require Logger
  alias Malachi.I18n

  @table :malachi_connections
  @links :malachi_connection_sessions

  # How long a connection that asked for its own end has to send the answer.
  @answer_ms 500

  @typedoc """
  Which connections: those of one session, by its digest, all under one username, those one user
  opened (the username, and when that user was created), or all.
  """
  @type owner :: {:session, String.t()} | {:user, String.t()} | {:opener, String.t(), integer() | nil} | :all

  @type link :: %{pid: pid(), username: String.t(), session: String.t(), created_at: integer()}

  @doc "Starts the registry: a named, ETS-backed `GenServer` (started once for the node)."
  def start_link(_opts) do
    create_tables()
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
  @spec authenticated(pid(), {String.t(), integer() | nil}, String.t(), integer()) :: :ok
  def authenticated(pid, {username, user_created_at}, session, created_at) do
    :ets.insert(@links, {pid, username, session, created_at, user_created_at})
    :ok
  end

  @doc "The authenticated connections of `owner`."
  @spec sessions_of(owner()) :: [link()]
  def sessions_of(owner) do
    for {pid, username, session, created_at, _user_created_at} <- :ets.match_object(@links, link_pattern(owner)) do
      %{pid: pid, username: username, session: session, created_at: created_at}
    end
  end

  @doc "Who opened the authenticated connections (username, and when that user was created), once for each."
  @spec openers() :: [{String.t(), integer() | nil}]
  def openers, do: :ets.select(@links, [{{:_, :"$1", :_, :_, :"$2"}, [], [{{:"$1", :"$2"}}]}])

  @doc """
  Ends the authenticated connections of `owner`, returning how many. The connection process is stopped, which
  closes its socket: the client reads a closed connection, with no notice before it. A request the connection had
  queued behind one still running, such as a `commit_offsets` or a `leave_group`, was never answered and is not
  run, since the session it came with is over: its records are delivered again, as after a crash.

  `answering` is a connection that may have asked for this itself. It is counted if it is one of them, but left
  open to send the answer: whoever answers it ends it with `close_answered/2`.
  """
  @spec close(owner(), pid() | nil) :: non_neg_integer()
  def close(owner, answering \\ nil) do
    links = sessions_of(owner)

    for %{pid: pid} <- links, pid != answering do
      Process.exit(pid, :shutdown)
      # not left to the :DOWN, so a read that follows this call does not still see it
      :ets.delete(@links, pid)
    end

    length(links)
  end

  @doc """
  Ends the connection `close/2` left open to answer, half a second from now: called when the answer is ready, so
  however long it took, the client has that time to read it. Does nothing to a process that is not one of `owner`'s.
  """
  @spec close_answered(owner(), pid()) :: :ok
  def close_answered(owner, answering) do
    if Enum.any?(sessions_of(owner), &(&1.pid == answering)),
      do: Process.send_after(__MODULE__, {:close, answering}, @answer_ms)

    :ok
  end

  defp link_pattern(:all), do: {:_, :_, :_, :_, :_}
  defp link_pattern({:session, session}), do: {:_, :_, session, :_, :_}
  defp link_pattern({:user, username}), do: {:_, username, :_, :_, :_}
  defp link_pattern({:opener, username, user_created_at}), do: {:_, username, :_, :_, user_created_at}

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

  defp create_tables do
    for table <- [@table, @links], :ets.whereis(table) == :undefined do
      :ets.new(table, [:named_table, :public, :set, read_concurrency: true, write_concurrency: true])
    end
  end

  # GenServer callbacks

  @impl true
  def init(_opts) do
    for pid <- :ets.select(@table, [{{:"$1", :_, :_, :_, :_}, [], [:"$1"]}]), do: Process.monitor(pid)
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
  def handle_info({:close, pid}, state) do
    Process.exit(pid, :shutdown)
    {:noreply, state}
  end

  @impl true
  def handle_info(_msg, state) do
    {:noreply, state}
  end
end
