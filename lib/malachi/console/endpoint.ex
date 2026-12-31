defmodule Malachi.Console.Endpoint do
  @moduledoc """
  The HTTP endpoint of the node, one listener for everything it serves over HTTP: the operator console and
  its API, the browser and script logins, the probes, the metrics and the user routes. Bandit with a plain
  Plug pipeline (`Malachi.Console.Router`), on `:dashboard_port` (`MALACHI_DASHBOARD_PORT`, 4041).

  It serves HTTPS on a node that serves its clients over TLS, with the same certificate, versions and ciphers
  (`Malachi.TLS.ServerOptions`), and plain HTTP otherwise. `MALACHI_DASHBOARD_TLS=false` keeps it in plain HTTP on
  such a node, which every start warns about. It never asks a client for a certificate, whatever the client protocol
  does: a browser, a probe and a scraper have none to show. See `Malachi.Console.TLSTransport` for what happens
  around a handshake.

  The serving contract is section 10.6 of `docs/design/operator-interfaces.md`: the bundle is never
  committed (`priv/static/console/` holds only a `.gitignore`), the image build puts it there, a release
  built without it answers 503 where the application would be instead of failing the boot, and every asset
  is hashed at startup.

  ## Limits

  Bandit enforces the header count and the length of the request line and of each header line, and
  `Malachi.Console.Router` enforces the total, all read from `Malachi.HTTP.Limits`. The first three are
  refused while parsing, before any plug runs, and Bandit offers no hook for the answer, so each gets a bare
  response, with no body and none of the security headers: a request line past the limit a 414, a header
  line or a header count past theirs a 431. Past the byte budget the router answers a 431 with a problem
  body. The transport contract suite asserts each of them.

  The request line and the header block share one deadline, `Malachi.HTTP.Limits.recv_timeout_ms/0`.
  Bandit's own timeout is per read, so `Malachi.Console.HeaderDeadline` enforces
  the whole block, and closes the connection silently when it passes. The same deadline bounds how
  long an idle keep alive connection waits for its next request. Bandit's per-read timeout for the
  request line and the headers is set to twice that, so it never races the deadline. It does not
  bound a request body: Bandit reads a body with the `:read_timeout` given to `Plug.Conn.read_body/2`,
  15 seconds unless the caller says otherwise. The one reader, `Malachi.Console.RequestBody`, reads at
  most 64 KiB against a deadline for the whole body.

  Acceptors and connections are bounded explicitly, so idle keep alive connections cannot pile up without
  limit: 10 acceptors (`:console_num_acceptors`) and 1024 connections in total
  (`:console_max_connections`). Thousand Island counts connections per acceptor, so the total is split
  evenly and rounded up (103 each by default). A connection past its acceptor's share waits for one to
  close, up to five seconds, and is then closed unanswered. One address holds at most 128 of them
  (`Malachi.Console.ConnectionCap`), so that a single client cannot keep the probes from being answered.
  Compression at request time is off: assets ship precompressed, and Bandit would not compress a response
  carrying a strong ETag anyway.

  ## Authentication

  The static application shell holds no data and is not authenticated. Every other route is in the table of
  `Malachi.Console.Access`, which states the role it requires. `Authorization: Bearer` is the primary
  mechanism and the `malachi_token` cookie a browser convenience.

  ## Without the console

  `MALACHI_CONSOLE_ENABLED=false` (`:console_enabled`) takes away the application, its API under `/api/v1`
  and the browser login (`Malachi.Console.Router`). The listener still starts: the probes, the metrics, the
  scripts' login and the user routes are served by every node.

  ## A port that cannot be opened

  If the listener cannot start (the port is taken, or not permitted), the error is logged and `start_link/1`
  returns it, which stops the boot. A node without its probes would look dead to whatever watches it and
  would be restarted while serving, so it says so before it serves anything. Bandit itself also logs the
  taken port, in English and outside `Malachi.I18n`, just before this module's own translated line.
  """

  require Logger

  alias Malachi.Config
  alias Malachi.Console.Assets
  alias Malachi.HTTP.Limits
  alias Malachi.HTTP.Scheme
  alias Malachi.HTTP.SecurityHeaders
  alias Malachi.HTTP.SessionCookie
  alias Malachi.I18n
  alias Malachi.TLS.ServerOptions

  @default_num_acceptors 10
  @default_max_connections 1_024

  # How long a connection may take to finish what it is answering when the node stops. The acceptors stop one after
  # another, so this counts once for each: all of them have to fit in the stop grace an orchestrator gives, with the
  # drain before it and the lease release after it. Streams end by themselves (`Malachi.Console.Stream`).
  @shutdown_timeout_ms 2_000

  # How long the TLS processes of a connection may be idle before they give their memory back.
  @tls_hibernate_after_ms 5_000

  @doc false
  def child_spec(arg) do
    %{id: child_id(arg), start: {__MODULE__, :start_link, [arg]}, type: :supervisor}
  end

  defp child_id({_port, opts}), do: {__MODULE__, Keyword.get(opts, :name, __MODULE__)}
  defp child_id(_port), do: {__MODULE__, __MODULE__}

  @doc """
  Starts the endpoint on `port`. `{port, name: name, static_dir: dir}` names it (so a test can run one
  beside the application's) and reads the bundle from `dir` instead of `Malachi.Console.Assets.static_dir/0`.
  Port 0 asks the operating system for a free port; `port/1` answers which. Says at start what the cookie
  policy is and whether the operator's content policy lets injected code run, since neither shows from the
  outside. Returns the error, after logging why, when the port cannot be opened.
  """
  @spec start_link(:inet.port_number() | {:inet.port_number(), keyword()}) :: Supervisor.on_start()
  def start_link({port, opts}) do
    name = Keyword.get(opts, :name, __MODULE__)
    manifest = if console?(), do: Assets.build(Keyword.get_lazy(opts, :static_dir, &Assets.static_dir/0)), else: :absent

    case Bandit.start_link(bandit_options(port, manifest)) do
      {:ok, pid} ->
        {:ok, {_address, bound}} = ThousandIsland.listener_info(pid)
        :persistent_term.put({__MODULE__, name}, bound)
        Logger.info(I18n.t(:console_started, scheme: scheme(), port: bound))
        warn_on_plain_http()
        # Each state needs its own advice, not one sentence with a boolean in it: one names the variable to set,
        # another the assumption being made.
        Logger.info(I18n.t(cookie_policy()))
        warn_on_weak_csp()
        {:ok, pid}

      {:error, reason} = error ->
        Logger.error(I18n.t(:console_listen_failed, port: port, reason: inspect(reason)))
        error
    end
  end

  def start_link(port), do: start_link({port, []})

  defp cookie_policy do
    cond do
      Scheme.tls?() -> :dashboard_cookie_secure_https
      SessionCookie.secure?() -> :dashboard_cookie_secure
      true -> :dashboard_cookie_plain
    end
  end

  # The node's own switch says its clients need TLS, and this port was taken out of it.
  defp warn_on_plain_http do
    if Application.get_env(:malachi, :enable_tls, false) and not Scheme.tls?(),
      do: Logger.warning(I18n.t(:console_tls_off))
  end

  # An operator may loosen the policy, and that is their call, but it lets injected script run.
  defp warn_on_weak_csp do
    csp = SecurityHeaders.csp_override()
    if csp && SecurityHeaders.weak_csp?(csp), do: Logger.warning(I18n.t(:dashboard_csp_weak_override, csp: csp))
  end

  defp console?, do: Application.get_env(:malachi, :console_enabled, true)

  @doc """
  The port the endpoint registered as `name` bound, which differs from the configured one when that was
  0; nil if it never started. After it stops this is still the last port it bound.
  """
  @spec port(atom()) :: :inet.port_number() | nil
  def port(name \\ __MODULE__), do: :persistent_term.get({__MODULE__, name}, nil)

  @doc """
  Every option handed to Bandit, built in one place, for HTTPS or plain HTTP as `Malachi.HTTP.Scheme.tls?/0` says.
  """
  @spec bandit_options(:inet.port_number(), Assets.t()) :: keyword()
  def bandit_options(port, manifest) do
    headers = Limits.headers()
    acceptors = positive_setting(:console_num_acceptors, @default_num_acceptors)
    max_connections = positive_setting(:console_max_connections, @default_max_connections)

    [
      plug:
        {Malachi.Console.Router,
         %{manifest: Assets.publish(manifest), max_header_bytes: headers.total, console: console?()}},
      scheme: scheme(),
      port: port,
      startup_log: false,
      http_1_options: [
        max_request_line_length: headers.line,
        max_header_length: headers.line,
        max_header_count: headers.count
      ],
      http_options: [compress: false, log_protocol_errors: false],
      # Not offered over TLS either: HeaderDeadline relies on a request running in its connection's process,
      # which is true of HTTP/1 only.
      http_2_options: [enabled: false],
      thousand_island_options:
        [
          handler_module: Malachi.Console.HeaderDeadline,
          num_acceptors: acceptors,
          shutdown_timeout: @shutdown_timeout_ms,
          num_connections: div(max_connections + acceptors - 1, acceptors),
          # Twice the deadline, so the header deadline (HeaderDeadline) always fires first and the two
          # never race. Bandit applies it to the request line and header reads only, not to a body.
          read_timeout: 2 * Limits.recv_timeout_ms(),
          transport_options: transport_options()
        ] ++ tls_transport()
    ]
  end

  defp scheme, do: if(Scheme.tls?(), do: :https, else: :http)

  # What the listening socket is opened with, in one place.
  defp transport_options do
    if Scheme.tls?() do
      # `log_level` keeps Erlang from writing a line for every handshake it refuses, which anybody can cause;
      # `hibernate_after` keeps an idle dashboard or stream from holding the memory of its last record.
      ServerOptions.listener() ++
        [verify: :verify_none, log_level: :warning, hibernate_after: @tls_hibernate_after_ms]
    else
      []
    end
  end

  defp tls_transport do
    if Scheme.tls?(),
      do: [transport_module: Malachi.Console.TLSTransport, handshake_timeout: Limits.recv_timeout_ms()],
      else: []
  end

  defp positive_setting(key, default) do
    :malachi
    |> Application.get_env(key, default)
    |> Config.checked(key, default, &(is_integer(&1) and &1 > 0))
  end
end
