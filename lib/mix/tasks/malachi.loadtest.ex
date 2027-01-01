defmodule Mix.Tasks.Malachi.Loadtest do
  @shortdoc "Multi-core Elixir load generator for a running Malachi server"

  @moduledoc """
  #{@shortdoc}.

  One BEAM process per connection, so N connections use every scheduler (unlike a single-threaded
  client). Connects to an already-running server over the binary wire protocol and drives load on the
  stream keys: each producing, `stream` or `fetch` connection is a whole routing client, a producer
  routing every record to its range's primary (`Malachi.Loadtest.Producer`), a `stream` worker reading
  every range on consume streams (`Malachi.Loadtest.Consumer`), a `fetch` worker paging every range in
  turn with `fetch_range` (`Malachi.Loadtest.Fetcher`); the report counts `moved`, `redirects` and
  `route_refreshes`. A server that does not answer `cluster_state`, or a cluster that does not serve the
  stream keys (one of a release before they were always served, with the `producer_streams` flag off),
  fails the run before any worker connects.

      mix malachi.loadtest --scenario produce --connections 512 --batch 10 --duration 10

  ## Options

    * `--scenario` produce | fetch | mixed | stream | user | acl (default produce)
    * `--connections` concurrent connections (128)
    * `--duration` measured seconds (10), `--warmup` seconds excluded (2)
    * `--records` ends the measured window once this many records were acknowledged in it, across every
      connection, instead of after `--duration`, which becomes the longest it may take; produce only. The
      report's `target_reached` says whether the count was met
    * `--batch` records per produce (10), `--record-size` bytes (256), `--keys` cardinality (1000)
    * `--pipeline` the appends each range's stream keeps in flight, produce only (1 = closed-loop),
      further capped by the window the broker grants
    * `--linger-ms` (0) and `--linger-bytes` (one batch): how long a range's share of each batch waits to
      go out with others as one append, and how many bytes of them make one go at once; an append takes
      whole shares only, as many as fit
    * `--max` records per fetch/push (100), `--window` stream credit (100)
    * `--prepopulate` records to seed before fetch/stream/mixed (10000 for those)
    * `--topic` (auto), `--topics` distinct topics to fan out over (1); N > 1 spreads load across
      data-plane shards
    * `--host` (127.0.0.1); accepts a comma-separated list for a cluster (connections round-robin
      across the hosts), `--port` (4040)
    * `--connect-strategy` bounded | stagger | all-at-once (default bounded): how the connections are
      opened, since each one pays a server-side credential verification and opening hundreds at once is
      an auth storm. bounded keeps at most `--connect-concurrency` (32) connects in flight; stagger
      delays connection i by `i * --connect-stagger-ms` (100); all-at-once opens everything together.
      Each pacing knob is only accepted with the strategy that reads it.
    * auth: `--user` (admin), with the password in `MALACHI_PASS` (admin123); or a session token in
      `MALACHI_TOKEN`; or `--tls`/`--cacert`/`--cert`/`--key`. `MALACHI_USER` names the user when
      `--user` does not. The secrets come from the environment only, never from a flag: an argument is
      readable by every local user in `/proc/<pid>/cmdline` for as long as the run lasts, the environment
      only by its owner. An empty variable counts as unset, as in `scripts/lib/cli.js`. When several are
      given, one handshake wins: a `MALACHI_TOKEN` over `--cert`/`--key`, and either over the user and
      password; `MALACHI_PASS` is the password of whichever user is named, `--user` included. A token left
      exported in the shell therefore overrides the flags typed on the command line, and the recorded
      command (`meta.command`) names no token: unset it for a certificate or password run.
    * `--tls` verifies the server's certificate and hostname against `--cacert`, or against the system
      trust store when none is given. `--insecure` skips that verification: development only, since it
      makes the connection encrypted but unauthenticated and therefore open to interception.
    * the TLS settings can also come from the environment, under the names the Node client reads
      (`scripts/lib/tls.js`): `MALACHI_CLIENT_TLS` and `MALACHI_CLIENT_TLS_INSECURE` (`true` or `false`),
      `MALACHI_CLIENT_TLS_CACERT`, `MALACHI_CLIENT_TLS_CERT` and `MALACHI_CLIENT_TLS_KEY` (paths). A flag
      wins over its variable (`--no-tls` over `MALACHI_CLIENT_TLS=true`), an empty variable counts as
      unset, and the recorded command holds them as flags.
    * `--payload` constant | json | random (default constant): what the record values are. constant is
      one repeated byte, as every published series so far; json is a seeded, event-like JSON document of
      exactly `--record-size` bytes (at least #{Malachi.Loadtest.Payload.min_json_size()}); random is seeded
      noise, the incompressible control. `--payload-seed` (#{Malachi.Loadtest.Payload.default_seed()}) picks
      the values and is only accepted with json or random. See `Malachi.Loadtest.Payload`.
    * `--json` emit the report as JSON
    * `--measure-marker` a path created (empty) the moment the measured window begins, after every
      connection has authenticated and the warmup has ended, so a harness can sample CPU over that
      window alone. Its directory must exist. Left out of the recorded command, since it is plumbing for
      the caller rather than part of the run.
  """

  use Mix.Task

  # Every enum flag, as CLI spelling => internal atom in the order the help lists them; the table is the
  # validation (anything else is a clean Mix error naming the choices). Mirrored by ENUM_FLAGS in
  # scripts/loadtest.js.
  @enums [
    scenario: [
      {"produce", :produce},
      {"fetch", :fetch},
      {"mixed", :mixed},
      {"stream", :stream},
      {"user", :user},
      {"acl", :acl}
    ],
    connect_strategy: [{"bounded", :bounded}, {"stagger", :stagger}, {"all-at-once", :all_at_once}],
    payload: [{"constant", :constant}, {"json", :json}, {"random", :random}]
  ]

  @switches [
    scenario: :string,
    connect_strategy: :string,
    connect_concurrency: :integer,
    connect_stagger_ms: :integer,
    connections: :integer,
    duration: :integer,
    warmup: :integer,
    records: :integer,
    batch: :integer,
    record_size: :integer,
    keys: :integer,
    pipeline: :integer,
    max: :integer,
    window: :integer,
    prepopulate: :integer,
    topic: :string,
    topics: :integer,
    host: :string,
    port: :integer,
    user: :string,
    tls: :boolean,
    insecure: :boolean,
    cacert: :string,
    cert: :string,
    key: :string,
    json: :boolean,
    measure_marker: :string,
    payload: :string,
    payload_seed: :integer,
    linger_ms: :integer,
    linger_bytes: :integer
  ]

  @impl Mix.Task
  def run(argv) do
    {opts, _rest} = OptionParser.parse!(argv, strict: @switches)

    opts =
      Enum.reduce(@enums, opts, fn {flag, choices}, opts ->
        Keyword.replace_lazy(opts, flag, &enum!(flag, choices, &1))
      end)

    env = System.get_env()

    opts
    |> credentials(env)
    |> tls_settings(env)
    |> Malachi.Loadtest.run()
  rescue
    # Both are conditions with a one-line explanation, not bugs: a SetupError is operational (the server
    # would not take the connections) and an ArgumentError is input validation (bad counts, a pacing
    # knob passed with the wrong connect strategy). Exit non-zero with that line alone, parity with the
    # Node generator's clean errors, instead of a crash dump.
    e in Malachi.Loadtest.SetupError -> Mix.raise(Exception.message(e))
    e in ArgumentError -> Mix.raise(Exception.message(e))
  end

  # Each credential the run may take from the environment, and the variable it comes from.
  @credential_vars [user: "MALACHI_USER", pass: "MALACHI_PASS", token: "MALACHI_TOKEN"]

  # Each TLS setting the run may take from the environment, under the Node client's names (scripts/lib/tls.js):
  # the switches, then the paths.
  @tls_switch_vars [tls: "MALACHI_CLIENT_TLS", insecure: "MALACHI_CLIENT_TLS_INSECURE"]
  @tls_path_vars [cacert: "MALACHI_CLIENT_TLS_CACERT", cert: "MALACHI_CLIENT_TLS_CERT", key: "MALACHI_CLIENT_TLS_KEY"]

  @doc """
  The environment variables `credentials/2` and `tls_settings/2` read, the one list the task and its tests share
  (`Malachi.Test.LoadtestEnv` clears exactly these).
  """
  @spec credential_vars() :: [String.t()]
  def credential_vars, do: Keyword.values(@credential_vars ++ @tls_switch_vars ++ @tls_path_vars)

  @doc """
  The credentials the run authenticates with, added to `opts` from `env` (a map of environment
  variables): `:user` from `MALACHI_USER` unless `--user` gave one, `:pass` from `MALACHI_PASS` and
  `:token` from `MALACHI_TOKEN`. An empty variable counts as unset, as `scripts/lib/cli.js` reads it, and
  what is unset stays out of `opts`, so `Malachi.Loadtest.Conn` applies its defaults.
  """
  @spec credentials(keyword(), %{optional(String.t()) => String.t()}) :: keyword()
  def credentials(opts, env) do
    Enum.reduce(@credential_vars, opts, fn {key, var}, opts ->
      case Map.get(env, var, "") do
        "" -> opts
        value -> Keyword.put_new(opts, key, value)
      end
    end)
  end

  @doc """
  The TLS settings, added to `opts` from `env` where no flag gave them: `:tls` and `:insecure` from
  `MALACHI_CLIENT_TLS` and `MALACHI_CLIENT_TLS_INSECURE`, which must read `true` or `false`, and `:cacert`,
  `:cert` and `:key` from the path variables. An empty variable counts as unset. Raises `ArgumentError` on
  any other switch value, as the Node client refuses it.
  """
  @spec tls_settings(keyword(), %{optional(String.t()) => String.t()}) :: keyword()
  def tls_settings(opts, env) do
    opts =
      Enum.reduce(@tls_switch_vars, opts, fn {key, var}, opts ->
        case Map.get(env, var, "") do
          "" -> opts
          "true" -> Keyword.put_new(opts, key, true)
          "false" -> Keyword.put_new(opts, key, false)
          _other -> raise ArgumentError, "#{var} must be true or false"
        end
      end)

    Enum.reduce(@tls_path_vars, opts, fn {key, var}, opts ->
      case Map.get(env, var, "") do
        "" -> opts
        value -> Keyword.put_new(opts, key, value)
      end
    end)
  end

  defp enum!(flag, choices, value) do
    case List.keyfind(choices, value, 0) do
      {^value, atom} ->
        atom

      nil ->
        cli = flag |> Atom.to_string() |> String.replace("_", "-")
        Mix.raise("unknown --#{cli} #{inspect(value)} (expected one of: #{Enum.map_join(choices, ", ", &elem(&1, 0))})")
    end
  end
end
