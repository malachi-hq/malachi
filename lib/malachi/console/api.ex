defmodule Malachi.Console.Api do
  @moduledoc """
  The console's versioned API under `/api/v1`, matched by `Malachi.Console.Router` before the single page
  application fallback, which would otherwise answer any extensionless path with `index.html`.

  Every route is read from `Malachi.Console.Access`'s table, which also says the role it requires, so a route
  cannot be served without being declared there; every error is an
  `application/problem+json` body from `Malachi.HTTP.Problem`: a path no route serves is a 404 and a
  method a route does not take is a 405 with `Allow`, both answered before any credential is read, so
  probing for routes costs no rate limit budget and learns nothing about sessions.

  ## Mutations

  The routes that change state, `POST <object>/<action>` and its `POST <object>/<action>/dry_run`, are each
  declared once in `Malachi.Console.Access.mutations/0` and served by `Malachi.Console.Mutation`, which
  holds their contract: the dry run, the compare and set on `expected`, the audit entry and the guards. The
  storage policies are the first (`Malachi.Console.Mutations.DefinePolicy`, `DeletePolicy`,
  `BindTopicPolicy`); at `:admin`, `RevokeSession`, `RevokeUserSessions` and `ClearLockout` act on what
  `GET /api/v1/sessions` and `GET /api/v1/lockouts` list.

  ## `GET /api/v1/me`

  Who the console is talking to, so the shell renders by role instead of discovering a 403 after a click
  (section 6.1 of `docs/design/operator-interfaces.md`, row 2 of table 10.3). It requires a valid session
  or API token and no role: an account with only wire permissions is answered with `role: null` and no capabilities,
  which is what lets the shell say why it shows nothing. `read_only` is true for an API token, which
  no mutation accepts whatever its owner's role, so the shell offers none.

      {
        "username": "alice",
        "authenticated": true,
        "read_only": false,
        "role": "viewer",
        "capabilities": ["read_cluster"],
        "permissions": ["produce"],
        "locale": "en_US",
        "node": "malachi@10.0.0.1",
        "cluster": {"name": "prod-eu", "color": "#A1B2C3", "icon": "globe"}
      }

  ## `GET /api/v1/producers`

  The producer streams open across the cluster, for the Producers view (section 6.8.1 of
  `docs/design/operator-interfaces.md`, row 14 of table 10.3), at the `viewer` role. Every alive node is
  asked for its own (`Malachi.Console.Fanout`), and each asks the connections that hold streams to describe
  them (`Malachi.ProducerDirectory`). A connection that does not answer within its node's bound is counted in
  `unanswered_connections`; a node that does not answer is named in `unanswered_nodes`, and one whose release
  lacks the read in `unsupported_nodes`. Either makes `total.relation` `"gte"`.

  Paged as `Malachi.Console.Page` describes, oldest stream first, then by node, connection and stream id. A
  token names the position after the last stream it returned, so a stream that opened or ended in between
  shifts nothing already read; it is opaque, not secret, and carries an internal name for the stream's
  connection. `complete` is false once any page of the walk had a node or connection that did not answer: a
  walk whose last page says `complete: false` is restarted from the first page.

      {
        "node": "malachi@10.0.0.1",
        "streams": [
          {
            "stream_id": 1, "node": "malachi@10.0.0.2", "topic": "orders", "range": 3, "segment": 7,
            "primary": "malachi@10.0.0.1", "label": "billing-writer", "client_ip": "10.0.0.9",
            "window": {"appends": 64, "bytes": 16777216},
            "next_sequence": 120, "acked_sequence": 118,
            "in_flight": {"appends": 2, "bytes": 4096},
            "opened_at": "2026-10-11T10:00:00.000Z"
          }
        ],
        "total": {"count": 1, "relation": "eq"},
        "unanswered_connections": 0,
        "unanswered_nodes": [],
        "unsupported_nodes": [],
        "next_page_token": "",
        "complete": true
      }

  `node` at the top is the node that answered the request; a stream's `node` is the one its producer is
  connected to.

  ## `GET /api/v1/cluster`

  The Cluster view (section 6.8 of `docs/design/operator-interfaces.md`, row 5 of table 10.3), at the
  `viewer` role: every member of this node's SWIM view with its status, incarnation, attributes,
  capabilities and advertised address, and, for each alive member that answered, its uptime, release,
  format marker and the effective machine version of every replicated state machine member it hosts. The
  ring (version, fence, vnode count, a pending split) and the lease (holder, fence, renewal) on a sharded
  control plane, each with `sampled_at` and a `state` of `fresh`, `stale` or `unavailable`; `null`, with
  `control_plane: "unsharded"`, elsewhere (a ring store with no topology counts as unsharded), and
  `control_plane: "unknown"` when the ring could not be read. `Malachi.Console.ClusterView` builds it.

  ## `GET /api/v1/flags`

  The cluster's feature flags (section 6.8, row 5 of table 10.3), at the `viewer` role: what each one is, who acts on
  it already, the rollback floor and how many segments each storage format has. The floor is the oldest release the
  format markers and the finalized machine versions allow; it does not count the flags, and a release that does not
  support one that is on refuses to run. The flags and the segments are this node's samples; every configured node is
  asked for the rest. `Malachi.Flags` reads it and
  `Malachi.Console.FlagsView` builds it.

      {
        "node": "malachi@10.0.0.1",
        "flags": [{
          "name": "batch_format", "state": "on", "pausable": true, "accept_floor": "0.30.0",
          "unsupported_nodes": [], "adopted_nodes": ["malachi@10.0.0.1"]
        }],
        "rollback_floor": "0.30.0",
        "segments": {"record": {"active": 0, "sealed": 12}, "batch": {"active": 4, "sealed": 1}},
        "nodes": [{
          "name": "malachi@10.0.0.1", "flags_read": true, "enabled": ["batch_format"], "paused": [],
          "format": {"state": "present", "format": 3, "written_by": "0.30.0", "requires": "0.30.0"}
        }],
        "unanswered_nodes": [], "unsupported_nodes": []
      }

  `state` is `off`, `on` or `paused`. `accept_floor` is what `POST /api/v1/flags/:flag/enable` has to accept, `null` for
  a flag that ends no rollback. `unsupported_nodes` of a flag are the configured nodes that keep it from being switched
  on, `null` when the membership could not be read. `rollback_floor` covers the nodes that answered: one that did not
  can only raise it. `segments` is `null` when the metadata could not be read, and a flag store that could not be read
  is a 503.

  ## `GET /api/v1/ring/vnodes`

  The vnodes of the ring in token order, each with its seed (`seed_nodes`: the nodes it was first formed on,
  not where its members are now) and whether the ring marks it as formed (`formed`), paged as `/producers`
  is. Empty on an unsharded control plane. The members each node reports now are in its `machine_versions`
  in `GET /api/v1/cluster`.

  ## `GET /api/v1/topics`

  The topics by name with their state, keyspace, policy, ranges and segments (active of total), bytes and
  the consumer groups that committed a position (section 6.3), and how many segments each storage format has
  (`segment_formats`) and how many span too few failure domains (`domain_violations`, `null` where no such policy is
  set or nobody could count), at the `viewer` role, read from this node's sampled metadata (`Malachi.Console.Samples.metadata/0`): `sampled_at` says
  when it was taken and `stale` whether a newer read failed. Metadata that could not be read at all is a
  503, never an empty list.

  ## `GET /api/v1/topics/:topic/ranges`

  The ranges of a topic in sequence order with their keyspace bounds, state and the ranges they were split
  or merged from (`parents`, by sequence).

  ## `GET /api/v1/topics/:topic/segments`

  The segments of a topic in range then segment order, with the storage `format` of each, replicas named by node and each copy's health
  as each node reports it (`Malachi.Console.TopicsView` describes the conditions and how they resolve).
  Paged as above; a page of 100 segments takes about a millisecond to build and is about 50 KB, and the
  largest of 1000 about 9 ms and 500 KB, measured on Linux over 5000 segments of three replicas. An
  unknown topic is the `errors.topics.not_found` problem naming it, and a name with a malformed
  percent-escape a 400.

  ## `GET /api/v1/groups`

  The consumer groups (section 6.5, row 6 of table 10.3), by name then topic, with the node whose
  coordinator holds each, its generation and member count, how many ranges it committed and its fence
  epoch; `?topic=` keeps one topic's. `Malachi.Console.GroupsView` says where each part comes from. A
  coordinator that could not be read is counted in `unanswered_coordinators`.

  ## `GET /api/v1/groups/:group?topic=`

  One group in full: how long ago it last committed (`last_commit_age_ms`), each member with how long it has
  been silent and its ranges, and each range's committed position, decomposed rather than as a number, with
  how far the range's reader is behind (`{"records": {"count": 60, "estimate": false}, "sealed_bytes":
  {"count": 2048, "estimate": true}}`) and its headroom before retention removes what it has not read (`{"state": "extended", "reason": "pin"}`;
  `Malachi.Console.GroupsView` defines the states and when a count is an estimate). `headroom` is
  `null` while the policy store cannot be read, since nothing then says what retention keeps. `records` is `null`
  where nobody said where the range ends: the node that leads it did not answer, and `unanswered_nodes` or
  `unsupported_nodes` names it, or it answered and did not know, which names nobody (it restarted and has yet to
  recover the range, or the range has just moved to another node).
  `?time_lag=true` adds `time_lag_ms` to each range, how old its first unread record is, which reads stored
  records: at most once in ten seconds per group and topic on each node that serves this API, within two seconds,
  behind any record search, and `null` where that was not enough. The topic is required; an unknown group is the
  `errors.groups.not_found` problem when every node and coordinator answered, and a 503
  (`errors.http.unavailable`, naming what did not answer) when one did not, since the group may be held
  there. The listing is then a lower bound (`gte`, `complete: false`).

  ## `GET /api/v1/policies` and `GET /api/v1/topics/:topic/policy`

  The storage policies by name, each with the fields it sets, and the policy one topic is under with every field in
  effect and where it comes from (`Malachi.Console.PoliciesView`), at the `viewer` role. The listing also carries
  `fields`, every field a policy can set with its type, the machine version that introduced it and the smallest
  value a bound accepts, which is what a form defining a policy is built from.

  ## `GET /api/v1/signals`

  What needs attention (section 6.9), at the `viewer` role: every check, always listed, `firing`, `ok` or
  `not_measured`. `Malachi.Console.Signals` classifies what each alive node reported about itself, read at most once
  in 15 seconds per node. `window_seconds` is the shortest history a counter was judged over.

      {
        "signals": [{
          "key": "copy_damaged", "severity": "error", "state": "firing", "count": 1,
          "resources": [{"node": "malachi@10.0.0.2", "topic": "orders", "range": 0, "segment": 7}],
          "actions": ["open_segments", "check_disk"]
        }],
        "window_seconds": 300, "unanswered_nodes": [], "unsupported_nodes": []
      }

  ## `GET /api/v1/users`

  The accounts by name (section 6.10), at the `admin` role: wire permissions, console role as stored and in effect,
  when each was created, and every ACL grant it holds, from this node's replicas, sampled. A store that could not be
  read is a 503, never an account without grants.

  ## `GET /api/v1/sessions`

  The active sessions of every alive node (section 6.10, row 10 of table 10.3), at the `admin` role: user,
  address, whether the session is bound to it, when it was created, last used and expires, and the node
  that holds it. A session is named by its digest (`Malachi.Console.Access.session_digest/1`), the same
  value the API rate limit's audit events record, and never by any part of its token. Paged oldest first.

  ## `GET /api/v1/audit` and `GET /api/v1/audit/:audit_id`

  The console's changes (Access > Audit, section 6.10), at the `admin` role: every dry run and apply of a mutation,
  refused ones included, newest first across every alive node (`Malachi.Console.AuditRead`). A row says who asked,
  from where, what, and its `outcome`: `failure` when it was refused or an outcome linked to it failed, with the
  problem type the client got as `reason` and `outcome_unknown` when the change may have been applied all the same.
  Filters: `mutation`, `kind` (`dry_run`, `apply`), `outcome` (`success`, `failure`) and `actor`; anything else is a
  400. Paged as `Malachi.Console.Page` describes, at most 200 rows a page; a page can be empty and carry a token,
  when every node walked its bound without a match.

  `GET /api/v1/audit/:audit_id` is one request with every outcome linked to it, from every node, with the entry's
  `details` (`Malachi.Console.AuditView.json_safe/1`); a 404 when no node holds it. A row whose
  `outcomes_elsewhere` is true has outcomes written on another node (the one holding a session, a vnode's leader),
  which only this route gathers.

  ## `GET /api/v1/lockouts`

  The accounts locked out across the cluster, at the `admin` role: user, address, failed attempts, when the
  lock began (`locked_at`, `null` once that is no longer known) and ends, and how long remains, from this node's replica of the lockout store, sampled. A store that
  could not be read is a 503, never an empty list.

  ## `GET /api/v1/ranges/blocked`

  The ranges that refuse writes because too few replicas of their active segment are left for the cluster to seal it
  on its own (section 6.4, row 4 of table 10.3), at the `viewer` role (the seal it leads to takes `admin`), sorted by
  topic, range and segment, at most 100 to a page (a larger `page_size` is lowered to it). Which they are comes from
  this node's sampled metadata, its membership view and the failure latches of the alive nodes, as for the segments of
  a topic, and from what the last heal pass could not seal. Where their copies end is then asked of the nodes that hold
  them, for the blocks of 100 that hold the page's segments: the same blocks whatever the page or its size, each
  sampled once in 15 seconds (or the sampling interval when that is longer) however many people look, since the
  replication servers asked are the produce path. So a cluster with thousands of blocked ranges costs one bounded
  question per node and page, and the copies' ends may be that old; the seal's dry run reads them again. Nothing is
  fenced.

      {
        "ranges": [{
          "topic": "orders", "range": 0, "segment": 7, "state": "blocked", "reason": "primary_dead",
          "start_offset": 1000, "answered": 1, "needed": 2,
          "replicas": [
            {"node": "malachi@10.0.0.1", "state": "down", "end_offset": null, "fenced": null},
            {"node": "malachi@10.0.0.2", "state": "ok", "end_offset": 1450, "fenced": false},
            {"node": "malachi@10.0.0.3", "state": "down", "end_offset": null, "fenced": null}
          ],
          "accept_offset": 1450, "next_offset": 1099511629226, "acknowledged_loss": "unknown",
          "records": {"count": 12, "relation": "gte"},
          "groups_ahead": {"count": 1, "groups": [{"group": "billing", "offset": 1462}]}
        }],
        "total": {"count": 1, "relation": "eq"}, "next_page_token": "", "complete": true
      }

  `reason` is `primary_dead`, `copy_failed`, `below_quorum`, or `no_answer`: the nodes count as alive, and still too few
  replicas answered the heal pass, which asks only about a segment with a dead primary, a failed or fenced copy or too
  few live replicas. A server that hangs with nothing else wrong shows only as `complete: false`. A seal of a `no_answer`
  range is refused as `errors.ranges.not_blocked` until the silent node is stopped.

  `state` is `fenced` when a copy already refuses writes (a seal that did not finish), and `recovering` when enough
  copies answered after all, so the next heal pass seals the segment without an operator. A replica is `ok`, `empty`
  (a copy with no record, which a replaced disk also looks like), `missing` (no file), `failed` (its storage
  failed), `down` (not alive in this node's membership view, which is not proof that it stopped), `unanswered`,
  `unsupported` (an older release), `unmeasured` (its node ran out of time) or `unavailable`.

  `accept_offset` is where a manual seal would end the segment and `next_offset` where the next one would start.
  `records` counts the discarded records known to have existed: 0 exactly when `acknowledged_loss` is `none`,
  otherwise a floor taken from the consumer groups that read past the seal. All are `null` when no copy answered.
  A membership view that could not be read is a 503: without one, every range would look blocked.

  ## `GET /api/v1/metrics/history`

  The per second history every node keeps for the last 300 seconds (row 11 of table 10.3), at the `viewer`
  role, as columns per node so a sparkline needs no transposing: `timestamps` (Unix seconds, oldest first)
  and one list per series aligned with them. `?window=` is the seconds wanted (1 to 300, 60 by default)
  and `?series=` a comma separated choice among `Malachi.Console.Reads.history_series/0` (all of them by
  default); an unknown series or a window out of range is a 400. Counters are cumulative since the node
  started, so a rate is the difference between two points.

  ## `GET /api/v1/stream`

  One Server-Sent Events stream per client with the overview's deltas (section 10.5), at the `viewer` role:
  `Malachi.Console.Stream` describes the wire, and `Malachi.Console.StreamHub` the events, their ids and
  how `Last-Event-ID` resumes a stream or reports a gap.

  `label` is what the client named itself when it opened the stream, printable ASCII only and at most 128
  bytes.

  `authenticated` is false, `username` null and `role` `"admin"` while authentication is disabled
  (`Malachi.Console.Access.anonymous/0`). `locale` is the node's (`Malachi.I18n.locale/0`), and
  `node` the one that answered, where the session lives; `cluster` comes
  from `MALACHI_CLUSTER_DISPLAY_NAME`, `MALACHI_CLUSTER_COLOR` and `MALACHI_CLUSTER_ICON`
  (`Malachi.Config.cluster_identity/3`), each `null` when unset.
  """

  import Plug.Conn

  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.Retention
  alias Malachi.Console.Access
  alias Malachi.Console.AccessView
  alias Malachi.Console.Admission
  alias Malachi.Console.AuditRead
  alias Malachi.Console.BlockedListing
  alias Malachi.Console.ClusterView
  alias Malachi.Console.Fanout
  alias Malachi.Console.FlagsView
  alias Malachi.Console.GroupsView
  alias Malachi.Console.Mutation
  alias Malachi.Console.Page
  alias Malachi.Console.PoliciesView
  alias Malachi.Console.Reads
  alias Malachi.Console.Records
  alias Malachi.Console.Response
  alias Malachi.Console.Samples
  alias Malachi.Console.Signals
  alias Malachi.Console.StreamAccess
  alias Malachi.Console.TopicsView
  alias Malachi.Consumer.Lag
  alias Malachi.Flags
  alias Malachi.IPAddress
  alias Malachi.Metadata

  # How many groups of a topic one read works out: two pages of the Consumers screen.
  @groups_measured_together 50

  # How long each node waits for its connections to describe their streams; the fan-out's own bound is
  # looser, so a node whose connections are slow still answers, with them counted.
  @producer_answer_ms 500

  @doc "Whether `conn` is addressed to this API, so the router hands it here."
  @spec api_request?(Plug.Conn.t()) :: boolean()
  def api_request?(%Plug.Conn{path_info: ["api", "v1" | _rest]}), do: true
  def api_request?(_conn), do: false

  @doc "Answers an `/api/v1` request."
  @spec call(Plug.Conn.t()) :: Plug.Conn.t()
  def call(%Plug.Conn{path_info: ["api", "v1" | path]} = conn) do
    case Enum.filter(routes(), fn {_method, pattern} -> Access.matches?(pattern, path) end) do
      [] ->
        problem(conn, :not_found)

      matching ->
        methods =
          matching |> Enum.flat_map(fn {method, pattern} -> answered_methods(method, pattern) end) |> Enum.uniq()

        if conn.method in methods,
          do: authorized(conn, path),
          else: conn |> put_resp_header("allow", Enum.join(methods, ", ")) |> problem(:method_not_allowed)
    end
  end

  @doc """
  Every route this module serves, as `{method, pattern}` with the pattern below `/api/v1`. It is read from
  `Malachi.Console.Access.routes/0`, the one table that also says which role each route requires, so a
  route cannot be served without a row there.
  """
  @spec routes() :: [{String.t(), Access.pattern()}]
  def routes do
    for {method, ["api", "v1" | pattern], _level} <- Access.routes(), do: {method, pattern}
  end

  # A `HEAD` is the `GET` without its body, except where the body is what the request costs: the event stream,
  # which would never end, and the reads of records.
  defp answered_methods("GET", ["stream"]), do: ["GET"]
  defp answered_methods("GET", pattern), do: if("records" in pattern, do: ["GET"], else: ["GET", "HEAD"])
  defp answered_methods(method, _pattern), do: [method]

  defp authorized(conn, path) do
    case Admission.admit(conn) do
      {:ok, subject, conn} -> admitted(conn, path, subject)
      {:error, reason} -> problem(conn, reason)
    end
  end

  defp admitted(conn, path, subject) do
    case Access.mutation(conn.method, conn.request_path) do
      nil -> conn |> fetch_query_params() |> serve(path, subject)
      {module, raw_params, mode} -> mutate(conn, module, raw_params, subject, mode)
    end
  end

  # A mutation (`Malachi.Console.Mutation`), once its path's segments decode.
  defp mutate(conn, module, raw_params, subject, mode) do
    case Enum.reduce_while(raw_params, {:ok, []}, &decode_param/2) do
      {:ok, params} -> Mutation.run(conn, module, Enum.reverse(params), subject, mode)
      :error -> problem(conn, :invalid_request)
    end
  end

  defp decode_param(raw, {:ok, acc}) do
    case Admission.decode_segment(raw) do
      {:ok, param} -> {:cont, {:ok, [param | acc]}}
      :error -> {:halt, :error}
    end
  end

  defp serve(conn, ["records"], subject) do
    case Records.search(conn, subject, Admission.origin(conn)) do
      %Plug.Conn{} = conn -> conn
      {:error, reason} -> problem(conn, reason)
    end
  end

  defp serve(conn, ["topics", topic, "records", cursor], subject), do: record(conn, topic, cursor, subject, :json)

  defp serve(conn, ["topics", topic, "records", cursor, "value"], subject),
    do: record(conn, topic, cursor, subject, :value)

  defp serve(conn, ["me"], subject) do
    json(conn, 200, %{
      "username" => subject.username,
      "authenticated" => subject.authenticated,
      "read_only" => Access.read_only?(subject),
      "role" => role_string(subject.role),
      "capabilities" => Enum.map(Access.capabilities(subject.role), &Atom.to_string/1),
      "permissions" => Enum.map(subject.permissions, &Atom.to_string/1),
      "locale" => Malachi.I18n.locale(),
      "node" => Atom.to_string(node()),
      "cluster" => cluster_identity()
    })
  end

  defp serve(conn, ["producers"], _subject) do
    case Page.request(conn.query_params, producers_listing()) do
      {:ok, request} ->
        fanout = Fanout.call(:producers, [@producer_answer_ms], fanout_opts())
        streams = for {_node, %{streams: streams}} <- fanout.answers, stream <- streams, do: stream
        unanswered = fanout.answers |> Enum.map(fn {_node, %{unanswered: n}} -> n end) |> Enum.sum()
        page = Page.page(streams, request, producers_listing(), unanswered > 0 or Fanout.partial?(fanout))

        page
        |> Page.to_json("streams", &producer_stream/1)
        |> Map.merge(Fanout.members(fanout))
        |> Map.merge(%{"node" => Atom.to_string(node()), "unanswered_connections" => unanswered})
        |> then(&json(conn, 200, &1))

      :error ->
        problem(conn, :invalid_request)
    end
  end

  defp serve(conn, ["cluster"], _subject) do
    json(conn, 200, fanout_opts() |> ClusterView.gather() |> ClusterView.render())
  end

  defp serve(conn, ["flags"], _subject) do
    case Flags.overview() do
      {:ok, overview} -> json(conn, 200, FlagsView.render(overview))
      {:error, reason} -> problem(conn, reason)
    end
  end

  defp serve(conn, ["ring", "vnodes"], _subject) do
    case Page.request(conn.query_params, vnodes_listing()) do
      {:ok, request} ->
        ring = ClusterView.gather_ring()

        vnodes = ClusterView.vnodes_of(ring)

        # a ring that could not be read lists nothing, which is a lower bound rather than an empty ring
        page = Page.page(vnodes, request, vnodes_listing(), match?({:error, _}, ring))

        page
        |> Page.to_json("vnodes", &ClusterView.render_vnode/1)
        |> Map.merge(ClusterView.ring_state(ring))
        |> then(&json(conn, 200, &1))

      :error ->
        problem(conn, :invalid_request)
    end
  end

  defp serve(conn, ["topics"], _subject) do
    with_sample(conn, topics_listing(), Samples.topics(), [], fn topics ->
      violations = domain_violations()

      render = fn topic ->
        Map.put(TopicsView.render_topic(topic), "domain_violations", violations && Map.get(violations, topic.name, 0))
      end

      {:ok, {topics, "topics", render, %{}}}
    end)
  end

  defp serve(conn, ["topics", topic, "ranges"], _subject) do
    with_topic(conn, topic, integer_listing("ranges", & &1.seq), &structure/1, fn metadata, name ->
      {:ok, {TopicsView.ranges(metadata, name), "ranges", &TopicsView.render_range/1, %{"topic" => name}}}
    end)
  end

  defp serve(conn, ["topics", topic, "segments"], _subject) do
    with_topic(conn, topic, segments_listing(), &Samples.topic_segments/1, fn metadata, name ->
      # one list of nodes for both the copies asked and the replica count
      fanout = Fanout.call(:copy_health, [], fanout_opts())
      alive = if fanout.membership_unavailable, do: :unknown, else: fanout.asked
      segments = TopicsView.segments(metadata, name, alive, replication_factor())
      health = TopicsView.health(fanout)

      {:ok,
       {segments, "segments", &TopicsView.render_segment(&1, health), Map.put(Fanout.members(fanout), "topic", name)}}
    end)
  end

  defp serve(conn, ["groups"], _subject) do
    with_sample(conn, groups_listing(), Samples.structure(), %Malachi.Metadata{}, fn metadata ->
      fanout = Fanout.call(:groups, [], fanout_opts())
      groups = GroupsView.groups(%{fanout: fanout, metadata: metadata})

      groups =
        case conn.query_params["topic"] do
          nil -> {:ok, groups}
          topic when is_binary(topic) -> {:ok, Enum.filter(groups, &(&1.topic == topic))}
          _repeated -> {:error, :invalid_request}
        end

      with {:ok, groups} <- groups do
        unanswered = GroupsView.unanswered_coordinators(fanout)

        members =
          fanout
          |> Fanout.members()
          |> Map.put("unanswered_coordinators", unanswered)
          # a group held only by a coordinator that did not answer is missing from the page
          |> Map.put(:partial, Fanout.partial?(fanout) or unanswered > 0)

        {:ok, {groups, "groups", &GroupsView.render_summary/1, members}}
      end
    end)
  end

  defp serve(conn, ["groups", raw_group], _subject) do
    with {:ok, group} <- Admission.decode_segment(raw_group),
         topic when is_binary(topic) and topic != "" <- conn.query_params["topic"],
         {:ok, time_lag?} <- flag(conn.query_params["time_lag"]),
         {:ok, metadata, sample_members} <- metadata_sample(Samples.structure(), %Malachi.Metadata{}) do
      fanout = Fanout.call(:groups, [], fanout_opts())
      groups = GroupsView.groups(%{fanout: fanout, metadata: metadata})

      case Enum.find(groups, &(&1.group == group and &1.topic == topic)) do
        # not found where something did not answer: the group may be held by what did not answer, so it
        # is not reported missing
        nil ->
          unanswered = GroupsView.unanswered_coordinators(fanout)

          if Fanout.partial?(fanout) or unanswered > 0,
            do: problem(conn, {:unavailable, Map.put(Fanout.members(fanout), "unanswered_coordinators", unanswered)}),
            else: problem(conn, {:group_not_found, group, topic})

        found ->
          %{standings: standings, missing: missing} = standing(found, groups, time_lag?)

          body =
            found
            |> GroupsView.render_detail(standings, System.system_time(:millisecond), time_lag?)
            |> Map.merge(fanout |> Fanout.add_missing(missing) |> Fanout.members())
            |> Map.merge(sample_members)
            |> Map.put("unanswered_coordinators", GroupsView.unanswered_coordinators(fanout))

          json(conn, 200, body)
      end
    else
      {:error, error} -> problem(conn, error)
      _missing_topic_or_bad_name -> problem(conn, :invalid_request)
    end
  end

  defp serve(conn, ["sessions"], _subject) do
    case page_request(conn, sessions_listing()) do
      {:ok, request} ->
        fanout = Fanout.call(:sessions, [], fanout_opts())
        sessions = Enum.flat_map(fanout.answers, fn {_node, sessions} -> sessions end)
        page = Page.page(sessions, request, sessions_listing(), Fanout.partial?(fanout))

        page
        |> Page.to_json("sessions", &AccessView.render_session/1)
        |> Map.merge(Fanout.members(fanout))
        |> then(&json(conn, 200, &1))

      {:error, error} ->
        problem(conn, error)
    end
  end

  defp serve(conn, ["audit"], _subject) do
    case AuditRead.request(conn.query_params, conn.query_string) do
      {:ok, query} ->
        fanout = Fanout.call(:audit, &[AuditRead.node_query(query, &1)], fanout_opts())

        fanout
        |> AuditRead.page(query, Fanout.partial?(fanout))
        |> Map.merge(Fanout.members(fanout))
        |> then(&json(conn, 200, &1))

      :error ->
        problem(conn, :invalid_request)
    end
  end

  defp serve(conn, ["audit", raw_id], _subject) do
    with {:ok, audit_id} <- Admission.decode_segment(raw_id),
         true <- AuditRead.audit_id?(audit_id) do
      fanout = Fanout.call(:audit_linked, [audit_id], fanout_opts())

      case AuditRead.detail(fanout) do
        {:ok, detail} -> json(conn, 200, Map.merge(detail, Fanout.members(fanout)))
        :not_found -> not_held(conn, fanout)
      end
    else
      _malformed -> problem(conn, :invalid_request)
    end
  end

  defp serve(conn, ["lockouts"], _subject) do
    with {:ok, request} <- page_request(conn, lockouts_listing()),
         {:ok, lockouts, sample_members} <- sampled(Samples.lockouts(), :lockouts_unavailable) do
      page = Page.page(lockouts, request, lockouts_listing(), false)
      json(conn, 200, page |> Page.to_json("lockouts", &AccessView.render_lockout/1) |> Map.merge(sample_members))
    else
      {:error, error} -> problem(conn, error)
    end
  end

  defp serve(conn, ["users"], _subject) do
    with {:ok, request} <- page_request(conn, users_listing()),
         {:ok, %{users: users} = sample, sample_members} <- sampled(Samples.users(), :users_unavailable) do
      page = Page.page(users, request, users_listing(), false)
      json(conn, 200, page |> Page.to_json("users", &AccessView.render_user(&1, sample)) |> Map.merge(sample_members))
    else
      {:error, error} -> problem(conn, error)
    end
  end

  defp serve(conn, ["policies"], _subject) do
    case PoliciesView.list() do
      {:ok, policies} -> json(conn, 200, %{"policies" => policies, "fields" => PoliciesView.catalogue()})
      {:error, reason} -> problem(conn, reason)
    end
  end

  defp serve(conn, ["topics", raw_topic, "policy"], _subject) do
    with {:ok, topic} <- Admission.decode_segment(raw_topic),
         {:ok, policy} <- PoliciesView.topic(topic) do
      json(conn, 200, policy)
    else
      :error -> problem(conn, :invalid_request)
      {:error, reason} -> problem(conn, reason)
    end
  end

  defp serve(conn, ["signals"], _subject) do
    fanout = Fanout.call(:signals, [], fanout_opts())

    cluster = %{
      under_replicated: under_replicated(fanout),
      domain_violations: violations_or_unknown(),
      metadata_complete?: current(Samples.ready()) == true,
      sharded?: ClusterView.control_plane(ClusterView.gather_ring()) != "unsharded"
    }

    body = %{
      "signals" => Signals.classify(fanout.answers, Fanout.partial?(fanout), cluster),
      "window_seconds" =>
        fanout.answers |> Enum.map(fn {_node, report} -> report.window_seconds end) |> Enum.min(fn -> 0 end)
    }

    json(conn, 200, Map.merge(body, Fanout.members(fanout)))
  end

  defp serve(conn, ["ranges", "blocked"], _subject) do
    listing = blocked_listing()

    with {:ok, request} <- page_request(conn, listing),
         {:ok, metadata, sample_members} <- metadata_sample(Samples.metadata(), %Malachi.Metadata{}),
         {:ok, found} <- BlockedListing.find(metadata, fanout_opts()) do
      page = Page.page(found.blocked, request, listing, found.partial)
      render = BlockedListing.renderer(page.items, found, fanout_opts())

      json(
        conn,
        200,
        page |> Page.to_json("ranges", render) |> Map.merge(Fanout.members(found.health)) |> Map.merge(sample_members)
      )
    else
      {:error, error} -> problem(conn, error)
    end
  end

  defp serve(conn, ["stream"], subject) do
    access =
      StreamAccess.watch(
        subject,
        Access.required_role(conn.method, conn.request_path),
        Admission.origin(conn)
      )

    Malachi.Console.Stream.serve(conn, access, stream_opts())
  end

  defp serve(conn, ["metrics", "history"], _subject) do
    with {:ok, window} <- history_window(conn.query_params["window"]),
         {:ok, series} <- history_series(conn.query_params["series"]) do
      fanout = Fanout.call(:metrics_history, [window, series], fanout_opts())

      nodes =
        for {node, %{timestamps: timestamps, series: values}} <- fanout.answers do
          %{"node" => Atom.to_string(node), "timestamps" => timestamps, "series" => values}
        end

      body = Map.merge(%{"window_seconds" => window, "series" => series, "nodes" => nodes}, Fanout.members(fanout))
      json(conn, 200, body)
    else
      :error -> problem(conn, :invalid_request)
    end
  end

  @history_window_default 60
  @history_window_max 300

  # The window in whole seconds, 1 to the history the nodes keep (300 s), 60 when absent.
  defp history_window(nil), do: {:ok, @history_window_default}

  defp history_window(raw) when is_binary(raw) do
    case Integer.parse(raw) do
      {window, ""} when window in 1..@history_window_max -> {:ok, window}
      _invalid -> :error
    end
  end

  defp history_window(_repeated), do: :error

  # Comma separated names from the served list, every one of them when absent. An unknown name is refused
  # rather than dropped, so a typo is a 400 and not an empty chart.
  defp history_series(nil), do: {:ok, Reads.history_series()}

  defp history_series(raw) when is_binary(raw) do
    names = raw |> String.split(",", trim: true) |> Enum.uniq()
    known = Reads.history_series()
    if names != [] and Enum.all?(names, &(&1 in known)), do: {:ok, names}, else: :error
  end

  defp history_series(_repeated), do: :error

  # An empty list would say nobody is locked out, or that there are no accounts; a store that could not be read is
  # the error `unavailable`, a 503, instead.
  defp sampled({:ok, %{value: value, sampled_at: at, stale: stale}}, _unavailable),
    do: {:ok, value, %{"sampled_at" => iso8601(at), "stale" => stale}}

  defp sampled({:error, :unavailable}, unavailable), do: {:error, unavailable}

  # Nil where no failure domain policy is set, or nobody could count: 0 would say that placements were checked.
  defp domain_violations do
    case violations_or_unknown() do
      %{} = violations -> violations
      _off_or_unknown -> nil
    end
  end

  defp violations_or_unknown, do: current(Samples.domain_violations())

  defp under_replicated(%{membership_unavailable: true}), do: :unknown
  defp under_replicated(fanout), do: current(Samples.under_replicated(fanout.asked, replication_factor()))

  defp current({:ok, %{value: value, stale: false}}), do: value
  defp current(_stale_or_unread), do: :unknown

  # A listing read from a sample of this node's metadata: `build` turns it into the items, the name they go
  # under, how each renders and the members the body adds, or refuses with an error. No broker on this node
  # is a listing of `empty`; metadata that could not be read is a 503, since an empty page would read as no
  # topics.
  defp with_sample(conn, listing, sample, empty, build) do
    with {:ok, request} <- page_request(conn, listing),
         {:ok, value, sample_members} <- metadata_sample(sample, empty),
         {:ok, {items, name, render, members}} <- build.(value) do
      # a builder that gathered from other nodes says whether some did not answer, which makes the
      # listing a lower bound
      page = Page.page(items, request, listing, Map.get(members, :partial, false))
      members = Map.delete(members, :partial)
      json(conn, 200, page |> Page.to_json(name, render) |> Map.merge(members) |> Map.merge(sample_members))
    else
      {:error, error} -> problem(conn, error)
    end
  end

  defp record(conn, raw_topic, cursor, subject, form) do
    with {:ok, topic} <- Admission.decode_segment(raw_topic),
         %Plug.Conn{} = conn <- Records.record(conn, subject, Admission.origin(conn), topic, cursor, form) do
      conn
    else
      :error -> problem(conn, :invalid_request)
      {:error, reason} -> problem(conn, reason)
    end
  end

  # A listing of one topic, from the `sample` of it. Whether the topic exists is asked first, so a name nobody created
  # leaves no sample behind. One that is not there is refused from that same read: the structure holds no segment, and
  # a second read of it could have the topic by then.
  defp with_topic(conn, raw_topic, listing, sample, build) do
    case Admission.decode_segment(raw_topic) do
      {:ok, topic} ->
        structure = Samples.structure()
        sampled = if knows?(structure, topic), do: sample.(topic), else: structure

        with_sample(conn, listing, sampled, %Malachi.Metadata{}, fn metadata ->
          if TopicsView.topic?(metadata, topic),
            do: build.(metadata, topic),
            else: {:error, {:topic_not_found, topic}}
        end)

      :error ->
        problem(conn, :invalid_request)
    end
  end

  defp knows?({:ok, %{value: metadata}}, topic), do: TopicsView.topic?(metadata, topic)
  defp knows?(_unread, _topic), do: false

  defp structure(_topic), do: Samples.structure()

  defp page_request(conn, listing) do
    case Page.request(conn.query_params, listing) do
      {:ok, request} -> {:ok, request}
      :error -> {:error, :invalid_request}
    end
  end

  # What a sample of the metadata holds, `empty` on a node without a broker, and when it was read.
  defp metadata_sample(sample, empty) do
    case sample do
      {:ok, %{value: value, sampled_at: at, stale: stale}} ->
        {:ok, value, %{"sampled_at" => iso8601(at), "stale" => stale}}

      :none ->
        {:ok, empty, %{"sampled_at" => nil, "stale" => false}}

      {:error, :unavailable} ->
        {:error, :metadata_unavailable}
    end
  end

  defp flag(nil), do: {:ok, false}
  defp flag("true"), do: {:ok, true}
  defp flag("false"), do: {:ok, false}
  defp flag(_other), do: :error

  # The time lag is asked for by one side sheet and sampled by itself (`Samples.group_times/4`); the rest is what
  # every row of every open screen asks for.
  defp standing(found, _groups, true), do: measure_standing(found, whole_metadata(), true)

  # Every row of a screen asks for its own group, and the work is nearly all in the topic's segments, which they share:
  # the groups listed near this one are measured with it.
  defp standing(%{group: group, topic: topic, positions: positions} = found, groups, false) do
    {nearby, chunk} =
      groups
      |> Enum.filter(&(&1.topic == topic))
      |> Enum.chunk_every(@groups_measured_together)
      |> Enum.with_index()
      |> Enum.find(fn {nearby, _chunk} -> Enum.any?(nearby, &(&1.group == group)) end)

    # the sampler's task takes the metadata itself rather than being sent a copy
    read = fn ->
      with {:ok, %{value: metadata}} <- Samples.metadata(),
           do: {:ok, measure_standings(nearby, topic, metadata, false)}
    end

    case Samples.group_standings(topic, chunk, {group, positions}, read) do
      # a read another request started, and this one joined, may be of earlier positions
      {:ok, %{value: %{^group => %{positions: ^positions} = standing}, stale: false}} -> standing
      _not_measured_now -> measure_standing(found, whole_metadata(), false)
    end
  end

  # The group was found in this sample a moment ago, so not finding it now is a node that is stopping.
  defp whole_metadata do
    case Samples.metadata() do
      {:ok, %{value: metadata}} -> metadata
      _gone -> %Malachi.Metadata{}
    end
  end

  defp measure_standing(%{group: group, topic: topic} = found, metadata, time_lag?),
    do: [found] |> measure_standings(topic, metadata, time_lag?) |> Map.fetch!(group)

  # How far behind each of `groups`, all of `topic`, is, by group.
  defp measure_standings(groups, topic, metadata, time_lag?) do
    lags =
      Lag.of_groups(metadata, topic, Enum.map(groups, &{&1.group, &1.positions}), [times: time_lag?] ++ fanout_opts())

    segments = GroupsView.segments_view(metadata, topic)
    fates = fates(topic, metadata)

    Map.new(groups, fn %{group: group, positions: positions} = found ->
      lag = Map.fetch!(lags, group)
      standings = GroupsView.standings(found, segments, fates, lag)
      {group, %{positions: positions, standings: standings, missing: lag.missing}}
    end)
  end

  # What the retention sweep would do with the segments of `topic` now, nil when the policy store does not
  # answer: under which rules its records are kept is then not known.
  defp fates(topic, metadata) do
    case PolicyStore.fetch_all() do
      {:ok, policies} ->
        inputs = Malachi.Policies.retention_inputs()
        Retention.fates(metadata, topic, inputs.now_ms, inputs.global, policies, inputs.unresolved_max_age_ms)

      {:error, _reason} ->
        nil
    end
  end

  defp replication_factor, do: Application.get_env(:malachi, :log_replication_factor, 3)

  defp iso8601(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

  # Groups sort by name, then topic, which together name one.
  defp groups_listing do
    %{
      kind: "groups",
      key: &{&1.group, &1.topic},
      encode: fn {group, topic} -> [group, topic] end,
      decode: fn
        [group, topic] -> {:ok, {group, topic}}
        _fields -> :error
      end
    }
  end

  # Sessions sort by when they were created, then by the node that holds them and their digest.
  defp sessions_listing do
    %{
      kind: "sessions",
      key: &{&1.created_at, &1.node, &1.session},
      encode: fn {created_at, node, session} -> [Integer.to_string(created_at), node, session] end,
      decode: fn
        [created_at, node, session] ->
          with {:ok, created_at} <- decode_integer([created_at]), do: {:ok, {created_at, node, session}}

        _fields ->
          :error
      end
    }
  end

  # Lockouts sort by user, then address, which together name one.
  defp lockouts_listing do
    %{
      kind: "lockouts",
      key: &{&1.username, IPAddress.format(&1.ip)},
      encode: fn {username, ip} -> [username, ip] end,
      decode: fn
        [username, ip] -> {:ok, {username, ip}}
        _fields -> :error
      end
    }
  end

  # Topics sort by name, which is unique.
  defp users_listing, do: %{kind: "users", key: & &1.username, encode: &[&1], decode: &decode_text/1}

  defp topics_listing, do: %{kind: "topics", key: & &1.name, encode: &[&1], decode: &decode_text/1}

  defp decode_text([text]), do: {:ok, text}
  defp decode_text(_fields), do: :error

  # Blocked segments sort by topic, range and sequence, the order of their ids, which is the order
  # `Malachi.Console.BlockedListing` cuts its blocks in; a page holds no more than a block.
  defp blocked_listing do
    %{
      kind: "blocked",
      max_size: BlockedListing.block_size(),
      key: fn %{segment: %{range_id: {topic, range}, id: id}} -> {topic, range, Metadata.segment_seq(id)} end,
      encode: fn {topic, range, segment} -> [topic, Integer.to_string(range), Integer.to_string(segment)] end,
      decode: fn
        [topic, range, segment] ->
          with {:ok, range} <- decode_integer([range]), {:ok, segment} <- decode_integer([segment]) do
            {:ok, {topic, range, segment}}
          end

        _fields ->
          :error
      end
    }
  end

  # A topic's segments sort by range, then by their sequence in it.
  defp segments_listing do
    %{
      kind: "segments",
      key: &{&1.range, &1.segment},
      encode: fn {range, segment} -> [Integer.to_string(range), Integer.to_string(segment)] end,
      decode: fn
        [range, segment] ->
          with {:ok, range} <- decode_integer([range]), {:ok, segment} <- decode_integer([segment]) do
            {:ok, {range, segment}}
          end

        _fields ->
          :error
      end
    }
  end

  defp integer_listing(kind, key),
    do: %{kind: kind, key: key, encode: &[Integer.to_string(&1)], decode: &decode_integer/1}

  # Vnodes sort by their token, the ring's own order, which is unique.
  defp vnodes_listing, do: integer_listing("vnodes", & &1.token)

  defp decode_integer([text]) do
    case Integer.parse(text) do
      {integer, ""} -> {:ok, integer}
      _invalid -> :error
    end
  end

  defp decode_integer(_fields), do: :error

  # Streams sort by when they opened, then by the node and connection that hold them and the stream's id
  # on that connection, which together name one stream in the cluster.
  defp producers_listing do
    %{
      kind: "producers",
      key: &{&1.opened_at, &1.node, &1.connection, &1.stream_id},
      encode: fn {opened_at, node, connection, stream_id} ->
        [Integer.to_string(opened_at), node, connection, Integer.to_string(stream_id)]
      end,
      decode: &decode_producer_key/1
    }
  end

  defp decode_producer_key([opened_at, node, connection, stream_id]) do
    with {opened_at, ""} <- Integer.parse(opened_at),
         {stream_id, ""} <- Integer.parse(stream_id) do
      {:ok, {opened_at, node, connection, stream_id}}
    else
      _invalid -> :error
    end
  end

  defp decode_producer_key(_fields), do: :error

  # A test narrows the fan-out to chosen nodes and a stand-in call (`:console_fanout` in the app env).
  defp fanout_opts, do: Application.get_env(:malachi, :console_fanout, [])

  # No node that answered holds it: not there, unless a node that did not answer may.
  defp not_held(conn, fanout) do
    if Fanout.partial?(fanout),
      do: problem(conn, {:unavailable, Fanout.members(fanout)}),
      else: problem(conn, :not_found)
  end

  # A test points the stream at a hub of its own (`:console_stream` in the app env).
  defp stream_opts, do: Application.get_env(:malachi, :console_stream, [])

  defp producer_stream(stream) do
    %{
      "stream_id" => stream.stream_id,
      "node" => stream.node,
      "topic" => stream.topic,
      "range" => stream.range,
      "segment" => stream.segment,
      "primary" => stream.primary,
      "label" => stream.label,
      "client_ip" => stream.client_ip,
      "window" => %{"appends" => stream.window.appends, "bytes" => stream.window.bytes},
      "next_sequence" => stream.next_sequence,
      "acked_sequence" => stream.acked_sequence,
      "in_flight" => %{"appends" => stream.in_flight.appends, "bytes" => stream.in_flight.bytes},
      "opened_at" => stream.opened_at |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()
    }
  end

  defp cluster_identity do
    identity = Application.get_env(:malachi, :cluster_identity, %{})
    %{"name" => identity[:name], "color" => identity[:color], "icon" => identity[:icon]}
  end

  defp role_string(nil), do: nil
  defp role_string(role), do: Atom.to_string(role)

  defp json(conn, status, body), do: Response.json(conn, status, body)
  defp problem(conn, error), do: Response.problem(conn, error)
end
