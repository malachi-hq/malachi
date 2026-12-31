import Config

# Reads a numeric setting from the environment, strictly: absent or blank takes the default and anything
# that is not the whole value of a number stops the node at boot. See `Malachi.Config.integer/3` for why
# a lenient parse is worse than either, and why this is not the rule `Malachi.Config.checked/4` follows.
parse_int = fn var, default -> Malachi.Config.integer(var, System.get_env(var), default) end

# At most 256 MiB, the ceiling a stored batch frame is judged by (Malachi.Log.BatchFrame.max_stored_inflated/0):
# a larger setting would accept batches the disk would then read as damage. Lowering it later is safe.
max_inflated_batch_bytes =
  case parse_int.("MALACHI_MAX_INFLATED_BATCH_BYTES", 16_777_216) do
    bytes when bytes <= 268_435_456 ->
      bytes

    bytes ->
      raise "MALACHI_MAX_INFLATED_BATCH_BYTES #{bytes} is above 268435456 (256 MiB), the most a stored batch may hold"
  end

parse_float = fn var, default -> Malachi.Config.float(var, System.get_env(var), default) end

# Helper function to parse TLS versions from comma-separated string
parse_tls_versions = fn val, default ->
  if val do
    val
    |> String.split(",")
    |> Enum.map(&String.trim/1)
    |> Enum.map(fn v ->
      try do
        String.to_existing_atom(v)
      rescue
        _ -> nil
      end
    end)
    |> Enum.reject(&is_nil/1)
  else
    default
  end
end

# Reads a file's contents (e.g. the OIDC public-key PEM) from a path, or nil when the path is unset or the
# file cannot be read. A missing/unreadable key leaves :oidc_public_key nil, and OidcConfig fails closed.
read_file = fn
  nil ->
    nil

  path ->
    case File.read(path) do
      {:ok, contents} -> contents
      {:error, _reason} -> nil
    end
end

# mTLS-identity auth policy: which certificate field names the malachi username. "cn" (default), or
# "san:uri" / "san:dns" / "san:email" to use the first Subject Alternative Name of that kind.
parse_mtls_policy = fn val ->
  case val && String.downcase(val) do
    "san:uri" -> {:san, :uri}
    "san:dns" -> {:san, :dns}
    "san:email" -> {:san, :email}
    _cn_or_absent -> :cn
  end
end

# TLS enforcement: required by default in production
# Can be overridden with MALACHI_CONFIG_ENV for testing/CI environments
actual_env =
  case System.get_env("MALACHI_CONFIG_ENV") do
    "dev" -> :dev
    "test" -> :test
    "prod" -> :prod
    _ -> config_env()
  end

require_tls =
  case {actual_env, System.get_env("MALACHI_REQUIRE_TLS")} do
    {:prod, "false"} -> false
    {:prod, _} -> true
    {_, "true"} -> true
    _ -> false
  end

# TLS enabled: always true in production (unless require_tls is false)
enable_tls =
  case {actual_env, System.get_env("MALACHI_ENABLE_TLS")} do
    {:prod, _} -> require_tls
    {_, "true"} -> true
    _ -> false
  end

# Peer nodes for the log control plane (also the :epmd libcluster host list). Trusted operator input.
log_nodes =
  (System.get_env("MALACHI_LOG_NODES") || "")
  |> String.split(",", trim: true)
  |> Enum.map(&String.to_atom(String.trim(&1)))

# The storage format of new segments is a cluster flag, not a setting of one node. A deployment that still asks for
# batch segments here stops at boot rather than quietly going back to record ones.
if System.get_env("MALACHI_SEGMENT_FORMAT") == "batch" do
  raise "MALACHI_SEGMENT_FORMAT is no longer read. Unset it, start the cluster, and switch the batch format on " <>
          "for every node with: mix malachi.flag enable batch_format"
end

# Data-plane shards, read once because it also decides whether there is a control plane cluster at all
# (Malachi.Config.log_cluster/2): more than one shard is the in-memory measurement mode.
data_shards = parse_int.("MALACHI_DATA_SHARDS", 1)

# Node-discovery strategy for libcluster (connectivity-only). Absent => no clustering supervisor.
cluster_strategy =
  case System.get_env("MALACHI_CLUSTER_STRATEGY") do
    s when s in [nil, ""] -> nil
    "gossip" -> :gossip
    "kubernetes" -> :kubernetes
    "epmd" -> :epmd
    other -> raise "invalid MALACHI_CLUSTER_STRATEGY #{inspect(other)} (expected gossip, kubernetes or epmd)"
  end

config :malachi,
  config_env: config_env(),
  locale: System.get_env("MALACHI_LOCALE") || "en_US",
  auth_timeout_ms: String.to_integer(System.get_env("MALACHI_AUTH_TIMEOUT_MS") || "10000"),
  tcp_recv_timeout: String.to_integer(System.get_env("MALACHI_TCP_RECV_TIMEOUT") || "30000"),
  tcp_send_timeout: String.to_integer(System.get_env("MALACHI_TCP_SEND_TIMEOUT") || "30000"),
  # Largest request frame the binary protocol accepts (bytes); rejected at the length prefix.
  max_frame_size: parse_int.("MALACHI_MAX_FRAME_SIZE", 16_777_216),
  # Largest frame before authentication (bytes), never more than max_frame_size.
  max_auth_frame_size: parse_int.("MALACHI_MAX_AUTH_FRAME_SIZE", 65_536),
  enable_tls: enable_tls,
  require_tls: require_tls,
  # The console's port follows the node's TLS, with the same certificate (Malachi.Config.dashboard_tls/2).
  dashboard_tls: Malachi.Config.dashboard_tls(System.get_env("MALACHI_DASHBOARD_TLS"), enable_tls),
  tls_certfile: System.get_env("MALACHI_TLS_CERTFILE"),
  tls_keyfile: System.get_env("MALACHI_TLS_KEYFILE"),
  tls_cacertfile: System.get_env("MALACHI_TLS_CACERTFILE"),
  tls_versions: parse_tls_versions.(System.get_env("MALACHI_TLS_VERSIONS"), [:"tlsv1.3", :"tlsv1.2"]),
  tls_verify: System.get_env("MALACHI_TLS_VERIFY") || "verify_none",
  tls_fail_if_no_peer_cert: System.get_env("MALACHI_TLS_FAIL_IF_NO_PEER_CERT") == "true",
  # mTLS-identity auth: opt-in, and only honored when the listener verifies peer certs (verify_peer),
  # so an unverified/forged certificate can never authenticate. The policy maps a cert field to a username.
  mtls_auth: System.get_env("MALACHI_MTLS_AUTH") == "true",
  mtls_identity_policy: parse_mtls_policy.(System.get_env("MALACHI_MTLS_POLICY")),
  # OIDC/JWT auth: opt-in. The server validates a signed JWT against the IdP's public key (PEM read from
  # MALACHI_OIDC_PUBLIC_KEY_FILE) and the expected issuer/audience, mapping an identity claim to a user.
  # Bearer tokens should travel over TLS; OidcConfig fails closed if the key/issuer/audience are unset.
  oidc_auth: System.get_env("MALACHI_OIDC_AUTH") == "true",
  oidc_public_key: read_file.(System.get_env("MALACHI_OIDC_PUBLIC_KEY_FILE")),
  oidc_issuer: System.get_env("MALACHI_OIDC_ISSUER"),
  oidc_audience: System.get_env("MALACHI_OIDC_AUDIENCE"),
  oidc_algorithm: System.get_env("MALACHI_OIDC_ALGORITHM") || "RS256",
  oidc_identity_claim: System.get_env("MALACHI_OIDC_IDENTITY_CLAIM") || "sub",
  # Per-topic ACL enforcement. Default (false) is backward-compatible: a global produce/consume
  # permission still grants every topic, and ACLs only add access. Strict mode ignores the global
  # permissions and denies by default. A produce/consume needs an explicit ACL grant (or :admin).
  acl_strict: System.get_env("MALACHI_ACL_STRICT") == "true",
  # NorthGuard log control plane, always in `ra`: absent MALACHI_LOG_CLUSTER, a single node runs it as a
  # one-member cluster named malachi_log, so its metadata survives a restart (#273). Set it (with the
  # peer node names) for a replicated, HA control plane. Only the data-plane sharding measurement mode
  # (MALACHI_DATA_SHARDS > 1 without MALACHI_LOG_CLUSTER) keeps its metadata in memory. See
  # Malachi.Config.log_cluster/2.
  log_cluster: Malachi.Config.log_cluster(System.get_env("MALACHI_LOG_CLUSTER"), data_shards),
  log_nodes: log_nodes,
  # A node configured alone whose control plane was never started under its node name refuses to boot
  # over segment directories nothing knows (Malachi.Storage.DataDirGuard). true is the operator saying
  # those directories are not wanted: the node starts and the orphan sweep removes them.
  adopt_orphaned_log_dir: System.get_env("MALACHI_ADOPT_ORPHANED_LOG_DIR") == "true",
  # libcluster node discovery (parsed by Malachi.Cluster.Topology.build/1; connectivity-only). The
  # strategy-specific keys are read only for the selected strategy. :epmd reuses log_nodes.
  cluster_topology: %{
    strategy: cluster_strategy,
    gossip_port: parse_int.("MALACHI_CLUSTER_GOSSIP_PORT", 45_892),
    gossip_secret: Malachi.Config.secret!("MALACHI_CLUSTER_GOSSIP_SECRET"),
    gossip_multicast_addr: System.get_env("MALACHI_CLUSTER_GOSSIP_MULTICAST_ADDR"),
    kubernetes_selector: System.get_env("MALACHI_CLUSTER_KUBERNETES_SELECTOR"),
    kubernetes_node_basename: System.get_env("MALACHI_CLUSTER_KUBERNETES_NODE_BASENAME"),
    kubernetes_namespace: System.get_env("MALACHI_CLUSTER_KUBERNETES_NAMESPACE"),
    kubernetes_mode: String.to_atom(System.get_env("MALACHI_CLUSTER_KUBERNETES_MODE") || "hostname"),
    epmd_hosts: log_nodes
  },
  # Replicas per segment when clustered (clamped to the node count by the broker). Default 3.
  log_replication_factor: String.to_integer(System.get_env("MALACHI_LOG_REPLICATION_FACTOR") || "3"),
  # Group commit (NorthGuard fps-store style): when true, a produce buffers its batch and its client
  # reply is deferred until the next flush, so concurrent producers coalesce into one fsync. Trades a
  # little per-produce latency (~the flush interval) for much higher small-batch throughput. Off by
  # default; only active with a configured replication factor of 1 (MALACHI_LOG_REPLICATION_FACTOR=1),
  # since it writes a segment's primary alone. A single node runs a one-member cluster whose default
  # factor is 3, so it needs that too; the node warns at boot otherwise. The data-shards measurement mode
  # (MALACHI_DATA_SHARDS > 1, no MALACHI_LOG_CLUSTER) always runs one replica per shard, so there it is
  # active whatever MALACHI_LOG_REPLICATION_FACTOR says, with no warning.
  group_commit: System.get_env("MALACHI_GROUP_COMMIT") == "true",
  # Group commit on the REPLICATED path (rf > 1): fsync coalescing on primary and followers with the
  # ack still waiting for a durable quorum (NorthGuard: fsync on all replicas every 10ms/20k/10MB).
  # Separate knob, default off: it pays when many producers hit the same range on fsync-bound disks,
  # and costs reply latency otherwise (measured: on loads spread thin across many segments it lowers
  # throughput, so it must be an explicit operator choice, not coupled to the rf=1 knob above).
  replication_group_commit: System.get_env("MALACHI_REPLICATION_GROUP_COMMIT") == "true",
  # The replicated path's flush period, decoupled from the rf=1 knob above so tuning a single node
  # never silently retunes every replica's fsync cadence. Default 10ms (the NorthGuard time trigger).
  replication_group_commit_interval_ms: parse_int.("MALACHI_REPLICATION_GROUP_COMMIT_INTERVAL_MS", 10),
  # The replication server's minimum heap, in words. Each produce hands it a whole batch to encode and write,
  # and at the VM's default heap it collects garbage several times per batch; 256K words (2MB, once per node)
  # halves that, measured on Linux, and larger floors collected no less. 0 keeps the VM default, which the
  # test suite uses so the many servers it starts do not each reserve the floor. See
  # Malachi.Cluster.ReplicationServer.start_link/1.
  replication_min_heap_size:
    parse_int.("MALACHI_REPLICATION_MIN_HEAP_WORDS", if(config_env() == :test, do: 0, else: 256_000)),
  # Background integrity verification of data at rest (the CRC scrub). Each node walks its own sealed
  # segments, re-checking every record's checksum, and repairs a damaged copy from an intact replica.
  # Corruption at rest is otherwise silent: a damaged copy serves short reads with no error at all.
  scrub_enabled: System.get_env("MALACHI_SCRUB_ENABLED") != "false",
  # Cadence. A full cycle takes `sealed segments on the node x interval / segments per tick`, so the
  # defaults revisit ~1440 segments a day (about 90GB with the default 64MB segments): a node holding
  # 10k sealed segments verifies each about weekly, which is the usual scrub period for disks. Cost per
  # tick is one segment scan, measured at 24 to 86ms of a core for 64MB (the scan checks checksums
  # without deserializing records). Raise the interval on a busy or slow disk; lower it, or raise the
  # per-tick count, to verify a large dataset more often.
  scrub_interval_ms: parse_int.("MALACHI_SCRUB_INTERVAL_MS", 60_000),
  scrub_segments_per_tick: parse_int.("MALACHI_SCRUB_SEGMENTS_PER_TICK", 1),
  # Heal pacing (`Malachi.Cluster.SelfHealing.heal_sealed/4`, "Pacing"): the most under-replicated sealed segments
  # one heal pass backfills, and the milliseconds past which a pass starts no new integrity repair or backfill. The
  # rest is taken by the next pass, the fewest live copies first. The budget stays below the heal interval (5 s),
  # since the failover plan runs after the heal in the same pass.
  # A value below 1 would stop the heal, so it takes the default instead.
  heal_max_segments_per_pass:
    Malachi.Config.checked(
      parse_int.("MALACHI_HEAL_MAX_SEGMENTS_PER_PASS", 128),
      :heal_max_segments_per_pass,
      128,
      &(is_integer(&1) and &1 > 0)
    ),
  heal_pass_budget_ms:
    Malachi.Config.checked(
      parse_int.("MALACHI_HEAL_PASS_BUDGET_MS", 4_000),
      :heal_pass_budget_ms,
      4_000,
      &(is_integer(&1) and &1 > 0)
    ),
  # How often each node measures the backlog of the topics whose policy sets backlog_max_bytes, so how far
  # behind a topic's refusal (or its return to taking appends) can trail its consumer groups, on top of the
  # metadata refresh (a second by default). With no such
  # policy a pass is one read of this node's policy replica. The suite asks for its passes one by one.
  backlog_interval_ms: parse_int.("MALACHI_BACKLOG_INTERVAL_MS", if(config_env() == :test, do: 3_600_000, else: 5_000)),
  # How often the records each consumer group is behind are measured for the metrics, and how many
  # {topic, group} pairs keep a series of their own on a node. The suite asks for its passes one by one.
  group_lag_interval_ms:
    parse_int.("MALACHI_GROUP_LAG_INTERVAL_MS", if(config_env() == :test, do: 3_600_000, else: 15_000)),
  group_metrics_max_groups: parse_int.("MALACHI_GROUP_METRICS_MAX_GROUPS", 1_000),
  # Internal roll of a segment's own log: when its file reaches this many bytes or this age, the store
  # seals that file (writing the sparse-index sidecar) and opens the next one inside the same segment
  # directory. Distinct from MALACHI_SEGMENT_MAX_BYTES below, which is the broker sealing a SEGMENT in
  # the control plane. Unset keeps the library defaults (1GB / 1h); the storage-chaos drill sets them
  # tiny so sidecars exist within a test window.
  log_roll_max_bytes: parse_int.("MALACHI_LOG_ROLL_MAX_BYTES", nil),
  log_roll_max_age_ms: parse_int.("MALACHI_LOG_ROLL_MAX_AGE_MS", nil),
  # Active-segment roll size (bytes): the broker seals the active segment once it reaches this many
  # encoded bytes. Unset => the library default (64MB). Smaller values seal faster, which shortens the
  # replication unit and is what the storage-chaos harness uses to exercise sealed-segment recovery
  # within its window; production setups normally leave this at the default.
  segment_max_bytes: parse_int.("MALACHI_SEGMENT_MAX_BYTES", nil),
  # How far an active segment file is sized ahead of its writes, in 4MB steps on the flushes that need
  # the room, so appends stop extending it. 64MB by default,
  # matching the size a segment reaches before the broker rolls it. 0 turns it off, which is what a
  # copy-on-write filesystem wants and what a deployment whose flushes exceed ~170KB wants, since
  # above that the trade reverses. See Malachi.Application.segment_prealloc_bytes/0 and the measured
  # curve in Malachi.Storage.Preallocation.
  segment_prealloc_bytes: parse_int.("MALACHI_SEGMENT_PREALLOC_BYTES", 64 * 1024 * 1024),
  # Data-plane shards (measurement mode): 1 (default) => a single BrokerServer over the control plane. N > 1
  # without MALACHI_LOG_CLUSTER runs N independent in-memory broker shards, produce routed by hash(topic),
  # to measure how far parallel brokers lift the networked throughput ceiling; nothing they hold survives
  # a restart. Ignored (forced 1, Malachi.DataPlaneRouter.shard_count/0) when a cluster is configured.
  data_shards: data_shards,
  # Eager-flush threshold (records): flush as soon as this many produce records are parked, so each fsync
  # and each reply stays bounded and a produce never waits long enough to time out, even on a slow disk.
  group_commit_flush_max_records: parse_int.("MALACHI_GROUP_COMMIT_FLUSH_MAX_RECORDS", 8_000),
  # Backpressure valve (records): past this many parked records the broker sheds new produces with an
  # `:overloaded` error instead of letting them queue until the caller times out and the connection drops.
  group_commit_max_inflight: parse_int.("MALACHI_GROUP_COMMIT_MAX_INFLIGHT", 200_000),
  # Producer streams (Malachi.ProducerStreams): the most a stream's window may grant, in appends and in
  # inflated bytes; the records a range may have in flight before its streams' windows start to shrink, and
  # the count at which they reach 0 (Malachi.StreamWindow); and the most one append's batch may inflate to.
  stream_max_window_appends: parse_int.("MALACHI_STREAM_MAX_WINDOW_APPENDS", 64),
  stream_max_window_bytes: parse_int.("MALACHI_STREAM_MAX_WINDOW_BYTES", 16_777_216),
  stream_inflight_soft: parse_int.("MALACHI_STREAM_INFLIGHT_SOFT", 50_000),
  stream_inflight_hard: parse_int.("MALACHI_STREAM_INFLIGHT_HARD", 200_000),
  max_inflated_batch_bytes: max_inflated_batch_bytes,
  # What the consumers of the node may hold at once (Malachi.ConsumeLimits): MALACHI_CONSUME_SEALED_FILES, the sealed
  # segment files kept open, and MALACHI_CONSUME_LARGE_FRAME_BYTES, the memory of the frames above 1 MiB being read.
  consume_limits: Malachi.ConsumeLimits.from_env(&System.get_env/1, max_inflated_batch_bytes),
  # Consumer groups (Malachi.Consumer.GroupCoordinator): how long a member may go without a heartbeat or a
  # commit before it is evicted and its ranges are handed to the others (the eviction runs on a tick of a
  # third of it, at most 10 s). A positive count below 2^32: a whole number outside that is the default,
  # logged, and anything that is not a whole number stops the node at boot, as every integer setting does.
  group_session_ms: parse_int.("MALACHI_GROUP_SESSION_MS", 30_000),
  # 5ms is the measured sweet spot on a fast SSD: same-or-better throughput than 10ms with roughly half
  # the latency, while coalescing groups stay large enough not to swamp a slower disk with fsyncs. Lower
  # (2ms) wins on latency on fast storage; raise it on true-fsync disks that cap fsync IOPS.
  group_commit_interval_ms: parse_int.("MALACHI_GROUP_COMMIT_INTERVAL_MS", 5),
  # Control-plane shards. 1 (default) => a single ra cluster holds all metadata. >1 (with a clustered
  # control plane) shards the metadata across that many vnodes, each its own ra cluster routed by
  # topic, so metadata mutations scale past one Raft group.
  log_vnodes: String.to_integer(System.get_env("MALACHI_LOG_VNODES") || "1"),
  # Replicas per control-plane vnode: each vnode's ra cluster is placed on this many nodes (rendezvous,
  # clamped to the node count) for HA per vnode. Default 3.
  log_vnode_replication_factor: String.to_integer(System.get_env("MALACHI_LOG_VNODE_REPLICATION_FACTOR") || "3"),
  # How long a clustered node waits at boot for the durable ring to become readable before refusing to
  # start. The ring outranks :log_vnodes, so a node that cannot read it does not know which vnode owns
  # which arc, and booting on the environment instead is exactly the corruption this store prevents.
  # The wait exists for the ordinary full-cluster restart, where the first node up has no quorum until a
  # second joins; raise it for clusters that stagger their boots more than a minute apart.
  log_ring_boot_timeout_ms: parse_int.("MALACHI_LOG_RING_BOOT_TIMEOUT_MS", 60_000),
  # This node's broker attributes (opaque k/v gossiped via membership; e.g. "rack=a,dc=east"), used
  # by rack-aware placement. Parsed by Malachi.Application.parse_attributes/1. Absent => none.
  log_attributes: System.get_env("MALACHI_LOG_ATTRIBUTES"),
  # Where a client reaches this node, gossiped so any node can tell a client where every broker is
  # (Malachi.Cluster.Advertised). A node with peers must set the host to one clients can reach; the port
  # defaults to MALACHI_TCP_PORT.
  advertised_host: System.get_env("MALACHI_ADVERTISED_HOST"),
  advertised_port: parse_int.("MALACHI_ADVERTISED_PORT", nil),
  # The attribute key to spread segment replicas over (e.g. "rack"); absent => no spread (plain HRW).
  log_spread_by: System.get_env("MALACHI_LOG_SPREAD_BY"),
  # Static cluster topology "node1=rack_a,node2=rack_b,...". The per-node value of :log_spread_by,
  # identical on every node. With both set, control-plane vnode replicas spread across distinct
  # racks/zones (A1, deterministic). Absent => plain HRW placement. Parsed by parse_topology/1.
  log_topology: System.get_env("MALACHI_LOG_TOPOLOGY"),
  # A2 global load balancing: cap how unevenly vnodes spread over nodes (max extra replicas a node may
  # hold beyond the even share). Set => balanced placement (takes precedence over :log_spread_by, which
  # it does not combine with). Absent => plain HRW / rack-spread.
  log_max_skew: parse_int.("MALACHI_LOG_MAX_SKEW", nil),
  # Failure-domain hardening: the minimum distinct :log_spread_by values (racks/DCs) a segment's replica
  # set must span. With MALACHI_LOG_PLACEMENT_POLICY=hard, a segment that cannot reach it fails the
  # produce (fail-fast on an under-diversified, non-HA placement); soft (default) places best-effort.
  log_min_domains: parse_int.("MALACHI_LOG_MIN_DOMAINS", nil),
  log_placement_policy:
    (case System.get_env("MALACHI_LOG_PLACEMENT_POLICY") do
       "hard" -> :hard
       _soft_or_absent -> :soft
     end),
  # Log retention. The coordinator always runs, so a topic's own storage policy can expire with neither
  # of these set; with both unset and no policy bound anywhere, the sweep finds nothing and segments are
  # kept forever. Set either to expire sealed segments older than an age and/or over a per-range byte
  # budget.
  retention_max_age_ms:
    Malachi.Config.retention_bound("MALACHI_RETENTION_MAX_AGE_MS", System.get_env("MALACHI_RETENTION_MAX_AGE_MS")),
  retention_max_bytes:
    Malachi.Config.retention_bound("MALACHI_RETENTION_MAX_BYTES", System.get_env("MALACHI_RETENTION_MAX_BYTES")),
  retention_interval_ms: parse_int.("MALACHI_RETENTION_INTERVAL_MS", 60_000),
  # How old a topic's active segment may get before the retention sweep rolls it, so a topic too quiet to
  # fill MALACHI_SEGMENT_MAX_BYTES still seals segments that age retention can expire. A record then lives
  # at most this plus the age bound, plus up to two sweep intervals and the fence's answer. Not MALACHI_LOG_ROLL_MAX_AGE_MS, which only rolls files inside one
  # segment. 7 days by default, at least 60000; a topic's policy can override it or turn it off.
  segment_max_age_ms: Malachi.Config.segment_max_age_ms(System.get_env("MALACHI_SEGMENT_MAX_AGE_MS")),
  # Retention metrics. A consumer moved past data no longer stored is counted once per distinct skip: the
  # skip reporter beside each broker remembers up to MALACHI_RETENTION_SKIP_LEDGER_MAX skips (and as many
  # readers) and logs one reader at most once per MALACHI_RETENTION_SKIP_LOG_WINDOW_MS. The exported
  # skip series and the gauges of the groups a policy lists name the group for at most
  # MALACHI_RETENTION_METRICS_MAX_GROUPS topic and group pairs per node, first come and shared between them;
  # the rest are folded into reader="other", which carries no name.
  retention_skip_ledger_max: parse_int.("MALACHI_RETENTION_SKIP_LEDGER_MAX", 10_000),
  retention_skip_log_window_ms: parse_int.("MALACHI_RETENTION_SKIP_LOG_WINDOW_MS", 600_000),
  retention_metrics_max_groups: parse_int.("MALACHI_RETENTION_METRICS_MAX_GROUPS", 1_000),
  # The orphan sweep: replica directories retention could not delete, because the replica did not answer.
  # No later sweep can name them (a segment gone from the control plane never comes back), so a separate
  # worker per node reclaims them. `delete` acts, `report` only lists what it would take, `off` does not
  # even look. It is deliberately slower than the other workers and guarded: the vnode owning a
  # directory's segment has to say it does not list it, the directory must be older than
  # MALACHI_RETENTION_ORPHAN_MIN_AGE_MS, must be unexplained on MALACHI_RETENTION_ORPHAN_SIGHTINGS
  # consecutive passes, and at most MALACHI_RETENTION_ORPHAN_MAX_PER_PASS go in one pass, which bounds
  # the damage if an answer is ever wrong.
  retention_orphan_sweep: Malachi.Config.retention_orphan_sweep(System.get_env("MALACHI_RETENTION_ORPHAN_SWEEP")),
  # The backstop for a topic bound to a policy name this node cannot resolve. Unset means nothing of
  # that topic expires, which is the safe side: the name exists because the administrator wanted
  # something other than the global limits, and expiring under them would delete what the policy was
  # there to keep. Set this to bound the disk such a topic can hold while the binding stays broken;
  # malachi_retention_unresolved_policy_sweeps_total names the topic meanwhile.
  retention_unresolved_policy_max_age_ms:
    Malachi.Config.retention_bound(
      "MALACHI_RETENTION_UNRESOLVED_POLICY_MAX_AGE_MS",
      System.get_env("MALACHI_RETENTION_UNRESOLVED_POLICY_MAX_AGE_MS")
    ),
  retention_orphan_interval_ms: parse_int.("MALACHI_RETENTION_ORPHAN_SWEEP_INTERVAL_MS", 300_000),
  retention_orphan_min_age_ms: parse_int.("MALACHI_RETENTION_ORPHAN_MIN_AGE_MS", 600_000),
  retention_orphan_sightings: parse_int.("MALACHI_RETENTION_ORPHAN_SIGHTINGS", 2),
  retention_orphan_max_per_pass: parse_int.("MALACHI_RETENTION_ORPHAN_MAX_PER_PASS", 50),
  retention_orphan_max_tracked: parse_int.("MALACHI_RETENTION_ORPHAN_MAX_TRACKED", 10_000),
  # Rebalancing lease (only used by a sharded control plane). The k8s-style timer triangle must satisfy
  # lease_duration_ms > lease_renew_deadline_ms > lease_retry_period_ms > 0: a node that starts with a
  # sharded control plane refuses any other values (Malachi.Config.lease_timings/3), and warns when the
  # gap between the duration and the renew deadline is under five seconds, the margin a rebalance
  # member change still in flight relies on.
  lease_duration_ms: parse_int.("MALACHI_LEASE_DURATION_MS", Malachi.Config.default_lease_timings().duration_ms),
  lease_renew_deadline_ms:
    parse_int.("MALACHI_LEASE_RENEW_DEADLINE_MS", Malachi.Config.default_lease_timings().renew_deadline_ms),
  lease_retry_period_ms:
    parse_int.("MALACHI_LEASE_RETRY_PERIOD_MS", Malachi.Config.default_lease_timings().retry_period_ms),
  # How often each node reconciles itself into the lease cluster (self-join, so a staggered boot converges
  # to a fully-replicated lease). Idempotent once joined.
  lease_reconcile_interval_ms: parse_int.("MALACHI_LEASE_RECONCILE_INTERVAL_MS", 30_000),
  # Automatic rebalancing (sharded control plane only). Off by default: the operator drives the
  # RebalanceCoordinator. When on, the lease holder commits the plan once it stays the same for
  # `stabilization` reconciles (interval apart), so a transient membership flap does not move vnodes.
  # Graceful-shutdown drain window: after quiescing the acceptor (no new connections), wait this long for
  # in-flight requests to finish before closing connections. Keep k8s terminationGracePeriodSeconds above it.
  shutdown_grace_ms: parse_int.("MALACHI_SHUTDOWN_GRACE_MS", 5_000),
  auto_rebalance: System.get_env("MALACHI_AUTO_REBALANCE") == "true",
  auto_rebalance_interval_ms: parse_int.("MALACHI_AUTO_REBALANCE_INTERVAL_MS", 30_000),
  auto_rebalance_stabilization: parse_int.("MALACHI_AUTO_REBALANCE_STABILIZATION", 3),
  # Repair of counted vnode members whose server is gone (on the lease holder, always on), and the sweep,
  # on every node, of vnode servers running outside their group and of directories of replaced uids.
  vnode_member_repair_interval_ms: parse_int.("MALACHI_VNODE_MEMBER_REPAIR_INTERVAL_MS", 10_000),
  vnode_stray_sweep_enabled: System.get_env("MALACHI_VNODE_STRAY_SWEEP_ENABLED", "true") != "false",
  vnode_stray_sweep_interval_ms: parse_int.("MALACHI_VNODE_STRAY_SWEEP_INTERVAL_MS", 60_000),
  vnode_stray_dir_min_age_ms: parse_int.("MALACHI_VNODE_STRAY_DIR_MIN_AGE_MS", 600_000)

positive_int = fn var, setting, default ->
  Malachi.Config.checked(parse_int.(var, default), setting, default, &(is_integer(&1) and &1 > 0))
end

# Everything in this block is owned by config/test.exs when running tests. runtime.exs is evaluated after
# the environment file, so setting any of it unconditionally would silently overwrite the test values,
# which for the rate limits are deliberately permissive (integration tests make many connections), and
# for the listener ports are 0 (a port the operating system picks, so two test runs on one host never
# collide). A shell that exported MALACHI_TCP_PORT for a dev node must not pin `mix test` to it too.
if config_env() != :test do
  config :malachi,
    tcp_port: String.to_integer(System.get_env("MALACHI_TCP_PORT") || "4040"),
    dashboard_port: String.to_integer(System.get_env("MALACHI_DASHBOARD_PORT") || "4041"),
    # Off takes away the console, its API and the browser login; the probes, the metrics and the scripts' login stay.
    console_enabled: System.get_env("MALACHI_CONSOLE_ENABLED") != "false",
    # How old a sample of costly state the console reads may be before it is taken again
    # (`Malachi.Console.Sampler`): the most each such read costs is one per interval, however many look.
    console_sample_ms: positive_int.("MALACHI_CONSOLE_SAMPLE_MS", :console_sample_ms, 1_000),
    # What one address and one user may hold of the console's listener (`Malachi.Console.ConnectionCap`,
    # `Malachi.Console.Stream`), and the proxies whose address stands for many clients.
    console_max_connections_per_ip:
      positive_int.("MALACHI_CONSOLE_MAX_CONN_PER_IP", :console_max_connections_per_ip, 128),
    console_proxy_addresses:
      Malachi.Config.addresses("MALACHI_CONSOLE_PROXY_ADDRESSES", System.get_env("MALACHI_CONSOLE_PROXY_ADDRESSES")),
    console_max_streams_per_user:
      positive_int.("MALACHI_CONSOLE_MAX_STREAMS_PER_USER", :console_max_streams_per_user, 8),
    console_max_streams: positive_int.("MALACHI_CONSOLE_MAX_STREAMS", :console_max_streams, 256),
    # Rate limiting configuration
    auth_rate_limit: parse_int.("MALACHI_AUTH_RATE_LIMIT", 10),
    auth_rate_window_ms: parse_int.("MALACHI_AUTH_RATE_WINDOW_MS", 60_000),
    # Publish/subscribe limits are enforced but OPT-IN: 0 means no limit, so a deployment that does not
    # ask for a quota keeps the throughput it had. A shipped default of 1000/s would have capped every
    # broker far below what it can do.
    publish_rate_limit: parse_int.("MALACHI_PUBLISH_RATE_LIMIT", 0),
    publish_rate_window_ms: parse_int.("MALACHI_PUBLISH_RATE_WINDOW_MS", 1_000),
    publish_bytes_rate_limit: parse_int.("MALACHI_PUBLISH_BYTES_RATE_LIMIT", 0),
    publish_bytes_rate_window_ms: parse_int.("MALACHI_PUBLISH_BYTES_RATE_WINDOW_MS", 1_000),
    subscribe_rate_limit: parse_int.("MALACHI_SUBSCRIBE_RATE_LIMIT", 0),
    subscribe_rate_window_ms: parse_int.("MALACHI_SUBSCRIBE_RATE_WINDOW_MS", 60_000),
    rate_limit_cleanup_interval_ms: parse_int.("MALACHI_RATE_LIMIT_CLEANUP_INTERVAL", 300_000),
    # Connection limits
    max_connections_per_ip: parse_int.("MALACHI_MAX_CONN_PER_IP", 100),
    max_total_connections: parse_int.("MALACHI_MAX_TOTAL_CONN", 10_000)

  # On-disk data directories, set only when the operator supplies one. Malachi.Config.data_dir/3 trims,
  # treats blank as absent, and rejects a relative path in production (it would resolve against the process
  # working directory and lose durable segments to ephemeral storage). The rules live there, with tests,
  # because this file is skipped under config_env() == :test and so cannot be exercised by the suite. With
  # nothing set, `Malachi.Application` supplies the defaults, so dev is unchanged and test.exs keeps the
  # per-run paths that stop a leftover segment from colliding with a reused topic (`:already_exists`).
  data_dir = fn var -> Malachi.Config.data_dir(var, System.get_env(var), actual_env) end

  log_data_dir = data_dir.("MALACHI_LOG_DATA_DIR")
  ra_data_dir = data_dir.("MALACHI_RA_DATA_DIR")

  if log_data_dir, do: config(:malachi, log_data_dir: log_data_dir)
  if ra_data_dir, do: config(:malachi, ra_data_dir: ra_data_dir)

  # Holds the control-plane state machines at a version during a rolling upgrade, so the build can still be
  # rolled back; removing it with a rolling restart finalizes the upgrade (see Malachi.Cluster.MachineVersion).
  # Malachi.Config.ra_machine_version_pin/1 refuses a malformed value instead of silently dropping the pin.
  ra_machine_version_pin = Malachi.Config.ra_machine_version_pin(System.get_env("MALACHI_RA_MACHINE_VERSION"))

  if ra_machine_version_pin, do: config(:malachi, ra_machine_version_pin: ra_machine_version_pin)
end

config :malachi,
  # Security feature flags (test env enabled, prod enabled via env/default)
  rate_limit_enabled:
    (case System.get_env("MALACHI_RATE_LIMIT_ENABLED") do
       "false" -> false
       "true" -> true
       nil -> if actual_env == :test, do: true, else: actual_env != :test
     end),
  connection_limit_enabled:
    (case System.get_env("MALACHI_CONNECTION_LIMIT_ENABLED") do
       "false" -> false
       "true" -> true
       nil -> if actual_env == :test, do: true, else: actual_env != :test
     end),
  dashboard_auth_enabled:
    (case System.get_env("MALACHI_DASHBOARD_AUTH_ENABLED") do
       "false" -> false
       "true" -> true
       # Auth enabled by default in ALL environments for security
       nil -> true
     end),
  # The cluster's identity in the console (GET /api/v1/me), checked by Malachi.Config.cluster_identity/3.
  # Every node should carry the same three values.
  cluster_identity:
    Malachi.Config.cluster_identity(
      System.get_env("MALACHI_CLUSTER_DISPLAY_NAME"),
      System.get_env("MALACHI_CLUSTER_COLOR"),
      System.get_env("MALACHI_CLUSTER_ICON")
    ),
  dashboard_auth_rate_limit: parse_int.("MALACHI_DASHBOARD_AUTH_RATE_LIMIT", 10),
  dashboard_auth_rate_window_ms: parse_int.("MALACHI_DASHBOARD_AUTH_RATE_WINDOW_MS", 60_000),
  # Authenticated dashboard requests, per session. 0 turns the limit off; the login bucket above has no off switch.
  dashboard_api_rate_limit: parse_int.("MALACHI_DASHBOARD_API_RATE_LIMIT", 300),
  dashboard_api_rate_window_ms: parse_int.("MALACHI_DASHBOARD_API_RATE_WINDOW_MS", 60_000),
  api_token_rate_limit: parse_int.("MALACHI_API_TOKEN_RATE_LIMIT", 300),
  api_token_rate_window_ms: parse_int.("MALACHI_API_TOKEN_RATE_WINDOW_MS", 60_000),
  # Whether the session cookie is marked Secure. Off by default because `Malachi.Console.Endpoint`
  # has no TLS path, so the transport it actually serves is plain HTTP, and a browser
  # refuses to store a Secure cookie from a non-trustworthy origin. Turn it on when a TLS-terminating proxy
  # sits in front, which is the only shape where the console is reached over HTTPS. This deliberately does
  # not read `enable_tls`: that switch describes the broker listener on another port.
  dashboard_secure_cookie: System.get_env("MALACHI_DASHBOARD_SECURE_COOKIE") == "true",
  # CORS configuration
  dashboard_cors_enabled: System.get_env("MALACHI_DASHBOARD_CORS_ENABLED") == "true",
  dashboard_cors_origins:
    (case System.get_env("MALACHI_DASHBOARD_CORS_ORIGINS") do
       nil -> ["*"]
       str -> String.split(str, ",") |> Enum.map(&String.trim/1)
     end),
  # Security headers. Unset (or blank) means Malachi.HTTP.SecurityHeaders.default_csp/0, the one place the
  # default policy is written.
  dashboard_csp: System.get_env("MALACHI_DASHBOARD_CSP"),
  # Header limits; see config/config.exs for what happens past each.
  dashboard_max_header_count: parse_int.("MALACHI_DASHBOARD_MAX_HEADER_COUNT", 50),
  dashboard_max_header_line_size: parse_int.("MALACHI_DASHBOARD_MAX_HEADER_LINE_SIZE", 10_000),
  dashboard_max_header_size: parse_int.("MALACHI_DASHBOARD_MAX_HEADER_SIZE", 32_768),
  hsts_enabled:
    (case System.get_env("MALACHI_HSTS_ENABLED") do
       "false" -> false
       "true" -> true
       nil -> true
     end),
  hsts_max_age: parse_int.("MALACHI_HSTS_MAX_AGE", 31_536_000),
  hsts_include_subdomains:
    (case System.get_env("MALACHI_HSTS_INCLUDE_SUBDOMAINS") do
       "false" -> false
       _ -> true
     end),
  # Audit logging configuration
  audit_log_output:
    (case System.get_env("MALACHI_AUDIT_LOG_OUTPUT") do
       "file" -> :file
       "stdout" -> :stdout
       "both" -> :both
       "ets_only" -> :ets_only
       nil -> if(config_env() == :test, do: :ets_only, else: :both)
       _ -> :both
     end),
  audit_log_file: System.get_env("MALACHI_AUDIT_LOG_FILE") || "/var/log/malachi/audit.log",
  audit_log_max_size_mb: parse_int.("MALACHI_AUDIT_LOG_MAX_SIZE_MB", 1)

# ============================================================
# User Authentication Configuration
# ============================================================
# BREAKING CHANGE: Production requires explicit password configuration
# Default passwords removed for security

# Each of these secrets can come from a file instead, named by the same variable with _FILE at the end
# (Malachi.Config.fetch_secret/3).
default_users_env = Malachi.Config.secret!("MALACHI_DEFAULT_USERS")
disable_default_users = System.get_env("MALACHI_DISABLE_DEFAULT_USERS") == "true"

# Per-user passwords, one variable each (work in any environment, including prod).
admin_pass = Malachi.Config.secret!("MALACHI_ADMIN_PASS")
producer_pass = Malachi.Config.secret!("MALACHI_PRODUCER_PASS")
consumer_pass = Malachi.Config.secret!("MALACHI_CONSUMER_PASS")
app_pass = Malachi.Config.secret!("MALACHI_APP_PASS")
# The standard users whose password is set explicitly (a nil password is skipped). Producer/consumer/app
# are optional; the admin is *generated* (see `generate_admin` below) when it has no explicit password.
explicit_standard_users =
  [
    {"admin", admin_pass, [:admin], nil},
    {"producer", producer_pass, [:produce], nil},
    {"consumer", consumer_pass, [:consume], nil},
    {"app", app_pass, [:produce, :consume], nil}
  ]
  |> Enum.filter(fn {_name, pass, _perms, _role} -> pass != nil end)

{default_users, generate_admin} =
  cond do
    disable_default_users ->
      # No default users, manage via the API.
      {[], false}

    default_users_env ->
      # Custom user list via env var: "user:pass:perm,perm[:role];user2:...", parsed and checked by
      # Malachi.Config.default_users/1 (an unknown permission or role stops the node).
      {Malachi.Config.default_users(default_users_env), false}

    actual_env in [:dev, :test] ->
      # Keep the environment-specific convenience credentials from config/dev.exs or config/test.exs (never
      # in the base/prod path). Override with MALACHI_DEFAULT_USERS or the per-user *_PASS env vars.
      {Application.get_env(:malachi, :default_users, []), false}

    true ->
      # Any other environment (production included): seed the standard users whose password is set, and
      # generate a random admin on first boot when none is configured, Malachi.Auth logs it once, and the
      # replicated store dedups so exactly one node's password wins. No weak fallback and no hard failure;
      # MALACHI_DISABLE_DEFAULT_USERS opts out of default users entirely.
      {explicit_standard_users, admin_pass == nil}
  end

config :malachi,
  default_users: default_users,
  generate_admin: generate_admin,
  disable_default_users: disable_default_users,

  # Account lockout configuration
  max_auth_attempts: parse_int.("MALACHI_MAX_AUTH_ATTEMPTS", 5),
  lockout_duration_ms: parse_int.("MALACHI_LOCKOUT_DURATION_MS", 300_000),
  progressive_lockout: System.get_env("MALACHI_PROGRESSIVE_LOCKOUT") != "false",

  # Session security configuration. The TTL is seconds, not milliseconds: a `session_timeout_ms` used to
  # sit alongside this one and was the only variant the README documented, but nothing ever read it, so
  # setting it silently left the TTL at the default. It is gone; this is the knob.
  session_timeout_seconds: parse_int.("MALACHI_SESSION_TIMEOUT_SEC", 3600),
  # How long this node may be without the majority of the user store before it stops admitting anyone. 0: never.
  isolated_node_cutoff_ms: parse_int.("MALACHI_ISOLATED_NODE_CUTOFF_MS", 0),
  session_ip_binding: System.get_env("MALACHI_SESSION_IP_BINDING") != "false",
  session_ua_binding: System.get_env("MALACHI_SESSION_UA_BINDING") == "true",

  # Password requirements
  min_password_length: parse_int.("MALACHI_MIN_PASSWORD_LEN", 12),
  require_strong_passwords: System.get_env("MALACHI_REQUIRE_STRONG_PASSWORDS") == "true",

  # Trusted proxy ranges (CIDR notation, comma-separated)
  trusted_proxy_ranges:
    (case System.get_env("MALACHI_TRUSTED_PROXY_RANGES") do
       nil ->
         []

       ranges_str ->
         ranges_str
         |> String.split(",")
         |> Enum.map(&String.trim/1)
         |> Enum.reject(&(&1 == ""))
     end)

# ============================================================
# Record search (Malachi.RecordScan.Limits)
# ============================================================
# What a record search on the console may cost a node: MALACHI_RECORD_SCAN_READ_BYTES_PER_SEC,
# _READERS, _SEARCHES, _SEARCHES_PER_USER, _RECORD_READS, _RECORD_READS_PER_USER, _REQUEST_BYTES and
# _REQUEST_MS. Each is a positive whole number; anything else stops the node at boot.
config :malachi, record_scan: Malachi.RecordScan.Limits.from_env(&System.get_env/1)

# ============================================================
# Atom & Memory Monitoring Configuration
# ============================================================
# Prevents atom table exhaustion and monitors system memory.
# Atom table in BEAM is never garbage collected (limit: 1,048,576).

config :malachi,
  # Atom table monitoring
  atom_check_interval_ms: parse_int.("MALACHI_ATOM_CHECK_INTERVAL", 60_000),
  atom_warning_threshold: parse_float.("MALACHI_ATOM_WARNING_THRESHOLD", 0.7),
  atom_critical_threshold: parse_float.("MALACHI_ATOM_CRITICAL_THRESHOLD", 0.9),

  # Memory monitoring
  memory_check_interval_ms: parse_int.("MALACHI_MEMORY_CHECK_INTERVAL", 30_000),
  gc_threshold_mb: parse_int.("MALACHI_GC_THRESHOLD_MB", 500),
  auto_gc_enabled: System.get_env("MALACHI_AUTO_GC") != "false"

# ============================================================
# Tracing (OpenTelemetry)
# ============================================================
# Off unless asked for, which is the whole reason `Tracer.with_span` is affordable on the produce and
# consume paths: with the sampler set to drop everything, a span costs a function call that decides not
# to record. Turning it on here rather than in config.exs is what lets a deployment enable it without a
# rebuild, which matters because the interesting time to trace is while something is wrong.
#
# MALACHI_TRACING_SAMPLE_RATIO trades detail for cost: 1.0 records every operation, which is what a
# local compose stack wants and what a busy production node does not.
if System.get_env("MALACHI_TRACING_ENABLED") == "true" do
  # The rule lives in Malachi.Config, not inline here, and for the reason that module's own moduledoc
  # gives: this file is skipped entirely under config_env() == :test, so a rule written inline cannot
  # be reached by the suite. `parse_float` above is deliberately lenient and cannot be trusted with
  # this one, which `sampling_ratio/1` explains.
  raw_ratio = System.get_env("MALACHI_TRACING_SAMPLE_RATIO")

  ratio =
    case Malachi.Config.sampling_ratio(raw_ratio) do
      {:ok, value} ->
        value

      :invalid ->
        IO.warn("""
        MALACHI_TRACING_SAMPLE_RATIO must be a number between 0.0 and 1.0, got #{inspect(raw_ratio)}.
        Falling back to 1.0 (sample everything).
        """)

        1.0
    end

  # 0.0 is left to the ratio sampler rather than shortcut to `:always_off`: under `:parent_based` a
  # ratio of zero still records the children of a span someone else decided to sample, which is the
  # useful reading of "start no traces of my own" in a distributed system.
  sampler =
    if ratio >= 1.0 do
      :always_on
    else
      {:parent_based, %{root: {:trace_id_ratio_based, ratio}}}
    end

  config :opentelemetry,
    sampler: sampler,
    # Batched rather than :simple: a span per produce on a hot path would otherwise export inline and
    # put the collector's latency on the request. (config/test.exs keeps :simple on purpose, so a test
    # can assert on a span without waiting for a batch to flush.)
    span_processor: :batch,
    traces_exporter: :otlp,
    resource: %{service: %{name: System.get_env("MALACHI_SERVICE_NAME") || "malachi"}}

  config :opentelemetry_exporter,
    # http_protobuf over the OTLP HTTP port rather than gRPC: one fewer moving part to misconfigure,
    # and every collector worth pointing at speaks it. Jaeger's all-in-one image listens on 4318.
    otlp_protocol: :http_protobuf,
    otlp_endpoint: System.get_env("MALACHI_OTLP_ENDPOINT") || "http://localhost:4318"
end

# ============================================================
# Production Security Warnings
# ============================================================
if actual_env == :prod do
  dashboard_auth_enabled = Application.get_env(:malachi, :dashboard_auth_enabled, true)

  if dashboard_auth_enabled do
    # Check if any users are configured
    has_users = default_users != []

    unless has_users do
      IO.warn("""

      ⚠️  SECURITY WARNING: Dashboard authentication is enabled but no users are configured!

      The dashboard will be inaccessible. Configure users via:

      Environment variable:
        export MALACHI_DEFAULT_USERS="admin:strong_password:admin"

      Or to disable authentication (NOT RECOMMENDED for production):
        export MALACHI_DASHBOARD_AUTH_ENABLED=false

      For more information, see the Security section in the README.
      """)
    end
  end
end
