defmodule Malachi.BrokerServer do
  @moduledoc """
  A `GenServer` that owns a `Malachi.Broker` (the control-plane router) and a local
  `Malachi.Cluster.ReplicationServer` (segment storage/replication), serializing concurrent
  access. It wires the broker's injected effect functions to the replication server:
  `produce` replicates through it and `read`/`read_consume` read segments from it.

  Writes are durable on return: by default each batch is fsynced on a quorum by the replication
  server before it commits, so there is no buffering. With group commit enabled (`:group_commit`,
  single-node rf=1), a produce instead buffers its batch and the client reply is deferred until the
  next time-based flush (~`:group_commit_interval_ms`), so many concurrent producers coalesce into
  one fsync; the reply is still returned only once the batch is durable. Under group commit the flush
  is also triggered early once `:group_commit_flush_max_records` are parked (so each fsync, and so each
  reply, stays bounded and a produce never waits long enough to time out), and beyond
  `:group_commit_max_inflight` parked records new produces are shed with `{:error, :overloaded}` rather
  than dropped. Either way `sync/1` is a no-op kept for API compatibility.

  On the replicated (non-group-commit) path the produce is NON-BLOCKING for this server's loop (the
  NorthGuard end-to-end pipelined shape): the loop plans the produce (routing, segment opening,
  optimistic offset commit), fires the replication dispatches as casts, parks the caller, and replies
  from the replication results, waking consumers only after every dispatch is quorum-durable. So the
  node accepts the next produce while earlier ones replicate, instead of one produce per replication
  round trip.

  The `Broker` (and the layers it composes) are pure immutable values; routing all mutations
  through this single process is what makes concurrent producers/consumers safe.

  Supersedes `Malachi.TopicServer`.
  """

  use GenServer

  require Logger
  require OpenTelemetry.Tracer, as: Tracer

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.Broker.Skip
  alias Malachi.BrokerServer.ConsumeIndex
  alias Malachi.BrokerServer.TtlDefaults
  alias Malachi.Cluster.BoundedFanout
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.DSRSM
  alias Malachi.Cluster.HashRing
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyStore
  alias Malachi.Cluster.ReplicatedDSRSM
  alias Malachi.Cluster.ReplicatedMetadata
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Cluster.ReplicaTracker
  alias Malachi.Cluster.RingBoot
  alias Malachi.Cluster.RingTopology
  alias Malachi.Cluster.VnodeRegistrations
  alias Malachi.Consumer.CoordinatorRouter
  alias Malachi.CrashReport
  alias Malachi.I18n
  alias Malachi.Log.Expiry
  alias Malachi.Metadata
  alias Malachi.Retention.SkipReporter
  alias Malachi.StreamWindow
  alias Malachi.Telemetry
  alias Malachi.UnexpectedMessage
  alias OpenTelemetry.Ctx

  @default_brokers_refresh_interval 1_000

  # Bounds the split/merge fence, a call that is waited on. The produce roll's fence is sent as a cast
  # instead: see `fence_and_seal/2` for why a waited-on network call belongs on one and not the other.
  @default_fence_timeout 1_000
  # Produce call timeout: must exceed every server-side completion path (replication no_quorum ~5s,
  # the async-produce safety timer at 6s, and before it up to 3s for the topic's policy, see
  # `Malachi.Cluster.PolicyStore.fetch_confirmed/2`), so callers get a real error reply, never a call exit.
  @produce_call_timeout 10_000
  # Safety net for an async produce whose replication result never arrives (e.g. the cast to a dead
  # primary was silently dropped): reply an error instead of leaving the caller to time out.
  @async_produce_timeout 6_000
  # How long a roll's fence may go unanswered before it is sent again, matching the heal coordinator's probe
  # timeout. A spurious resend is safe: the roll stays owed and a fence is idempotent, answering the same
  # numbers.
  @roll_fence_retry_ms 1_000

  # The bound on each answer this broker asks the data plane for: where an active range ends, from its
  # primary (`probe_ends/1`), and the read horizon of the ranges this node leads, from their replicas
  # (`probe_horizons/2`).
  @probe_timeout 250
  # How many end probes one pass keeps in flight (`probe_ends/1`). Their number grows with the node's active
  # ranges, and all of them at once queued a call per range in each primary's replication server on every
  # pass: past what that server finishes in a tick, its queue only grew, every probe missed its bound, and
  # the ranges a restart left unrecovered stayed that way (the suite's single-node restart test caught it
  # with the thousands of ranges the suite leaves behind). The cap makes a pass over many silent primaries
  # take ceil(n / 32) bounds, which is why the end probes run in a task of their own and not in the
  # reconcile's: a long pass of them delays only the next pass of them, never a metadata refresh.
  @probe_concurrency 32
  # How long the boot waits for the first pass of end probes before it serves its first call. Every range
  # answered by then is served at once; the rest refuse their reads until the pass lands
  # (`Malachi.Broker.seed_unrecovered_range/3`), however many silent primaries it is waiting on.
  @boot_probe_wait_ms 2 * @probe_timeout

  # A binding waits for its commit for at most 2 s inside this loop (`Malachi.Cluster.ReplicatedMetadata`),
  # so the caller waits a little longer than that plus a busy mailbox, and never less: a caller that gave
  # up first would exit while the answer it was waiting for is still on its way.
  @bind_call_timeout_ms 4_000
  # What one control plane read may cost the reconcile. The rule is the one already written beside
  # `safe_durable_end/3`: a remote call the reconcile makes must cost milliseconds, not ra's default
  # five seconds. It bounds the boot reconcile (which runs on this loop, before the first client call)
  # and each read the periodic reconcile task makes.
  @default_reconcile_read_timeout 1_000
  # How long the reconcile TASK may run before it is killed. Its reads are bounded by the above, but
  # bootstrapping a vnode reaches `:ra.start_cluster`, which waits up to its own timeout for each vnode,
  # so a pass over many vnodes can run far past any single read. Only one reconcile runs at a time, so a
  # task stuck there would hold up every later reconcile: this deadline is what bounds that, and logs it.
  @default_reconcile_deadline 30_000

  # --- client API ---

  @doc """
  How long the periodic reconcile task may run before it is killed, when `:reconcile_deadline_ms` is not
  given: the one source for every period that must not be shorter than a reconcile
  (`Malachi.Cluster.SplitCoordinator`'s mark tick).
  """
  @spec default_reconcile_deadline_ms() :: pos_integer()
  def default_reconcile_deadline_ms, do: @default_reconcile_deadline

  @doc """
  Starts a server whose segment storage is rooted at `directory`.

  ## Options
    * `:brokers` - references of the `Malachi.Cluster.ReplicationServer`s that segments are placed
      on. When given, this server uses them and does not start its own; when omitted, it starts a
      single local replication server rooted at `directory` (single-node default).
    * `:live_brokers` - a `(-> [broker])` (e.g. from membership); when given, the placement broker
      set is refreshed from it every `:brokers_refresh_interval` ms, so new segments land on
      currently-alive brokers. An empty result is ignored (the last non-empty set is kept), and so is
      a call that exits (the membership server is down); `:broker_attributes` likewise.
    * `:brokers_refresh_interval` - refresh period in ms (default 1000).
    * `:reconcile_read_timeout` - ms one control plane read made by the reconcile may take before the
      vnode counts as unreachable for that pass (default 1000). Deliberately far below ra's 5s.
    * `:reconcile_deadline_ms` - ms the periodic reconcile task may run before it is killed and the
      tick counted as degraded (default 30000). See `reconcile_now/2`.
    * `:fence_timeout` - ms a split's or a merge's store fence may take before the operation is
      refused (default 1000). The produce roll's fence is asynchronous and not bounded by this: see
      `fence_and_seal/2`.
    * `:metadata_cluster` - a Raft cluster name (atom). When given, the metadata is made
      authoritative via that `ra` cluster (mutations go through the log; reads come from a local
      cache); `ra` must already be running. When omitted, metadata is in memory and gone on a restart:
      only the data-plane sharding measurement mode (`MALACHI_DATA_SHARDS` > 1) and direct callers
      such as benchmarks run that way. A single node runs a one-member cluster.
    * `:metadata_nodes` - the nodes the metadata Raft cluster spans (default `[node()]`); several
      nodes make the control plane HA (the metadata survives losing a member).
    * `:replication_factor` - replicas per segment (default 1; clamped to the broker count).
    * `:group_commit` - when true, produce buffers its batch and defers the client reply to the next
      flush so concurrent producers coalesce into one fsync (default from app env; only active at
      rf=1). See the moduledoc.
    * `:group_commit_interval_ms` - group-commit flush period in ms (default 5, or app env).
    * `:group_commit_flush_max_records` - flush eagerly once this many records are parked, bounding the
      per-flush fsync (default 8000, or app env).
    * `:group_commit_max_inflight` - past this many parked records, shed produces with `:overloaded`
      instead of dropping the connection (default 200000, or app env).
    * `:segment_max_bytes` - byte threshold at which the active segment asks to roll.
    * `:skip_reporter` - the `Malachi.Retention.SkipReporter` that consume streams and `fetch_range`
      report skipped data to. Defaults to `Malachi.Retention.SkipReporter.name_for/1` of `:name` (nil, so no reporting,
      for an unnamed server).
    * `:policy_reader` - `(policy_name -> {:ok, policy | nil} | {:error, reason})`, how the default TTL of a
      topic's storage policy is read (default `&Malachi.Cluster.PolicyStore.fetch_confirmed/1`). Runs in a
      task. `nil` must mean that nothing defines the name, not that this node has not heard of it.
    * `:clock` - the wall clock in epoch ms that stamps and judges message expiry (default
      `&Malachi.Log.Expiry.now_ms/0`).
    * remaining options are forwarded to a started `Malachi.Cluster.ReplicationServer` (segment log
      options such as `:max_bytes`, `:flush_bytes`, `:index_interval`); ignored with `:brokers`.
    * standard `GenServer` options (`:name`, etc.) are honored.
  """
  @spec start_link(Path.t(), keyword()) :: GenServer.on_start()
  def start_link(directory, opts \\ []) do
    {gen_server_opts, broker_opts} =
      Keyword.split(opts, [:name, :timeout, :debug, :spawn_opt, :hibernate_after])

    broker_opts = Keyword.put_new(broker_opts, :skip_reporter, SkipReporter.name_for(gen_server_opts[:name]))
    GenServer.start_link(__MODULE__, {directory, broker_opts}, gen_server_opts)
  end

  @doc "Creates a topic (and its root range); returns `{:ok, root_range_id}` or an error."
  @spec create_topic(GenServer.server(), Malachi.Metadata.topic_name(), non_neg_integer()) :: term()
  def create_topic(server, name, keyspace_bits),
    do: GenServer.call(server, {:create_topic, name, keyspace_bits})

  @doc "Binds `topic` to a policy name, or detaches it with `nil` (`Malachi.Broker.bind_topic_policy/3`)."
  @spec bind_topic_policy(GenServer.server(), Malachi.Metadata.topic_name(), Malachi.Metadata.policy_name() | nil) ::
          :ok | {:error, term()}
  def bind_topic_policy(server, topic, policy_name),
    do: GenServer.call(server, {:bind_topic_policy, topic, policy_name}, @bind_call_timeout_ms)

  @doc "The compare-and-set binding (`Malachi.Broker.bind_topic_policy/4`)."
  @spec bind_topic_policy(
          GenServer.server(),
          Malachi.Metadata.topic_name(),
          Malachi.Metadata.policy_name() | nil,
          Malachi.Metadata.binding()
        ) :: :ok | {:error, term()}
  def bind_topic_policy(server, topic, policy_name, expected),
    do: GenServer.call(server, {:bind_topic_policy, topic, policy_name, expected}, @bind_call_timeout_ms)

  @doc """
  Purges `topic` up to `point` (#198, `Malachi.Broker.purge/3`): moves the logical start of the ranges
  the point covers, in one command. `{:ok, %{range_id => {from, to}}}`, `{:ok, %{}}` when the point moves
  nothing, or a refusal; `{:error, :metadata_unavailable}` while this node has not yet heard from the
  topic's vnode, since resolving the point from an empty placeholder would find no range to move.

  `before_submit` is called with the plan, inside this server, before the command is submitted
  (`Malachi.Broker.purge/4`); it must not block.

  The request carries the caller's deadline. A request still queued behind other work when its caller
  gave up is refused with `{:error, :timeout}` without being planned or submitted: a caller that was
  answered `timeout` while the purge waited in the queue never sees it commit later.
  """
  @spec purge(GenServer.server(), Malachi.Metadata.topic_name(), Broker.purge_point(), (map() -> any())) ::
          {:ok, %{Malachi.Metadata.range_id() => {non_neg_integer(), non_neg_integer()}}} | {:error, term()}
  def purge(server, topic, point, before_submit \\ fn _plan -> :ok end) do
    deadline = System.monotonic_time(:millisecond) + @bind_call_timeout_ms
    GenServer.call(server, {:purge, topic, point, before_submit, deadline}, @bind_call_timeout_ms)
  end

  @doc """
  The policy name `topic` is bound to (`nil` for none), `{:error, :no_such_topic}`, or
  `{:error, :metadata_unavailable}` while this node has not yet heard from the topic's vnode.
  """
  @spec topic_policy_name(GenServer.server(), Malachi.Metadata.topic_name()) ::
          {:ok, Malachi.Metadata.policy_name() | nil} | {:error, :no_such_topic | :metadata_unavailable}
  def topic_policy_name(server, topic), do: GenServer.call(server, {:topic_policy_name, topic})

  @doc """
  What judging the backlog of the topics bound to the given policies takes (`Malachi.Metadata.backlog_views/2`), as
  this node's view of the control plane has it, each with how old that view is (`age_ms`): a refresh that fails
  leaves the last one in place, so the caller decides how old is too old. A topic whose vnode this node has
  not heard from yet is not in it, like one bound to none of them.
  """
  @spec backlog_views(GenServer.server(), %{Malachi.Metadata.policy_name() => [Malachi.Metadata.group()]}) ::
          [Malachi.Metadata.backlog_view()]
  def backlog_views(server, groups_by_policy), do: GenServer.call(server, {:backlog_views, groups_by_policy})

  @doc """
  Where each range this node leads ends for its readers, for the topics some consumer group committed on
  (`Malachi.Broker.range_ends/2`). A range that is not in it is led elsewhere, or is one this node knows nothing of.
  """
  @spec range_ends(GenServer.server(), timeout()) :: %{
          Malachi.Metadata.range_id() => non_neg_integer() | :unknown
        }
  def range_ends(server, timeout \\ 5_000), do: GenServer.call(server, :range_ends, timeout)

  @doc """
  Those of `groups` that have neither joined nor committed on `topic` (`Malachi.Broker.unknown_groups/3`), as
  this node's view of the control plane has it, or `{:error, :metadata_unavailable}` while this node has not
  yet heard from the topic's vnode.
  """
  @spec unknown_groups(GenServer.server(), Malachi.Metadata.topic_name(), [Malachi.Metadata.group()]) ::
          {:ok, [Malachi.Metadata.group()]} | {:error, :metadata_unavailable}
  def unknown_groups(_server, _topic, []), do: {:ok, []}
  def unknown_groups(server, topic, groups), do: GenServer.call(server, {:unknown_groups, topic, groups})

  @doc """
  Places a legal hold on `topic` or releases it with `nil` (#307, `Malachi.Broker.set_topic_hold/3`).
  """
  @spec set_topic_hold(GenServer.server(), Malachi.Metadata.topic_name(), Malachi.Metadata.hold_request()) ::
          :ok | {:error, term()}
  def set_topic_hold(server, topic, request),
    do: GenServer.call(server, {:set_topic_hold, topic, request}, @bind_call_timeout_ms)

  @doc """
  The legal hold on `topic` (`nil` for none), `{:error, :no_such_topic}`, or `{:error, :metadata_unavailable}`
  while this node has not yet heard from the topic's vnode.
  """
  @spec legal_hold(GenServer.server(), Malachi.Metadata.topic_name()) ::
          {:ok, Malachi.Metadata.legal_hold() | nil} | {:error, :no_such_topic | :metadata_unavailable}
  def legal_hold(server, topic), do: GenServer.call(server, {:legal_hold, topic})

  @doc """
  How often a broker tries to read the control plane again, in milliseconds, when nothing configures it: how long a
  node may go on answering from the view it has after a change made through another one.
  """
  @spec default_brokers_refresh_interval_ms() :: pos_integer()
  def default_brokers_refresh_interval_ms, do: @default_brokers_refresh_interval

  @doc """
  Deletes the topic `topic` whose root range is `root_seq` from the control plane (`Malachi.Broker.delete_topic/3`); a
  held topic is refused, and so is another topic of that name.

  The request carries the caller's deadline, as `purge/4` does: one still queued when its caller gave up is refused
  without being submitted, so a delete that was answered `timeout` while it waited here never happens later.
  """
  @spec delete_topic(GenServer.server(), Malachi.Metadata.topic_name(), non_neg_integer()) :: :ok | {:error, term()}
  def delete_topic(server, topic, root_seq) do
    deadline = System.monotonic_time(:millisecond) + @bind_call_timeout_ms
    GenServer.call(server, {:delete_topic, topic, root_seq, deadline}, @bind_call_timeout_ms)
  end

  @doc "The topics bound to the policy `name`, sorted."
  @spec topics_bound_to(GenServer.server(), Malachi.Metadata.policy_name()) :: [Malachi.Metadata.topic_name()]
  def topics_bound_to(server, name), do: GenServer.call(server, {:topics_bound_to, name})

  # How much longer than its own wait a `fetch_range/4` call waits for the broker to answer it.
  @fetch_range_margin_ms 5_000

  @doc """
  Opens a producer stream on `range_id` for `pid` (`Malachi.ProducerStreams`): `{:ok, token, segment_id,
  broker}` when this node leads the range's active segment (opened now if the range has none), `broker`
  being this server's pid, the process whose index holds the stream; `{:moved, reason,
  targets}` when the stream belongs elsewhere (the segment is led by another node, or the range was
  retired), or `{:error, reason}`. The token closes the stream and names it in `{:stream_moved, token,
  reason, targets}`, which the broker sends `pid` when the range moves on.
  """
  @spec open_stream(GenServer.server(), Metadata.range_id(), pid()) ::
          {:ok, reference(), Metadata.segment_id(), pid()} | {:moved, atom(), list()} | {:error, term()}
  def open_stream(server, range_id, pid \\ self()), do: GenServer.call(server, {:open_stream, range_id, pid})

  @doc "Closes the producer or consume stream `token` names. Idempotent."
  @spec close_stream(GenServer.server(), reference()) :: :ok
  def close_stream(server, token), do: GenServer.call(server, {:close_stream, token})

  @doc """
  Opens a consume stream on `range_id` for `pid` (`Malachi.ConsumeStreams`), from `start` (resolved by
  `Malachi.Broker.consume_start/3`). Served where the range is read: where its active segment is led, or
  on any node while it has none (opening never places one): `{:ok, token, position, broker}` here,
  `{:moved, reason, targets}` when it belongs elsewhere, or `{:error, reason}`.

  The broker reads nothing for the stream: it hands the connection a `Malachi.Broker.ReadView` of the
  range in `{:consume_wake, token, view, skip_reporter}`, at once and then each time the range grows past
  the end the connection said it had read to (`arm_consume/3`), and the connection reads and pushes. A
  wake whose view would differ from the last one handed only in the range's end carries
  `{:unchanged, durable_end}` in its place (`Malachi.Broker.view_epoch/1`). When
  the range moves on it is sent `{:stream_moved, token, reason, targets}`, as a producer stream is.
  """
  @spec open_consume(GenServer.server(), Metadata.range_id(), term(), pid()) ::
          {:ok, reference(), {non_neg_integer(), non_neg_integer()}, pid()}
          | {:moved, atom(), list()}
          | {:error, term()}
  def open_consume(server, range_id, start, pid \\ self()),
    do: GenServer.call(server, {:open_consume, range_id, start, pid})

  @doc """
  The consume stream `token` read its range up to `seen_end` (the durable end of the last view it was
  handed) and waits for more: it is woken once the range's durable records end past that.
  """
  @spec arm_consume(GenServer.server(), reference(), non_neg_integer()) :: :ok
  def arm_consume(server, token, seen_end), do: GenServer.cast(server, {:arm_consume, token, seen_end})

  @doc "Hands the consume stream `token` the broker's view of its range at once, in place of the one it held (after a read that failed)."
  @spec refresh_consume(GenServer.server(), reference()) :: :ok
  def refresh_consume(server, token), do: GenServer.cast(server, {:refresh_consume, token})

  @doc """
  `Malachi.Broker.scan_view/2` of `topic` on this frontend, for a record search to read through outside
  the broker's loop: `{:ok, view}`, `{:error, :no_such_topic}`, or `{:error, :metadata_unavailable}` while
  this frontend has not heard from the control plane that holds the topic.
  """
  @spec scan_view(GenServer.server(), Metadata.topic_name(), timeout()) ::
          {:ok, ReadView.t()} | {:error, :no_such_topic | :metadata_unavailable}
  def scan_view(server, topic, timeout \\ 5_000), do: GenServer.call(server, {:scan_view, topic}, timeout)

  @doc """
  The read of one page of `range_id` from `start` (`fetch_range`, wire key 40), served where the range is
  read, as `open_consume/4` is: `{:ok, position, view, skip_reporter}` once the range holds records past
  `position`, or after `wait_ms` without any (the read then finds none), for the caller to read through
  `view`. `{:moved, reason, targets}` or `{:error, reason}` as `open_consume/4` answers.
  """
  @spec fetch_range(GenServer.server(), Metadata.range_id(), term(), non_neg_integer()) ::
          {:ok, {non_neg_integer(), non_neg_integer()}, ReadView.t(), atom() | pid() | nil}
          | {:moved, atom(), list()}
          | {:error, term()}
  def fetch_range(server, range_id, start, wait_ms),
    do: GenServer.call(server, {:fetch_range, range_id, start, wait_ms}, wait_ms + @fetch_range_margin_ms)

  @doc """
  Sends an append of a producer stream without waiting for it, under `label`, adding the request to
  `reqids` (`:gen_server.send_request/4`); the broker's span of it is a child of the span in `ctx`. Its
  answer, `{produce_reply, scale}` with `scale` the share of the stream's window the range's load leaves,
  arrives as a message `:gen_server.check_response/3` reads.

  The append is written as one append into one segment this node leads, or not at all. One that would go
  to a segment led by another node (the range's segment sealed and its successor was placed elsewhere, or a
  failover moved it), or whose records go to more than one range (a split or merge retired the range), is
  answered `{:error, :not_primary}` before anything of it is planned, and `{:error, {:sealed,
  end_offset}}` when the seal refused it after it was sent and its successor is led elsewhere. Either
  answer means nothing of the append was stored, and the stream is told where its range went
  (`{:stream_moved, ...}`).
  """
  @spec send_stream_produce(
          GenServer.server(),
          Malachi.Metadata.range_id(),
          [Malachi.Log.Record.t()],
          term(),
          :gen_server.request_id_collection(),
          :otel_ctx.t()
        ) ::
          :gen_server.request_id_collection()
  def send_stream_produce(server, range_id, records, label, reqids, ctx),
    do: :gen_server.send_request(server, {:stream_produce, range_id, records, ctx}, label, reqids)

  @doc """
  The append of `send_stream_produce/6`, sent without a stream and waited for up to `timeout` ms: `{:ok, placements}`,
  its refusal, or `{:error, {:no_answer, why}}` when the broker did not answer, which says nothing of whether the
  records were stored. The exit's own text holds the request, records included, so only its kind is returned. As with
  `produce/3`, whoever puts a client's records in here must ask the topic's backlog quota first.
  """
  @spec append(GenServer.server(), Malachi.Metadata.range_id(), [Malachi.Log.Record.t()], timeout()) ::
          {:ok, %{Malachi.Metadata.range_id() => {non_neg_integer(), non_neg_integer()}}} | {:error, term()}
  def append(server, range_id, records, timeout \\ @produce_call_timeout) do
    {reply, _scale} = GenServer.call(server, {:stream_produce, range_id, records, Ctx.get_current()}, timeout)
    reply
  catch
    :exit, {reason, _call} when reason in [:timeout, :noproc] -> {:error, {:no_answer, reason}}
    :exit, {{:nodedown, _node}, _call} -> {:error, {:no_answer, :nodedown}}
    :exit, _reason -> {:error, {:no_answer, :crashed}}
  end

  @doc """
  Routes, replicates and commits records; returns `{:ok, placements}` or an error. The in-process produce
  of a whole topic: from any node, each range's records are planned into its active segment wherever that
  segment is led, unlike a producer stream's append (`send_stream_produce/6`), which is refused with
  `:not_primary` when it cannot be written as one append into one segment its node leads. A record written
  through a node that does not lead its segment is readable where the range is read once its segment seals
  or that node answers a later produce on the range (`Malachi.Broker.durable_end/2`).

  Nothing outside this node reaches it, and it does not ask for the topic's backlog quota
  (`Malachi.Retention.BacklogQuota`), which `Malachi.ProducerStreams` asks before every append: a caller that
  puts a client's records in here must ask it too.

  A record with a lifetime, its own or its topic's, is stored with the expiry this broker gives it
  (`Malachi.Log.Expiry`). `{:error, :invalid_ttl}` refuses records whose `malachi-ttl-ms` is not a lifetime, and
  `{:error, :policy_unavailable}`, which a caller retries, a produce to a topic whose policy this node has never
  managed to read.
  """
  @spec produce(GenServer.server(), Malachi.Metadata.topic_name(), [Malachi.Log.Record.t()]) ::
          {:ok, %{Malachi.Metadata.range_id() => {non_neg_integer(), non_neg_integer()}}}
          | {:error, term()}
  def produce(server, topic, records) do
    # Carry the caller's trace context into the broker process so the server-side work becomes a child
    # of the caller's span (cross-process propagation, O5b).
    # The timeout leaves room for the server-side completion paths (replication no_quorum at ~5s and
    # the async-produce safety timer) to reply with a real error before the call ever exits.
    GenServer.call(server, {:produce, topic, records, Ctx.get_current()}, @produce_call_timeout)
  end

  @doc "Reads up to `max_records` committed records from a range, starting at `offset`."
  @spec read(GenServer.server(), Malachi.Metadata.range_id(), non_neg_integer(), pos_integer()) ::
          {:ok, [Malachi.Log.Record.t()]} | :eof | {:error, term()}
  def read(server, range_id, offset, max_records),
    do: GenServer.call(server, {:read, range_id, offset, max_records})

  @doc "Reads one cross-epoch consume page of a range, tailing the active range (see `Malachi.Broker.read_consume/5`)."
  @spec read_consume(GenServer.server(), Malachi.Metadata.range_id(), Broker.consume_cursor(), pos_integer()) ::
          {:ok, [Malachi.Log.Record.t()], Broker.consume_cursor(), [Skip.t()]} | {:error, term()}
  def read_consume(server, range_id, cursor, max_records),
    do: GenServer.call(server, {:read_consume, range_id, cursor, max_records})

  @doc """
  Whether this broker has read every metadata vnode at least once since boot. Until it has, a topic
  whose vnode is still silent is represented by an empty placeholder in the local cache, and every read
  of it answers a page with no records: durable data reported as a drained topic. A node in that state
  can accept connections and pass `/health` while being unable to answer a single read honestly.
  """
  @spec metadata_ready?(GenServer.server(), timeout()) :: boolean()
  def metadata_ready?(server, timeout \\ 1_000), do: GenServer.call(server, :metadata_ready?, timeout)

  @typedoc """
  What a broker says of itself: `:metadata`, `:local` with no control plane to read, `:unread` while some vnode was
  never read, or `{:read, age_ms}` with how long ago the one read longest ago was; and whether the brokers it knows
  alive are too few for a new segment (`Malachi.Broker.below_replica_floor?/2`).
  """
  @type standing :: %{metadata: :local | :unread | {:read, non_neg_integer()}, below_replica_floor: boolean()}

  @doc "What this broker says of itself, from its state alone (`t:standing/0`). It exits when the broker does not answer."
  @spec standing(GenServer.server(), timeout()) :: standing()
  def standing(server, timeout \\ 5_000), do: GenServer.call(server, :standing, timeout)

  @doc """
  Runs one control plane reconcile **synchronously** and returns once its result has been applied.

  The periodic reconcile runs off this server's loop (see the `:reconcile` clauses), so sending
  `:reconcile` and waiting for the server to answer anything no longer proves the pass landed. This
  is the barrier that does. It is bounded the same way the boot reconcile is, by
  `:reconcile_read_timeout` per read, so it cannot hold the loop for ra's five seconds either.

  Same shape as `Malachi.Cluster.LeaseReconciler.reconcile_now/1` and
  `Malachi.Cluster.AutoRebalancer.reconcile_now/1`. A server with in-memory metadata has nothing to
  reconcile and answers `:ok` at once.
  """
  @spec reconcile_now(GenServer.server(), timeout()) :: :ok
  def reconcile_now(server, timeout \\ 10_000), do: GenServer.call(server, :reconcile_now, timeout)

  @doc "No-op: writes are already durable on return. Kept for API compatibility."
  @spec sync(GenServer.server()) :: :ok
  def sync(server), do: GenServer.call(server, :sync)

  @doc "Splits a range; returns `{:ok, left_id, right_id}` or an error."
  @spec split_range(GenServer.server(), Malachi.Metadata.range_id()) ::
          {:ok, Malachi.Metadata.range_id(), Malachi.Metadata.range_id()} | {:error, term()}
  def split_range(server, range_id), do: GenServer.call(server, {:split_range, range_id})

  @doc "Merges two buddy ranges; returns `{:ok, child_id}` or an error."
  @spec merge_ranges(GenServer.server(), Malachi.Metadata.range_id(), Malachi.Metadata.range_id()) ::
          {:ok, Malachi.Metadata.range_id()} | {:error, term()}
  def merge_ranges(server, range_id_a, range_id_b),
    do: GenServer.call(server, {:merge_ranges, range_id_a, range_id_b})

  @doc "The ids of a topic's active ranges."
  @spec active_range_ids(GenServer.server(), Malachi.Metadata.topic_name()) :: [Malachi.Metadata.range_id()]
  def active_range_ids(server, topic), do: GenServer.call(server, {:active_range_ids, topic})

  @doc "Removes a sealed segment from the control plane (retention); returns the control-plane reply."
  @spec delete_segment(GenServer.server(), Malachi.Metadata.segment_id(), Malachi.Cluster.Retention.cause()) :: term()
  def delete_segment(server, segment_id, cause \\ :retention),
    do: GenServer.call(server, {:delete_segment, segment_id, cause})

  @doc "The current control-plane metadata (e.g. for a healing coordinator to inspect)."
  @spec metadata(GenServer.server()) :: Malachi.Metadata.t()
  def metadata(server), do: GenServer.call(server, :metadata)

  @doc "The segments of `ids` the control plane knows (`Malachi.Broker.segments_named/2`), copying no other."
  @spec segments_named(GenServer.server(), [Malachi.Metadata.segment_id()]) :: [Malachi.Metadata.segment_meta()]
  def segments_named(server, ids), do: GenServer.call(server, {:segments_named, ids})

  @doc """
  What changed in the metadata since the version `since`, which an earlier call answered: the version of now, and the
  changes to apply (`Malachi.Cluster.DSRSM.apply_changes/2`), `nil` when there are none. From any other `since`, the
  whole of it, to apply over nothing. For one reader that asks again and again (`Malachi.Console.MetadataMirror`): the
  server remembers the last answer alone.
  """
  @spec metadata_changes(GenServer.server(), reference() | nil, timeout()) ::
          {reference(), {:from_nothing, DSRSM.changes()} | {:from_last, DSRSM.changes() | nil}}
  def metadata_changes(server, since, timeout), do: GenServer.call(server, {:metadata_changes, since}, timeout)

  @doc """
  The failure domain policy placements are held to (`Malachi.Broker.failure_domains/1`), a few fields read from
  the state, so a reader counts the violations over its own copy of the metadata instead of here.
  """
  @spec failure_domains(GenServer.server(), timeout()) :: Broker.failure_domains() | nil
  def failure_domains(server, timeout \\ 5_000), do: GenServer.call(server, :failure_domains, timeout)

  @doc """
  The `Malachi.Cluster.ReplicationServer` this broker owns, or `nil` when it was given an external
  broker set (the clustered shape, where the replication server is supervised and named separately).

  A single-node broker starts its own, unnamed, so this is the only way to name it as a replica: the
  integrity scrub needs it to tell which stored segments are its own. Ask per use rather than caching
  it, since a broker restart replaces the process.
  """
  @spec replication_ref(GenServer.server()) :: pid() | nil
  def replication_ref(server), do: GenServer.call(server, :replication_ref)

  @doc """
  The per-topic overview (`Malachi.Metadata.overview/1`). The answer holds no range or segment, so it stays small as
  segments grow.
  """
  @spec topics_overview(GenServer.server()) :: [map()]
  def topics_overview(server), do: GenServer.call(server, :topics_overview)

  @doc """
  Asks this broker to seal the given active segments (`Malachi.Cluster.SegmentRoll.due/5`, from the
  retention sweep) and sends their fences. A cast: each roll goes through the same owed-roll entry and
  asynchronous fence as a size roll (`Malachi.Broker.request_rolls/2`), so a roll already owed is not
  owed twice, and the seal is recorded when the fence answers.
  """
  @spec request_rolls(GenServer.server(), [Malachi.Metadata.segment_meta()]) :: :ok
  def request_rolls(server, segments), do: GenServer.cast(server, {:request_rolls, segments})

  @doc """
  Applies `:set_segment_replicas` healing commands to the control plane, and answers `:ok`, or the first
  error the control plane gave back for them (see `Malachi.Broker.apply_heal_reply/2`).
  """
  @spec apply_heal(GenServer.server(), [Malachi.Metadata.command()]) :: :ok | {:error, term()}
  def apply_heal(server, commands), do: GenServer.call(server, {:apply_heal, commands})

  @doc """
  A group member's commit taken at `generation` (`Malachi.Broker.commit_offset/5`): `:ok`, or `{:error,
  :stale_generation}` when a range in it was already committed at a higher generation.
  """
  @spec commit_offset(
          GenServer.server(),
          Malachi.Metadata.group(),
          Malachi.Metadata.topic_name(),
          Malachi.Metadata.offsets(),
          non_neg_integer()
        ) :: term()
  def commit_offset(server, group, topic, offsets, generation),
    do: GenServer.call(server, {:commit_offset, group, topic, offsets, generation})

  @doc """
  A group member's commit of positions as clients send them back, each with the range whose read issued
  it (`Malachi.Broker.commit_positions/5`): `{:error, :invalid_position}` when one does not name a place in
  its range's history (`Malachi.Broker.position_lineage/4`), else what `commit_offset/5` answers.
  """
  @spec commit_positions(
          GenServer.server(),
          Malachi.Metadata.group(),
          Malachi.Metadata.topic_name(),
          %{Malachi.Metadata.range_id() => Broker.issued_position()},
          non_neg_integer()
        ) :: term()
  def commit_positions(server, group, topic, positions, generation),
    do: GenServer.call(server, {:commit_positions, group, topic, positions, generation})

  @doc "Opens consumer `group` of `topic` for a group coordinator: `{:ok, epoch}` (`Malachi.Broker.open_group/3`)."
  @spec open_group(GenServer.server(), Malachi.Metadata.group(), Malachi.Metadata.topic_name()) :: term()
  def open_group(server, group, topic), do: GenServer.call(server, {:open_group, group, topic})

  @doc "Stops the server (and its replication storage)."
  @spec stop(GenServer.server()) :: :ok
  def stop(server), do: GenServer.stop(server)

  # --- server callbacks ---

  # One replica read made inside this server's loop, bounded far below the default five seconds (REVIEW.md): a read
  # that cannot be answered within it is unreachable. It applies to every read this server makes, active segments
  # included. A sealed read asks the next replica when its head does not answer (see `Broker.read/5`); an active
  # segment has no other replica, so a slow primary there answers unreachable where a five-second bound would wait.
  # Each read is bounded, but a consume reads several ranges in one call, and a sealed range can ask several replicas
  # in turn, so the whole consume has no time bound of its own. That is a known gap, tracked as a follow-up.
  @replica_read_timeout 1_000

  defp read_replica(ref, segment_id, offset, max_records),
    do: ReplicationServer.read(ref, segment_id, offset, max_records, @replica_read_timeout)

  @impl true
  def init({directory, opts}) do
    {segment_max_bytes, opts} = Keyword.pop(opts, :segment_max_bytes)
    {replication_factor, opts} = Keyword.pop(opts, :replication_factor, 1)
    {group_commit_flag, opts} = Keyword.pop(opts, :group_commit, Application.get_env(:malachi, :group_commit, false))

    {gc_interval, opts} =
      Keyword.pop(opts, :group_commit_interval_ms, Application.get_env(:malachi, :group_commit_interval_ms, 5))

    {flush_max_records, opts} =
      Keyword.pop(
        opts,
        :group_commit_flush_max_records,
        Application.get_env(:malachi, :group_commit_flush_max_records, 8_000)
      )

    {max_inflight_records, opts} =
      Keyword.pop(opts, :group_commit_max_inflight, Application.get_env(:malachi, :group_commit_max_inflight, 200_000))

    {stream_inflight_soft, opts} =
      Keyword.pop(opts, :stream_inflight_soft, StreamWindow.inflight_soft())

    {stream_inflight_hard, opts} =
      Keyword.pop(opts, :stream_inflight_hard, StreamWindow.inflight_hard())

    {live_brokers, opts} = Keyword.pop(opts, :live_brokers)
    {broker_attributes, opts} = Keyword.pop(opts, :broker_attributes)
    {spread_by, opts} = Keyword.pop(opts, :spread_by)
    {min_domains, opts} = Keyword.pop(opts, :min_domains)
    {placement_policy, opts} = Keyword.pop(opts, :placement_policy)
    {refresh_interval, opts} = Keyword.pop(opts, :brokers_refresh_interval, @default_brokers_refresh_interval)
    {fence_timeout, opts} = Keyword.pop(opts, :fence_timeout, @default_fence_timeout)
    {read_timeout, opts} = Keyword.pop(opts, :reconcile_read_timeout, @default_reconcile_read_timeout)
    {reconcile_deadline, opts} = Keyword.pop(opts, :reconcile_deadline_ms, @default_reconcile_deadline)
    {metadata_cluster, opts} = Keyword.pop(opts, :metadata_cluster)
    {metadata_nodes, opts} = Keyword.pop(opts, :metadata_nodes, [node()])
    {metadata_vnodes, opts} = Keyword.pop(opts, :metadata_vnodes)
    {bootstrap_orchestrator, opts} = Keyword.pop(opts, :bootstrap_orchestrator, fn -> true end)
    {bootstrap_gate, opts} = pop_bootstrap_gate(opts)
    {skip_reporter, opts} = Keyword.pop(opts, :skip_reporter)
    {policy_reader, opts} = Keyword.pop(opts, :policy_reader, &PolicyStore.fetch_confirmed/1)
    {clock, opts} = Keyword.pop(opts, :clock, &Expiry.now_ms/0)
    {external_brokers, log_opts} = Keyword.pop(opts, :brokers)

    # With an external broker set we use it as-is; otherwise we own a single local store.
    {owned_replication, brokers} =
      case external_brokers do
        nil ->
          {:ok, replication} = ReplicationServer.start_link([directory: directory] ++ log_opts)
          {replication, [replication]}

        list ->
          {nil, list}
      end

    {broker_opts, metadata_refresh, bootstrap} =
      [brokers: brokers, replication_factor: replication_factor, clock: clock]
      |> maybe_put(:segment_max_bytes, segment_max_bytes)
      |> maybe_put(:spread_by, spread_by)
      |> maybe_put(:min_domains, min_domains)
      |> maybe_put(:placement_policy, placement_policy)
      |> Keyword.put(
        :segment_format,
        Keyword.get(opts, :segment_format, &flagged_segment_format/0)
      )
      |> with_metadata_authority(
        metadata_cluster,
        metadata_nodes,
        metadata_vnodes,
        bootstrap_orchestrator,
        read_timeout
      )

    bootstrap = if bootstrap, do: Map.merge(bootstrap, bootstrap_gate), else: nil

    {:ok, broker} = Broker.open(broker_opts)

    # Only a replicated control plane re-seeds this cache from a read, so only it can undo a local
    # write by installing one; in-memory metadata never replaces itself.
    broker = if metadata_refresh, do: Broker.journal(broker), else: broker

    # With authoritative (ra-backed) metadata, the topics/ranges/segments survive a restart, but the
    # in-memory offsets and segment_seq maps do not: without recovery, every read of pre-restart data
    # clamps to :eof at offset 0 (durable data unreadable, the failure the chaos harness caught).
    # No range's end is asked for here: every active range starts unrecovered, refusing reads until a pass
    # of end probes learns its end (`Malachi.Broker.seed_unrecovered_range/3`). `handle_continue/2` starts
    # the first pass, in a task of its own (`start_range_probes/1`), and waits for it at most
    # `@boot_probe_wait_ms` before the first client call is served, never one range at a time in here (#283).
    # In-memory metadata (nil refresh) has nothing to recover from because it does not survive the restart
    # at all, which is why only the data-plane sharding measurement mode still runs that way: a single node
    # runs a one-member cluster (`Malachi.Config.log_cluster/2`).
    broker = if metadata_refresh, do: recover_range_state(broker, %{}, :unrecovered), else: broker

    state = %{
      broker: broker,
      replication: owned_replication,
      live_brokers: live_brokers,
      broker_attributes: broker_attributes,
      refresh_interval: refresh_interval,
      fence_timeout: fence_timeout,
      # What one control plane read may cost the reconcile, and how long the reconcile task may run
      # before it is killed. See the attributes they default from.
      reconcile_read_timeout: read_timeout,
      reconcile_deadline: reconcile_deadline,
      # The reconcile task currently in flight (`%{ref, pid, generation, timer}`), or nil. At most one
      # runs at a time: a tick that finds one still running counts itself degraded and starts none, so
      # a slow control plane cannot make the tasks pile up.
      reconcile_task: nil,
      # Bumped by `:adopt_topology`. A task carries the generation it was started with, and a result
      # from an older one is dropped: applying it would reinstate the ring from before the split and
      # keep it until the next tick managed to read.
      reconcile_generation: 0,
      # One slot for the ref of the last task a deadline gave up on. The task is killed, but its reply
      # may already have been in the mailbox, and a reply with no clause is a counted drop rather than
      # a crash (`Malachi.UnexpectedMessage`). One slot suffices: only one task is ever in flight.
      abandoned_ref: nil,
      # The pass of data-plane probes in flight (`%{ref, pid}`), or nil: where active ranges end, then the
      # read horizons of the ranges this node leads. Separate from the reconcile task, which reads the
      # control plane: its length grows with the silent primaries (see `@probe_concurrency`), and a
      # reconcile that carried it would outlive its deadline and lose its metadata refresh with it. At most
      # one runs at a time, and it needs no deadline of its own: every call it makes is bounded.
      range_probe: nil,
      # Re-seeds the local metadata cache from the authoritative ra clusters (fills vnodes not yet ready
      # at boot; picks up writes made through other nodes). `nil` for in-memory metadata. Run by
      # `run_reconcile/3` and applied by `apply_reconcile/2`.
      metadata_refresh: metadata_refresh,
      # When this broker last read each metadata vnode, in monotonic ms (see `vnodes_read_at/4`). Empty
      # at boot even when the boot snapshot succeeded: the reconcile that follows `init` fills it, and
      # treating the boot snapshot as authoritative would mean trusting a snapshot taken before the ra
      # clusters were necessarily up. Meaningless without `metadata_refresh` (in-memory metadata is
      # already local truth), which is why `metadata_ready?/2` checks that first.
      vnodes_read_at: %{},
      # Sharded control plane only: `%{orchestrator?: (-> boolean), vnodes: [{id, token, nodes}],
      # replicated: ReplicatedDSRSM.t(), formed: MapSet.t() | :unknown, universe: (-> [node] | :unknown),
      # probe: probe | nil, warned: MapSet.t()}`. The reconcile loop uses it to bootstrap missing vnodes
      # while this node is the leader (see `bootstrap_missing_vnodes/2`). `nil` otherwise. `vnodes`,
      # `replicated` and `formed` follow the ring this node adopted last (see `adopt_bootstrap/3`), not the
      # one it booted with; `warned` is what the last applied pass logged, so a reason is logged once.
      bootstrap: bootstrap,
      # Where a consume stream or a `fetch_range` reports the data it moved its reader past (handed to it
      # with each view, see `wake_ranges/2`); nil = nowhere.
      skip_reporter: skip_reporter,
      # Reads one policy by name, off the loop, for its default TTL, and what those reads learned.
      policy_reader: policy_reader,
      ttl_defaults: TtlDefaults.new(),
      # Group commit (NorthGuard fps-store style): when on, produce buffers the batch and defers the
      # client reply until the next flush (~`gc_interval` ms), so many concurrent producers coalesce into
      # one fsync. Gated on rf=1 (the append path does no follower fan-out). `pending_produce` holds the
      # parked callers; `gc_timer` is the scheduled flush (nil when none is pending).
      group_commit: group_commit_flag and replication_factor == 1,
      gc_interval: gc_interval,
      pending_produce: [],
      # sum of the record counts of the parked (not-yet-flushed) produces; drives the eager flush and the
      # overload valve, reset on every flush.
      pending_records: 0,
      # eager-flush threshold: flush as soon as this many records are parked, so a single fsync (and so the
      # reply latency) stays bounded and a produce never waits long enough to time out, even on a slow disk.
      flush_max_records: flush_max_records,
      # backpressure valve: past this many parked records the broker sheds new produces with `:overloaded`
      # (graceful) instead of letting them queue until the caller's call times out and drops the connection.
      max_inflight_records: max_inflight_records,
      gc_timer: nil,
      # Records dispatched for each range and not yet answered (the async path), which scale a producer
      # stream's window between these two limits (`Malachi.StreamWindow`).
      range_inflight: %{},
      stream_inflight_soft: stream_inflight_soft,
      stream_inflight_hard: stream_inflight_hard,
      # Open producer streams, by the monitor ref of the connection that holds them: the range and the
      # segment and primary each was opened on. A stream whose range moves on is sent `{:stream_moved, ...}`
      # and dropped (`sweep_streams/1`).
      streams: %{},
      # What the last `metadata_changes/3` answered from, as {version, vnodes}: the next is told what changed since.
      metadata_answered: nil,
      # Open consume streams and waiting `fetch_range` calls, by range (`ConsumeIndex`).
      consume: ConsumeIndex.new(),
      # The view of each range whose readers were woken, built once per view epoch
      # (`Malachi.Broker.view_epoch/1`) with where its last sealed segment ends, so a produce wakes them
      # without walking the range's segments again. Emptied when the epoch moves (`wake_view/2`).
      wake_views: %{epoch: nil, views: %{}},
      # In-flight async produces (the non-group-commit path): ref => the parked caller, its computed
      # placements, how many replication dispatches are still owed, the records of the dispatches that went
      # out behind this frontend's own fence (`parts`, so they can be planned again), and the safety timer.
      async_produces: %{},
      # Produces held behind a fence this frontend sent and has not seen answered, by range: each a refused
      # async dispatch or a whole group-commit call. Released when the answer lands, or when the retry
      # window runs out. See `park_on_fence/3`.
      fence_parked: %{},
      # The unknown message shapes already logged (see `Malachi.UnexpectedMessage`).
      unexpected_shapes: MapSet.new()
    }

    # Refresh the placement inputs (live broker set and their attributes) from the given sources: once now, before
    # any produce can open a segment, and then periodically. Until the first refresh the broker places on every
    # configured node, as a broker that serves, a joiner still waiting at the serving gate included.
    state = refresh_placement(state)
    if live_brokers || broker_attributes, do: schedule_refresh(state)

    # A replicated control plane reconciles right after boot (bootstrap missing vnodes if leader; seed
    # the cache once the clusters are ready) and then periodically; in-memory metadata needs neither.
    if metadata_refresh do
      {:ok, state, {:continue, :reconcile}}
    else
      {:ok, state}
    end
  end

  @impl true
  def handle_call({:create_topic, name, keyspace_bits}, _from, state) do
    {broker, reply} = Broker.create_topic(state.broker, name, keyspace_bits)
    {:reply, reply, %{state | broker: broker}}
  end

  def handle_call({:bind_topic_policy, topic, policy_name}, _from, state) do
    {broker, reply} = Broker.bind_topic_policy(state.broker, topic, policy_name)
    {:reply, reply, %{state | broker: broker}}
  end

  def handle_call({:bind_topic_policy, topic, policy_name, expected}, _from, state) do
    {broker, reply} = Broker.bind_topic_policy(state.broker, topic, policy_name, expected)
    {:reply, reply, %{state | broker: broker}}
  end

  def handle_call({:set_topic_hold, topic, request}, _from, state) do
    {broker, reply} = Broker.set_topic_hold(state.broker, topic, request)
    {:reply, reply, %{state | broker: broker}}
  end

  def handle_call({:delete_topic, topic, root_seq, deadline}, _from, state) do
    if System.monotonic_time(:millisecond) >= deadline do
      {:reply, {:error, :timeout}, state}
    else
      {broker, reply} = Broker.delete_topic(state.broker, topic, root_seq)
      {:reply, reply, %{state | broker: broker}}
    end
  end

  def handle_call({:legal_hold, topic}, _from, state) do
    if topic_metadata_ready?(state, topic) do
      {:reply, Broker.legal_hold(state.broker, topic), state}
    else
      {:reply, {:error, :metadata_unavailable}, state}
    end
  end

  def handle_call({:purge, topic, point, before_submit, deadline}, _from, state) do
    cond do
      # The caller has already been answered `timeout`: planning or submitting now would purge behind
      # its back, so the request is dropped as it stands. The reply goes nowhere.
      System.monotonic_time(:millisecond) >= deadline ->
        {:reply, {:error, :timeout}, state}

      topic_metadata_ready?(state, topic) ->
        {broker, reply} = Broker.purge(state.broker, topic, point, guarded(before_submit, topic))
        {:reply, reply, %{state | broker: broker}}

      true ->
        {:reply, {:error, :metadata_unavailable}, state}
    end
  end

  # Gated like consume: before the topic's vnode has answered, the cache holds an empty placeholder for
  # it, which would report an existing topic as missing, or bound to nothing.
  def handle_call({:topic_policy_name, topic}, _from, state) do
    if topic_metadata_ready?(state, topic) do
      {:reply, Broker.topic_policy_name(state.broker, topic), state}
    else
      {:reply, {:error, :metadata_unavailable}, state}
    end
  end

  def handle_call({:unknown_groups, topic, groups}, _from, state) do
    if topic_metadata_ready?(state, topic) do
      {:reply, {:ok, Broker.unknown_groups(state.broker, topic, groups)}, state}
    else
      {:reply, {:error, :metadata_unavailable}, state}
    end
  end

  def handle_call({:backlog_views, groups_by_policy}, _from, state) do
    views =
      for view <- Broker.backlog_views(state.broker, groups_by_policy),
          age_ms = topic_metadata_age(state, view.topic),
          do: Map.put(view, :age_ms, age_ms)

    {:reply, views, state}
  end

  def handle_call(:range_ends, _from, state), do: {:reply, Broker.range_ends(state.broker, &local_ref?/1), state}

  def handle_call({:topics_bound_to, name}, _from, state) do
    {:reply, Broker.topics_bound_to(state.broker, name), state}
  end

  # A producer stream on one range (`Malachi.ProducerStreams`), opened where the range's active segment is
  # led: a node that does not lead it answers where it is, so the client talks to the primary directly.
  def handle_call({:open_stream, range_id, pid}, _from, state), do: do_open_stream(range_id, pid, state)

  def handle_call({:close_stream, token}, _from, state) do
    if is_map_key(state.streams, token) or ConsumeIndex.consumer?(state.consume, token) do
      Process.demonitor(token, [:flush])
      {:reply, :ok, drop_stream(state, token)}
    else
      {:reply, :ok, state}
    end
  end

  # A consume stream on one range (`Malachi.ConsumeStreams`), served where the range is served
  # (`with_consume_range/3`): its records are read through views of the range, up to where they are
  # durable, wherever its sealed segments live.
  def handle_call({:open_consume, range_id, start, pid}, _from, state) do
    with_consume_range(range_id, state, fn state ->
      case Broker.consume_start(state.broker, range_id, start) do
        {:ok, position} ->
          token = Process.monitor(pid)

          state =
            wake_ranges(%{state | consume: ConsumeIndex.put_consumer(state.consume, token, pid, range_id)}, [range_id])

          {:reply, {:ok, token, position, self()}, state}

        {:error, _reason} = error ->
          {:reply, error, state}
      end
    end)
  end

  def handle_call({:fetch_range, range_id, start, wait_ms}, from, state) do
    with_consume_range(range_id, state, fn state ->
      case Broker.consume_start(state.broker, range_id, start) do
        {:ok, position} ->
          # a range whose end or horizon the recovery has not learned is answered at once, for its read to
          # refuse (`metadata_unavailable`): held, it would wait on an end nothing can make it pass
          if wait_ms == 0 or Broker.unrecovered?(state.broker, range_id) or
               Broker.horizon_pending?(state.broker, range_id) or
               Broker.consume_ready?(state.broker, range_id, position) do
            {:reply, fetch_reply(state, %{range_id: range_id, position: position}), state}
          else
            ref = make_ref()
            timer = Process.send_after(self(), {:fetch_range_timeout, ref}, wait_ms)
            waiter = %{from: from, range_id: range_id, position: position, timer: timer}
            {:noreply, %{state | consume: ConsumeIndex.put_waiter(state.consume, ref, waiter)}}
          end

        {:error, _reason} = error ->
          {:reply, error, state}
      end
    end)
  end

  # An append on a producer stream: the produce of one range, refused whole when a key falls outside it or
  # when a segment it would be planned into is led by another node (`lead_append/3`), answered with the
  # produce's own reply and how much of its window the range's load leaves.
  def handle_call({:stream_produce, {topic, _seq} = range_id, records, ctx} = request, from, state) do
    with {:ok, records, state} <- stamp(state, topic, records, {request, from}),
         {:keys, true} <- {:keys, Broker.keys_in_range?(state.broker, range_id, records)},
         {:ok, state} <- lead_append(state, topic, records) do
      case do_produce({:stream, from, range_id}, topic, records, ctx, state) do
        {:reply, reply, state} ->
          reply_produce({:stream, from, range_id}, reply, state)
          {:noreply, state}

        noreply ->
          noreply
      end
    else
      {:wait, state} -> {:noreply, state}
      {:keys, false} -> {:reply, {{:error, :key_outside_range}, stream_load(state, range_id)}, state}
      {:error, reason, state} -> {:reply, {{:error, reason}, stream_load(state, range_id)}, state}
    end
  end

  def handle_call({:produce, topic, records, ctx} = request, from, state) do
    case stamp(state, topic, records, {request, from}) do
      {:ok, records, state} -> do_produce(from, topic, records, ctx, state)
      {:wait, state} -> {:noreply, state}
      {:error, reason, state} -> {:reply, {:error, reason}, state}
    end
  end

  def handle_call(:metadata_ready?, _from, state) do
    {:reply, all_vnodes_seen?(state), state}
  end

  def handle_call(:standing, _from, %{broker: broker} = state) do
    {:reply,
     %{metadata: metadata_standing(state), below_replica_floor: Broker.below_replica_floor?(broker, broker.brokers)},
     state}
  end

  def handle_call({:read, range_id, offset, max_records}, _from, state) do
    {:reply, Broker.read(state.broker, range_id, offset, max_records, &read_replica/4), state}
  end

  def handle_call({:scan_view, topic}, _from, state) do
    if topic_metadata_ready?(state, topic),
      do: {:reply, Broker.scan_view(state.broker, topic), state},
      else: {:reply, {:error, :metadata_unavailable}, state}
  end

  def handle_call({:read_consume, range_id, cursor, max_records}, _from, state) do
    {:reply, Broker.read_consume(state.broker, range_id, cursor, max_records, &read_replica/4), state}
  end

  def handle_call(:sync, _from, state) do
    {:reply, :ok, state}
  end

  # Fence the parent's segment BEFORE the metadata split, which is the order the seal rule requires (the
  # length must be what closing the segment answered) and which also closes the write half of the split
  # gap: a node that has not seen the split can no longer get a record into the parent, because the
  # parent's store is physically fenced before either child exists. The head to fence comes from the
  # CONTROL PLANE (`Broker.active_roll/2`), not from this node's cache, so the fence does not depend on
  # the splitting node having produced to the range: an operator can split from anywhere. Its READS
  # still go to the parent, which is correct cross-epoch behavior.
  def handle_call({:split_range, range_id}, _from, state) do
    case fence_parent(state, range_id) do
      {:ok, state} ->
        {broker, reply} = Broker.split_range(state.broker, range_id)
        {:reply, reply, sweep_streams(%{state | broker: broker})}

      {:error, {^range_id, reason}, state} ->
        {:reply, {:error, {:fence_failed, range_id, reason}}, state}
    end
  end

  # Both parents are fenced first, and the merge is applied only when both succeeded. A fence that
  # succeeds for A while B's fails leaves A with a short sealed segment and the merge refused; A's next
  # produce opens a fresh segment at the sealed end, which is harmless.
  def handle_call({:merge_ranges, range_id_a, range_id_b}, _from, state) do
    with {:ok, state} <- fence_parent(state, range_id_a),
         {:ok, state} <- fence_parent(state, range_id_b) do
      {broker, reply} = Broker.merge_ranges(state.broker, range_id_a, range_id_b)
      {:reply, reply, sweep_streams(%{state | broker: broker})}
    else
      {:error, {range_id, reason}, state} -> {:reply, {:error, {:fence_failed, range_id, reason}}, state}
    end
  end

  def handle_call({:active_range_ids, topic}, _from, state) do
    {:reply, Broker.active_range_ids(state.broker, topic), state}
  end

  def handle_call(:metadata, _from, state) do
    {:reply, Broker.metadata(state.broker), state}
  end

  def handle_call({:segments_named, ids}, _from, state) do
    {:reply, Broker.segments_named(state.broker, ids), state}
  end

  def handle_call({:metadata_changes, since}, _from, state) do
    vnodes = Broker.vnodes(state.broker)

    case state.metadata_answered do
      {^since, answered} ->
        changes = DSRSM.changes(answered, vnodes)
        version = if changes, do: make_ref(), else: since
        {:reply, {version, {:from_last, changes}}, %{state | metadata_answered: {version, vnodes}}}

      _another_or_none ->
        version = make_ref()

        {:reply, {version, {:from_nothing, DSRSM.changes(%{}, vnodes)}},
         %{state | metadata_answered: {version, vnodes}}}
    end
  end

  def handle_call(:failure_domains, _from, state) do
    {:reply, Broker.failure_domains(state.broker), state}
  end

  def handle_call(:replication_ref, _from, state) do
    {:reply, state.replication, state}
  end

  def handle_call(:topics_overview, _from, state) do
    {:reply, state.broker |> Broker.metadata() |> Metadata.overview(), state}
  end

  def handle_call({:apply_heal, commands}, _from, state) do
    {broker, reply} = Broker.apply_heal_reply(state.broker, commands)
    {:reply, reply, sweep_streams(%{state | broker: broker})}
  end

  def handle_call({:delete_segment, segment_id, cause}, _from, state) do
    {broker, reply} = Broker.delete_segment(state.broker, segment_id, cause)
    {:reply, reply, %{state | broker: broker}}
  end

  def handle_call({:commit_offset, group, topic, offsets, generation}, _from, state) do
    {broker, reply} = Broker.commit_offset(state.broker, group, topic, offsets, generation)
    {:reply, reply, %{state | broker: broker}}
  end

  def handle_call({:commit_positions, group, topic, positions, generation}, _from, state) do
    {broker, reply} = Broker.commit_positions(state.broker, group, topic, positions, generation)
    {:reply, reply, %{state | broker: broker}}
  end

  def handle_call({:open_group, group, topic}, _from, state) do
    {broker, reply} = Broker.open_group(state.broker, group, topic)
    {:reply, reply, %{state | broker: broker}}
  end

  # Waited on whole, data-plane probes included, so a caller (a test, an operator) sees every end and
  # horizon a pass can learn. Unlike the tick's passes, this one costs the loop the whole pass:
  # ceil(n / 32) probe bounds when n primaries are silent.
  def handle_call(:reconcile_now, _from, %{metadata_refresh: nil} = state), do: {:reply, :ok, state}

  def handle_call(:reconcile_now, _from, state) do
    state = reconcile_synchronously(state)
    {:reply, :ok, apply_probes(state, probe_ranges(probe_plan(state)))}
  end

  def handle_call(message, _from, state) do
    {:reply, UnexpectedMessage.unknown_call_reply(), drop_unexpected(state, :call, message)}
  end

  @impl true
  def handle_cast({:arm_consume, token, seen_end}, state), do: {:noreply, arm(state, token, seen_end)}

  # -1: any durable end wakes it, so it is handed a fresh view now
  def handle_cast({:refresh_consume, token}, state) do
    # the stream dropped the view it held, so the wake carries one whatever the epoch
    consume =
      if ConsumeIndex.consumer?(state.consume, token),
        do: ConsumeIndex.viewed(state.consume, token, nil),
        else: state.consume

    {:noreply, arm(%{state | consume: consume}, token, -1)}
  end

  # Adopt a ring change (a vnode split) gossiped in via the membership hook: rebuild the metadata routing
  # (cache ring + write router), the refresh source and the bootstrap pass, so the periodic reconcile
  # re-seeds against the new topology instead of reverting to the boot ring, and bootstraps the vnodes
  # of the new ring instead of the boot list. Fired async (a cast), so it never blocks membership.
  def handle_cast({:adopt_topology, %RingTopology{} = topology}, state) do
    replicated = replicated_of(topology)
    broker = adopt_topology(state.broker, topology)
    metadata_refresh = sharded_refresh(replicated, state.reconcile_read_timeout)
    bootstrap = adopt_bootstrap(state.bootstrap, topology, replicated)

    # A reconcile started before this cast read the PREVIOUS ring. Bumping the generation is what makes
    # its result arrive stale and be dropped, instead of overwriting the ring this cast just installed
    # and reverting the split for a tick.
    {:noreply,
     %{
       state
       | broker: broker,
         metadata_refresh: metadata_refresh,
         bootstrap: bootstrap,
         reconcile_generation: state.reconcile_generation + 1
     }}
  end

  def handle_cast({:request_rolls, segments}, state) do
    {:noreply, send_roll_fences(%{state | broker: Broker.request_rolls(state.broker, segments)})}
  end

  def handle_cast(message, state), do: {:noreply, drop_unexpected(state, :cast, message)}

  # Completes one dispatch of an async produce. The tag carries the expected last offset, so a primary
  # whose log disagrees with our bookkeeping surfaces as the same offset_mismatch the executing path
  # reported. Consumers are only woken once every dispatch committed (they must not observe data that
  # is not yet quorum-durable).
  @impl true
  def handle_info({:replicate_result, {ref, dispatch}, result}, state) do
    case Map.get(state.async_produces, ref) do
      # Already completed (a failure replied early, or the safety timer fired): ignore the straggler.
      nil ->
        {:noreply, state}

      pending ->
        {state, pending} = settle_dispatch(state, pending, dispatch)

        case result do
          {:ok, actual} ->
            # The range's primary serializes appends and assigns the REAL offsets (the NorthGuard
            # invariant). When several broker frontends interleave on one range, the primary-assigned
            # end can differ from this frontend's precomputed one; the frontend ADOPTS the primary's
            # truth (placements and local counter follow it) instead of failing the produce. Only the
            # in-process `produce/3` plans into a segment another node leads, so only it interleaves:
            # a producer stream's append is planned only where its frontend leads (`lead_append/3`).
            {state, pending} = adopt_result(state, pending, dispatch, actual)

            if pending.remaining == 1 do
              # Every dispatch of this produce has answered, so a roll it tripped is sent its fence now.
              # The cast leaves this loop after the batch's own, so it reaches the primary behind them and
              # the end the fence answers includes the batch that crossed the threshold.
              state = send_roll_fences(state)
              {:noreply, finish_async_produce(state, ref, pending, {:ok, pending.placements})}
            else
              pending = %{pending | remaining: pending.remaining - 1}
              {:noreply, %{state | async_produces: Map.put(state.async_produces, ref, pending)}}
            end

          # The segment was fenced between the plan and the push: seat this frontend at the fenced end so
          # the client's retry opens or adopts the successor instead of racing :segment_overlap.
          {:error, {:sealed, end_offset}} ->
            broker = Broker.forget_sealed(state.broker, dispatch.range_id, dispatch.segment_id, end_offset)
            # the settled pending goes back first: a dispatch parked behind the fence is finished later from
            # what `async_produces` holds, and must not be released from the in-flight count twice
            async_produces = Map.put(state.async_produces, ref, pending)
            state = sweep_streams(%{state | broker: broker, async_produces: async_produces})
            {:noreply, sealed_dispatch(state, ref, pending, dispatch, end_offset)}

          {:error, reason} ->
            {:noreply, finish_async_produce(state, ref, pending, {:error, reason})}
        end
    end
  end

  # The answer to a produce roll's fence (`send_roll_fences/1`). Whatever it says, the produces held behind
  # that fence go again: on success the successor is now open to them, and on failure they learn so from
  # the primary rather than from a wait.
  def handle_info({:seal_result, {:roll_fence, roll}, reply}, state) do
    state = state |> record_roll_fence(roll, reply) |> sweep_streams()
    {:noreply, release_fence_parked(state, roll.range_id, :replan)}
  end

  # The fence's answer never came within the retry window (`park_on_fence/3`). A later park on the same range
  # carries a new token, so a timer that lost the race to an answer releases nothing.
  def handle_info({:fence_park_timeout, range_id, token}, state) do
    case Map.get(state.fence_parked, range_id) do
      %{token: ^token} -> {:noreply, release_fence_parked(state, range_id, :refuse)}
      _released_or_newer -> {:noreply, state}
    end
  end

  def handle_info({:produce_timeout, ref}, state) do
    case Map.get(state.async_produces, ref) do
      nil -> {:noreply, state}
      pending -> {:noreply, finish_async_produce(state, ref, pending, {:error, :replication_timeout})}
    end
  end

  # --- the reconcile task's replies ---
  #
  # All four sit ABOVE the `handle_info/2` catch-all, which counts an unmatched message instead of
  # crashing, so a mistyped pattern here shows up as a drop rather than as a failure. That is why each of
  # these shapes has a test of its own.
  #
  # `ref` repeated between the message and the state is the match: Elixir unifies a variable that
  # appears twice in one pattern, so these only fire for the task this server is currently waiting on.

  # The task answered. Apply it only if the ring it read is still the current one: an `:adopt_topology`
  # that landed while it ran bumped the generation, and installing what it read would revert the split.
  def handle_info({ref, {:reconciled, generation, {warned, read_at, result}}}, %{reconcile_task: %{ref: ref}} = state) do
    state = finish_reconcile_task(state)

    if generation == state.reconcile_generation,
      do: {:noreply, state |> put_warned(warned) |> apply_reconcile(result, read_at)},
      else: {:noreply, state}
  end

  # A reply from the task a deadline already gave up on: it was killed, but its answer could have been
  # in the mailbox when it went. Dropped on purpose, and named so it is not counted as a bug.
  def handle_info({ref, _result}, %{abandoned_ref: ref} = state) do
    {:noreply, %{state | abandoned_ref: nil}}
  end

  # The task crashed. The next tick is already scheduled (the tick schedules before it starts one), so
  # there is nothing to retry here; the node keeps serving the view it holds until a later pass reads.
  def handle_info({:DOWN, ref, :process, _pid, reason}, %{reconcile_task: %{ref: ref}} = state) do
    Logger.warning(I18n.t(:broker_reconcile_task_down, reason: inspect(reason)))
    Telemetry.reconcile_degraded(:down)
    {:noreply, finish_reconcile_task(state)}
  end

  # The task overran. Its reads are bounded, but each vnode it bootstraps waits on `:ra.start_cluster`
  # up to that call's own timeout, so a pass over many can run long. Killing it is what keeps the mutual
  # exclusion from holding up every later reconcile, silently.
  def handle_info({:reconcile_deadline, ref}, %{reconcile_task: %{ref: ref, pid: pid}} = state) do
    Logger.warning(I18n.t(:broker_reconcile_task_timeout, timeout_ms: state.reconcile_deadline))
    Telemetry.reconcile_degraded(:timeout)
    Process.demonitor(ref, [:flush])
    _ = Task.Supervisor.terminate_child(Malachi.TaskSupervisor, pid)
    {:noreply, %{state | reconcile_task: nil, abandoned_ref: ref}}
  end

  # A deadline whose task already finished: the timer was cancelled, but it may have fired first.
  def handle_info({:reconcile_deadline, _ref}, state), do: {:noreply, state}

  def handle_info({ref, {:ranges_probed, probed}}, %{range_probe: %{ref: ref}} = state) do
    Process.demonitor(ref, [:flush])
    {:noreply, apply_probes(%{state | range_probe: nil}, probed)}
  end

  # The pass crashed. Nothing it learned is lost that the next tick's pass will not ask again.
  def handle_info({:DOWN, ref, :process, _pid, reason}, %{range_probe: %{ref: ref}} = state) do
    Logger.warning(I18n.t(:broker_end_probe_task_down, reason: inspect(reason)))
    {:noreply, %{state | range_probe: nil}}
  end

  # --- end of the reconcile task's replies ---

  # A read of a policy's default TTL ended (`read_ttl_default/2`): with its value, with the store's error, or
  # with the task gone. The last two are the same to the produces that waited for it.
  def handle_info({ref, answer}, %{ttl_defaults: %{reading: reading}} = state) when is_map_key(reading, ref) do
    Process.demonitor(ref, [:flush])

    case answer do
      {:ttl_default, ttl} -> {:noreply, finish_ttl_read(state, ref, {:ok, ttl})}
      _error -> {:noreply, finish_ttl_read(state, ref, :error)}
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{ttl_defaults: %{reading: reading}} = state)
      when is_map_key(reading, ref),
      do: {:noreply, finish_ttl_read(state, ref, :error)}

  # A producer or consume stream's connection went away: drop the stream.
  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{streams: streams} = state)
      when is_map_key(streams, ref) do
    {:noreply, drop_stream(state, ref)}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{consume: %ConsumeIndex{consumers: consumers}} = state)
      when is_map_key(consumers, ref) do
    {:noreply, drop_stream(state, ref)}
  end

  # A `fetch_range` that waited `wait_ms` for records and got none: answered with a view to read nothing
  # from, unless the range grew meanwhile and it was answered then.
  def handle_info({:fetch_range_timeout, ref}, state) do
    case ConsumeIndex.pop_waiter(state.consume, ref) do
      :error ->
        {:noreply, state}

      {waiter, consume} ->
        GenServer.reply(waiter.from, fetch_reply(state, waiter))
        {:noreply, %{state | consume: consume}}
    end
  end

  def handle_info(:refresh_brokers, state) do
    schedule_refresh(state)
    {:noreply, refresh_placement(state)}
  end

  # Also where a roll whose fence went unanswered is sent again: a range that stops producing would
  # otherwise keep its roll owed, and its segment unsealed, for as long as nothing wrote to it.
  def handle_info(:reconcile, state) do
    schedule_reconcile(state)
    {:noreply, state |> start_reconcile_task() |> start_range_probes() |> send_roll_fences()}
  end

  # Group-commit flush: one fsync per pipeline covers every parked producer. Fsync first (durable), then
  # reply to each caller and wake the readers of the ranges it wrote, so consumers only ever observe
  # durable data. `broker.brokers` is the set of local pipelines a segment can live on (one for
  # rf=1, or several when striping), so flushing all of them covers wherever the buffered batches landed.
  def handle_info(:group_flush, state) do
    {:noreply, do_flush(state)}
  end

  # Stays the LAST info clause: a clause added below it would never be reached, and one added above it
  # with a pattern that does not match what is sent is counted here instead of crashing, which the
  # counter and the test suite's guard are there to catch (see `Malachi.UnexpectedMessage`).
  def handle_info(message, state), do: {:noreply, drop_unexpected(state, :info, message)}

  # Fsyncs every pipeline, replies to the parked producers (now durable), wakes each topic's consumers, and
  # resets the group-commit accumulators. Used by both the interval timer and the eager (size-triggered)
  # path; cancels any pending timer so an eager flush leaves no stale one queued (a stale `:group_flush`
  # that still arrives just re-runs this on empty pending, a no-op).
  defp do_flush(state) do
    # A dead or stuck pipeline must not crash this server: flush/1 is a call with a 5s timeout, so a
    # single bad pipeline would otherwise take down the broker and every parked producer with it.
    # Every pipeline is still attempted (the healthy ones make their buffers durable), but waiters are
    # only acked when ALL of them flushed: an ack must never precede a confirmed fsync. On any failure
    # the whole parked cycle is replied an error and the clients retry.
    #
    # A pipeline that is alive can fail too: `flush/1` answers `{:error, failures}` when a segment's
    # storage failed, including a failure between an append it already answered and this flush. That
    # has to fail the cycle exactly like a dead pipeline does, or those appends would be acked unsynced.
    flushed_ok? =
      Enum.reduce(state.broker.brokers, true, fn pipeline, ok? ->
        try do
          case ReplicationServer.flush(pipeline) do
            :ok ->
              ok?

            {:error, failures} ->
              Logger.warning(I18n.t(:group_flush_failed, pipeline: inspect(pipeline), reason: inspect(failures)))
              false
          end
        catch
          :exit, reason ->
            reason = inspect(CrashReport.reason(reason))
            Logger.warning(I18n.t(:group_flush_failed, pipeline: inspect(pipeline), reason: reason))
            false
        end
      end)

    if state.gc_timer, do: Process.cancel_timer(state.gc_timer)

    pending = Enum.reverse(state.pending_produce)
    base = %{state | pending_produce: [], pending_records: 0, gc_timer: nil}

    if flushed_ok? do
      Enum.reduce(pending, base, fn waiter, st ->
        # the load the reply reports is the one this flush is relieving
        reply_produce(waiter.from, waiter.reply, state)

        wake_readers(st, waiter.reply)
      end)
    else
      Enum.each(pending, &reply_produce(&1.from, {:error, :flush_failed}, state))
      base
    end
  end

  @impl true
  # Boot reconciles on the loop, before the first client call is served, so `metadata_ready?/2` and the
  # per-topic gate are already answerable when it is. That is only affordable because the reads are
  # bounded: unbounded, a node restarting next to one silent vnode sat here for ra's five seconds.
  def handle_continue(:reconcile, state) do
    schedule_reconcile(state)
    {:noreply, state |> reconcile_synchronously() |> start_range_probes() |> await_boot_probes()}
  end

  @impl true
  def terminate(_reason, state) do
    # Only stop the replication server we started ourselves; an external broker set is not ours.
    if state.replication && Process.alive?(state.replication), do: GenServer.stop(state.replication)
    :ok
  end

  @impl true
  def format_status(status), do: CrashReport.format_status(status)

  # --- internals ---

  defp drop_unexpected(state, kind, message) do
    %{state | unexpected_shapes: UnexpectedMessage.drop(state.unexpected_shapes, :broker, kind, message)}
  end

  defp schedule_refresh(state), do: Process.send_after(self(), :refresh_brokers, state.refresh_interval)

  defp schedule_reconcile(state), do: Process.send_after(self(), :reconcile, state.refresh_interval)

  # The reconcile loop (level-triggered, controller-style, D-c-1d): while this node is the leader,
  # bootstrap any vnode whose ra cluster is not up yet; then re-seed the local cache from the clusters.
  # Reschedules itself. Idempotent: bootstrapping an already-formed vnode is a no-op, and the cache
  # re-seed only moves forward (the ra log is the source of truth).
  # Recovers each range's end offset and segment sequence floor from the authoritative metadata plus what
  # the primaries answered (`ends`, from `probe_ends/1`), so a restarted broker can serve reads of
  # pre-restart data. Pure: it asks nobody anything, because it runs on this loop, which serves every
  # client of the node. Asking here, one range after another, is what held a restarted broker for a quarter
  # of a second per range and every reconcile tick for as long per unreachable primary (#283).
  #
  # An active range takes the end its primary answered for the segment that is STILL its active one in the
  # metadata this loop holds. A primary that did not answer about that segment leaves the range as it is
  # when this loop already knows an end, and unrecovered when it does not
  # (`Malachi.Broker.seed_unrecovered_range/3`), refusing consumes until a later pass or a produce learns
  # the end. Every seed is monotone, so an answer older than what this loop did while the pass ran never
  # rewinds it. Sealed-only ranges compute the end from the sealed metadata (start_offset + length).
  #
  # A range the pass has nothing to say about is `unanswered`: one it never saw (this loop registered its
  # segment after the pass read the metadata, for a topic created or a stream opened meanwhile), or one whose
  # answer is about a segment that rolled, sealed or was split away while the pass ran. After a pass
  # (`:keep`) such a range is left exactly as it is, since the pass asked nothing about the segment the
  # range is on now, and the next pass will: marking it unrecovered would refuse the reads of a range this
  # loop just created and holds whole, which a probe that was never made has no grounds to do. At boot
  # (`:unrecovered`) nothing has been asked yet and this loop knows no end at all, so every active range
  # waits for the first pass of end probes, which the boot waits for, boundedly, before its first call.
  defp recover_range_state(broker, ends, unanswered),
    do: broker.dsrsm |> topic_ranges() |> Enum.reduce(broker, &recover_one_range(&1, &2, ends, unanswered))

  defp topic_ranges(dsrsm) do
    DSRSM.merged_metadata(dsrsm).topics
    |> Map.keys()
    |> Enum.flat_map(fn topic -> Enum.map(DSRSM.ranges_of_topic(dsrsm, topic), &{topic, &1.id}) end)
  end

  defp recover_one_range({topic, range_id}, broker, ends, unanswered) do
    case DSRSM.segments_of_range(broker.dsrsm, topic, range_id) do
      [] ->
        broker

      segments ->
        min_seq = segments |> Enum.map(fn %{id: {_range, seq}} -> seq end) |> Enum.max() |> Kernel.+(1)

        case recovered_next_offset(segments, Map.get(ends, range_id)) do
          next when is_integer(next) ->
            broker |> Broker.seed_range_state(range_id, next, min_seq) |> await_local_horizon(topic, range_id, next)

          # The primary did not answer, so the end is unknown. Any horizon guessed here is wrong in one direction: the
          # segment's start would serve the range's earlier segments and hide the active one, zero would
          # hide everything, and either page comes back empty and successful. So the range refuses its
          # reads until a later pass (every reconcile runs this again) learns the end.
          :unreachable ->
            Broker.seed_unrecovered_range(broker, range_id, min_seq)

          :unanswered when unanswered == :unrecovered ->
            Broker.seed_unrecovered_range(broker, range_id, min_seq)

          :unanswered ->
            broker
        end
    end
  end

  # A range's read horizon lives only in the memory of the frontend that answered its produces
  # (`Malachi.Broker.mark_durable/2`), so a restart loses it: the active segment then read nothing until a
  # new produce was answered or it sealed, every consume page empty and successful over records that were
  # acknowledged. For each range whose active segment this node leads (the frontend its streams read from)
  # and whose horizon `known` does not hold, this asks every replica what it durably holds and answers the
  # end at least a quorum of them reached: every acknowledgement quorum and every seal quorum share a
  # replica with those, so no seal can cut below it. `durable_stats/4` flushes before it answers, as for
  # the seal, so a buffered record is never counted. A range with fewer answers than a quorum is left out
  # and asked again on the next pass; one that is known is never asked again.
  #
  # It runs in the pass of data-plane probes, after the ends (`probe_ranges/1`), every call at once under
  # one bound. That pass runs off the loop, except on `reconcile_now/2`.
  defp probe_horizons(dsrsm, known) do
    calls =
      for {topic, range_id} <- topic_ranges(dsrsm),
          not MapSet.member?(known, range_id),
          %{replica_set: [primary | _] = replicas} = segment <- [active_segment(dsrsm, topic, range_id)],
          local_ref?(primary),
          replica <- replicas,
          do: {range_id, segment, replica}

    calls
    |> BoundedFanout.map(
      @probe_timeout,
      fn {_range_id, segment, replica} ->
        ReplicationServer.durable_stats(replica, segment.id, segment.start_offset, @probe_timeout)
      end,
      fn _call -> {:error, :timeout} end
    )
    |> Enum.zip(calls)
    |> Enum.group_by(fn {_answer, {range_id, segment, _replica}} -> {range_id, length(segment.replica_set)} end)
    |> Enum.flat_map(fn {{range_id, replicas}, answers} ->
      ends = for {{:ok, end_offset, _bytes}, _call} <- answers, do: end_offset
      quorum = ReplicaTracker.quorum_size(replicas)
      if length(ends) >= quorum, do: [{range_id, ends |> Enum.sort(:desc) |> Enum.at(quorum - 1)}], else: []
    end)
    |> Map.new()
  end

  # Monotone and clamped to each range's end (`Malachi.Broker.seed_durable/3`), so a horizon probed while
  # the loop moved on never rewinds it nor passes the end the loop knows.
  defp seed_horizons(broker, horizons),
    do: Enum.reduce(horizons, broker, fn {range_id, offset}, acc -> Broker.seed_durable(acc, range_id, offset) end)

  defp active_segment(dsrsm, topic, range_id),
    do: Enum.find(DSRSM.segments_of_range(dsrsm, topic, range_id), &(&1.state == :active))

  # A range whose active segment this node leads serves its reads here, from a horizon a restart forgot:
  # until the probe of this or a later pass learns it, its reads refuse (`Malachi.Broker.await_horizon/3`).
  defp await_local_horizon(broker, topic, range_id, recovered_end) do
    case active_segment(broker.dsrsm, topic, range_id) do
      %{replica_set: [primary | _]} ->
        if local_ref?(primary), do: Broker.await_horizon(broker, range_id, recovered_end), else: broker

      nil ->
        broker
    end
  end

  defp recovered_next_offset(segments, answer) do
    case Enum.find(segments, &(&1.state == :active)) do
      %{id: segment_id} ->
        answered_end(segment_id, answer)

      nil ->
        # Sealed-only range: the seal command recorded each segment's length deterministically.
        %{start_offset: start_offset, length: length} = Enum.max_by(segments, & &1.start_offset)
        start_offset + (length || 0)
    end
  end

  # What the pass learned about `segment_id`, the range's active segment now: its end, `:unreachable` when
  # its primary did not answer, or `:unanswered` when the pass asked nothing about this segment.
  defp answered_end(segment_id, {segment_id, end_offset}) when is_integer(end_offset), do: end_offset
  defp answered_end(segment_id, {segment_id, :unreachable}), do: :unreachable
  defp answered_end(_segment_id, _missing_or_about_another_segment), do: :unanswered

  # What a pass of data-plane probes asks, taken from the cache THIS LOOP holds, which includes the vnodes a
  # reconcile kept from an earlier read because they did not answer it (`Malachi.Broker.put_cache/3`):
  # their ranges are served from that cache, so their ends are asked too. The ranges whose horizon this
  # loop already holds are not asked for it again.
  defp probe_plan(state) do
    dsrsm = state.broker.dsrsm

    asks =
      for {topic, range_id} <- topic_ranges(dsrsm),
          %{replica_set: [_primary | _]} = segment <- [active_segment(dsrsm, topic, range_id)],
          do: {range_id, segment}

    {asks, dsrsm, Broker.durable_ranges(state.broker)}
  end

  # The remote half of a pass, run off the loop except in `reconcile_now/2`: the ends, then the horizons.
  defp probe_ranges({asks, dsrsm, known_horizons}), do: {probe_ends(asks), probe_horizons(dsrsm, known_horizons)}

  # Asks the primary of each segment in `asks` where it ends: the remote half of `recover_range_state/3`.
  # Answers `%{range_id => {segment_id, end_offset | :unreachable}}`, keyed by the segment asked about so the
  # loop can tell an answer about a segment that moved on while the pass ran.
  #
  # At most `@probe_concurrency` calls are in flight, each bounded by `@probe_timeout` from when it starts,
  # so a primary that does not answer costs one bound per range it leads, spread over the pass. A range not
  # answered within the bound is recovered by a pass that follows, each of which asks again, and a server
  # that opened a segment for an earlier call answers the next from memory.
  defp probe_ends(asks) do
    asks
    |> BoundedFanout.map(
      @probe_timeout,
      fn {_range_id, %{id: segment_id, start_offset: start_offset, replica_set: [primary | _]}} ->
        safe_durable_end(primary, segment_id, start_offset)
      end,
      fn _ask -> :unreachable end,
      max_concurrency: @probe_concurrency
    )
    |> Enum.zip(asks)
    |> Map.new(fn {answer, {range_id, segment}} -> {range_id, {segment.id, answer}} end)
  end

  # `durable_end` rather than `end_offset`, which is the whole of the cold-segment fix. `end_offset` is
  # deliberately cheap and never opens anything, so it answers :empty for a segment this server holds
  # on disk but has not touched since it booted. Recovery took that for a real end, set the read
  # horizon to the segment's base, and every read then clamped to :eof before it could reach the read
  # path's own cold-segment recovery: no read, so no open segment, so no horizon, so no read. Only a
  # produce broke the loop. `durable_end` recovers the log from disk and answers the true resume point,
  # which is exactly what this caller means.
  #
  # Short timeout: an unreachable primary must cost milliseconds, not the default five seconds, and
  # `reconcile_now/2` runs this pass on the loop. A legitimate open that overruns it is
  # retried on the next tick, by which point the server has finished opening and answers from memory.
  #
  # A primary whose copy failed answers `{:error, _}`, and it is treated like one that does not answer:
  # it has no trustworthy end to seat a horizon at, and the heal pass is what seals that segment.
  defp safe_durable_end(primary, segment_id, base_offset) do
    case ReplicationServer.durable_end(primary, segment_id, base_offset, @probe_timeout) do
      {:error, _reason} -> :unreachable
      end_offset -> end_offset
    end
  catch
    :exit, _reason -> :unreachable
  end

  # Fences and seals a range's write head on demand, for a split or a merge retiring it. A range with no
  # head THE CONTROL PLANE KNOWS OF has nothing to fence, which is a success: there is no length to get
  # wrong. That is a stronger statement than the one this used to make, which was about this frontend's
  # own cache and so held on the very node where it did not matter (issue #41).
  defp fence_parent(state, range_id) do
    case Broker.active_roll(state.broker, range_id) do
      :none ->
        {:ok, state}

      roll ->
        # The range travels with the failure. A merge fences TWO parents, and an operator told only
        # that "the fence failed" cannot tell which one to look at.
        case fence_and_seal(state, roll) do
          {:ok, state} -> {:ok, state}
          {:error, reason, state} -> {:error, {range_id, reason}, state}
        end
    end
  end

  # This fence is WAITED ON, and the produce roll's is not, and what separates them is the caller's rhythm
  # rather than the correctness of the fence. A split or a merge retires the range: it happens once, it is
  # already a control-plane round trip, and nothing may write to the parent afterwards, so waiting on a
  # network call to make that true is exactly the trade. A produce roll is the opposite on every count, and
  # a waited-on fence there put a synchronous call to a possibly mute primary inside the loop that
  # serializes every client of this node. So the roll sends its fence as a cast and records the answer
  # when it arrives (`send_roll_fences/1`). What it must not do is skip the fence, which it used to: sealing
  # from its own counter let a frontend that had not yet seen the seal keep appending to the segment, and
  # the primary acknowledged records above the recorded edge that no read could reach.
  defp fence_and_seal(state, roll) do
    case ReplicationServer.seal(roll.primary, roll.segment_id, roll.start_offset, state.fence_timeout) do
      {:ok, end_offset, byte_size} ->
        Logger.info(I18n.t(:split_merge_fenced, segment_id: inspect(roll.segment_id), end_offset: end_offset))

        case Broker.record_seal(state.broker, roll, end_offset, byte_size, System.system_time(:millisecond)) do
          {broker, :ok} ->
            {:ok, %{state | broker: broker}}

          # The store is fenced but the metadata is not: the parent is closed to writes and the split
          # must not proceed on a range whose end the control plane does not know.
          #
          # Loud, because the two halves have come apart and the damage outlives this call. A fence has
          # no inverse, so the segment cannot be reopened, and `Broker.record_seal/5` returns the broker
          # UNCHANGED on this branch, so no roll is owed and nothing here retries. The range accepts no
          # write at all until `Malachi.Cluster.OrphanedFence` reconciles it, and reporting only
          # "the split failed" left an operator with no way to tell that apart from a split that
          # changed nothing.
          {broker, {:error, reason}} ->
            Logger.error(I18n.t(:seal_record_failed, segment_id: inspect(roll.segment_id), reason: inspect(reason)))

            Telemetry.orphaned_fence(roll.segment_id, reason)
            {:error, reason, %{state | broker: broker}}
        end

      {:error, reason} ->
        Logger.warning(I18n.t(:fence_failed, segment_id: inspect(roll.segment_id), reason: inspect(reason)))
        {:error, reason, state}
    end
  end

  # Sends the fence of every owed roll that is due (`Broker.fences_to_send/3`): the first send, or a resend
  # once one has gone unanswered for `@roll_fence_retry_ms`. Never waits: the answer comes back as a
  # `{:seal_result, ...}` message, and until it does the segment stays active and keeps taking writes, each
  # of which the fence's answer then covers.
  defp send_roll_fences(state) do
    {broker, rolls} = Broker.fences_to_send(state.broker, now_ms(), @roll_fence_retry_ms)

    for roll <- rolls do
      # The first send only: a fence goes again every retry window while its primary is silent, which is
      # exactly when a line per send would flood the log. The answer says how many sends it took.
      if roll.fence_sends == 1 do
        Logger.info(I18n.t(:roll_fence_sent, segment_id: inspect(roll.segment_id), primary: inspect(roll.primary)))
      end

      ReplicationServer.seal_async(roll.primary, roll.segment_id, roll.start_offset, self(), {:roll_fence, roll})
    end

    %{state | broker: broker}
  end

  defp record_roll_fence(state, roll, {:ok, end_offset, byte_size}) do
    Logger.info(
      I18n.t(:roll_fence_answered,
        segment_id: inspect(roll.segment_id),
        end_offset: end_offset,
        sends: roll.fence_sends
      )
    )

    case Broker.record_fence(state.broker, roll, end_offset, byte_size, System.system_time(:millisecond)) do
      {broker, :ok} ->
        report_roll_seal(broker, roll)
        %{state | broker: broker}

      # The store is fenced and the metadata is not, as in `fence_and_seal/2`, and just as loud. While the
      # roll is still owed its fence is resent once the retry window passes, and answers the same numbers, so
      # the seal is recorded again. A produce this frontend sent after the fence may have been refused with
      # `{:sealed, _}` first, though, and that cleared the roll (`Malachi.Broker.forget_sealed/4`): then
      # nothing here resends it, and the range takes no write until the heal pass seals the segment
      # (`Malachi.Cluster.OrphanedFence`, one heal interval). The answer did arrive, so the fence is no
      # longer awaited: a produce refused by it fails at once instead of being held for nothing.
      {broker, {:error, reason}} ->
        Logger.error(I18n.t(:seal_record_failed, segment_id: inspect(roll.segment_id), reason: inspect(reason)))
        Telemetry.orphaned_fence(roll.segment_id, reason)
        %{state | broker: Broker.forget_fence(broker, roll)}
    end
  end

  # A failed fence changes nothing: the segment stays open for writes and the roll stays owed, so the fence
  # is resent after the retry window. A primary whose copy failed in storage answers here too, and the
  # failover pass seals that segment, which clears the roll. The fence is no longer awaited, though, so no
  # produce is held behind it.
  defp record_roll_fence(state, roll, {:error, reason}) do
    Logger.warning(I18n.t(:roll_fence_failed, segment_id: inspect(roll.segment_id), reason: inspect(reason)))
    %{state | broker: Broker.forget_fence(state.broker, roll)}
  end

  # Where the seal went and what the cache holds after it: a seal the control plane never took shows up later
  # as a segment fenced under an active one, and this line says whether this frontend believed it recorded.
  defp report_roll_seal(broker, roll) do
    topic = elem(elem(roll.segment_id, 0), 0)

    cached =
      case DSRSM.get_segment(broker.dsrsm, topic, roll.segment_id) do
        %{state: segment_state, length: length} -> {segment_state, length}
        nil -> :not_cached
      end

    vnode =
      case DSRSM.vnode_for(broker.dsrsm, topic) do
        {:ok, vnode_id} -> vnode_id
        _none -> :none
      end

    Logger.info(
      I18n.t(:roll_seal_recorded, segment_id: inspect(roll.segment_id), vnode: inspect(vnode), cached: inspect(cached))
    )
  end

  # A dispatch refused by a sealed segment. One that went out behind this frontend's own fence is this
  # frontend's roll overtaking its own produce, not a writer racing a seal it has not seen, so it is not
  # failed back to the client: it waits for the fence's answer if that is still on its way, and is planned
  # again at once if the answer already landed (the primary sends the answer before the refusal, so that
  # is the common order). Only once: a dispatch that is itself a second attempt fails as before. A producer
  # stream's dispatch is planned again only into segments this node leads, and otherwise fails as a second
  # attempt does (`replan_dispatch/5`).
  defp sealed_dispatch(state, ref, pending, %{behind_fence: true} = dispatch, end_offset) do
    %{range_id: range_id, segment_id: segment_id} = dispatch

    if Broker.awaiting_fence?(state.broker, range_id, segment_id, now_ms(), @roll_fence_retry_ms) do
      park_on_fence(state, range_id, {:async, ref, dispatch, end_offset})
    else
      replan_dispatch(state, ref, pending, dispatch, end_offset)
    end
  end

  defp sealed_dispatch(state, ref, pending, _dispatch, end_offset) do
    finish_async_produce(state, ref, pending, {:error, {:sealed, end_offset}})
  end

  # Holds `entry` until the fence of `range_id` answers (`handle_info/2` for `:seal_result`) or the retry
  # window runs out, whichever comes first. The window is the one after which the fence itself is resent, so
  # a produce never waits longer for an answer than the frontend does. Entries keep their arrival order.
  defp park_on_fence(state, range_id, entry) do
    parked =
      case Map.get(state.fence_parked, range_id) do
        nil ->
          token = make_ref()
          timer = Process.send_after(self(), {:fence_park_timeout, range_id, token}, @roll_fence_retry_ms)
          %{token: token, timer: timer, entries: [entry]}

        parked ->
          %{parked | entries: [entry | parked.entries]}
      end

    %{state | fence_parked: Map.put(state.fence_parked, range_id, parked)}
  end

  # `:replan` sends every held produce again, `:refuse` fails the refused dispatches with the refusal they
  # got. A held group-commit call was never refused (it was held before it was tried), so both modes simply
  # try it now, with no second hold.
  defp release_fence_parked(state, range_id, mode) do
    case Map.pop(state.fence_parked, range_id) do
      {nil, _fence_parked} ->
        state

      {parked, fence_parked} ->
        Process.cancel_timer(parked.timer)

        parked.entries
        |> Enum.reverse()
        |> Enum.reduce(%{state | fence_parked: fence_parked}, &release_parked_entry(&2, &1, mode))
    end
  end

  defp release_parked_entry(state, {:async, ref, dispatch, end_offset}, mode) do
    case {Map.get(state.async_produces, ref), mode} do
      # Already finished: another of its dispatches failed, or its safety timer fired.
      {nil, _mode} -> state
      {pending, :replan} -> replan_dispatch(state, ref, pending, dispatch, end_offset)
      {pending, :refuse} -> finish_async_produce(state, ref, pending, {:error, {:sealed, end_offset}})
    end
  end

  # A producer stream's held call was checked against the segment it would land in before it was held
  # (`lead_append/3`), and the roll it waited on may have placed the successor on another node: it is
  # checked again here, as a replanned dispatch is (`lead_replan/3`), and refused with `:not_primary` when
  # the successor is led elsewhere, its producer told by the sweep where the range went.
  defp release_parked_entry(state, {:grouped, from, topic, records}, _mode) do
    with {:ok, state} <- lead_replan(state, %{from: from, topic: topic}, records),
         {:reply, reply, state} <- grouped_append(from, topic, records, state) do
      reply_produce(from, reply, state)
      state
    else
      {:noreply, state} ->
        state

      {:error, reason, state} ->
        reply_produce(from, {:error, reason}, state)
        state
    end
  end

  # Plans one refused dispatch's records again, as a produce of their own folded into the one they belong to:
  # the refused dispatch is replaced by whatever the new plan owes (one dispatch into the successor, or more
  # if the range split meanwhile), and its placement by the new ones. A producer stream's records are
  # planned again only into one segment this node leads (`lead_append/3`): otherwise the produce, whose one
  # dispatch this was, fails with the refusal that dispatch got (`{:sealed,
  # end_offset}`), as a second attempt does, and the stream's producer, told where the range went by the
  # sweep, sends it again there.
  defp replan_dispatch(state, ref, pending, dispatch, end_offset) do
    {records, parts} = Map.pop!(pending.parts, dispatch)
    pending = %{pending | parts: parts}

    with {:ok, state} <- lead_replan(state, pending, records),
         {broker, {:ok, placements, dispatches}} <- Broker.produce_plan(state.broker, pending.topic, records) do
      state = %{state | broker: broker}
      {_parts, tags} = dispatch_async(state, ref, dispatches, false)
      {state, pending} = owe_dispatches(state, pending, tags)

      pending = %{
        pending
        | placements: pending.placements |> Map.delete(dispatch.range_id) |> Map.merge(placements),
          remaining: pending.remaining - 1 + length(dispatches)
      }

      %{state | async_produces: Map.put(state.async_produces, ref, pending)}
    else
      {:error, :not_primary, state} -> finish_async_produce(state, ref, pending, {:error, {:sealed, end_offset}})
      {:error, reason, state} -> finish_async_produce(state, ref, pending, {:error, reason})
      {broker, {:error, _reason} = error} -> finish_async_produce(%{state | broker: broker}, ref, pending, error)
    end
  end

  # Only a producer stream's produce is held to the segments this node leads; `produce/3` plans anywhere.
  defp lead_replan(state, %{from: {:stream, _from, _range_id}, topic: topic}, records),
    do: lead_append(state, topic, records)

  defp lead_replan(state, _pending, _records), do: {:ok, state}

  # Whether a producer stream's append can be written as one append into one segment this node leads: the
  # condition a stream is opened under (`with_local_range/3`), `local_ref?/1` on the segment's primary. A
  # range with no active segment has it opened now (`Malachi.Broker.produce_primaries/3`), as the plan would
  # open it, so an append that arrives after its segment sealed places the successor. Otherwise nothing is
  # planned and the append is refused with `:not_primary`:
  #
  #   * its segment is led elsewhere. A frontend that dispatched there would answer the append and raise the
  #     read horizon in its own memory (`Malachi.Broker.mark_durable/2`), which the primary that serves the
  #     range's reads (`with_consume_range/3`) never learns, so the acknowledged record would stay
  #     unreadable there until the segment sealed or that primary answered a later produce on the range;
  #   * its records go to more than one range (a split or merge retired the stream's range, and its keys now
  #     belong to several). Planned, it would be several dispatches, and one of them refused while another
  #     landed would answer the append with an error over records that were stored. Held to one range, every
  #     refusal of a stream append (`:not_primary`, or the `{:sealed, end_offset}` of its one dispatch)
  #     means nothing of it was stored, which is what lets a producer send it again as routing.
  #
  # The streams held here are swept, so one whose segment the range has moved past is told where it went
  # now (`{:stream_moved, ...}`) and its producer opens again where the move says and sends the append there.
  defp lead_append(state, topic, records) do
    case Broker.produce_primaries(state.broker, topic, records) do
      {broker, {:ok, primaries}} ->
        state = %{state | broker: broker}

        if map_size(primaries) <= 1 and Enum.all?(Map.values(primaries), &local_ref?/1),
          do: {:ok, state},
          else: {:error, :not_primary, sweep_streams(state)}

      {broker, {:error, reason}} ->
        {:error, reason, %{state | broker: broker}}
    end
  end

  defp do_open_stream(range_id, pid, state) do
    with_local_range(range_id, state, fn state, segment_id, primary ->
      token = Process.monitor(pid)
      stream = %{pid: pid, range_id: range_id, segment_id: segment_id, primary: primary}
      {:reply, {:ok, token, segment_id, self()}, %{state | streams: Map.put(state.streams, token, stream)}}
    end)
  end

  # Runs `serve` with that segment and its primary when this node leads `range_id`'s active segment
  # (placing the range's first segment when it has none), the condition a producer stream is served under;
  # otherwise answers where the range is served: the node that leads it (`:elsewhere`), or the ranges a
  # split or merge left (`:retired`). Reading has its own condition (`with_consume_range/3`).
  defp with_local_range({topic, _seq} = range_id, state, serve) do
    if topic_metadata_ready?(state, topic) do
      case Broker.stream_segment(state.broker, range_id) do
        {broker, {:ok, segment_id, primary}} ->
          state = %{state | broker: broker}

          if local_ref?(primary),
            do: serve.(state, segment_id, primary),
            else: {:reply, {:moved, :elsewhere, [{range_id, {segment_id, primary}}]}, state}

        {broker, {:error, :range_sealed}} ->
          {:reply, {:moved, :retired, targets(broker, Broker.stream_target(broker, range_id))},
           %{state | broker: broker}}

        {broker, {:error, _reason} = error} ->
          {:reply, error, %{state | broker: broker}}
      end
    else
      {:reply, {:error, :metadata_unavailable}, state}
    end
  end

  # Runs `serve` when `range_id` is read here: its active segment is led here, or it has none right now (a
  # segment just sealed by a roll or a failover, or a range nothing has written to), when its history is
  # readable from any node and no record can land until a segment opens; a consume stream then moves when
  # that segment opens on another node (`sweep_consumers/1`). Otherwise answers where the range is read,
  # as `with_local_range/3` does. Reading never places a segment.
  defp with_consume_range({topic, _seq} = range_id, state, serve) do
    cond do
      not topic_metadata_ready?(state, topic) -> {:reply, {:error, :metadata_unavailable}, state}
      not Broker.range_known?(state.broker, range_id) -> {:reply, {:error, :no_such_range}, state}
      true -> consume_target(state, range_id, serve)
    end
  end

  defp consume_target(state, range_id, serve) do
    case Broker.stream_target(state.broker, range_id) do
      {:retired, _ranges} = target -> {:reply, {:moved, :retired, targets(state.broker, target)}, state}
      {:active, segment_id, primary} -> consume_here(state, range_id, segment_id, primary, serve)
      :none -> serve.(state)
    end
  end

  defp consume_here(state, range_id, segment_id, primary, serve) do
    if local_ref?(primary),
      do: serve.(state),
      else: {:reply, {:moved, :elsewhere, [{range_id, {segment_id, primary}}]}, state}
  end

  # A broker reference that lives on this node: `{name, node}` on this node, a local pid, or a bare name.
  defp local_ref?({_name, ref_node}) when is_atom(ref_node), do: ref_node == node()
  defp local_ref?(pid) when is_pid(pid), do: node(pid) == node()
  defp local_ref?(name) when is_atom(name), do: true
  defp local_ref?(_other), do: false

  defp reply_produce({:stream, from, range_id}, reply, state),
    do: GenServer.reply(from, {reply, stream_load(state, range_id)})

  defp reply_produce(from, reply, _state), do: GenServer.reply(from, reply)

  # How much of a stream's window the range's load leaves (`Malachi.StreamWindow.scale/3`): with group
  # commit, the node's parked records from half of the most it parks; otherwise the range's records in
  # flight between the stream limits.
  defp stream_load(%{group_commit: true} = state, _range_id),
    do: StreamWindow.scale(state.pending_records, div(state.max_inflight_records, 2), state.max_inflight_records)

  defp stream_load(state, range_id),
    do:
      StreamWindow.scale(
        Map.get(state.range_inflight, range_id, 0),
        state.stream_inflight_soft,
        state.stream_inflight_hard
      )

  # Tells every open stream whose range has moved on where it belongs now, and drops it: its segment
  # sealed (a roll, or a seal found on a refusal or by the reconcile), its primary changed (a failover), or
  # its range was retired by a split or merge. Run after each of those.
  defp sweep_streams(%{streams: streams, consume: %ConsumeIndex{consumers: consumers, waiters: waiters}} = state)
       when map_size(streams) == 0 and map_size(consumers) == 0 and map_size(waiters) == 0,
       do: state

  defp sweep_streams(state) do
    state = sweep_consumers(state)

    streams =
      Map.filter(state.streams, fn {token, stream} ->
        case Broker.stream_target(state.broker, stream.range_id) do
          {:active, segment_id, primary} when segment_id == stream.segment_id and primary == stream.primary ->
            true

          target ->
            Process.demonitor(token, [:flush])

            send(
              stream.pid,
              {:stream_moved, token, moved_reason(target), targets(state.broker, target, stream.range_id)}
            )

            false
        end
      end)

    %{state | streams: streams}
  end

  # Tells every consume stream and `fetch_range` waiter whose range is no longer read here where it is read
  # now, and drops it: its range was retired by a split or merge (a position read in a split's parent goes
  # on in each child, see `Malachi.Wire`), or its active segment opened on another node. A range with no
  # active segment keeps its readers (`with_consume_range/3`).
  defp sweep_consumers(state) do
    {consumers, waiters, consume} = ConsumeIndex.take_unless(state.consume, &read_here?(state.broker, &1))

    Enum.each(consumers, fn {token, consumer} ->
      Process.demonitor(token, [:flush])
      target = Broker.stream_target(state.broker, consumer.range_id)
      send(consumer.pid, {:stream_moved, token, moved_reason(target), targets(state.broker, target, consumer.range_id)})
    end)

    Enum.each(waiters, fn {_ref, waiter} ->
      Process.cancel_timer(waiter.timer)
      target = Broker.stream_target(state.broker, waiter.range_id)
      GenServer.reply(waiter.from, {:moved, moved_reason(target), targets(state.broker, target, waiter.range_id)})
    end)

    %{state | consume: consume}
  end

  defp read_here?(broker, range_id) do
    case Broker.stream_target(broker, range_id) do
      {:active, _segment_id, primary} -> local_ref?(primary)
      {:retired, _ranges} -> false
      :none -> true
    end
  end

  # Drops the producer or consume stream `token`.
  defp drop_stream(state, token),
    do: %{state | streams: Map.delete(state.streams, token), consume: ConsumeIndex.drop_consumer(state.consume, token)}

  # A failover seals the segment before it moves the replicas (`Malachi.Cluster.Failover`), so it reaches a
  # stream as `:sealed`, as a roll does: either way the range goes on in another segment.
  defp moved_reason({:retired, _ranges}), do: :retired
  defp moved_reason(_sealed_or_replaced), do: :sealed

  # Where a moved stream goes: each range with its active segment and primary, when it has one.
  defp targets(broker, target, range_id \\ nil)
  defp targets(broker, {:retired, ranges}, _range_id), do: Enum.map(ranges, &{&1, active_of(broker, &1)})
  defp targets(_broker, {:active, segment_id, primary}, range_id), do: [{range_id, {segment_id, primary}}]
  defp targets(_broker, :none, range_id), do: [{range_id, nil}]

  defp active_of(broker, range_id) do
    case Broker.stream_target(broker, range_id) do
      {:active, segment_id, primary} -> {segment_id, primary}
      _none -> nil
    end
  end

  defp now_ms, do: System.monotonic_time(:millisecond)

  # The remote half of a reconcile, and the ONLY half that may run off this server's loop. It takes and
  # returns plain data: handing it `state.broker` and applying what it gave back would discard every
  # produce, seal and fence the loop handled while it ran. The time is from before the read, so a view is
  # never taken for younger than it is.
  defp run_reconcile(bootstrap, metadata_refresh, read_timeout) do
    warned = bootstrap_missing_vnodes(bootstrap, read_timeout)
    read_at = now_ms()
    {warned, read_at, metadata_refresh.()}
  end

  # What a pass logged, kept on the bootstrap so the next pass logs only what changed. Kept as it was
  # when the pass's result is dropped.
  defp put_warned(%{bootstrap: nil} = state, _warned), do: state
  defp put_warned(state, warned), do: %{state | bootstrap: %{state.bootstrap | warned: warned}}

  # Starts the tick's reconcile off the loop. At most one at a time: a control plane slow enough that a
  # pass outlives the tick would otherwise have its passes pile up, each with its own vnode bootstrap.
  # The skipped tick is counted, because the cost of skipping it is a view that keeps ageing.
  defp start_reconcile_task(%{metadata_refresh: nil} = state), do: state

  defp start_reconcile_task(%{reconcile_task: running} = state) when not is_nil(running) do
    Telemetry.reconcile_degraded(:skipped)
    state
  end

  defp start_reconcile_task(state) do
    generation = state.reconcile_generation
    {bootstrap, refresh, read_timeout} = {state.bootstrap, state.metadata_refresh, state.reconcile_read_timeout}

    task =
      Task.Supervisor.async_nolink(Malachi.TaskSupervisor, fn ->
        {:reconciled, generation, run_reconcile(bootstrap, refresh, read_timeout)}
      end)

    timer = Process.send_after(self(), {:reconcile_deadline, task.ref}, state.reconcile_deadline)
    %{state | reconcile_task: %{ref: task.ref, pid: task.pid, generation: generation, timer: timer}}
  end

  defp finish_reconcile_task(%{reconcile_task: %{ref: ref, timer: timer}} = state) do
    Process.demonitor(ref, [:flush])
    Process.cancel_timer(timer)
    %{state | reconcile_task: nil}
  end

  # Starts a pass of end probes off the loop, unless one is still running: a pass waiting on many silent
  # primaries outlives the tick, and passes piling up would each ask them all again.
  defp start_range_probes(%{metadata_refresh: nil} = state), do: state
  defp start_range_probes(%{range_probe: running} = state) when not is_nil(running), do: state

  defp start_range_probes(state) do
    plan = probe_plan(state)
    task = Task.Supervisor.async_nolink(Malachi.TaskSupervisor, fn -> {:ranges_probed, probe_ranges(plan)} end)
    %{state | range_probe: %{ref: task.ref, pid: task.pid}}
  end

  # Boot only, which runs only with a control plane to read, so a pass was just started: waits a bounded
  # time for it, so a node whose primaries answer serves every range from its first call. Whatever the pass
  # has not answered by then lands through `handle_info/2`.
  defp await_boot_probes(%{range_probe: %{ref: ref}} = state) do
    receive do
      {^ref, {:ranges_probed, probed}} ->
        Process.demonitor(ref, [:flush])
        apply_probes(%{state | range_probe: nil}, probed)
    after
      @boot_probe_wait_ms -> state
    end
  end

  # What a pass learned, applied to the CURRENT broker: the ends first, monotone and only for the segment each
  # range is on now (`recover_range_state/3`), then the horizons, which a range still unrecovered would not
  # take. Readers are woken, since a range recovered here serves records it refused a moment ago.
  defp apply_probes(state, {ends, horizons}) do
    broker = state.broker |> recover_range_state(ends, :keep) |> seed_horizons(horizons)
    wake_all_ranges(%{state | broker: broker})
  end

  # Boot and `reconcile_now/2`: the same pass, run on the loop and waited on. In-memory metadata has no
  # control plane to read, so there is nothing to do and nothing to wait for.
  defp reconcile_synchronously(%{metadata_refresh: nil} = state), do: state

  defp reconcile_synchronously(state) do
    {warned, read_at, result} = run_reconcile(state.bootstrap, state.metadata_refresh, state.reconcile_read_timeout)

    # A task already in flight read the control plane BEFORE this pass did, so its result would install
    # that older read over the one this pass is about to install. The journal cannot repair it either:
    # this pass drains the journal, so by the time the task's result lands there is nothing left to put
    # the difference back, and a topic created in between disappears. Bumping the generation is what
    # makes that task arrive stale and be dropped, which is the right answer: this pass read later.
    state
    |> Map.update!(:reconcile_generation, &(&1 + 1))
    |> put_warned(warned)
    |> apply_reconcile(result, read_at)
  end

  # The local half: pure with respect to the network, and applied to the CURRENT broker, whichever pass
  # produced the data.
  defp apply_reconcile(state, result, read_at) do
    case result do
      nil ->
        # The single ra cluster answered nothing this tick, so the cache keeps the view it holds. The
        # sharded refresh reports its silent vnodes by id and never answers nil.
        state

      {dsrsm, unreachable} ->
        # Refresh the range end offsets along with the metadata: a frontend's read horizon is its
        # local offsets map, which only advances for produces IT handles, so writes flowing through
        # OTHER frontends (or landed while this node was down) would otherwise stay invisible to its
        # reads forever. The seeding is monotone (max), so refreshing never rewinds live state.
        #
        # `unreachable` keeps this tick from erasing the topics of a vnode that did not answer, which
        # would make every read of them succeed with zero records for as long as it stayed silent.
        # `drop_stale_active_segments/1` right after the cache swap, so a segment sealed on ANOTHER node
        # stops being routed at here within one reconcile instead of only when the store refuses a batch.
        # The read this installs was taken BEFORE the commands applied on this loop since the last
        # pass, and a re-seed REPLACES a reachable vnode's metadata. Without the replay, a topic
        # created, a range split or a group position committed while the task was reading is undone
        # here and stays undone until a later pass happens to read it back, during which a produce is
        # refused as :no_such_topic and a consumer is handed a position it already passed.
        {journaled, broker} = Broker.take_journal(state.broker)

        broker =
          broker
          |> Broker.put_cache(dsrsm, unreachable)
          |> Broker.replay_journal(journaled)
          |> Broker.drop_stale_active_segments()

        sweep_streams(%{
          state
          | broker: broker,
            vnodes_read_at: vnodes_read_at(state, dsrsm, unreachable, read_at)
        })
        |> wake_all_ranges()
    end
  end

  # A consume stream or a `fetch_range` is woken by a produce through this broker to its range, and a write
  # through another node (or one that landed while this node was down) never reaches it that way: the
  # reconcile tick above is where this broker learns of it, so every range with a reader is woken on that
  # tick too. A seal of another node's writes makes them durable here, and reaches its readers then.
  defp wake_all_ranges(state), do: wake_ranges(state, ConsumeIndex.ranges(state.consume))

  # The vnodes this broker has read at least once since boot. A vnode that has never answered has no
  # view to fall back on, so its topics cannot be served at all, and that is the difference between a
  # cache that is stale and one that is blank. Monotone: once seen, a later outage does not unsee it, and
  # leaves the time of the last read that answered (`topic_metadata_age/2`).
  defp vnodes_read_at(state, dsrsm, unreachable, read_at) do
    read = DSRSM.vnode_ids(dsrsm) -- unreachable
    Map.merge(state.vnodes_read_at, Map.new(read, &{&1, read_at}))
  end

  # Bootstrap step: only the leader acts, and only on vnodes whose cluster is not yet ready, and of those
  # only on the ones it may form. A seed is where a vnode was first formed, not where it is now, so:
  #
  #   * a vnode the ring marks as formed is never formed again: its members exist somewhere, and a group
  #     formed over its seed would stand empty in front of them;
  #   * any other vnode is formed only when every node that could hold it (its seed, the configured
  #     nodes and every node of the view, whatever its status) answered the registration probe and none
  #     registers a member of it. A registration is a member that exists; silence is a member that may.
  #
  # Every reason not to form is logged once (`warned`, handed back to the server).
  #
  # `ready?/2` is bounded like every other read the reconcile makes, and so is the probe.
  # `MetadataServer.start/2` is NOT: it reaches `:ra.start_cluster`, bounded by its own timeout rather
  # than this one. That is why the periodic pass runs off the loop behind a deadline, and why the boot
  # pass, which does run on the loop, is the one place this can still cost more than its bound.
  defp bootstrap_missing_vnodes(nil, _read_timeout), do: MapSet.new()

  defp bootstrap_missing_vnodes(bootstrap, read_timeout) do
    if bootstrap.orchestrator?.() do
      bootstrap.vnodes
      |> not_ready(bootstrap.replicated, read_timeout)
      |> gate_bootstrap(bootstrap, read_timeout)
      |> Enum.reduce(MapSet.new(), &warn_once(&1, &2, bootstrap.warned))
    else
      bootstrap.warned
    end
  end

  # The reasons not to form, one per vnode or one for the pass; the vnodes that may be formed are
  # started here, in sequence (see `not_ready/3`).
  defp gate_bootstrap([], _bootstrap, _read_timeout), do: []

  defp gate_bootstrap(missing, %{formed: :unknown}, _read_timeout),
    do: [{:bootstrap_marks_unknown, count: length(missing)}]

  defp gate_bootstrap(missing, bootstrap, read_timeout) do
    {marked, unmarked} = Enum.split_with(missing, fn {vnode_id, _token, _nodes} -> vnode_id in bootstrap.formed end)
    marked_reasons = for {vnode_id, _token, _nodes} <- marked, do: {:bootstrap_vnode_formed_not_ready, vnode: vnode_id}
    marked_reasons ++ gate_unmarked(unmarked, bootstrap, read_timeout)
  end

  defp gate_unmarked([], _bootstrap, _read_timeout), do: []

  defp gate_unmarked(unmarked, bootstrap, read_timeout) do
    case universe(bootstrap) do
      :unknown ->
        [{:bootstrap_universe_unknown, count: length(unmarked)}]

      extra ->
        universes = Map.new(unmarked, fn {vnode_id, _token, nodes} -> {vnode_id, nodes ++ extra} end)
        {verdicts, _failed} = VnodeRegistrations.verdicts_by(universes, read_timeout, bootstrap.probe)

        Enum.flat_map(unmarked, fn {vnode_id, _token, nodes} ->
          case Map.fetch!(verdicts, vnode_id) do
            :none ->
              _ = MetadataServer.start(vnode_id, nodes)
              []

            {:registered, holders} ->
              [{:bootstrap_vnode_registered, vnode: vnode_id, nodes: holders}]

            {:silent, silent} ->
              [{:bootstrap_vnode_silent, vnode: vnode_id, nodes: silent}]
          end
        end)
    end
  end

  defp universe(%{universe: universe}) do
    universe.()
  catch
    :exit, _reason -> :unknown
  end

  defp warn_once({key, bindings} = reason, warned, previous) do
    unless MapSet.member?(previous, reason) do
      Logger.warning(I18n.t(key, Enum.map(bindings, fn {name, value} -> {name, inspect(value)} end)))
    end

    MapSet.put(warned, reason)
  end

  # The readiness checks are independent and each can cost the whole `read_timeout`, so they run
  # concurrently. In sequence, a pass over n silent vnodes cost n times that before the metadata read
  # even began, and this pass runs ON THIS LOOP at boot and in `reconcile_now/2`.
  #
  # The starts that follow stay sequential on purpose: each reaches `:ra.start_cluster`, which on its
  # timeout kills the starts still pending and deletes the members it started, while a start already
  # queued on a slow node can finish afterwards. Firing n of those at once would pile that onto the slow
  # node rather than bound it.
  defp not_ready(vnodes, replicated, read_timeout) do
    vnodes
    |> BoundedFanout.map(
      read_timeout,
      fn {vnode_id, _token, _nodes} = vnode ->
        if MetadataServer.ready?(ReplicatedDSRSM.server_for(replicated, vnode_id), read_timeout), do: nil, else: vnode
      end,
      # A check that overran its own bound says nothing about the cluster, and reading it as not ready
      # is the harmless half: starting one that is already formed is refused by the name and ignored.
      fn vnode -> vnode end
    )
    |> Enum.reject(&is_nil/1)
  end

  # An empty live set is ignored (keep the last non-empty one); no source leaves the broker as-is, and so
  # does a source that did not answer. The source is the membership server, a sibling the supervisor
  # restarts on its own; a call into it that exits while it is down says nothing about which brokers are
  # alive, and letting that exit take this broker down would cost every client its connection over a
  # refresh that can simply wait for the next tick. A single node runs that server too (it is a
  # one-member cluster), so this is the path every deployment takes.
  # The live broker set and their attributes, from their sources (a source that is nil is not refreshed).
  defp refresh_placement(state) do
    broker =
      state.broker
      |> refresh_broker_set(state.live_brokers)
      |> refresh_broker_attributes(state.broker_attributes)

    %{state | broker: broker}
  end

  defp refresh_broker_set(broker, nil), do: broker

  defp refresh_broker_set(broker, live_brokers) do
    case ask_membership(live_brokers, []) do
      [] ->
        broker

      live ->
        report_replica_floor(broker, live)
        Broker.set_brokers(broker, live)
    end
  end

  # Says once when the view new segments are placed by falls below the replica floor, and once when it is
  # back, rather than on every produce refused meanwhile: those are counted
  # (`Malachi.Metrics.increment_segment_refused_insufficient_replicas/0`).
  defp report_replica_floor(broker, live) do
    case {Broker.below_replica_floor?(broker, broker.brokers), Broker.below_replica_floor?(broker, live)} do
      {false, true} ->
        Logger.warning(
          I18n.t(:replica_floor_unmet,
            live: inspect(live),
            floor: Broker.replica_floor(broker),
            cluster_size: broker.cluster_size,
            replication_factor: broker.replication_factor
          )
        )

      {true, false} ->
        Logger.info(I18n.t(:replica_floor_met, live: inspect(live), floor: Broker.replica_floor(broker)))

      _unchanged ->
        :ok
    end
  end

  defp refresh_broker_attributes(broker, nil), do: broker

  defp refresh_broker_attributes(broker, attributes_fun) do
    case ask_membership(attributes_fun, :unanswered) do
      :unanswered -> broker
      attributes -> Broker.set_broker_attributes(broker, attributes)
    end
  end

  defp ask_membership(fun, unanswered) do
    fun.()
  catch
    :exit, _reason -> unanswered
  end

  # What readiness reports: every vnode on the ring has been read at least once, so this node holds a
  # view of the whole keyspace and can answer for any topic routed to it. The same question the read
  # path asks per topic in `topic_metadata_ready?/2`, asked about the node, because a load balancer
  # routes topics it cannot enumerate.
  #
  # Deliberately NOT "is the control plane answering right now". A refresh that fails leaves the last
  # view in place and this node keeps serving from it correctly, so reporting it unready would take a
  # working node out of rotation. Worse, every node sees the same control-plane outage at the same
  # moment, so that answer empties the load balancer precisely when all of its backends still work.
  # The view goes stale during such an outage, which is a real cost, and the honest place to surface it
  # is a signal an operator watches rather than one a router acts on.
  defp all_vnodes_seen?(%{metadata_refresh: nil}), do: true

  defp all_vnodes_seen?(state) do
    state.broker.dsrsm |> DSRSM.vnode_ids() |> Enum.all?(&is_map_key(state.vnodes_read_at, &1))
  end

  defp metadata_standing(%{metadata_refresh: nil}), do: :local

  defp metadata_standing(state) do
    if all_vnodes_seen?(state) do
      vnodes = DSRSM.vnode_ids(state.broker.dsrsm)
      now = now_ms()
      {:read, vnodes |> Enum.map(&max(0, now - Map.fetch!(state.vnodes_read_at, &1))) |> Enum.max(fn -> 0 end)}
    else
      :unread
    end
  end

  # Whether this broker holds a view of `topic`'s metadata that it is entitled to answer from. Without a
  # metadata authority (the in-memory measurement mode) the local metadata is the only copy there is, so
  # there is nothing to wait for. With one, the topic's vnode must have answered at least once: until
  # then the cache holds an empty placeholder for it, which reads exactly like a topic that exists and is
  # drained.
  defp topic_metadata_ready?(%{metadata_refresh: nil}, _topic), do: true

  defp topic_metadata_ready?(state, topic) do
    case DSRSM.vnode_for(state.broker.dsrsm, topic) do
      {:ok, vnode_id} -> is_map_key(state.vnodes_read_at, vnode_id)
      # An empty ring routes nowhere; there is no vnode to have heard from, so nothing to gate on.
      {:error, :empty} -> true
    end
  end

  # How long ago this broker last read `topic`'s vnode, in ms, and `nil` while it never has: the gate of
  # `topic_metadata_ready?/2`, with the age. Without a metadata authority the local copy is never old.
  defp topic_metadata_age(%{metadata_refresh: nil}, _topic), do: 0

  defp topic_metadata_age(state, topic) do
    with {:ok, vnode_id} <- DSRSM.vnode_for(state.broker.dsrsm, topic),
         {:ok, read_at} <- Map.fetch(state.vnodes_read_at, vnode_id) do
      max(0, now_ms() - read_at)
    else
      _never_read -> nil
    end
  end

  # The one place a record gets its expiry (`Malachi.Log.Expiry`), before anything is measured, planned or parked:
  # what a fence or a roll holds back and plans again is the stamped record, so waiting never lengthens a life.
  # `request` waits here when the topic's policy has to be read first (`Malachi.BrokerServer.TtlDefaults`).
  defp stamp(state, topic, records, request) do
    case ttl_default(state, topic, request) do
      {{:ok, default}, state} ->
        case Expiry.stamp(records, default, state.broker.clock.()) do
          {:ok, records} -> {:ok, records, state}
          {:error, reason} -> {:error, reason, state}
        end

      {:wait, state} ->
        {:wait, state}
    end
  end

  defp ttl_default(state, topic, request) do
    case Broker.topic_policy_name(state.broker, topic) do
      {:ok, name} when is_binary(name) ->
        {verdict, due} = TtlDefaults.lookup(state.ttl_defaults, name, now_ms())
        state = if due == :read, do: read_ttl_default(state, name), else: state

        if verdict == :wait,
          do: {:wait, %{state | ttl_defaults: TtlDefaults.wait(state.ttl_defaults, name, request)}},
          else: {verdict, state}

      # a topic that does not exist is refused by the produce itself
      _no_policy_or_topic ->
        {{:ok, nil}, state}
    end
  end

  defp read_ttl_default(state, name) do
    reader = state.policy_reader

    task =
      Task.Supervisor.async_nolink(Malachi.TaskSupervisor, fn ->
        with {:ok, policy} <- reader.(name),
             do: {:ttl_default, policy |> Policy.effective_policy_only(:default_ttl_ms) |> elem(0)}
      end)

    %{state | ttl_defaults: TtlDefaults.reading(state.ttl_defaults, task.ref, name)}
  end

  defp finish_ttl_read(state, ref, answer) do
    {verdict, waiting, defaults} = TtlDefaults.finish(state.ttl_defaults, ref, answer, now_ms())
    Enum.reduce(waiting, %{state | ttl_defaults: defaults}, &resume_produce(&2, verdict, &1))
  end

  defp resume_produce(state, :run, {request, from}) do
    case handle_call(request, from, state) do
      {:reply, reply, state} ->
        GenServer.reply(from, reply)
        state

      {:noreply, state} ->
        state
    end
  end

  defp resume_produce(state, :refuse, {{:stream_produce, range_id, _records, _ctx}, from}) do
    reply_produce({:stream, from, range_id}, {:error, :policy_unavailable}, state)
    state
  end

  defp resume_produce(state, :refuse, {{:produce, _topic, _records, _ctx}, from}) do
    reply_produce(from, {:error, :policy_unavailable}, state)
    state
  end

  defp do_produce(from, topic, records, ctx, state) do
    # Attach the caller's context so the broker span is a child of the caller's (for a stream append, the
    # `malachi.produce` span `Malachi.ProducerStreams` opened), and the downstream replication span
    # (started inside Broker.produce) is a grandchild. Detach after.
    token = Ctx.attach(ctx)

    try do
      Tracer.with_span "malachi.broker.produce" do
        Tracer.set_attributes(%{"malachi.topic" => topic, "malachi.records" => length(records)})

        if state.group_commit do
          produce_grouped(from, topic, records, state)
        else
          produce_async(from, topic, records, state)
        end
      end
    after
      Ctx.detach(token)
    end
  end

  # Synchronous produce (group commit off): replicate the batch through `replicate/5`, which fsyncs on a
  # quorum before returning, then reply and wake consumers. The historical default; unchanged behavior.
  # Non-blocking produce (the NorthGuard end-to-end pipelined shape): plan the produce in this loop
  # (routing, segment opening, optimistic offset commit), fire the replication dispatches as casts, park
  # the caller, and reply from the `:replicate_result` messages. The loop is free for the next produce
  # while replication runs, so a node's throughput is no longer one produce per replication round trip.
  defp produce_async(from, topic, records, state) do
    case Broker.produce_plan(state.broker, topic, records) do
      {broker, {:ok, placements, []}} ->
        # Nothing to replicate (an empty batch): complete immediately.
        {:reply, {:ok, placements}, %{state | broker: broker}}

      {broker, {:ok, placements, dispatches}} ->
        # The plan's counter is a RESERVATION, so no roll may settle yet: only the primary's answers,
        # folded in by `adopt_result/4` as each dispatch lands, say where the segment really ends.
        state = %{state | broker: broker}
        ref = make_ref()
        {parts, tags} = dispatch_async(state, ref, dispatches, true)

        timer = Process.send_after(self(), {:produce_timeout, ref}, @async_produce_timeout)

        pending = %{
          from: from,
          topic: topic,
          placements: placements,
          remaining: length(dispatches),
          parts: parts,
          timer: timer,
          owed: %{}
        }

        {state, pending} = owe_dispatches(state, pending, tags)
        {:noreply, %{state | async_produces: Map.put(state.async_produces, ref, pending)}}

      {broker, {:error, _reason} = error} ->
        {:reply, error, %{state | broker: broker}}
    end
  end

  # Casts each dispatch to its primary, tagged with what its answer needs. A dispatch into a segment whose
  # roll fence this frontend already sent is marked `behind_fence`: the primary takes the fence first, so it
  # will refuse the dispatch, and `sealed_dispatch/5` plans it again instead of failing it. Only those keep
  # their records (the returned `parts`), so the common produce holds nothing extra. `first_attempt?` false
  # marks none, which is what bounds a produce to one replan.
  defp dispatch_async(state, ref, dispatches, first_attempt?) do
    now = now_ms()

    Enum.reduce(dispatches, {%{}, []}, fn d, {parts, tags} ->
      behind_fence? =
        first_attempt? and Broker.awaiting_fence?(state.broker, d.range_id, d.segment_id, now, @roll_fence_retry_ms)

      tag = %{range_id: d.range_id, segment_id: d.segment_id, last: d.last, count: d.count, behind_fence: behind_fence?}

      ReplicationServer.replicate_async(
        d.primary,
        d.segment_id,
        d.replica_set,
        d.base_offset,
        d.records,
        self(),
        {ref, tag},
        d.format
      )

      parts = if behind_fence?, do: Map.put(parts, tag, d.records), else: parts
      {parts, [tag | tags]}
    end)
  end

  # The records each range has in flight (dispatched, no answer yet), which a producer stream's window
  # scales by (`Malachi.StreamWindow`). A produce owes the counter its dispatches until each answers or
  # the produce finishes, whichever comes first: a straggler answering after that changes nothing.
  defp owe_dispatches(state, pending, tags) do
    range_inflight =
      Enum.reduce(tags, state.range_inflight, fn tag, acc ->
        Map.update(acc, tag.range_id, tag.count, &(&1 + tag.count))
      end)

    {%{state | range_inflight: range_inflight},
     %{pending | owed: Enum.reduce(tags, pending.owed, &Map.put(&2, &1, true))}}
  end

  defp settle_dispatch(state, pending, tag) do
    if Map.has_key?(pending.owed, tag),
      do: {release_inflight(state, [tag]), %{pending | owed: Map.delete(pending.owed, tag)}},
      else: {state, pending}
  end

  defp release_inflight(state, tags) do
    range_inflight =
      Enum.reduce(tags, state.range_inflight, fn tag, acc ->
        case Map.get(acc, tag.range_id, 0) - tag.count do
          left when left > 0 -> Map.put(acc, tag.range_id, left)
          _none -> Map.delete(acc, tag.range_id)
        end
      end)

    %{state | range_inflight: range_inflight}
  end

  # Folds one dispatch's primary-assigned end offset into the produce: when it matches the plan this
  # is a no-op; when frontends interleaved, the batch's placement becomes the actual contiguous span
  # `[actual - count + 1, actual]` and the local counter jumps forward to the primary's end.
  defp adopt_result(state, pending, dispatch, actual) do
    %{range_id: range_id, segment_id: segment_id, last: expected, count: count} = dispatch

    if actual == expected do
      # Nothing to move, but the primary's answer is still the range's end, which is what an unrecovered
      # range was waiting for: adopting it is a no-op on the counter and ends the wait.
      {%{state | broker: Broker.adopt_offsets(state.broker, range_id, segment_id, actual)}, pending}
    else
      # The placements always follow the primary's truth, even when the counter no longer does: the
      # client must be told where its records actually landed. The counter, in contrast, is only moved
      # when the dispatch still names the range's write head (see `Broker.adopt_offsets/4`).
      placements = Map.put(pending.placements, range_id, {actual - count + 1, actual})
      state = %{state | broker: Broker.adopt_offsets(state.broker, range_id, segment_id, actual)}
      {state, %{pending | placements: placements}}
    end
  end

  defp finish_async_produce(state, ref, pending, reply) do
    Process.cancel_timer(pending.timer)
    state = release_inflight(state, Map.keys(pending.owed))
    reply_produce(pending.from, reply, state)

    wake_readers(%{state | async_produces: Map.delete(state.async_produces, ref)}, reply)
  end

  # Group-commit produce: `append/5` buffers the batch (no fsync) and reserves offsets exactly as the sync
  # path does, so the routing/offset code is shared; the client reply is parked until the next
  # `:group_flush` makes it durable. A routing/append error (bad topic, unroutable key) is returned now,
  # not parked, since nothing was buffered.
  #
  # A call for a topic with a roll fence still awaited is held until that fence answers (`park_on_fence/3`)
  # rather than tried and refused. Unlike an async dispatch it cannot be replanned after a refusal: the
  # executing produce may already have appended the batch's other ranges, and trying it again would store
  # those twice. Held BEFORE it is tried, nothing has been stored yet.
  defp produce_grouped(from, topic, records, state) do
    case Broker.range_awaiting_fence(state.broker, topic, now_ms(), @roll_fence_retry_ms) do
      nil -> grouped_append(from, topic, records, state)
      range_id -> {:noreply, park_on_fence(state, range_id, {:grouped, from, topic, records})}
    end
  end

  defp grouped_append(from, topic, records, state) do
    if state.pending_records >= state.max_inflight_records do
      # Backpressure: shed load gracefully. Replying now (fast) keeps the caller's produce call from timing
      # out and crashing its connection; the client sees an `:overloaded` error and backs off.
      {:reply, {:error, :overloaded}, state}
    else
      case Broker.produce(state.broker, topic, records, &ReplicationServer.append/6) do
        {broker, {:ok, _placements} = reply} ->
          waiter = %{from: from, reply: reply, topic: topic}
          pending_records = state.pending_records + length(records)

          # A roll this batch tripped is sent its fence here, after the append it follows, so the end the
          # fence answers includes this batch.
          state =
            send_roll_fences(%{
              state
              | broker: broker,
                pending_produce: [waiter | state.pending_produce],
                pending_records: pending_records
            })

          # Flush eagerly once enough is parked so each fsync (and so each reply) stays bounded; otherwise
          # let the interval timer fire.
          if pending_records >= state.flush_max_records do
            {:noreply, do_flush(state)}
          else
            {:noreply, ensure_flush_timer(state)}
          end

        {broker, {:error, _reason} = error} ->
          # a sealed refusal dropped the segment from the cache: a stream bound to it is moved now
          {:reply, error, sweep_streams(%{state | broker: broker})}
      end
    end
  end

  # Schedules the next flush only when none is already pending, so a burst of produces shares one timer.
  defp ensure_flush_timer(%{gc_timer: nil} = state) do
    %{state | gc_timer: Process.send_after(self(), :group_flush, state.gc_interval)}
  end

  defp ensure_flush_timer(state), do: state

  # After a produce, wakes the readers of the ranges it wrote: an acknowledged produce's records are
  # durable, which is what consume streams and `fetch_range` read up to. A reconcile tick wakes every range
  # (`wake_all_ranges/1`).
  defp wake_readers(state, {:error, _reason}), do: state

  defp wake_readers(state, {:ok, placements}) do
    placements = Map.new(placements)
    wake_ranges(%{state | broker: Broker.mark_durable(state.broker, placements)}, Map.keys(placements))
  end

  # Hands the readers of each of `range_ids` whose range's durable records now end past what they read a
  # view of the range to read from, one view per range: a waiting consume stream (`armed`) is sent
  # `{:consume_wake, ...}` and reads until it asks again, a waiting `fetch_range` is answered.
  defp wake_ranges(state, range_ids) do
    range_ids
    |> Enum.filter(&ConsumeIndex.readers?(state.consume, &1))
    |> Enum.reduce(state, fn range_id, state ->
      {%{view: view, sealed_end: sealed}, state} = wake_view(state, range_id)
      durable_end = Broker.durable_end(state.broker, range_id, sealed)
      own = Broker.own_source(state.broker, range_id)
      ready? = &(own != nil and Broker.ready_at?(&1.position, own, durable_end))
      {consumers, waiters, consume} = ConsumeIndex.take_ready(state.consume, range_id, durable_end, ready?)
      view = ReadView.put_end(view, range_id, durable_end)
      epoch = Broker.view_epoch(state.broker)

      consume =
        Enum.reduce(consumers, consume, fn
          {token, %{view_epoch: ^epoch} = consumer}, consume ->
            send(consumer.pid, {:consume_wake, token, {:unchanged, durable_end}, state.skip_reporter})
            consume

          {token, consumer}, consume ->
            send(consumer.pid, {:consume_wake, token, view, state.skip_reporter})
            ConsumeIndex.viewed(consume, token, epoch)
        end)

      Enum.each(waiters, fn {_ref, waiter} ->
        Process.cancel_timer(waiter.timer)
        GenServer.reply(waiter.from, {:ok, waiter.position, view, state.skip_reporter})
      end)

      %{state | consume: consume}
    end)
  end

  # The view of `range_id` the readers woken on it read through, without its own end (each wake sets it),
  # and where its last sealed segment ends: built once per view epoch and kept until the epoch moves, which
  # drops every view built before it. A consume stream already handed the view of this epoch is sent only
  # the range's new end (`{:unchanged, durable_end}`), so a produce costs neither a walk of the range's
  # segments nor a copy of them per reader.
  defp wake_view(state, range_id) do
    epoch = Broker.view_epoch(state.broker)
    views = if state.wake_views.epoch == epoch, do: state.wake_views.views, else: %{}

    case Map.fetch(views, range_id) do
      {:ok, entry} ->
        {entry, state}

      :error ->
        view = ReadView.new(state.broker, [range_id])
        entry = %{view: view, sealed_end: ReadView.sealed_end(view, range_id)}
        {entry, %{state | wake_views: %{epoch: epoch, views: Map.put(views, range_id, entry)}}}
    end
  end

  defp arm(state, token, seen_end) do
    case ConsumeIndex.fetch_consumer(state.consume, token) do
      {:ok, consumer} ->
        wake_ranges(%{state | consume: ConsumeIndex.arm(state.consume, token, seen_end)}, [consumer.range_id])

      :error ->
        state
    end
  end

  defp fetch_reply(state, waiter),
    do: {:ok, waiter.position, Broker.consume_view(state.broker, waiter.range_id), state.skip_reporter}

  # Control-plane authority, most specific first, returning `{broker_opts, metadata_refresh, bootstrap}`
  # where `metadata_refresh` re-seeds the local cache from the ra clusters (`nil` for in-memory) and
  # `bootstrap` drives the leader's reconcile loop (`nil` unless sharded):
  #   * `:metadata_vnodes`. A sharded control plane: one ra cluster per vnode, each placed on its own
  #     `nodes`, routed by topic. Every node only *routes* at boot; the reconcile loop bootstraps the
  #     clusters on whichever node is currently the leader. `metadata_vnodes` is `[{vnode_id, token,
  #     nodes}]`.
  #   * `:metadata_cluster`: a single ra cluster, the whole metadata in one Raft group (D-a/D1 HA).
  #   * neither, in-memory metadata (single node).
  defp with_metadata_authority(opts, _cluster, _nodes, [_ | _] = vnodes, orchestrator?, read_timeout) do
    replicated = build_replicated(vnodes)
    # Publish the topic→vnode routing so consumer-group coordination is forwarded to the owning node
    # (the same HashRing the metadata is sharded by). Absent in single-node/in-memory → coordination
    # stays local.
    CoordinatorRouter.put_topology(replicated.ring, replicated.vnodes)
    # Bounded like every other read the reconcile makes: this one runs inside `init/1`, where an
    # unbounded read of n silent vnodes used to cost 5s each before the supervisor saw the child start.
    {:ok, cache, _unreachable} = ReplicatedDSRSM.snapshot(replicated, timeout: read_timeout)

    new_opts =
      opts
      |> Keyword.put(:dsrsm, cache)
      |> Keyword.put(:command_fun, sharded_command_fun(replicated))

    refresh = sharded_refresh(replicated, read_timeout)
    bootstrap = %{orchestrator?: orchestrator?, vnodes: vnodes, replicated: replicated}
    {new_opts, refresh, bootstrap}
  end

  defp with_metadata_authority(opts, nil, _nodes, _no_vnodes, _orchestrator?, _read_timeout), do: {opts, nil, nil}

  defp with_metadata_authority(opts, cluster_name, nodes, _no_vnodes, _orchestrator?, read_timeout) do
    {server_id, seed} = boot_metadata(cluster_name, nodes)
    # Consumer-group coordination follows this group's leader, so members connected to any node reach one
    # coordinator rather than each node's own.
    CoordinatorRouter.put_leader(server_id)

    new_opts =
      opts
      |> Keyword.put(:dsrsm, DSRSM.single(seed))
      |> Keyword.put(:command_fun, raft_command_fun(server_id))

    {new_opts, single_cluster_refresh(server_id, read_timeout), nil}
  end

  # The member of the unsharded metadata this broker goes through, and the state it starts from. Its membership is
  # the configured nodes: a node that never ran it asks them before it forms it, and again while the member is
  # awaited, as at a first formation whose nodes start together. A group without a leader is waited for too (one
  # being elected, or one `Malachi.Cluster.GroupRecovery` has yet to complete): the single cluster is all or
  # nothing, with no partial view to start on. One deadline, the ring's, covers the start and the read. Past it
  # the broker stops saying what it waited for: exiting in `init/1` answers `{:error, reason}` to its starter.
  defp boot_metadata(cluster_name, nodes) do
    timeout_ms = Application.get_env(:malachi, :log_ring_boot_timeout_ms, 60_000)
    deadline = System.monotonic_time(:millisecond) + timeout_ms

    attempt = fn ->
      left = max(deadline - System.monotonic_time(:millisecond), 0)

      with {:ok, server_id} <- MetadataServer.start_awaited(cluster_name, nodes, timeout_ms: left),
           {:ok, seed} <- MetadataServer.query(server_id, &Function.identity/1) do
        {:ok, {server_id, seed}}
      else
        {:awaiting, _member} = awaiting -> {:error, awaiting}
        {:error, _reason} = error -> error
      end
    end

    case RingBoot.read_until(attempt, timeout_ms: timeout_ms) do
      {:ok, server_and_seed} ->
        server_and_seed

      {:error, reason} ->
        Logger.error(
          I18n.t(:boot_metadata_unavailable, store: inspect(cluster_name), timeout: timeout_ms, reason: inspect(reason))
        )

        exit({:metadata_unavailable, reason})
    end
  end

  # Builds the sharded control plane's ReplicatedDSRSM as routing-only: every vnode keeps its seed and is
  # resolved on each call (`Malachi.Cluster.VnodeLocation`), without starting its cluster. The reconcile
  # loop starts the clusters on the current leader (see `bootstrap_missing_vnodes/2`), so exactly one
  # node bootstraps each vnode and the role fails over with leadership.
  defp build_replicated(vnodes) do
    Enum.reduce(vnodes, ReplicatedDSRSM.new(), fn {vnode_id, token, nodes}, replicated ->
      {:ok, replicated} = ReplicatedDSRSM.route_vnode(replicated, vnode_id, token, nodes)
      replicated
    end)
  end

  # A refresh that re-reads the single ra cluster into a one-vnode DSRSM; nil if the cluster is
  # momentarily unreachable (a leader election), so the cache is simply left as-is that tick. The one
  # vnode is either read or not read, so the unreachable list this returns is always empty: a failure
  # is the `nil`, on which `apply_reconcile/2` keeps the view it holds.
  defp single_cluster_refresh(server_id, read_timeout) do
    fn ->
      case MetadataServer.query(server_id, &Function.identity/1, read_timeout) do
        {:ok, metadata} -> {DSRSM.single(metadata), []}
        {:error, _reason} -> nil
      end
    end
  end

  # The sharded equivalent. Unlike the single cluster it can be PARTLY readable, so it never answers
  # nil: it answers the vnodes it read plus the ids of the ones it did not, and the caller keeps its
  # own view of those rather than accepting the empty placeholder.
  defp sharded_refresh(replicated, read_timeout) do
    fn ->
      {:ok, dsrsm, unreachable} = ReplicatedDSRSM.snapshot(replicated, timeout: read_timeout)
      {dsrsm, unreachable}
    end
  end

  # A command function over the sharded control plane: route the command's topic (via the cache's
  # ring, shared with `replicated`) to its vnode and apply it through that vnode's ra cluster, keeping
  # the local cache in step (deterministic apply).
  defp sharded_command_fun(replicated) do
    fn dsrsm, topic, command ->
      {:ok, vnode_id} = DSRSM.vnode_for(dsrsm, topic)
      server_id = ReplicatedDSRSM.server_for(replicated, vnode_id)
      DSRSM.update_vnode(dsrsm, topic, &ReplicatedMetadata.apply_command(server_id, &1, command))
    end
  end

  @doc """
  Rebuilds a sharded broker's metadata routing for a new ring `topology` (a vnode split adopted via
  gossip): the local read cache takes the new ring: existing vnodes keep their cached `Metadata`, a
  newly-added vnode starts **empty** until the next refresh from `ra`, and the write path is re-routed
  over the topology's seeds, resolved on each call (`Malachi.Cluster.VnodeLocation.resolve/3`). Pure: the
  metadata catch-up for a new/changed vnode is the separate refresh side effect. Returns the new broker.
  """
  @spec adopt_topology(Broker.t(), RingTopology.t()) :: Broker.t()
  def adopt_topology(%Broker{} = broker, %RingTopology{ring: ring} = topology) do
    metadata_by_vnode =
      Map.new(HashRing.vnode_ids(ring), fn vnode_id ->
        {vnode_id, Map.get(broker.dsrsm.vnodes, vnode_id, Metadata.new())}
      end)

    %{
      broker
      | dsrsm: DSRSM.seed(ring, metadata_by_vnode),
        command_fun: sharded_command_fun(replicated_of(topology))
    }
  end

  # The ReplicatedDSRSM (routing view) for a topology: its ring plus each vnode's seed.
  defp replicated_of(%RingTopology{ring: ring} = topology) do
    %ReplicatedDSRSM{ring: ring, vnodes: RingTopology.seeds(topology)}
  end

  # The bootstrap pass for an adopted `topology`. Every field of it that comes from the ring is rebuilt
  # here, together, and nowhere else. A pass that kept the boot list while the routing view moved on
  # never bootstrapped a vnode a split added, and for a vnode that had left the ring its readiness check
  # asked the new routing view for a server it no longer has: a KeyError that killed the pass, on this
  # loop at boot and in `reconcile_now/2`, and in the task on every tick (#242). `orchestrator?` is the
  # one field that does not come from the ring, so it is kept.
  #
  # The `nodes` of each vnode are its seed, and the pass may form a cluster over them only under the rules
  # of `bootstrap_missing_vnodes/2`: never for a vnode the ring marks as formed, and for any other only
  # when every node that could hold it answered and none registers it. The marks come from the adopted
  # ring, so a split's new vnode, published already marked, is never formed by this pass.
  defp adopt_bootstrap(nil, _topology, _replicated), do: nil

  defp adopt_bootstrap(bootstrap, topology, replicated) do
    Map.merge(bootstrap, %{
      vnodes: RingTopology.vnode_placement(topology),
      replicated: replicated,
      formed: RingTopology.formed(topology)
    })
  end

  # What the bootstrap pass may form, from the options the application hands in:
  #
  #   * `:metadata_topology` - the ring `Malachi.Application.boot_topology/3` resolved, and
  #     `:metadata_topology_fn` the one the membership holds now; the marks come from whichever has the
  #     higher version. Given as `nil`, no source is known and the pass forms nothing (`:unknown`). Not
  #     given at all (a direct caller, a test) nothing is marked, and every vnode goes through the probe.
  #   * `:bootstrap_universe` - `(-> [node] | :unknown)`, the nodes besides the seeds that could hold a
  #     vnode: the configured ones and every node of the membership view. Default none.
  #   * `:bootstrap_probe` - the registration probe (`Malachi.Cluster.VnodeRegistrations.probe/3`).
  defp pop_bootstrap_gate(opts) do
    {topology, opts} = Keyword.pop(opts, :metadata_topology, :not_given)
    {topology_fn, opts} = Keyword.pop(opts, :metadata_topology_fn, fn -> nil end)
    {universe, opts} = Keyword.pop(opts, :bootstrap_universe, fn -> [] end)
    {probe, opts} = Keyword.pop(opts, :bootstrap_probe)

    formed =
      case topology do
        :not_given -> MapSet.new()
        boot -> formed_of(newest(boot, read_topology(topology_fn)))
      end

    {%{formed: formed, universe: universe, probe: probe, warned: MapSet.new()}, opts}
  end

  defp read_topology(topology_fn) do
    topology_fn.()
  catch
    :exit, _reason -> nil
  end

  defp newest(%RingTopology{version: a} = boot, %RingTopology{version: b}) when a >= b, do: boot
  defp newest(_boot, %RingTopology{} = live), do: live
  defp newest(boot, _live), do: boot

  defp formed_of(%RingTopology{} = topology), do: RingTopology.formed(topology)
  defp formed_of(nil), do: :unknown

  # A command function over a single-vnode DSRSM whose lone vnode is an authoritative ra cluster:
  # route by topic to that vnode and apply the command through the Raft log (the deterministic apply
  # keeps the local cache in step).
  defp raft_command_fun(server_id) do
    fn dsrsm, topic, command ->
      DSRSM.update_vnode(dsrsm, topic, &ReplicatedMetadata.apply_command(server_id, &1, command))
    end
  end

  # The format the next segment is opened in: batch frames once the cluster flag is on and while it is not paused.
  defp flagged_segment_format, do: if(ClusterFlagsCache.active?(:batch_format), do: :batch, else: :record)

  defp maybe_put(opts, _key, nil), do: opts
  defp maybe_put(opts, key, value), do: Keyword.put(opts, key, value)

  # The plan callback runs inside this server, which serves every topic of the shard: one that raises or
  # exits must neither take the server down nor stop the purge, since the plan is a record of the purge,
  # not a condition of it. It is logged.
  defp guarded(before_submit, topic) do
    fn plan ->
      try do
        before_submit.(plan)
      rescue
        error -> Logger.warning(I18n.t(:purge_plan_callback_failed, topic: topic, reason: Exception.message(error)))
      catch
        kind, reason ->
          Logger.warning(I18n.t(:purge_plan_callback_failed, topic: topic, reason: inspect({kind, reason})))
      end
    end
  end
end
