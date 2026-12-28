defmodule Malachi.Cluster.MembershipServer do
  @moduledoc """
  Runs SWIM-style membership live: a `GenServer`, one per broker, that drives the pure
  `Malachi.Cluster.Membership` view with a failure detector and gossip dissemination.

  Each **protocol period** it pings a random alive peer; if no `ack` arrives within `ack_timeout`,
  it does not suspect immediately: it asks `indirect_fanout` random other peers to ping the target
  on its behalf (**indirect ping**), and only marks the peer `:suspect` if no ack (direct or
  relayed) arrives within `indirect_timeout`. This cuts false positives from a transiently lost
  direct path. If the suspicion is not refuted within `suspicion_timeout`, it confirms the peer
  `:dead`. Every message **piggybacks** the sender's view (a list of `{member, status,
  incarnation}` updates), so peers learn of joins, suspicions, deaths and refutations by
  anti-entropy and the views **converge**. A node that is wrongly suspected learns of it from the
  ack to its own next ping and refutes by bumping its incarnation.

  Peers are reachable by `GenServer` references (a registered name locally, a `{name, node}` tuple
  across nodes), so the same code runs in-process for tests and over distributed Erlang. Sends are
  fire-and-forget: pinging a dead peer simply yields no ack, which is exactly how failure is
  detected.

  On startup a node **joins** by sending each seed (its `:peers`) a `{:join, ...}`; the seed adds
  the joiner as `:alive` and replies with its full view, so the joiner learns the whole cluster at
  once instead of waiting for gossip to converge. Join is best-effort, gossip is the safety net if
  a seed is unreachable. A restarting node resumes its incarnation from disk, above everything its peers
  still remember of the member it was (`Malachi.Cluster.MemberIncarnation`), so its announcement outranks
  an existing record for it rather than being ignored as a duplicate or outranked by a stale `:dead`.

  The same gossip also **piggybacks the cluster's versioned routing topology** (a
  `Malachi.Cluster.RingTopology`): every message carries it alongside the view updates, and peers keep the
  higher version (last-version-wins), so a vnode split's ring change disseminates and converges the same
  way membership does: NorthGuard's *"minimal global state"* spread over the SWIM dissemination path.

  A server started under a registered `:name` also keeps the **nodes** of its view in a `:protected` ETS
  table it alone writes (`alive_nodes_local/1`, `known_nodes/1`), rewritten only when the alive or the
  known set changes. Readers on a hot path (`Malachi.Cluster.VnodeLocation`) and the boot path's
  registration probe read it without a call, so a gossip loop that is busy never stalls them. A server
  started without a name keeps no table, and both reads answer as if nothing were known.

  Scope: direct ping, indirect ping, suspicion, gossip (membership + topology), and a join handshake.
  """

  use GenServer

  require Logger

  alias Malachi.Cluster.Advertised
  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.Membership
  alias Malachi.Cluster.ReplicaIdentity
  alias Malachi.Cluster.RingTopology
  alias Malachi.I18n
  alias Malachi.UnexpectedMessage

  @default_protocol_period 1_000
  @default_ack_timeout 500
  @default_suspicion_timeout 3_000
  @default_indirect_fanout 3
  @default_late_period_ms 1_000

  @doc """
  Starts a membership server.

  ## Options
    * `:name` (optional) - the local registered name to start the GenServer under.
    * `:self_ref` (optional) - the reference this member is **known by to peers** and gossips as its
      own identity. Across nodes this must be a node-qualified `{name, node()}` (not a bare local
      name, which would resolve to a different server on each node). Defaults to `:name`, then the pid.
    * `:peers` - seed peer references, learned as `:alive`.
    * `:attributes` - this member's own attributes (opaque k/v, e.g. `%{rack: "a"}`); gossiped to peers. A
      function is called at every start of the server, for what may have changed since the last one.
    * `:protocol_period` / `:ack_timeout` / `:suspicion_timeout` - detector timings in ms.
    * `:indirect_timeout` - ms to wait for an indirect (relayed) ack (default `ack_timeout`).
    * `:indirect_fanout` - number of peers asked to relay a ping (default 3).
    * `:late_period_ms` - how late a protocol period may run before this server says so (default 1000).
    * `:send` - `(dest, message, options -> term)`, how a message to a peer is sent (default `&:erlang.send/3`).
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, gen_server_opts(opts))

  @doc "Like `start_link/1` but not linked to the caller (e.g. to start on a remote node)."
  @spec start(keyword()) :: GenServer.on_start()
  def start(opts), do: GenServer.start(__MODULE__, opts, gen_server_opts(opts))

  defp gen_server_opts(opts) do
    case Keyword.fetch(opts, :name) do
      {:ok, name} -> [name: name]
      :error -> []
    end
  end

  @doc """
  The nodes of the alive members of the server registered as `server`, read from its table without a
  call. `[]` when the server keeps no table (it has no name) or is restarting.
  """
  @spec alive_nodes_local(atom()) :: [node()]
  def alive_nodes_local(server) when is_atom(server) do
    case :ets.lookup(nodes_table(server), :alive) do
      [{:alive, nodes}] -> nodes
      [] -> []
    end
  rescue
    ArgumentError -> []
  end

  @doc """
  The nodes of every member of the view of the server registered as `server`, whatever their status, a
  dead one included, read from its table without a call. `:unknown` when the server keeps no table or is
  restarting: a caller deciding whether everyone answered must treat that as someone silent.
  """
  @spec known_nodes(atom()) :: [node()] | :unknown
  def known_nodes(server) when is_atom(server) do
    case :ets.lookup(nodes_table(server), :known) do
      [{:known, nodes}] -> nodes
      [] -> :unknown
    end
  rescue
    ArgumentError -> :unknown
  end

  @doc "The sorted list of currently alive members (the live broker set)."
  @spec alive_members(GenServer.server()) :: [Membership.member()]
  def alive_members(server), do: GenServer.call(server, :alive_members)

  @doc "The currently alive members, sorted, each with its attributes (`%{}` when none are known), in one call."
  @spec alive_member_attributes(GenServer.server()) :: [{Membership.member(), Membership.attributes()}]
  def alive_member_attributes(server), do: GenServer.call(server, :alive_member_attributes)

  @doc """
  The current `Malachi.Cluster.Membership` view. A caller on a request path passes a short `timeout`:
  the server also runs the gossip loop, and a wait on it is a wait on that.
  """
  @spec view(GenServer.server(), timeout()) :: Membership.t()
  def view(server, timeout \\ 5_000), do: GenServer.call(server, :view, timeout)

  @doc """
  Sets this node's own `attributes`, raising its incarnation so the change propagates and wins.
  Gossip disseminates it on the next protocol period (no proactive push, like every other update).
  """
  @spec set_attributes(GenServer.server(), Membership.attributes()) :: :ok
  def set_attributes(server, attributes), do: GenServer.call(server, {:set_attributes, attributes})

  @doc """
  Adds `attributes` to this node's own, replacing only the keys it names, and raises its incarnation as
  `set_attributes/2` does. A cast, so a process that starts beside this one can announce itself without waiting for it,
  or for it to exist.
  """
  @spec merge_attributes(GenServer.server(), Membership.attributes()) :: :ok
  def merge_attributes(server, attributes), do: GenServer.cast(server, {:merge_attributes, attributes})

  @doc "The attributes known for `member` (`%{}` if unknown or none set)."
  @spec attributes(GenServer.server(), Membership.member()) :: Membership.attributes()
  def attributes(server, member), do: GenServer.call(server, {:attributes, member})

  @doc """
  Sets this node's view of the cluster `topology` (a `Malachi.Cluster.RingTopology`). Gossip disseminates
  it on the next protocol period and every node converges on the highest version (last-version-wins), so
  the rebalancing leader publishes a split's new ring here and the cluster adopts it.
  """
  @spec set_topology(GenServer.server(), RingTopology.t()) :: :ok
  def set_topology(server, %RingTopology{} = topology), do: GenServer.call(server, {:set_topology, topology})

  @doc """
  The current cluster routing topology, or `nil` if none has been set/received yet.

  `timeout_ms` bounds the call. A caller that reads this on a loop should pass a timeout well below its
  own period and handle the exit, since this server also carries the gossip protocol period and a
  default-timeout call that expires would take the caller down with it.
  """
  @spec topology(GenServer.server(), timeout()) :: RingTopology.t() | nil
  def topology(server, timeout_ms \\ 5_000), do: GenServer.call(server, :topology, timeout_ms)

  # --- server ---

  @impl true
  def init(opts) do
    # Identity gossiped to peers: prefer an explicit node-qualified :self_ref, else the local :name,
    # else the pid. The local :name still registers the process (see gen_server_opts/1).
    self_ref = Keyword.get(opts, :self_ref) || Keyword.get(opts, :name) || self()
    ack_timeout = Keyword.get(opts, :ack_timeout, @default_ack_timeout)

    # Reserved here rather than handed in already reserved. A child spec is built once and reused on every
    # supervisor restart, so a reservation made while the spec was built would seed this process at the
    # number the FIRST one started from, below whatever it had raised itself to before it crashed, which
    # is the permanent staleness `Malachi.Cluster.MemberIncarnation` exists to prevent (see its
    # moduledoc). Reserving per process start means each one resumes above everything its predecessor
    # could have announced.
    reserved = reserve(Keyword.get(opts, :reserve))

    membership_opts =
      [peers: Keyword.get(opts, :peers, []), attributes: own_attributes(Keyword.get(opts, :attributes, %{}))] ++
        Keyword.take(reserved ++ opts, [:incarnation])

    state = %{
      view: Membership.new(self_ref, membership_opts),
      self: self_ref,
      # The highest incarnation this node may reach before its next restart would start below what peers
      # remember, and what to call when it gets there (see `Malachi.Cluster.MemberIncarnation`). A view
      # built without a reservation never crosses, which is what keeps tests and the in-memory shape free
      # of a disk.
      ceiling: Keyword.get(reserved ++ opts, :ceiling, :infinity),
      on_ceiling: Keyword.get(opts, :on_ceiling, fn _incarnation -> :error end),
      # What to do when a new ceiling cannot be recorded: stop the node, so it comes back and reserves
      # one it can trust. Seam, so a test observes the decision instead of taking the VM down.
      stop_fun: Keyword.get(opts, :stop_fun, &System.stop/0),
      # Latched once that decision is taken. `System.stop/0` is asynchronous, so this server keeps
      # handling messages for the whole shutdown window, and without the latch every ping, ack and join
      # would see the same incarnation above the same stale ceiling and try the write, the log and the
      # stop again. It also stops this node announcing itself while the number it would announce is no
      # longer backed by anything on disk.
      stopping: false,
      # the cluster's versioned routing topology (a `Malachi.Cluster.RingTopology`), piggybacked on gossip
      # so a vnode split's ring change converges everywhere; `nil` until one is set/received.
      topology: Keyword.get(opts, :topology),
      # fired with the new topology when this node adopts a **higher version** (a real ring change), so it
      # applies the new ring locally (e.g. the CoordinatorRouter). Must be fast and not raise (runs inline
      # in the server). Default: no-op.
      on_topology: Keyword.get(opts, :on_topology, fn _topology -> :ok end),
      protocol_period: Keyword.get(opts, :protocol_period, @default_protocol_period),
      ack_timeout: ack_timeout,
      indirect_timeout: Keyword.get(opts, :indirect_timeout, ack_timeout),
      indirect_fanout: Keyword.get(opts, :indirect_fanout, @default_indirect_fanout),
      suspicion_timeout: Keyword.get(opts, :suspicion_timeout, @default_suspicion_timeout),
      # When the next protocol period is due (monotonic ms), and how late it may run before this server
      # says so. A period that runs late means this server was busy or suspended for that long, and so
      # answered no ping either: its peers may have suspected it, and the timers it set fired late too.
      period_due: nil,
      late_period_ms: Keyword.get(opts, :late_period_ms, @default_late_period_ms),
      # The messages `cast/3` dropped since the last protocol period, because a peer's distribution buffer
      # was full. A counter rather than a field, because the sends happen deep in handlers that do not
      # return what they sent.
      drops: :counters.new(1, []),
      # How a message leaves this server (`cast/3`): `:erlang.send/3`, a seam because a full distribution
      # buffer cannot be made to order in a test.
      send: Keyword.get(opts, :send, &:erlang.send/3),
      awaiting: MapSet.new(),
      # The relays asked to probe each target whose direct ping went unanswered (`start_indirect/2`), kept
      # until the target answers or is suspected, so the suspicion can say whom it went through.
      relays: %{},
      # When each peer this node counts as `:suspect` or `:dead` stopped being `:alive` here (monotonic ms),
      # so its return says how long this node went without it.
      down_since: %{},
      # The unknown message shapes already logged (see `Malachi.UnexpectedMessage`).
      unexpected_shapes: MapSet.new(),
      # The table `alive_nodes_local/1` and `known_nodes/1` read (nil without a registered name), and the
      # sets last written to it, so it is rewritten only when one of them changes.
      nodes_table: new_nodes_table(Keyword.get(opts, :name)),
      nodes_written: nil
    }

    state = state |> publish_nodes() |> schedule_period()
    send_joins(state)
    {:ok, state}
  end

  defp own_attributes(attributes) when is_function(attributes, 0), do: attributes.()
  defp own_attributes(attributes), do: attributes

  # A reservation is a function so it runs on every process start. No function means a caller that hands
  # in `:incarnation` and `:ceiling` itself, or neither, which is every test and every in-memory use.
  # A reservation that fails raises: coming up below what peers remember is worse than not coming up.
  defp reserve(nil), do: []

  defp reserve(reserve_fun) do
    case reserve_fun.() do
      {:ok, %{start: start, ceiling: ceiling}} ->
        [incarnation: start, ceiling: ceiling]

      {:error, reason} ->
        raise I18n.t(:member_incarnation_unusable, path: "the data directory", reason: inspect(reason))
    end
  end

  @impl true
  def handle_call(:alive_members, _from, state), do: {:reply, Membership.alive_members(state.view), state}
  def handle_call(:view, _from, state), do: {:reply, state.view, state}

  def handle_call(:alive_member_attributes, _from, state) do
    members =
      for member <- Membership.alive_members(state.view), do: {member, Membership.attributes(state.view, member)}

    {:reply, members, state}
  end

  def handle_call({:attributes, member}, _from, state) do
    {:reply, Membership.attributes(state.view, member), state}
  end

  def handle_call({:set_attributes, attributes}, _from, state) do
    # Update our own attributes locally (raising our incarnation); gossip carries it onward.
    #
    # `Malachi.Cluster.Membership` replaces the whole attribute map, so a caller setting a rack at runtime
    # would erase the capability list this node advertises, and its peers would carry the emptied one:
    # a live node is never suspected, so nothing raises its incarnation to correct it. Putting the list
    # back here rather than asking every caller to remember it is what makes that impossible instead of
    # documented. A caller that states a list keeps it, which is the seam the multinode tests use to
    # stand a node up as though it ran another build (`Malachi.Cluster.Capabilities.ensure/1`). The client
    # address and the replication server's identity are kept the same way (`Malachi.Cluster.Advertised.ensure/2`,
    # `Malachi.Cluster.ReplicaIdentity.ensure/2`).
    current = Membership.attributes(state.view, state.view.self)
    attributes = attributes |> Capabilities.ensure() |> Advertised.ensure(current) |> ReplicaIdentity.ensure(current)
    {view, _effect} = Membership.set_attributes(state.view, attributes)
    {:reply, :ok, put_view(state, view)}
  end

  def handle_call(:topology, _from, state), do: {:reply, state.topology, state}

  def handle_call({:set_topology, topology}, _from, state) do
    # Adopt the higher version (in case gossip already carried a newer one); gossip carries ours onward.
    {:reply, :ok, adopt_topology(state, topology)}
  end

  def handle_call(message, _from, state) do
    {:reply, UnexpectedMessage.unknown_call_reply(), drop_unexpected(state, :call, message)}
  end

  @impl true
  def handle_cast({:merge_attributes, attributes}, state) do
    own = state.view |> Membership.attributes(state.view.self) |> Map.merge(attributes)
    {view, _effect} = Membership.set_attributes(state.view, own)
    {:noreply, put_view(state, view)}
  end

  def handle_cast({:ping, from, updates}, state) do
    state = merge_updates(state, updates, from)
    cast(state, from, {:ack, state.self, gossip_payload(state)})
    {:noreply, state}
  end

  def handle_cast({:ack, from, updates}, state) do
    state = merge_updates(state, updates, from)
    {:noreply, %{state | awaiting: MapSet.delete(state.awaiting, from), relays: Map.delete(state.relays, from)}}
  end

  # A peer asks us to probe `target` on behalf of `requester` (indirect ping).
  def handle_cast({:ping_req, target, requester, updates}, state) do
    state = merge_updates(state, updates, requester)
    cast(state, target, {:ping_relay, state.self, requester, gossip_payload(state)})
    {:noreply, state}
  end

  # We are the target of a relayed probe; ack back to the relay so it can forward to the requester.
  def handle_cast({:ping_relay, relay, requester, updates}, state) do
    state = merge_updates(state, updates, relay)
    cast(state, relay, {:ack_relay, state.self, requester, gossip_payload(state)})
    {:noreply, state}
  end

  # The relay heard back from the target; forward an ack to the requester as if from the target.
  def handle_cast({:ack_relay, target, requester, updates}, state) do
    state = merge_updates(state, updates, target)
    cast(state, requester, {:ack, target, gossip_payload(state)})
    {:noreply, state}
  end

  # A node is joining via us as a seed: record it alive and reply with our full view. Its own
  # attributes arrive in `updates` (merged above); this is just the belt-and-suspenders alive record.
  def handle_cast({:join, joiner, updates}, state) do
    state = merge_updates(state, updates, joiner)
    {view, _effect} = Membership.apply_update(state.view, {joiner, :alive, 0, %{}})
    state = state |> report_transitions(view, [joiner], {:gossip, joiner}) |> put_view(view)
    cast(state, joiner, {:join_ok, state.self, gossip_payload(state)})
    {:noreply, state}
  end

  # A seed answered our join with its full view of the cluster.
  def handle_cast({:join_ok, seed, updates}, state) do
    {:noreply, merge_updates(state, updates, seed)}
  end

  # A SWIM message from a newer member that this build does not know. Dropped rather than fatal, but
  # dropping is not answering: a newer ping that gets no ack still makes the sender suspect this member
  # (see `Malachi.UnexpectedMessage`).
  def handle_cast(message, state), do: {:noreply, drop_unexpected(state, :cast, message)}

  @impl true
  def handle_info(:protocol_period, state) do
    report_late_period(state)
    report_drops(state)
    state = ping_random_peer(state)
    {:noreply, schedule_period(state)}
  end

  def handle_info({:ack_timeout, target}, state) do
    # Direct ping went unanswered: try indirect ping (keep awaiting) before suspecting.
    if MapSet.member?(state.awaiting, target) do
      {:noreply, start_indirect(state, target)}
    else
      {:noreply, state}
    end
  end

  def handle_info({:indirect_timeout, target}, state) do
    # Neither the direct nor any relayed ack arrived: now suspect.
    if MapSet.member?(state.awaiting, target) do
      {relays, remaining} = Map.pop(state.relays, target, [])
      state = %{state | awaiting: MapSet.delete(state.awaiting, target), relays: remaining}
      {:noreply, suspect(state, target, relays)}
    else
      {:noreply, state}
    end
  end

  def handle_info({:suspicion_timeout, target, incarnation}, state) do
    still_suspect? =
      Membership.status(state.view, target) == :suspect and
        Membership.incarnation(state.view, target) == incarnation

    if still_suspect? do
      {view, _effect} = Membership.confirm(state.view, target)
      {:noreply, state |> report_transitions(view, [target], :suspicion_timeout) |> put_view(view)}
    else
      {:noreply, state}
    end
  end

  def handle_info(message, state), do: {:noreply, drop_unexpected(state, :info, message)}

  # --- internals ---

  defp drop_unexpected(state, kind, message) do
    %{state | unexpected_shapes: UnexpectedMessage.drop(state.unexpected_shapes, :membership, kind, message)}
  end

  defp ping_random_peer(state) do
    case alive_peers(state) do
      [] ->
        state

      peers ->
        target = Enum.random(peers)
        cast(state, target, {:ping, state.self, gossip_payload(state)})
        Process.send_after(self(), {:ack_timeout, target}, state.ack_timeout)
        %{state | awaiting: MapSet.put(state.awaiting, target)}
    end
  end

  defp start_indirect(state, target) do
    relays =
      state.view
      |> Membership.alive_members()
      |> Kernel.--([state.self, target])
      |> Enum.take_random(state.indirect_fanout)

    Enum.each(relays, fn relay ->
      cast(state, relay, {:ping_req, target, state.self, gossip_payload(state)})
    end)

    # Even with no relays available, schedule the timeout so an unreachable target is still suspected.
    Process.send_after(self(), {:indirect_timeout, target}, state.indirect_timeout)
    %{state | relays: Map.put(state.relays, target, relays)}
  end

  defp suspect(state, target, relays) do
    case Membership.suspect(state.view, target) do
      {view, {:applied, _update}} ->
        incarnation = Membership.incarnation(view, target)
        Process.send_after(self(), {:suspicion_timeout, target, incarnation}, state.suspicion_timeout)
        state |> report_transitions(view, [target], {:probe, relays}) |> put_view(view)

      {view, _effect} ->
        put_view(state, view)
    end
  end

  # Says, once per change, when a peer leaves or comes back to this node's live set, and why: which is
  # what decides where a new segment is placed and which segments a heal pass seals, so a view that is
  # briefly wrong has to be visible after the fact. `source` is how this node came to it: its own probe
  # (`{:probe, relays}`, the direct ping and every relayed one unanswered), a suspicion that ran out
  # (`:suspicion_timeout`), or a peer's gossip (`{:gossip, sender}`). Only `members`, the ones the update
  # changed, are looked at; only changes of status are told, never this node's own (a refutation), and
  # never a member this node did not know before (a join).
  defp report_transitions(state, view, members, source) do
    for member <- members,
        member != state.self,
        old = Membership.status(state.view, member),
        new = Membership.status(view, member),
        old != nil and old != new,
        reduce: state do
      state -> report_transition(state, view, member, old, new, source)
    end
  end

  defp report_transition(state, view, member, :alive, new, source) do
    log_left(member, new, Membership.incarnation(view, member), source, state)
    %{state | down_since: Map.put(state.down_since, member, System.monotonic_time(:millisecond))}
  end

  defp report_transition(state, view, member, _was_down, :alive, source) do
    {since, down_since} = Map.pop(state.down_since, member)
    down_ms = if since, do: System.monotonic_time(:millisecond) - since

    Logger.info(
      I18n.t(:membership_peer_back,
        peer: inspect(member),
        incarnation: Membership.incarnation(view, member),
        source: describe_source(source, state),
        down_ms: down_ms || "?"
      )
    )

    %{state | down_since: down_since}
  end

  # `:suspect` to `:dead`: still out, for longer
  defp report_transition(state, view, member, _was_down, new, source) do
    log_left(member, new, Membership.incarnation(view, member), source, state)
    state
  end

  defp log_left(member, status, incarnation, source, state) do
    Logger.info(
      I18n.t(:membership_peer_left,
        peer: inspect(member),
        status: status,
        incarnation: incarnation,
        source: describe_source(source, state)
      )
    )
  end

  defp describe_source({:probe, relays}, state) do
    I18n.t(:membership_source_probe,
      ack_ms: state.ack_timeout,
      relays: inspect(relays),
      indirect_ms: state.indirect_timeout
    )
  end

  defp describe_source(:suspicion_timeout, state),
    do: I18n.t(:membership_source_suspicion_timeout, suspicion_ms: state.suspicion_timeout)

  defp describe_source({:gossip, sender}, _state), do: I18n.t(:membership_source_gossip, sender: inspect(sender))

  # The one place the view is replaced, so the one place this node's own incarnation can be seen to rise.
  #
  # It rises only on a refutation or a deliberate attribute change, both rare, so crossing the reserved
  # block is rare too and the durable write that follows stays off the failure detector's path.
  #
  # A write that fails stops the node. Carrying on would gossip incarnations above the last one on disk,
  # and the next restart would then resume below what peers remember, where nothing ever corrects it:
  # a live node is never suspected, so no refutation is provoked to lift the stale record. Stopping is
  # recoverable, since the node comes back and reserves a block it can trust. Refusing to raise the
  # incarnation instead, so as to stay within the block, would mean refusing to refute a suspicion, and
  # the node would be declared dead and taken out of placement for certain rather than at risk.
  defp put_view(state, view) do
    state = publish_nodes(%{state | view: view})

    case Membership.incarnation(view, state.self) do
      incarnation when is_integer(incarnation) and incarnation >= state.ceiling ->
        extend_ceiling(state, incarnation)

      _below_or_unreserved ->
        state
    end
  end

  # The view's nodes, written to the table only when the alive or the known set moved. A suspect member
  # leaves the alive set here, which is what a reader resolving a location needs to see first.
  defp publish_nodes(%{nodes_table: nil} = state), do: state

  defp publish_nodes(state) do
    members = state.view.members
    alive = members |> Enum.flat_map(fn {m, %{status: s}} -> if s == :alive, do: member_node(m), else: [] end)
    known = members |> Map.keys() |> Enum.flat_map(&member_node/1)
    sets = {alive |> Enum.uniq() |> Enum.sort(), known |> Enum.uniq() |> Enum.sort()}

    if sets == state.nodes_written do
      state
    else
      {alive_nodes, known_nodes} = sets
      true = :ets.insert(state.nodes_table, [{:alive, alive_nodes}, {:known, known_nodes}])
      %{state | nodes_written: sets}
    end
  end

  # A member is gossiped as a `{name, node}` reference across nodes, and as a local name or a pid in tests.
  defp member_node({_name, node}) when is_atom(node), do: [node]
  defp member_node(name) when is_atom(name), do: [node()]
  defp member_node(pid) when is_pid(pid), do: [node(pid)]
  defp member_node(_other), do: []

  defp new_nodes_table(name) when is_atom(name) and not is_nil(name) do
    :ets.new(nodes_table(name), [:named_table, :protected, :set, read_concurrency: true])
  end

  defp new_nodes_table(_unnamed), do: nil

  defp nodes_table(server), do: Module.concat(server, Nodes)

  # Already stopping: the decision was taken and the write already failed, so trying again would only add
  # an fsync and a log line per gossip message until the VM goes down.
  defp extend_ceiling(%{stopping: true} = state, _incarnation), do: state

  defp extend_ceiling(state, incarnation) do
    case state.on_ceiling.(incarnation) do
      {:ok, ceiling} ->
        %{state | ceiling: ceiling}

      failed ->
        Logger.error(I18n.t(:member_incarnation_ceiling_lost, incarnation: incarnation, reason: inspect(failed)))
        state.stop_fun.()
        %{state | stopping: true}
    end
  end

  # Outbound gossip payload piggybacked on every message: our view updates plus our current topology.
  #
  # A node that has lost its ceiling leaves **itself** out. Its incarnation may already be above the last
  # one on disk, and during the shutdown window a refutation can raise it further; announcing that would
  # leave peers remembering a number this node cannot resume above, which is the permanent staleness the
  # reservation exists to prevent. Everything it knows about everyone else still travels: that news is
  # not this node's to withhold.
  defp gossip_payload(%{stopping: true} = state) do
    {Enum.reject(Membership.updates(state.view), fn {member, _s, _i, _a} -> member == state.self end), state.topology}
  end

  defp gossip_payload(state), do: {Membership.updates(state.view), state.topology}

  # Ingest a peer's gossip (the value bound in each message handler): merge its view updates and its
  # topology observation. Tolerates an older peer that gossips a bare updates list (pre-topology), its
  # view still merges and the topology is left as-is.
  #
  # `sender` is the peer the message came from, which is what a change of status it brings is put down to.
  defp merge_updates(state, {updates, topology}, sender) do
    state |> merge_updates(updates, sender) |> adopt_topology(topology)
  end

  defp merge_updates(state, updates, sender) when is_list(updates) do
    case Membership.merge(state.view, updates) do
      {view, []} ->
        put_view(state, view)

      {view, changes} ->
        members = for {member, _status, _incarnation, _attributes} <- changes, do: member
        state |> report_transitions(view, members, {:gossip, sender}) |> put_view(view)
    end
  end

  # Adopt `remote` if it is a newer topology than ours (CRDT last-version-wins), firing `on_topology` on
  # an actual **advance** (a version increase) so this node applies the new ring locally. A same-or-older
  # version is a no-op: no adoption, no hook.
  defp adopt_topology(state, remote) do
    merged = merge_topology(state.topology, remote)
    if topology_advanced?(state.topology, merged), do: state.on_topology.(merged)
    %{state | topology: merged}
  end

  defp topology_advanced?(nil, %RingTopology{}), do: true
  defp topology_advanced?(%RingTopology{version: old}, %RingTopology{version: new}), do: new > old
  defp topology_advanced?(_local, nil), do: false

  # Converge two topology observations (last-version-wins), tolerating either side being absent (nil).
  defp merge_topology(nil, remote), do: remote
  defp merge_topology(local, nil), do: local
  defp merge_topology(local, remote), do: RingTopology.merge(local, remote)

  # Best-effort join: ask each seed (the initially known peers) for its view of the cluster.
  defp send_joins(state) do
    Enum.each(alive_peers(state), fn seed ->
      cast(state, seed, {:join, state.self, gossip_payload(state)})
    end)
  end

  defp alive_peers(state), do: Membership.alive_members(state.view) -- [state.self]

  defp schedule_period(state) do
    Process.send_after(self(), :protocol_period, state.protocol_period)
    %{state | period_due: System.monotonic_time(:millisecond) + state.protocol_period}
  end

  defp report_late_period(%{period_due: due, late_period_ms: allowed}) do
    late = System.monotonic_time(:millisecond) - due

    if late > allowed do
      Logger.warning(I18n.t(:membership_period_late, late_ms: late, allowed_ms: allowed))
    end
  end

  # Fire-and-forget, and never crash this server if the destination is gone (an unregistered name
  # would otherwise raise): a missing peer just produces no ack, which the detector handles.
  #
  # Never suspended, either. A plain send to a peer whose distribution buffer is full suspends the sender
  # until the buffer drains, and the upgrade drill measured this server held there for 3.8 to 6.2 s after a
  # node stopped: long enough for every peer to suspect THIS node, and for its own timers to fire late. With
  # `:nosuspend` the message is dropped instead, which is what a lost ping or ack already is to the
  # detector. Each drop is counted, and `report_drops/1` says how many once per protocol period.
  defp cast(state, ref, message) do
    case state.send.(ref, {:"$gen_cast", message}, [:nosuspend]) do
      :nosuspend -> :counters.add(state.drops, 1, 1)
      _sent -> :ok
    end
  catch
    _kind, _reason -> :ok
  end

  defp report_drops(state) do
    case :counters.get(state.drops, 1) do
      0 ->
        :ok

      dropped ->
        :counters.sub(state.drops, 1, dropped)
        Logger.warning(I18n.t(:membership_sends_dropped, dropped: dropped))
    end
  end
end
