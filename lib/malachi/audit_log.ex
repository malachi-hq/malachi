defmodule Malachi.AuditLog do
  @moduledoc """
  Structured audit system with ETS storage and secondary indexes.

  Tracks security events including authentication, lockouts, sessions, and
  administrative activities. Maintains 30-day history with automatic cleanup.

  ## Event Types

  - `:auth_success` - Successful authentication
  - `:auth_failure` - Failed authentication
  - `:auth_lockout` - Account locked due to excessive attempts
  - `:session_created` - New session created. Every entry about a session names it by `session`, its digest
    (`Malachi.Console.Access.session_digest/1`); those written before v0.30.0 carry `token_prefix` instead
  - `:session_revoked` - Session ended by its own logout, or by an administrator (`Malachi.Sessions`): then the
    username is the administrator's, and the metadata holds the account as `target`, the session's digest, never
    its token, and the node, or how many of the account's sessions ended. Written on the node that holds them,
    or, when that node was asked to revoke and did not answer, as a failure on the node that asked; one already
    silent when the sessions were looked up gets no entry, and is named in the answer. Removing a user ends their
    sessions and connections too, recorded as `revoke_all_sessions` under the **removed** account on each node that
    held any (`Malachi.Auth.RemovedUsers`), with who removed it as `removed_by`: empty when the node found the user
    gone by itself, and `user_removed` then says who
  - `:session_expired` - Session expired by timeout
  - `:session_hijack_attempt` - Hijacking attempt detected
  - `:account_unlocked` - An account's lockouts cleared (`Malachi.Auth.LockoutManager.unlock_account/3`); by an
    administrator, the username is theirs and the metadata holds the account as `target` and the `address`
  - `:config_validation_failed` - Configuration validation failed
  - `:dashboard_access` - Dashboard HTTP endpoint accessed
  - `:dashboard_login_success` - Successful dashboard login
  - `:dashboard_auth_failure` - Failed dashboard authentication
  - `:cli_login_approved` - A user approved a terminal's login in the browser (`Malachi.Console.CliLogin`), with the
    digest of the session they approved it with; never the code
  - `:cli_login_success` - The terminal exchanged that code for a session: its digest as `session`, and the one that
    approved it as `approved_by`, with its address as `approved_from`
  - `:cli_login_failure` - An approval refused for having too many pending, or a code refused: `reason` says why,
    which the client is not told
  - `:dashboard_api_rate_limited` - An authenticated dashboard session or API token spent its request budget
  - `:policy_defined` - An administrator defined or replaced a storage policy (`Malachi.Policies`)
  - `:policy_deleted` - An administrator deleted a storage policy
  - `:topic_policy_bound` - An administrator bound a topic to a storage policy, or detached it
  - `:mutation_dry_run` - A console mutation previewed (`Malachi.Console.Mutation`), written before the plan
    is answered; its `event_id` is the response's `audit_id`
  - `:range_seal_started` - An administrator's seal of a blocked range passed its checks (`Malachi.BlockedRanges`);
    written on the node that performs it, before any replica is fenced
  - `:range_sealed` - What became of that seal: where it closed the range and what it gave up, or why it failed
  - `:cluster_flag_change_requested` - An administrator's change of a cluster flag through `mix malachi.flag` passed its
    checks (`Malachi.Flags`), written before the flag store is asked. Over the API it is `:mutation_requested`
  - `:cluster_flag_changed` - What became of that change: the flag, its state before and after, and the rollback floor
    that was accepted, or why it was refused
  - `:mutation_requested` - A console mutation applied, or refused, written before anything is acted on;
    the change's own outcome entry (such as `:policy_defined`) carries its `event_id` as `audit_id`
  - `:topic_purged` - An administrator purged a topic up to a point (`Malachi.Purge`): a logical purge,
    recorded with the point asked for and each range's logical start before and after, and the
    `request_id` of the data subject request it answers, if any. A refused field is recorded by its size only.
  - `:topic_purge_planned` - A purge is about to submit its command (`Malachi.Purge`): each range's
    logical start in the node's view and the start it moves to, so a purge that times out and still
    commits leaves a record of what it set out to move
  - `:purge_request_recorded` - An administrator recorded a data subject request before applying its purge
    (`Malachi.Purge.Request`): the request id, the reason, the topic and the point
  - `:topic_hold_set` - An administrator placed a legal hold on a topic (`Malachi.LegalHold`), recorded with
    its reason
  - `:topic_hold_released` - An administrator released a topic's legal hold
  - `:record_sent` - A person sent a record to a topic from the console (`Malachi.TopicSend`): the topic as `target`, the
    range and the offset it was stored at. Its request's entry has the sizes; no entry has the record
  - `:topic_deleted` - An administrator deleted a topic (`Malachi.Topics.delete/4`); a topic under a legal
    hold is refused, and the refusal is recorded like any other
  - `:user_created` - An administrator created a user (`Malachi.Auth.add_user/5`): the account as `target`, its wire
    permissions and its console role, never the password. The users a node creates from its configuration get none
  - `:password_changed` - An administrator changed a user's password (`Malachi.Auth.change_password/3`), the account
    as `target`, never the password
  - `:acl_granted`, `:acl_revoked` - An administrator granted or revoked a topic permission
    (`Malachi.Auth.grant_acl/4`, `Malachi.Auth.revoke_acl/4`): the account as `target`, the operation and the resource
  - `:user_removed` - An administrator removed a user (`Malachi.Auth.remove_user/2`), the account as `target`
  - `:user_role_changed` - An administrator set or removed a user's console role (`Malachi.Auth.set_role/3`)
  - `:api_token_created` - An administrator created a read-only API token (`Malachi.Auth.create_api_token/4`),
    recorded with its owner, name, digest and lifetime, never the token
  - `:api_token_revoked` - An administrator revoked an API token
  - `:records_inspected` - A user opened a record search or read a record on the console
    (`Malachi.Console.Records`), written durably before anything is read: the topic, the mode, the range
    asked for and the kind of key filter, never the key or a record
  - `:records_inspection_ended` - A record search ended: its reason, and how many records matched, were
    scanned and how many bytes it was charged
  - `:mutation_failed` - The answer a console apply was refused with after its `:mutation_requested` entry was
    written (`Malachi.Console.Mutation`): the problem type the client got as `reason`, and `outcome_unknown: true`
    when the change may still have been applied. It carries the request's `audit_id`, beside any outcome the
    change itself wrote (such as a failed `:policy_defined`), which says what the change did; this one says what
    the client was told

  ## Event Structure

  Each event is stored as:
  ```elixir
  {event_id, timestamp, event_type, username, ip, action, status, metadata}
  ```

  ## Mutation indexes

  Two ordered indexes serve the console's audit read (`mutation_page/4`, `linked/2`), and nothing else reads them:

  - every console mutation request, `:mutation_dry_run` and `:mutation_requested` entries that name a
    `mutation`, as `{{-timestamp, event_id}, event_type, mutation, actor, status}`: newest first in key order,
    so a page walks it with `:ets.next/2`, and filters on the object alone, never copying an entry's metadata;
  - every outcome entry that repeats a request's `audit_id` (`:mutation_failed`, `:policy_defined`,
    `:policy_deleted`, `:topic_policy_bound`, `:topic_deleted`, `:range_sealed`, `:range_seal_started`,
    `:cluster_flag_changed`, `:session_revoked`, `:account_unlocked` and `:record_sent`), as
    `{{audit_id, event_id}, timestamp, status, event_type}`, so a request's outcomes and whether any failed
    are one range read.

  Both expire with the entries, in the same hourly pass. Every other event goes through the catch-all clause of
  each of the two index writers and nothing more; no measurement of that write side has been taken.
  """
  use GenServer
  require Logger
  alias Malachi.I18n
  alias Malachi.IPAddress

  @table_main :malachi_audit_log
  @table_by_type :malachi_audit_by_type
  @table_by_user :malachi_audit_by_user
  @table_mutations :malachi_audit_mutations
  @table_links :malachi_audit_links
  # 1 hour
  @cleanup_interval_ms 3_600_000
  # The outcome entries that repeat a console request's audit_id, so its outcomes are one range read.
  @linked_outcomes [
    :mutation_failed,
    :policy_defined,
    :policy_deleted,
    :topic_policy_bound,
    :topic_deleted,
    :range_sealed,
    :range_seal_started,
    :cluster_flag_changed,
    :session_revoked,
    :account_unlocked,
    :record_sent
  ]
  @retention_days 30
  # Buffer flush interval for file/stdout output (1 second)
  @flush_interval_ms 1_000
  # Maximum buffer size before forced flush (events)
  @max_buffer_size 100

  ## Client API

  @doc "Starts the audit log, which buffers security events and periodically flushes them to ETS and, if configured, a file or stdout."
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Records an audit event.

  ## Parameters

  - `event_type` - Atom representing the event type
  - `context` - Map with `username` and `ip` (optional)
  - `action` - String describing the action (e.g., "authenticate", "unlock_account")
  - `status` - `:success` or `:failure`
  - `metadata` - Map with event-specific additional data

  ## Examples

      iex> AuditLog.log_event(:auth_success, %{username: "admin", ip: {192, 168, 1, 1}}, 
      ...>   "authenticate", :success, %{})
      :ok
      
      iex> AuditLog.log_event(:auth_lockout, %{username: "user", ip: {10, 0, 0, 1}},
      ...>   "account_locked", :automatic, %{attempt_count: 5, lockout_duration_ms: 300_000})
      :ok
  """
  def log_event(event_type, context, action, status, metadata) do
    GenServer.cast(__MODULE__, {:log_event, event_type, context, action, status, metadata})
  end

  @doc """
  Records an event and writes it out before answering: the buffered events and this one go to ETS and,
  with file output, to the file with a sync to disk; with stdout output they are handed to the logger,
  which writes them asynchronously. Unlike `log_event/5`, a cast that is dropped when the log is not
  running, this is a call: it exits when the log is not running, does not answer within `timeout`, or
  fails while writing, and with file output it answers `{:error, reason}` when the event did not reach the
  file (no file could be opened, or the sync failed), so a caller that must not act unrecorded can tell
  (`Malachi.AdminCall.audit_durably/6`). On success it answers the new event's id, which
  `get_event/1` finds it by while it is kept in memory, and which the file carries as `event_id`.
  """
  @spec log_event_durably(atom(), map(), String.t(), atom(), map(), timeout()) ::
          {:ok, String.t()} | {:error, term()}
  def log_event_durably(event_type, context, action, status, metadata, timeout \\ 5_000) do
    GenServer.call(__MODULE__, {:log_event_durably, event_type, context, action, status, metadata}, timeout)
  end

  @doc """
  Flush buffered events to disk immediately.
  Useful for testing or ensuring events are written before shutdown.
  """
  def flush do
    if Process.whereis(__MODULE__) do
      GenServer.call(__MODULE__, :flush_now)
    else
      :ok
    end
  end

  @doc """
  Returns all events (limited to most recent).

  ## Parameters

  - `limit` - Maximum number of events to return (default: 1000)
  """
  def get_events(limit \\ 1000) do
    @table_main
    |> :ets.tab2list()
    |> Enum.sort_by(fn {_id, timestamp, _, _, _, _, _, _} -> timestamp end, :desc)
    |> Enum.take(limit)
    |> Enum.map(&format_event/1)
  rescue
    ArgumentError -> []
  end

  @doc """
  The event recorded under `event_id`, as `get_events/1` formats it, or `nil` when this node's memory does
  not hold it: it was recorded on another node, expired, or recorded before this node restarted (the file,
  with file output, still carries it).
  """
  @spec get_event(String.t()) :: map() | nil
  def get_event(event_id) when is_binary(event_id) do
    case :ets.lookup(@table_main, event_id) do
      [event] -> format_event(event)
      [] -> nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc """
  Returns events of a specific type.

  ## Parameters

  - `event_type` - Event type to filter
  - `limit` - Maximum number of events to return (default: 1000)
  """
  def get_events_by_type(event_type, limit \\ 1000) do
    # Uses secondary index for efficiency
    @table_by_type
    |> :ets.match({{event_type, :"$1"}, :"$2"})
    |> Enum.sort_by(fn [timestamp, _id] -> timestamp end, :desc)
    |> Enum.take(limit)
    |> Enum.map(fn [_timestamp, event_id] ->
      case :ets.lookup(@table_main, event_id) do
        [event] -> format_event(event)
        [] -> nil
      end
    end)
    |> Enum.reject(&is_nil/1)
  rescue
    ArgumentError -> []
  end

  @doc """
  Returns events for a specific user.

  ## Parameters

  - `username` - Username
  - `limit` - Maximum number of events to return (default: 1000)
  """
  def get_events_by_user(username, limit \\ 1000) do
    # Uses secondary index for efficiency
    @table_by_user
    |> :ets.match({{username, :"$1"}, :"$2"})
    |> Enum.sort_by(fn [timestamp, _id] -> timestamp end, :desc)
    |> Enum.take(limit)
    |> Enum.map(fn [_timestamp, event_id] ->
      case :ets.lookup(@table_main, event_id) do
        [event] -> format_event(event)
        [] -> nil
      end
    end)
    |> Enum.reject(&is_nil/1)
  rescue
    ArgumentError -> []
  end

  @doc """
  Returns event statistics.
  """
  def get_stats do
    total = :ets.info(@table_main, :size)

    by_type =
      @table_by_type
      |> :ets.tab2list()
      |> Enum.reduce(%{}, fn {{type, _timestamp}, _id}, acc ->
        Map.update(acc, type, 1, &(&1 + 1))
      end)

    %{
      total_events: total,
      by_type: by_type,
      retention_days: @retention_days
    }
  rescue
    ArgumentError -> %{total_events: 0, by_type: %{}, retention_days: @retention_days}
  end

  @typedoc "Where a `mutation_page/4` walk stands: the last key it scanned, or `:end` when nothing is left."
  @type frontier :: {integer(), String.t()} | :end

  @typedoc """
  What `mutation_page/4` keeps: `kind` (`:dry_run` or `:apply`), `mutation` (a name), `actor` (a username) and
  `outcome` (`:success` or `:failure`, as `outcome/3` derives it), each optional.
  """
  @type mutation_filter :: %{
          optional(:kind) => :dry_run | :apply,
          optional(:mutation) => String.t(),
          optional(:actor) => String.t(),
          optional(:outcome) => :success | :failure
        }

  @doc """
  Console mutation requests newest first, after `after_key` (`:start` for the newest), at most `limit` of them
  that match `filter`, scanning at most `scan_cap` index entries. Answers `{entries, frontier}`: each entry as
  `get_event/1` formats it, with its derived `outcome` (`outcome/3`); `frontier` is the last key scanned, from
  which the next page resumes, or `:end` when the index has nothing older. A page can be empty and still have a
  frontier: it scanned `scan_cap` entries and none matched.

  `after_key` is a key `{-timestamp, event_id}`, or `{:inclusive, -timestamp}` or `{:after, -timestamp}` to
  resume at, or past, every entry of one millisecond (a number sorts below any binary, so `{-ts, -1}` sits
  just before that millisecond's first entry and `{-ts + 1, -1}` just after its last).
  """
  @spec mutation_page(
          :start | {integer(), String.t()} | {:inclusive | :after, integer()},
          pos_integer(),
          mutation_filter(),
          pos_integer()
        ) :: {[map()], frontier()}
  def mutation_page(after_key, limit, filter, scan_cap) do
    walk(@table_mutations, start_key(after_key), limit, filter, scan_cap, {[], 0})
  rescue
    ArgumentError -> {[], :end}
  end

  defp start_key(:start), do: :start
  defp start_key({:inclusive, neg_ts}), do: {neg_ts, -1}
  defp start_key({:after, neg_ts}), do: {neg_ts + 1, -1}
  defp start_key({_neg_ts, _event_id} = key), do: key

  # `found` carries the matches and how many there are, so a page never measures its list on each entry it reads.
  defp walk(_table, key, _limit, _filter, 0, {acc, _count}), do: {Enum.reverse(acc), key}

  defp walk(table, key, limit, filter, scan_cap, {acc, count} = found) do
    case next_key(table, key) do
      :"$end_of_table" ->
        {Enum.reverse(acc), :end}

      next ->
        found =
          case collect(table, next, filter) do
            {:ok, entry} -> {[entry | acc], count + 1}
            :skip -> found
          end

        if elem(found, 1) >= limit,
          do: {Enum.reverse(elem(found, 0)), next},
          else: walk(table, next, limit, filter, scan_cap - 1, found)
    end
  end

  defp next_key(table, :start), do: :ets.first(table)
  defp next_key(table, key), do: :ets.next(table, key)

  defp collect(table, {_neg_ts, event_id} = key, filter) do
    with [{^key, type, mutation, actor, status}] <- :ets.lookup(table, key),
         true <- object_matches?(filter, type, mutation, actor),
         outcome = outcome(type, event_id, status),
         true <- outcome_matches?(filter, outcome),
         [event] <- :ets.lookup(@table_main, event_id) do
      {:ok, Map.put(format_event(event), :outcome, outcome)}
    else
      _ -> :skip
    end
  end

  defp object_matches?(filter, type, mutation, actor) do
    kind_matches?(filter, type) and field_matches?(filter, :mutation, mutation) and
      field_matches?(filter, :actor, actor)
  end

  defp kind_matches?(%{kind: :dry_run}, type), do: type == :mutation_dry_run
  defp kind_matches?(%{kind: :apply}, type), do: type == :mutation_requested
  defp kind_matches?(_filter, _type), do: true

  defp field_matches?(filter, field, value) do
    case Map.fetch(filter, field) do
      {:ok, wanted} -> wanted == value
      :error -> true
    end
  end

  defp outcome_matches?(%{outcome: wanted}, outcome), do: wanted == outcome
  defp outcome_matches?(_filter, _outcome), do: true

  @doc """
  The outcome of the request entry `event_id` of type `type` whose own status is `status`: `:failure` when it
  failed or, for an apply, any outcome linked to it on this node failed (a change refused at commit writes its
  failure only there), `:success` otherwise. A request's outcomes on other nodes are not seen here.
  """
  @spec outcome(atom(), String.t(), atom()) :: :success | :failure
  def outcome(_type, _event_id, :failure), do: :failure
  def outcome(:mutation_requested, event_id, _status), do: linked_outcome(event_id)
  def outcome(_type, _event_id, _status), do: :success

  defp linked_outcome(event_id) do
    if :ets.select_count(@table_links, [{{{event_id, :_}, :_, :failure, :_}, [], [true]}]) > 0,
      do: :failure,
      else: :success
  rescue
    ArgumentError -> :success
  end

  @doc """
  The request entry `audit_id` names on this node, and up to `limit` of the outcome entries linked to it,
  oldest first (ties by their own id). Answers `{request, outcomes, truncated}`, `request` `nil` when this
  node does not hold it (its outcomes can still be here: a session revoke writes on the node holding the
  session) and `truncated` true when more than `limit` outcomes are linked.
  """
  @spec linked(String.t(), pos_integer()) :: {map() | nil, [map()], boolean()}
  def linked(audit_id, limit) when is_binary(audit_id) do
    {outcomes, truncated} = outcomes(audit_id, limit)
    {get_event(audit_id), outcomes, truncated}
  end

  @doc "The outcomes of `linked/2` alone, as `{outcomes, truncated}`, for a request already in hand."
  @spec outcomes(String.t(), pos_integer()) :: {[map()], boolean()}
  def outcomes(audit_id, limit) when is_binary(audit_id) do
    links =
      @table_links
      |> :ets.select([{{{audit_id, :"$1"}, :"$2", :_, :_}, [], [{{:"$2", :"$1"}}]}])
      |> Enum.sort()

    outcomes =
      links
      |> Enum.take(limit)
      |> Enum.flat_map(fn {_timestamp, event_id} -> :ets.lookup(@table_main, event_id) end)
      |> Enum.map(&format_event/1)

    {outcomes, length(links) > limit}
  rescue
    ArgumentError -> {[], false}
  end

  ## GenServer Callbacks

  @impl true
  def init(_opts) do
    # Main table: bag to allow multiple events with same ID (unlikely, but safe)
    main_table =
      :ets.new(@table_main, [
        :bag,
        :public,
        :named_table,
        read_concurrency: true,
        write_concurrency: true
      ])

    # Secondary index by event type
    type_table =
      :ets.new(@table_by_type, [
        :bag,
        :public,
        :named_table,
        read_concurrency: true,
        write_concurrency: true
      ])

    # Secondary index by user
    user_table =
      :ets.new(@table_by_user, [
        :bag,
        :public,
        :named_table,
        read_concurrency: true,
        write_concurrency: true
      ])

    # The console's audit read: ordered, written only here, read from any process.
    mutations_table =
      :ets.new(@table_mutations, [:ordered_set, :protected, :named_table, read_concurrency: true])

    links_table = :ets.new(@table_links, [:ordered_set, :protected, :named_table, read_concurrency: true])

    # Initialize file/stdout output if configured
    output_mode = Application.get_env(:malachi, :audit_log_output, :ets_only)
    file_path = Application.get_env(:malachi, :audit_log_file)
    max_size_mb = Application.get_env(:malachi, :audit_log_max_size_mb, 1)
    max_file_size_bytes = round(max_size_mb * 1_048_576)

    file_handle =
      if output_mode in [:file, :both] and file_path do
        case open_audit_file(file_path) do
          {:ok, handle} ->
            Logger.info(I18n.t(:audit_log_file_enabled, path: file_path, max_mb: max_size_mb))
            handle

          {:error, reason} ->
            Logger.error(I18n.t(:audit_log_file_failed, path: file_path, reason: inspect(reason)))
            nil
        end
      else
        nil
      end

    if output_mode in [:stdout, :both] do
      Logger.info(I18n.t(:audit_log_stdout_enabled))
    end

    schedule_cleanup()
    schedule_flush()

    Logger.info(Malachi.I18n.t(:audit_log_started, retention_days: @retention_days))

    {:ok,
     %{
       main: main_table,
       by_type: type_table,
       by_user: user_table,
       mutations: mutations_table,
       links: links_table,
       clock: fn -> System.system_time(:millisecond) end,
       output_mode: output_mode,
       file_handle: file_handle,
       file_path: file_path,
       max_file_size_bytes: max_file_size_bytes,
       buffer: [],
       buffer_size: 0
     }}
  end

  @impl true
  def handle_cast({:log_event, event_type, context, action, status, metadata}, state) do
    {_event_id, state} = record(event_type, context, action, status, metadata, state)
    {:noreply, state}
  end

  defp record(event_type, context, action, status, metadata, state) do
    event_id = generate_event_id()
    timestamp = state.clock.()
    username = Map.get(context, :username, "system")
    ip = Map.get(context, :ip, nil)

    # Format IP as string for storage
    ip_string = IPAddress.format(ip)

    # Insert into main index
    :ets.insert(state.main, {event_id, timestamp, event_type, username, ip_string, action, status, metadata})

    # Insert into secondary indexes
    :ets.insert(state.by_type, {{event_type, timestamp}, event_id})
    :ets.insert(state.by_user, {{username, timestamp}, event_id})
    index_mutation(state, event_type, timestamp, event_id, username, status, metadata)
    index_link(state, event_type, timestamp, event_id, status, metadata)

    # Increment metric (safe - checks if Metrics is available)
    try do
      Malachi.Metrics.increment_audit_event(event_type)
    rescue
      # Metrics ETS table does not exist (e.g., isolated tests)
      ArgumentError -> :ok
    end

    # Structured log
    Logger.debug(I18n.t(:audit_event_logged, event_type: event_type),
      event_id: event_id,
      type: event_type,
      username: username,
      ip: ip_string,
      action: action,
      status: status
    )

    # Add to buffer for file/stdout output
    new_state =
      if state.output_mode != :ets_only do
        event_json = build_json_event(event_id, timestamp, event_type, username, ip_string, action, status, metadata)
        updated_state = add_to_buffer(event_json, state)

        # Force flush if buffer is full
        if updated_state.buffer_size >= @max_buffer_size do
          flush_buffer(updated_state)
        else
          updated_state
        end
      else
        state
      end

    {event_id, new_state}
  end

  @impl true
  def handle_call(:flush_now, _from, state) do
    # Drain any pending log_event casts still in the mailbox first
    state = drain_pending_events(state)

    # Then flush the buffer
    new_state = flush_buffer(state)
    {:reply, :ok, new_state}
  end

  # No drain here, unlike :flush_now: every message ahead of this call in the mailbox has already been
  # handled, so a drain could only pull in casts sent after it and write them first, out of order.
  def handle_call({:log_event_durably, event_type, context, action, status, metadata}, _from, state) do
    {event_id, state} = record(event_type, context, action, status, metadata, state)
    {state, file_result} = flush_buffer(state, true)
    {:reply, durable_reply(state.output_mode, file_result, event_id), state}
  end

  @impl true
  def handle_info(:cleanup, state) do
    perform_cleanup(state)
    schedule_cleanup()
    {:noreply, state}
  end

  @impl true
  def handle_info(:flush, state) do
    new_state = flush_buffer(state)
    schedule_flush()
    {:noreply, new_state}
  end

  @impl true
  def terminate(_reason, state) do
    # Drain any pending log_event casts still in the mailbox
    state = drain_pending_events(state)

    # Final flush before shutdown
    state = flush_buffer(state)

    if state.file_handle do
      File.close(state.file_handle)
    end

    :ok
  end

  defp drain_pending_events(state) do
    receive do
      {:"$gen_cast", {:log_event, event_type, context, action, status, metadata}} ->
        {:noreply, new_state} =
          handle_cast({:log_event, event_type, context, action, status, metadata}, state)

        drain_pending_events(new_state)
    after
      0 -> state
    end
  end

  ## Private Functions

  defp index_mutation(state, type, timestamp, event_id, username, status, %{mutation: mutation})
       when type in [:mutation_dry_run, :mutation_requested] and is_binary(mutation),
       do: :ets.insert(state.mutations, {{-timestamp, event_id}, type, mutation, username, status})

  defp index_mutation(_state, _type, _timestamp, _event_id, _username, _status, _metadata), do: true

  defp index_link(state, type, timestamp, event_id, status, %{audit_id: audit_id})
       when type in @linked_outcomes and is_binary(audit_id),
       do: :ets.insert(state.links, {{audit_id, event_id}, timestamp, status, type})

  defp index_link(_state, _type, _timestamp, _event_id, _status, _metadata), do: true

  defp generate_event_id do
    :crypto.strong_rand_bytes(16)
    |> Base.url_encode64(padding: false)
  end

  defp format_event({event_id, timestamp, event_type, username, ip, action, status, metadata}) do
    %{
      event_id: event_id,
      timestamp: timestamp,
      event_type: event_type,
      username: username,
      ip: ip,
      action: action,
      status: status,
      metadata: metadata
    }
  end

  defp perform_cleanup(state) do
    cutoff_ms = System.system_time(:millisecond) - @retention_days * 86_400_000

    # Delete old events from main table and capture count
    deleted_main =
      :ets.select_delete(state.main, [
        {{:"$1", :"$2", :_, :_, :_, :_, :_, :_}, [{:<, :"$2", cutoff_ms}], [true]}
      ])

    # Delete old events from secondary indexes using atomic operations
    # These deletes run in parallel at the ETS level (different tables)
    _deleted_by_type =
      :ets.select_delete(state.by_type, [
        {{{:_, :"$1"}, :_}, [{:<, :"$1", cutoff_ms}], [true]}
      ])

    _deleted_by_user =
      :ets.select_delete(state.by_user, [
        {{{:_, :"$1"}, :_}, [{:<, :"$1", cutoff_ms}], [true]}
      ])

    # Keyed by -timestamp, newest first: older than the cutoff is greater than -cutoff.
    _deleted_mutations =
      :ets.select_delete(state.mutations, [
        {{{:"$1", :_}, :_, :_, :_, :_}, [{:>, :"$1", -cutoff_ms}], [true]}
      ])

    _deleted_links =
      :ets.select_delete(state.links, [
        {{{:_, :_}, :"$1", :_, :_}, [{:<, :"$1", cutoff_ms}], [true]}
      ])

    if deleted_main > 0 do
      Logger.info(I18n.t(:audit_log_cleanup, count: deleted_main))
    end
  end

  defp schedule_cleanup do
    Process.send_after(self(), :cleanup, @cleanup_interval_ms)
  end

  defp schedule_flush do
    Process.send_after(self(), :flush, @flush_interval_ms)
  end

  defp open_audit_file(file_path) do
    # A directory that cannot be created is the real reason the file cannot be opened, so it is returned
    # as is: left to the open below, a missing directory reads as :enoent and hides an :eacces.
    with :ok <- File.mkdir_p(Path.dirname(file_path)) do
      File.open(file_path, [:append, :utf8])
    end
  end

  defp build_json_event(event_id, timestamp, event_type, username, ip, action, status, metadata) do
    %{
      timestamp: DateTime.from_unix!(timestamp, :millisecond) |> DateTime.to_iso8601(),
      event_id: event_id,
      event_type: event_type,
      actor: %{
        username: username,
        ip: ip
      },
      action: action,
      result: status,
      metadata: metadata,
      hostname: get_hostname(),
      node: Node.self()
    }
  end

  # :inet.gethostname/0 is specced to always return {:ok, _}, so dialyzer flags the fallback as
  # unreachable. Keep it as defense against that contract changing (or an unusual host) and suppress
  # the warning rather than drop the guard.
  @dialyzer {:nowarn_function, get_hostname: 0}
  defp get_hostname do
    case :inet.gethostname() do
      {:ok, hostname} -> to_string(hostname)
      _ -> "unknown"
    end
  end

  defp add_to_buffer(event_json, state) do
    %{state | buffer: [event_json | state.buffer], buffer_size: state.buffer_size + 1}
  end

  # Encodes an event to JSON without ever raising. `metadata` is caller-supplied and may hold a term Jason
  # cannot encode (tuple, pid, reference, struct without an encoder); a raising Jason.encode!/1 here would
  # kill the GenServer, discard the whole buffer, and take the audit trail offline. On failure, retry with
  # the metadata inspected; if even that fails (some other field became non-encodable), inspect the whole
  # event, which is always encodable, so the logger stays up.
  defp safe_encode(event) do
    case Jason.encode(event) do
      {:ok, json} ->
        json

      {:error, _} ->
        case Jason.encode(%{event | metadata: inspect(event.metadata)}) do
          {:ok, json} -> json
          {:error, _} -> Jason.encode!(%{event: inspect(event)})
        end
    end
  end

  defp flush_buffer(state), do: state |> flush_buffer(false) |> elem(0)

  # Writes the buffered events out. `sync_all` also syncs a rotation or a write after the handle was lost
  # (the normal append is always synced), which only a durable call pays for: once the file is full,
  # nearly every flush rotates and rewrites it, and the periodic flush does not need that sync. Answers the
  # new state and how the file write went: `:ok`, `:skipped` when there is no file to write to, or
  # `{:error, reason}` when the sync failed.
  defp flush_buffer(%{buffer: []} = state, _sync_all), do: {state, :ok}

  defp flush_buffer(state, sync_all) do
    events = Enum.reverse(state.buffer)

    # Write to stdout if enabled
    if state.output_mode in [:stdout, :both] do
      Enum.each(events, fn event ->
        json = safe_encode(event)
        Logger.info(I18n.t(:audit_log_line, json: json))
      end)
    end

    # Write to file if enabled
    {new_file_handle, file_result} =
      if state.output_mode in [:file, :both] and state.file_handle do
        write_to_file_with_rotation(state.file_handle, state.file_path, state.max_file_size_bytes, events, sync_all)
      else
        {state.file_handle, :skipped}
      end

    {%{state | buffer: [], buffer_size: 0, file_handle: new_file_handle}, file_result}
  end

  # A durable call is answered :ok only when the event reached the file, with file output; stdout and
  # memory-only output have no file to answer for.
  defp durable_reply(mode, :ok, event_id) when mode in [:file, :both], do: {:ok, event_id}
  defp durable_reply(mode, :skipped, _event_id) when mode in [:file, :both], do: {:error, :no_audit_file}
  defp durable_reply(mode, {:error, _reason} = error, _event_id) when mode in [:file, :both], do: error
  defp durable_reply(_mode, _file_result, event_id), do: {:ok, event_id}

  defp write_to_file_with_rotation(file_handle, file_path, max_size_bytes, events, sync_all) do
    # Check current file size
    case :file.position(file_handle, :eof) do
      {:ok, current_position} ->
        # Calculate size of events to write
        events_data = Enum.map_join(events, "\n", &safe_encode/1) <> "\n"
        events_size = byte_size(events_data)

        if current_position + events_size > max_size_bytes do
          # File will exceed limit after write - need rotation
          File.close(file_handle)
          {rotate_file(file_path, max_size_bytes, events_data, sync_all), :ok}
        else
          # Normal write. A failed write raises (the file io server answers an error); a failed sync is
          # returned, so a durable call can refuse rather than claim the event is on disk.
          IO.write(file_handle, events_data)
          {file_handle, :file.datasync(file_handle)}
        end

      {:error, _} ->
        # File handle is invalid/terminated, write directly to file
        events_data = Enum.map_join(events, "\n", &safe_encode/1) <> "\n"
        write_file!(file_path, events_data, :append, sync_all)
        {nil, :ok}
    end
  end

  defp rotate_file(file_path, max_size_bytes, new_events_data, sync) do
    new_events_size = byte_size(new_events_data)

    # If new events alone exceed max size, keep only them
    if new_events_size >= max_size_bytes do
      # Truncate to keep only last portion of new events
      start_pos = new_events_size - max_size_bytes
      truncated_data = binary_part(new_events_data, start_pos, max_size_bytes)

      # Find first complete line
      case String.split(truncated_data, "\n", parts: 2) do
        [_incomplete, rest] ->
          write_file!(file_path, rest, :write, sync)

        _ ->
          write_file!(file_path, truncated_data, :write, sync)
      end
    else
      # Read existing file and keep last N lines that fit
      existing_content = File.read!(file_path)
      existing_lines = String.split(existing_content, "\n", trim: true)

      # Calculate how much space we have for old events
      available_for_old = max_size_bytes - new_events_size

      # Take lines from the end while they fit
      {kept_lines, _} =
        Enum.reduce_while(Enum.reverse(existing_lines), {[], 0}, fn line, {acc, size} ->
          line_size = byte_size(line) + 1

          # +1 for newline
          if size + line_size <= available_for_old do
            {:cont, {[line | acc], size + line_size}}
          else
            {:halt, {acc, size}}
          end
        end)

      # Write kept old lines + new events
      final_content = Enum.join(kept_lines, "\n") <> if(kept_lines == [], do: "", else: "\n") <> new_events_data
      write_file!(file_path, final_content, :write, sync)
    end

    # Reopen file in append mode
    case File.open(file_path, [:append, :utf8]) do
      {:ok, handle} ->
        handle

      {:error, reason} ->
        Logger.error(I18n.t(:audit_log_file_reopen_failed, reason: inspect(reason)))
        nil
    end
  end

  # Writes `data`, synced to disk first when `sync` (a durable call), so a rotation or a write after the
  # handle was lost is then as durable as the normal append. Raises on failure, which takes the process
  # down the way File.write!/3 always did, and makes a durable call exit.
  defp write_file!(file_path, data, mode, false),
    do: File.write!(file_path, data, if(mode == :append, do: [:append], else: []))

  defp write_file!(file_path, data, mode, true) do
    {:ok, io} = File.open(file_path, [mode, :binary])

    try do
      :ok = IO.binwrite(io, data)
      :ok = :file.datasync(io)
    after
      File.close(io)
    end
  end
end
