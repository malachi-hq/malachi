defmodule Malachi.Cluster.GroupRecovery do
  @moduledoc """
  Completes the group of a static control-plane store whose first formation stopped halfway: nobody leads it,
  nobody ever will, and nothing was ever written to it.

  ## How a group gets there

  `:ra.start_cluster/4` creates a member on each node, asks one of them to call an election, and deletes what it
  created when no leader comes. A node that goes down in between leaves one of two states, and waiting solves
  neither:

    * **some of the members exist, and they are not a quorum.** The nodes without one see the store registered
      elsewhere and wait to be added by its leader, which a group without a quorum never has;
    * **every member exists and none ever called an election.** `ra` arms the election timer of a member only once
      its log holds something, so a group of brand new members stays without a leader.

  ## The proof, and why this may create a voter

  A server created empty is never made a voter of a group that holds something
  (`Malachi.Cluster.VnodeMember.repair_member/4` says why). Here the group holds nothing, and that is read, not
  assumed: `decide/3` completes a group only when

    * every configured node answered, and every member that exists is a voter that counts exactly those nodes;
    * the log of every member was read whole and holds nothing but the entries leaders write for themselves
      (`noop`), with no snapshot and no checkpoint, so no command was ever accepted by any of them;
    * no node holds a segment directory, which would say the cluster had worked before. One case is completed
      even so: a store that owns no segment (the ones `Malachi.Cluster.ControlPlaneGrowth.stores/1` starts before
      the serving gate) with a member on every node lacks only its election, which creates and deletes nothing.
      A cluster can serve for long with such a store. The ring and the metadata never take that way: led
      while empty, they would disown the segments. Neither does the lease, which knows no segment and is left out
      only by caution.

  A group that never accepted a command has nothing an empty voter could make it forget. Anything that cannot be
  read, or that says otherwise, leaves every member as it is, and **nothing is ever deleted**: a member with data
  that cannot reach a quorum is reported (`{:refuse, _}`) for the operator to decide.

  One node acts, the former (`Malachi.Cluster.ControlPlaneGrowth.former/1`), holding the store's formation lock
  (`Malachi.Cluster.ControlPlaneGrowth.forming/2`). While a group is below its quorum only that node creates
  members of it, so the proof still holds when it acts on it.
  """

  alias Malachi.Cluster.ControlPlaneGrowth
  alias Malachi.Cluster.RaCluster
  alias Malachi.Cluster.RaResume
  alias Malachi.Cluster.VnodeMember
  alias Malachi.Storage.DataDirGuard

  @system :default
  # The longest log read as proof: a group that never accepted a command holds one entry per election.
  @max_entries 100
  # How long one local read of a member may take, and a remote call that makes three of them.
  @read_timeout_ms 2_000
  @call_timeout_ms 10_000
  # How long a leader is given to answer a read that needs its quorum.
  @leader_timeout_ms 2_000

  @typedoc """
  What a member's log holds: `:empty` when it was read whole and no command was ever written to it, `:held` when it
  holds anything else, or why it could not be read.
  """
  @type content :: :empty | :held | {:unknown, term()}

  @typedoc """
  What a node says of a store: whether it holds segment directories, and its member, `nil` when it registers none.
  `position` is the term and index its log ends at.
  """
  @type facts :: %{
          segments?: boolean() | :unknown,
          member:
            nil
            | %{
                content: content(),
                group: [node()],
                membership: atom(),
                position: {non_neg_integer(), non_neg_integer()}
              }
        }

  @typedoc "Why a group is left alone for now."
  @type waiting ::
          :leader
          | :unregistered
          | :electing
          | {:silent, [node()]}
          | {:unread, %{node() => term()}}
          | {:not_voter, [node()]}
          | {:group_differs, %{node() => [node()]}}

  @type decision ::
          :complete
          | {:wait, waiting()}
          | {:refuse, :held | {:segments, [node()]}, holders :: [node()], missing :: [node()]}

  ## The proof

  @doc """
  What this node knows of the store `name`, read from its own member, which is resumed first when it is stopped.
  Runs on the member's node: `ra` answers a read of a member's log only there. Never raises: what cannot be read is
  answered as unknown. `opts`: `:dir`, the data directory (`Malachi.Application.log_data_dir/0`).
  """
  @spec member_facts(atom(), keyword()) :: facts()
  def member_facts(name, opts \\ []) do
    member = if RaResume.registered?(@system, {name, node()}), do: read_member(name)
    dir = Keyword.get_lazy(opts, :dir, &Malachi.Application.log_data_dir/0)
    %{segments?: DataDirGuard.holds_segments?(dir), member: member}
  end

  defp read_member(name) do
    server_id = {name, node()}

    with :ok <- RaCluster.resume(server_id),
         {:ok, overview, _leader} <- :ra.member_overview(server_id, @read_timeout_ms) do
      %{cluster: cluster, log: log} = overview
      %{membership: membership} = :ra.key_metrics(server_id)

      %{
        content: content(log, &entries(server_id, &1)),
        group: cluster |> Map.keys() |> Enum.map(&elem(&1, 1)) |> Enum.sort(),
        membership: membership,
        position: {log.last_term, log.last_index}
      }
    else
      unread -> unread_member(unread)
    end
  catch
    kind, reason -> unread_member({kind, reason})
  end

  defp unread_member(reason),
    do: %{content: {:unknown, reason}, group: [], membership: :unknown, position: {0, 0}}

  defp entries(server_id, last_index) do
    with {:ok, {entries, files}} <-
           :ra_server_proc.read_entries(server_id, Enum.to_list(1..last_index), :undefined, @read_timeout_ms) do
      _ = :ra_flru.evict_all(files)
      {:ok, entries}
    end
  end

  @doc """
  What a log holds, from what `ra` says of it (`log`, the `log` of `:ra.member_overview/2`) and its entries, which
  `read` answers for the indexes 1 to the one it is given: `{:ok, %{index => {index, term, command}}}`.

  ## Examples

      iex> log = %{last_index: 1, snapshot_index: :undefined, latest_checkpoint_index: :undefined}
      iex> Malachi.Cluster.GroupRecovery.content(log, fn 1 -> {:ok, %{1 => {1, 1, {:noop, %{}, 0}}}} end)
      :empty
      iex> Malachi.Cluster.GroupRecovery.content(log, fn 1 -> {:ok, %{1 => {1, 1, {:"$usr", :put, :noreply}}}} end)
      :held
  """
  @spec content(map(), (pos_integer() -> {:ok, %{pos_integer() => tuple()}} | term())) :: content()
  def content(%{last_index: last, snapshot_index: :undefined, latest_checkpoint_index: :undefined}, read)
      when is_integer(last) do
    cond do
      last == 0 -> :empty
      last > @max_entries -> {:unknown, {:log_too_long, last}}
      true -> read_content(read.(last), last)
    end
  end

  def content(%{last_index: last, snapshot_index: _snapshot, latest_checkpoint_index: _checkpoint}, _read)
      when is_integer(last),
      do: :held

  def content(_unexpected, _read), do: {:unknown, :unexpected_overview}

  # A command found settles it even when another entry is missing; without one, the log must have been read whole.
  defp read_content({:ok, entries}, last) when is_map(entries) do
    commands = for index <- 1..last, {:ok, {^index, _term, command}} <- [Map.fetch(entries, index)], do: command

    cond do
      Enum.any?(commands, &(not match?({:noop, _meta, _version}, &1))) -> :held
      length(commands) == last -> :empty
      true -> {:unknown, :entries_missing}
    end
  end

  defp read_content(unread, _last), do: {:unknown, unread}

  ## The decision

  @doc """
  What to do with the group of a store, from what each configured node answered (`answers`, `:silent` for one that
  did not), whether a leader answered a read that needs its quorum, and whether the store owns segments
  (`owns_segments?`, see the moduledoc):

    * `:complete`: the proof holds (see the moduledoc) and nobody can elect a leader without help;
    * `{:refuse, why, holders, missing}`: it never will be led, and completing it could lose something. `:held`: a
      member holds commands and its group has no quorum of members left, `missing` being the nodes that group
      counts and that hold no member; `{:segments, nodes}`: the members hold nothing, but these nodes hold segments.
      An operator decides;
    * `{:wait, why}`: anything else. A store no node registers waits too: forming it is not this module's work.
  """
  @spec decide([node()], %{node() => facts() | :silent}, boolean(), boolean()) :: decision()
  def decide(nodes, answers, leader?, owns_segments? \\ true)
  def decide(_nodes, _answers, true, _owns_segments?), do: {:wait, :leader}

  def decide(nodes, answers, false, owns_segments?) do
    nodes = nodes |> Enum.uniq() |> Enum.sort()
    silent = for node <- nodes, Map.get(answers, node, :silent) == :silent, do: node
    members = for {node, %{member: %{} = member}} <- answers, into: %{}, do: {node, member}

    cond do
      members == %{} -> {:wait, :unregistered}
      silent != [] -> {:wait, {:silent, silent}}
      true -> decide_answered(nodes, answers, members, owns_segments?)
    end
  end

  defp decide_answered(nodes, answers, members, owns_segments?) do
    holders = members |> Map.keys() |> Enum.sort()
    unread = unread(answers)
    not_voters = for node <- holders, members[node].membership != :voter, do: node
    differs = for {node, %{group: group}} <- members, group != nodes, into: %{}, do: {node, group}

    cond do
      unread != %{} ->
        {:wait, {:unread, unread}}

      Enum.any?(members, fn {_node, member} -> electable?(member, holders) end) ->
        {:wait, :electing}

      Enum.any?(members, fn {_node, member} -> member.content == :held end) ->
        {:refuse, :held, holders, counted(members) -- holders}

      not_voters != [] ->
        {:wait, {:not_voter, not_voters}}

      differs != %{} ->
        {:wait, {:group_differs, differs}}

      true ->
        decide_empty(nodes, answers, holders, owns_segments?)
    end
  end

  # Every member proven empty: what is left to rule out is a cluster that worked before.
  defp decide_empty(nodes, answers, holders, owns_segments?) do
    segments = for {node, %{segments?: true}} <- answers, do: node

    if segments != [] and (owns_segments? or holders != nodes),
      do: {:refuse, {:segments, Enum.sort(segments)}, holders, nodes -- holders},
      else: :complete
  end

  # The nodes the groups themselves count, not the configured ones: after a change of the list they differ.
  defp counted(members),
    do: members |> Enum.flat_map(fn {_node, member} -> member.group end) |> Enum.uniq() |> Enum.sort()

  defp unread(answers) do
    for {node, facts} <- answers, reason = unread_reason(facts), into: %{}, do: {node, reason}
  end

  defp unread_reason(%{member: %{content: {:unknown, reason}}}), do: {:member, reason}
  defp unread_reason(%{segments?: :unknown}), do: :data_directory
  defp unread_reason(_read), do: nil

  # A member that calls elections on its own (its log holds something) and whose group has a quorum of members.
  defp electable?(%{position: {_term, 0}}, _holders), do: false
  defp electable?(%{group: group}, holders), do: quorum?(Enum.count(group, &(&1 in holders)), group)

  defp quorum?(count, group), do: count >= div(length(group), 2) + 1

  ## Acting on it

  @doc """
  Reads the group of `name` on every one of `nodes`, decides (`decide/3`), and completes it when the decision says
  so. The caller is the former and holds the store's formation lock. Answers the decision, or for a completion
  `{:completed, created_nodes}` or `{:error, reason}`: a completion that stops halfway leaves a state the next call
  reads again.
  """
  @spec run(module(), atom(), [node()]) ::
          {:completed, [node()]}
          | {:error, term()}
          | {:wait, waiting()}
          | {:refuse, :held | {:segments, [node()]}, [node()], [node()]}
  def run(machine, name, nodes) do
    answers = ask(name, nodes)
    owns_segments? = name not in ControlPlaneGrowth.names(nil)

    case decide(nodes, answers, leader?(name, answers), owns_segments?) do
      :complete -> complete(machine, name, nodes, answers)
      left_alone -> left_alone
    end
  end

  defp ask(name, nodes) do
    nodes = Enum.uniq(nodes)

    nodes
    |> :erpc.multicall(__MODULE__, :member_facts, [name], @call_timeout_ms)
    |> Enum.zip(nodes)
    |> Map.new(fn
      {{:ok, %{segments?: _, member: _} = facts}, node} -> {node, facts}
      {_no_answer, node} -> {node, :silent}
    end)
  end

  # Whether a leader answers a read it must confirm with its quorum: one that only believes it leads does not.
  defp leader?(name, answers) do
    case for {node, %{member: %{}}} <- answers, do: {name, node} do
      [] -> false
      members -> match?({:ok, _state}, RaCluster.project(members, {:erlang, :is_map, []}, @leader_timeout_ms))
    end
  catch
    _kind, _reason -> false
  end

  # With a quorum of members the election is all that lacks, and a node without its member is repaired as any other
  # once there is a leader (`ControlPlaneGrowth.request_repair/4`). The election is called on the member whose log
  # goes furthest, the only one sure to win it.
  defp complete(machine, name, nodes, answers) do
    positions = for {node, %{member: %{position: position}}} <- answers, into: %{}, do: {node, position}
    missing = Enum.uniq(nodes) -- Map.keys(positions)
    missing = if quorum?(map_size(positions), Enum.uniq(nodes)), do: [], else: missing

    with {:ok, created} <- create_each(machine, name, nodes, missing) do
      {best, _position} = Enum.max_by(positions, fn {node, position} -> {position, node} end)

      case trigger({name, best}) do
        :ok -> {:completed, created}
        error -> error
      end
    end
  end

  defp create_each(machine, name, nodes, missing) do
    Enum.reduce_while(missing, {:ok, []}, fn node, {:ok, created} ->
      case create(machine, name, nodes, node) do
        {:created, _uid} -> {:cont, {:ok, created ++ [node]}}
        other -> {:halt, {:error, {:not_created, node, other}}}
      end
    end)
  end

  defp create(machine, name, nodes, node) do
    server_ids = for member <- Enum.uniq(nodes), do: {name, member}
    uid = :ra.new_uid(Atom.to_string(name))
    args = [:create_voter, {name, node}, nil, uid, server_ids, @call_timeout_ms, machine, []]
    :erpc.call(node, VnodeMember, :start_local_member, args, @call_timeout_ms)
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp trigger(server_id) do
    :ra.trigger_election(server_id, @read_timeout_ms)
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  @doc """
  Whether the group of `name` no longer needs this module, read on this node alone: its member knows a leader and
  has seen something committed. What is committed is on a quorum of members, and a member that holds something calls
  its own elections, so from here on the group finds its leader by itself.
  """
  @spec settled?(atom()) :: boolean()
  def settled?(name) do
    :ra_leaderboard.lookup_leader(name) != :undefined and
      match?(%{commit_index: index} when is_integer(index) and index > 0, :ra.key_metrics({name, node()}))
  catch
    _kind, _reason -> false
  end

  @doc "`run/3` under the store's formation lock: `:busy` while a formation of it runs on this node."
  @spec run_alone(module(), atom(), [node()]) :: :busy | :settled | term()
  def run_alone(machine, name, nodes) do
    # Settled is read under the lock too: the leader of a formation `ra` is about to undo does not count.
    ControlPlaneGrowth.forming(name, fn -> if settled?(name), do: :settled, else: run(machine, name, nodes) end)
  end
end
