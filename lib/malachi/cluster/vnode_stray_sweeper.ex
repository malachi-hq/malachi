defmodule Malachi.Cluster.VnodeStraySweeper do
  @moduledoc """
  Clears, on its own node, what a metadata vnode's group left behind there: servers running outside their
  group, and data directories of uids ra replaced. A periodic worker on every node of a sharded control
  plane.

  ## Servers outside their group

  A member removed while its node was down or cut off keeps its server: the delete that follows the
  leave (`Malachi.Cluster.VnodeMember.ra_remove_member/4`) could not reach it. Its group no longer sends
  it anything, so it times out and keeps calling elections nobody grants; a follower that hears its
  request raises its own term to match. One left promotable by an add that outlived its call idles
  outside the group in the same way.

  A server is a suspect when ra's own counters say so, read without calling it (`:ra.key_metrics/1`):
  running and electing (`pre_vote` or `candidate`), or promotable. It is acted on only when it was a
  suspect on two sweeps in a row, so a member in a brief election, or a promotable member catching up,
  is left alone; and then only through `Malachi.Cluster.VnodeMember.remove_uncounted/4`, which removes it
  once the group, in a settled read through `peers`, does not count its uid, stopping it first and
  reading again before the delete. A group that cannot be read leaves it as it is.

  ## Directories of replaced uids

  A directory under ra's data directory whose `config` names a vnode server of this node, under a uid
  that name is no longer registered under while the name is registered under another uid, is what ra
  leaves when it replaces a server. Once it has not changed for `:min_dir_age_ms`, it is removed only if
  the group, in a settled read through `peers`, does not count this node or counts it under the uid the
  name is registered under now (`Malachi.Cluster.VnodeMember.remove_replaced_dir/5`): a replacement the
  group never agreed to (a restart that formed the group over a stopped member) leaves the old directory
  as the only copy of that member's log, and it is kept and reported. One whose name is registered under
  no uid at all is only reported: a lost directory of names looks the same.

  What each server or directory was last reported for is kept only while that server is registered and
  that directory exists, so the record follows what is on the node.

  ## Options
    * `:vnodes` - `(-> [atom()])`, the vnode names of the current ring;
    * `:peers` - `(-> [node()])`, the nodes a group is read through;
    * `:enabled?` - `(-> boolean())`, `:vnode_stray_sweep_enabled` (default true); off, nothing is swept;
    * `:interval` - ms between sweeps (default 60_000, `:vnode_stray_sweep_interval_ms`);
    * `:min_dir_age_ms` - how long a replaced directory must be unchanged (default 600_000);
    * seams, defaulting to live `ra` on this node: `:registered` (`(-> [{name, uid}])`), `:key_metrics`,
      `:remove` (`(vnode_id, uid, peers) -> :ok | {:error, reason}`), `:data_dir` (`(-> path)`),
      `:read_config` (`(dir) -> {:ok, map} | {:error, reason}`), `:uid_of`, `:dir_mtime` (`(dir) ->
      {:ok, posix_seconds} | :error`), `:now` (`(-> posix_seconds)`) and `:remove_dir` (`(vnode_id, uid,
      dir, peers) -> :ok | {:error, reason}`);
    * `:name` - optional registered name.
  """

  use GenServer
  require Logger

  alias Malachi.Cluster.PeriodicWorker
  alias Malachi.Cluster.VnodeMember
  alias Malachi.I18n

  @default_interval 60_000
  @default_min_dir_age_ms 600_000
  @system :default
  @electing [:pre_vote, :candidate]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_server_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, opts, gen_server_opts)
  end

  @doc "Runs one sweep now, bypassing the timer (not the `:enabled?` switch). Answers what it did."
  @spec sweep_now(GenServer.server()) :: %{servers: list(), dirs: list()}
  def sweep_now(server), do: GenServer.call(server, :sweep_now, :infinity)

  @impl true
  def init(opts) do
    state =
      Map.merge(PeriodicWorker.new(opts, :vnode_stray_sweeper, @default_interval, :vnode_stray_sweep_interval_ms), %{
        vnodes: Keyword.fetch!(opts, :vnodes),
        peers: Keyword.fetch!(opts, :peers),
        enabled?: Keyword.get(opts, :enabled?, fn -> true end),
        min_dir_age_ms: Keyword.get(opts, :min_dir_age_ms, @default_min_dir_age_ms),
        seams:
          Keyword.take(opts, ~w(registered key_metrics remove data_dir read_config uid_of dir_mtime now remove_dir)a),
        suspects: MapSet.new(),
        reported: %{},
        last_sweep: %{servers: [], dirs: []}
      })

    PeriodicWorker.schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_info(:tick, state), do: PeriodicWorker.tick(state, &sweep/1)
  def handle_info(message, state), do: PeriodicWorker.unknown_info(state, message)

  @impl true
  def handle_call(:sweep_now, _from, state) do
    state = sweep(state)
    {:reply, state.last_sweep, state}
  end

  def handle_call(message, _from, state), do: PeriodicWorker.unknown_call(state, message)

  # Nothing casts to this server; without this clause, `use GenServer` would stop it on the first cast.
  @impl true
  def handle_cast(message, state), do: PeriodicWorker.unknown_cast(state, message)

  defp sweep(state) do
    if state.enabled?.() do
      vnodes = MapSet.new(state.vnodes.())
      registered = Enum.filter(seam(state, :registered).(), fn {name, _uid} -> name in vnodes end)
      {servers, state} = sweep_servers(state, registered)
      {dirs, state} = sweep_dirs(state, vnodes, registered)
      %{state | last_sweep: %{servers: servers, dirs: dirs}}
    else
      %{state | suspects: MapSet.new(), reported: %{}, last_sweep: %{servers: [], dirs: []}}
    end
  end

  # --- servers outside their group -------------------------------------------------------------------

  defp sweep_servers(state, registered) do
    key_metrics = seam(state, :key_metrics)
    suspects = for {name, uid} <- registered, suspect?(key_metrics, name), into: MapSet.new(), do: {name, uid}
    confirmed = suspects |> MapSet.intersection(state.suspects) |> Enum.sort()
    peers = Enum.reject(state.peers.(), &(&1 == node()))
    remove = seam(state, :remove)

    {results, reported} =
      Enum.map_reduce(confirmed, state.reported, fn {name, uid}, reported ->
        result = remove.(name, uid, peers)
        {{name, uid, result}, report_server(reported, name, uid, result)}
      end)

    {results, %{state | suspects: suspects, reported: prune(reported, :server, MapSet.new(registered))}}
  end

  defp suspect?(key_metrics, name) do
    case key_metrics.({name, node()}) do
      %{state: :noproc} -> false
      %{state: electing} when electing in @electing -> true
      %{membership: :promotable} -> true
      _member_or_unknown -> false
    end
  catch
    _kind, _reason -> false
  end

  defp report_server(reported, name, uid, :ok) do
    Logger.warning(I18n.t(:vnode_stray_server_removed, vnode: inspect(name), uid: uid))
    Map.delete(reported, {:server, name, uid})
  end

  defp report_server(reported, name, uid, {:error, reason}) do
    once(reported, {:server, name, uid}, reason, fn ->
      Logger.info(I18n.t(:vnode_stray_server_kept, vnode: inspect(name), uid: uid, reason: inspect(reason)))
    end)
  end

  # --- directories of replaced uids ------------------------------------------------------------------

  defp sweep_dirs(state, vnodes, registered) do
    registered_uids = MapSet.new(registered, fn {_name, uid} -> uid end)
    data_dir = seam(state, :data_dir).()

    dirs = list_dirs(data_dir)

    {results, reported} =
      dirs
      |> Enum.reject(&(Path.basename(&1) in registered_uids))
      |> Enum.flat_map(&vnode_dir(state, &1, vnodes))
      |> Enum.map_reduce(state.reported, fn {name, uid, dir}, reported ->
        sweep_dir(state, name, uid, dir, reported)
      end)

    {Enum.reject(results, &is_nil/1), %{state | reported: prune(reported, :dir, MapSet.new(dirs))}}
  end

  defp list_dirs(data_dir) do
    case File.ls(data_dir) do
      {:ok, entries} -> entries |> Enum.sort() |> Enum.map(&Path.join(data_dir, &1)) |> Enum.filter(&File.dir?/1)
      {:error, _reason} -> []
    end
  end

  # A directory of a vnode server of this node: its `config` names the vnode, this node and the uid the
  # directory is named after. Anything else under the data directory is not this sweep's.
  defp vnode_dir(state, dir, vnodes) do
    uid = Path.basename(dir)

    case seam(state, :read_config).(dir) do
      {:ok, %{id: {name, owner}, uid: ^uid}} when owner == node() ->
        if name in vnodes, do: [{name, uid, dir}], else: []

      _not_a_vnode_server ->
        []
    end
  catch
    _kind, _reason -> []
  end

  defp sweep_dir(state, name, uid, dir, reported) do
    case seam(state, :uid_of).(name) do
      :undefined ->
        reported =
          once(reported, {:dir, dir}, :unregistered, fn ->
            Logger.warning(I18n.t(:vnode_stray_dir_unregistered, dir: dir, vnode: inspect(name)))
          end)

        {nil, reported}

      _another_uid ->
        if old_enough?(state, dir), do: remove_dir(state, name, uid, dir, reported), else: {nil, reported}
    end
  end

  defp old_enough?(state, dir) do
    case seam(state, :dir_mtime).(dir) do
      {:ok, mtime} -> seam(state, :now).() - mtime >= div(state.min_dir_age_ms, 1_000)
      :error -> false
    end
  end

  defp remove_dir(state, name, uid, dir, reported) do
    case seam(state, :remove_dir).(name, uid, dir, state.peers.()) do
      :ok ->
        Logger.warning(I18n.t(:vnode_stray_dir_removed, dir: dir, uid: uid, vnode: inspect(name)))
        {{name, uid, dir, :ok}, Map.delete(reported, {:dir, dir})}

      {:error, reason} = error ->
        reported =
          once(reported, {:dir, dir}, reason, fn ->
            Logger.warning(
              I18n.t(:vnode_stray_dir_kept, dir: dir, uid: uid, vnode: inspect(name), reason: inspect(reason))
            )
          end)

        {{name, uid, dir, error}, reported}
    end
  end

  # --- seams and reporting ---------------------------------------------------------------------------

  # Runs `log` only when `key`'s reason changed since it was last reported.
  defp once(reported, key, reason, log) do
    if Map.get(reported, key) != reason, do: log.()
    Map.put(reported, key, reason)
  end

  # Keeps the `kind` entries whose subject is still in `present`: `{name, uid}` for a server, a path for a
  # directory. An entry for anything that went away by another route would otherwise stay for good.
  defp prune(reported, kind, present) do
    Map.filter(reported, fn
      {{^kind, name, uid}, _reason} -> MapSet.member?(present, {name, uid})
      {{^kind, dir}, _reason} -> MapSet.member?(present, dir)
      _other_kind -> true
    end)
  end

  defp seam(state, key), do: Keyword.get_lazy(state.seams, key, fn -> default(key) end)

  defp default(:registered), do: fn -> :ra_directory.list_registered(@system) end
  defp default(:key_metrics), do: &:ra.key_metrics/1
  defp default(:remove), do: &VnodeMember.remove_uncounted(&1, &2, &3)
  defp default(:data_dir), do: fn -> @system |> :ra_system.fetch() |> Map.fetch!(:data_dir) end
  defp default(:read_config), do: &:ra_log.read_config/1
  defp default(:uid_of), do: &:ra_directory.uid_of(@system, &1)
  defp default(:dir_mtime), do: &dir_mtime/1
  defp default(:now), do: fn -> System.os_time(:second) end
  defp default(:remove_dir), do: &VnodeMember.remove_replaced_dir(&1, &2, &3, &4)

  defp dir_mtime(dir) do
    case File.stat(dir, time: :posix) do
      {:ok, %File.Stat{mtime: mtime}} -> {:ok, mtime}
      {:error, _reason} -> :error
    end
  end
end
