defmodule Malachi.FlagsTest do
  # async: false. The audit log, the application env and the flag cache are the node's.
  use ExUnit.Case, async: false

  alias Malachi.AuditLog
  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.ClusterFlags
  alias Malachi.Cluster.ClusterFlagsCache
  alias Malachi.Cluster.ClusterFlagsServer
  alias Malachi.Flags
  alias Malachi.Metadata
  alias Malachi.Storage.FormatMarker
  alias Malachi.Test.ClusterFlagsPause
  alias Malachi.Test.FlagsSeams

  @moduletag :capture_log
  @floor "0.30.0"

  setup do
    %{seams: FlagsSeams.start!(), actor: "flags_#{System.unique_integer([:positive])}"}
  end

  defp plan!(action, flag, seams) do
    {:ok, plan} = Flags.plan(action, flag, seams)
    plan
  end

  defp state(seams, flag) do
    {:ok, flags} = ClusterFlagsServer.read(seams[:server_id], :consistent)
    ClusterFlags.state(flags, flag)
  end

  defp enable!(seams, actor), do: {:ok, _} = Flags.change(plan!(:enable, "batch_format", seams), @floor, actor, seams)

  defp events(actor) do
    _ = :sys.get_state(AuditLog)
    AuditLog.get_events_by_user(actor)
  end

  defp event(actor, type), do: Enum.find(events(actor), &(&1.event_type == type))

  describe "plan/3" do
    test "names the floor and says what accepting it means, and changes nothing", %{seams: seams} do
      assert %{action: :enable, flag: :batch_format, from: :off, to: :on, floor: @floor, warning: warning} =
               plan!(:enable, "batch_format", seams)

      assert warning =~ @floor
      refute warning =~ "%{"
      assert state(seams, :batch_format) == :off
    end

    test "a flag that changes nothing on disk has no floor and no warning", %{seams: seams} do
      assert %{from: :off, to: :on, floor: nil, warning: nil} = plan!(:enable, "producer_streams", seams)
    end

    test "a name this build does not know is refused", %{seams: seams} do
      for action <- [:enable, :pause], do: assert(Flags.plan(action, "nope", seams) == {:error, :unknown_flag})
    end

    test "a pause needs a flag that has an older behaviour and is on", %{seams: seams, actor: actor} do
      assert Flags.plan(:pause, "producer_streams", seams) == {:error, :flag_not_pausable}
      assert Flags.plan(:pause, "batch_format", seams) == {:error, :flag_not_enabled}
      enable!(seams, actor)
      assert %{from: :on, to: :paused, floor: nil, warning: nil} = plan!(:pause, "batch_format", seams)
    end

    test "a configured node that does not advertise the capability is refused by name", %{seams: seams} do
      reads = fn node -> if node == node(), do: seams[:reads].().(node), else: {:alive, %{}} end
      seams = Keyword.merge(seams, nodes: [node(), :old@h], reads: fn -> reads end)
      assert Flags.plan(:enable, "batch_format", seams) == {:error, {:unsupported, [:old@h]}}
      assert Flags.plan(:enable, "producer_streams", seams) == {:error, {:unsupported, [:old@h]}}
    end

    test "a store that does not answer is refused", %{seams: seams} do
      seams = Keyword.put(seams, :server_id, {:no_such_flags, node()})
      assert Flags.plan(:enable, "batch_format", seams) == {:error, {:control_plane_unavailable, :no_answer}}
    end
  end

  describe "the machine version gate of a flag that can be paused" do
    defp surveyed(seams, survey), do: Flags.plan(:enable, "batch_format", Keyword.put(seams, :survey, survey))

    test "one group below the version refuses it, whichever group it is", %{seams: seams} do
      for behind <- [:cluster_flags, :vnode_a] do
        survey = FlagsSeams.survey([{node(), FlagsSeams.answer(versions: [{behind, 18}])}])
        assert surveyed(seams, survey) == {:error, {:unsupported_command, {:enable_flag, 3}, 19, 18}}
      end
    end

    test "a node that did not answer, cannot be asked, or runs no flag store is named", %{seams: seams} do
      here = {node(), FlagsSeams.answer()}
      without_store = {:c@h, FlagsSeams.answer(versions: [cluster_flags: nil])}
      survey = FlagsSeams.survey([here, without_store], unanswered: [:b@h], unsupported: [:a@h])
      assert surveyed(seams, survey) == {:error, {:unsupported, [:a@h, :b@h, :c@h]}}
    end

    test "a vnode nobody reported, or a ring that cannot be read, is not taken as ready", %{seams: seams} do
      unreported = Keyword.put(seams, :vnodes, fn -> {:ok, ["vnode_a", "vnode_b"]} end)
      unreadable = Keyword.put(seams, :vnodes, fn -> {:error, :unavailable} end)

      for seams <- [unreported, unreadable],
          do: assert(Flags.plan(:enable, "batch_format", seams) == {:error, {:control_plane_unavailable, :no_answer}})
    end

    test "a flag with no pause is not held to it", %{seams: seams} do
      seams = Keyword.put(seams, :survey, fn _nodes -> flunk("asked every node") end)
      assert {:ok, _plan} = Flags.plan(:enable, "producer_streams", seams)
    end
  end

  describe "change/4" do
    test "records the flag, adopts it here, and audits the intent and the outcome", %{seams: seams, actor: actor} do
      parent = self()
      adopt = fn flag, state -> send(parent, {:adopt, flag, state}) && :pending end
      seams = Keyword.put(seams, :adopt, adopt)

      assert Flags.change(plan!(:enable, "batch_format", seams), @floor, actor, seams) ==
               {:ok, %{flag: :batch_format, state: :on, adoption: :pending}}

      assert_received {:adopt, :batch_format, :on}
      assert state(seams, :batch_format) == :on

      assert %{status: :success, metadata: %{rollback_floor: @floor, from: :off, to: :on}} =
               event(actor, :cluster_flag_change_requested)

      assert %{status: :success, metadata: %{audit_id: id, rollback_floor: @floor}} =
               event(actor, :cluster_flag_changed)

      assert is_binary(id)
    end

    test "with an audit id the intent is the caller's, and the outcome repeats it", %{seams: seams, actor: actor} do
      plan = plan!(:enable, "batch_format", seams)
      assert {:ok, _} = Flags.change(plan, @floor, actor, [audit_id: "the-id"] ++ seams)
      assert event(actor, :cluster_flag_change_requested) == nil
      assert %{metadata: %{audit_id: "the-id"}} = event(actor, :cluster_flag_changed)
    end

    test "without the exact floor nothing is recorded, and the refusal is audited", %{seams: seams, actor: actor} do
      plan = plan!(:enable, "batch_format", seams)

      for accepted <- [nil, "", "0.29.0"],
          do: assert(Flags.change(plan, accepted, actor, seams) == {:error, {:floor_not_accepted, @floor}})

      assert state(seams, :batch_format) == :off
      assert event(actor, :cluster_flag_change_requested) == nil
      assert %{status: :failure} = event(actor, :cluster_flag_changed)
    end

    test "resuming a paused flag asks for the floor again", %{seams: seams, actor: actor} do
      enable!(seams, actor)
      assert {:ok, %{state: :paused}} = Flags.change(plan!(:pause, "batch_format", seams), nil, actor, seams)
      assert state(seams, :batch_format) == :paused

      resume = plan!(:enable, "batch_format", seams)
      assert resume.from == :paused
      assert {:error, {:floor_not_accepted, @floor}} = Flags.change(resume, nil, actor, seams)
      assert {:ok, %{state: :on}} = Flags.change(resume, @floor, actor, seams)
      assert state(seams, :batch_format) == :on
    end

    test "a flag that moves between the last check and the command is left as it is", %{seams: seams, actor: actor} do
      plan = plan!(:enable, "batch_format", seams)

      # The versions are surveyed after the state was read again, so what happens there is what the command meets.
      overtaken = fn nodes ->
        :ok = ClusterFlagsServer.enable_from(seams[:server_id], "batch_format", :off, nodes, seams[:reads].())
        :ok = ClusterFlagsServer.pause(seams[:server_id], "batch_format", :on)
        seams[:survey].(nodes)
      end

      assert Flags.change(plan, @floor, actor, Keyword.put(seams, :survey, overtaken)) == {:error, :flag_changed}
      assert state(seams, :batch_format) == :paused
    end

    test "a change that cannot be audited does not happen", %{seams: seams, actor: actor} do
      plan = plan!(:enable, "batch_format", seams)
      pid = Process.whereis(AuditLog)
      Process.unregister(AuditLog)

      try do
        assert Flags.change(plan, @floor, actor, seams) == {:error, {:mutations, :audit_unavailable}}
      after
        Process.register(pid, AuditLog)
      end

      assert state(seams, :batch_format) == :off
    end

    test "a flag without a floor needs none, and ignores one it is given", %{seams: seams, actor: actor} do
      plan = plan!(:enable, "producer_streams", seams)
      assert {:ok, %{state: :on}} = Flags.change(plan, nil, actor, seams)
      assert {:ok, %{state: :on}} = Flags.change(%{plan | from: :on}, "0.1.0", actor, seams)
      assert state(seams, :producer_streams) == :on
    end

    test "a plan another change overtook does not undo it", %{seams: seams, actor: actor} do
      stale = plan!(:enable, "batch_format", seams)
      enable!(seams, actor)
      {:ok, _} = Flags.change(plan!(:pause, "batch_format", seams), nil, actor, seams)

      assert Flags.change(stale, @floor, actor, seams) == {:error, :flag_changed}
      assert state(seams, :batch_format) == :paused
    end

    test "a store lost between the check and the command leaves the outcome unknown", %{seams: seams, actor: actor} do
      plan = plan!(:enable, "batch_format", seams)
      parent = self()

      # The store goes away while the versions are being checked, after the state was read.
      survey = fn nodes ->
        send(parent, :surveyed)
        :ok = :ra.stop_server(:default, seams[:server_id])
        seams[:survey].(nodes)
      end

      assert Flags.change(plan, @floor, actor, Keyword.put(seams, :survey, survey)) ==
               {:error, {:control_plane_unavailable, :outcome_unknown}}

      assert_received :surveyed
      assert %{status: :failure} = event(actor, :cluster_flag_changed)
    end
  end

  describe "overview/1" do
    test "each flag with its state, its floor and the nodes that lack it", %{seams: seams, actor: actor} do
      enable!(seams, actor)
      reads = fn node -> if node == node(), do: seams[:reads].().(node), else: {nil, %{}} end
      seams = Keyword.merge(seams, nodes: [node(), :gone@h], sampled_reads: fn -> reads end)

      for fresh <- [true, false] do
        assert {:ok, %{flags: flags, segments: segments}} = Flags.overview([fresh: fresh] ++ seams)
        assert Enum.map(flags, & &1.name) == Capabilities.known()

        assert %{state: :on, pausable: true, floor: @floor, unsupported: [:gone@h]} =
                 Enum.find(flags, &(&1.name == :batch_format))

        assert %{state: :off, pausable: false, floor: nil} = Enum.find(flags, &(&1.name == :producer_streams))
        assert segments == Metadata.sum_segment_formats([])
      end
    end

    test "what cannot be read is unknown, not empty", %{seams: seams} do
      seams = Keyword.merge(seams, sampled_reads: fn -> :unknown end, metadata: fn -> {:error, :unavailable} end)
      assert {:ok, %{flags: flags, segments: nil}} = Flags.overview(seams)
      assert Enum.all?(flags, &(&1.unsupported == :unknown))
    end

    test "a store that does not answer is an error", %{seams: seams} do
      unavailable = {:error, {:control_plane_unavailable, :no_answer}}
      assert Flags.overview(Keyword.put(seams, :sampled_flags, fn -> {:error, :unavailable} end)) == unavailable
      assert Flags.overview([fresh: true] ++ Keyword.put(seams, :server_id, {:no_such_flags, node()})) == unavailable
    end

    test "with no seam at all it answers for the running node" do
      assert {:ok, %{flags: flags, fanout: fanout, segments: %{record: _, batch: _}}} = Flags.overview()
      assert Enum.map(flags, & &1.name) == Capabilities.known()
      assert [{here, %{machine_versions: [_ | _]}}] = fanout.answers
      assert here == node()
    end
  end

  describe "rollback_floor/1" do
    defp marker(requires), do: %{state: "present", format: 3, written_by: "x", requires: requires}

    test "is the highest release any marker or finalized version asks for" do
      old = FlagsSeams.answer(versions: [cluster_flags: 13, vnode_a: 13])
      assert Flags.rollback_floor([old]) == "0.29.2"
      # a pinned group and a node whose disk already asks for more
      assert Flags.rollback_floor([old, %{old | format: marker(@floor)}]) == @floor
      # compared as versions: 0.9.0 is older than 0.29.2
      assert Flags.rollback_floor([%{old | format: marker("0.9.0")}]) == "0.29.2"
    end

    test "ignores what is not a release, and is nil when nothing says" do
      silent = FlagsSeams.answer(versions: [cluster_flags: nil, vnode_a: nil])
      assert Flags.rollback_floor([]) == nil
      assert Flags.rollback_floor([%{silent | format: marker("later")}]) == nil
      assert Flags.rollback_floor([FlagsSeams.answer(versions: [cluster_flags: 0, vnode_a: 99])]) == nil
    end
  end

  test "every refusal has a text of its own" do
    reasons = [
      :unknown_flag,
      :flag_not_pausable,
      :flag_not_enabled,
      :flag_changed,
      {:unsupported, [:a@h]},
      {:unsupported_command, {:enable_flag, 3}, 19, 18},
      {:floor_not_accepted, @floor},
      {:control_plane_unavailable, :no_answer},
      {:control_plane_unavailable, :outcome_unknown},
      {:mutations, :audit_unavailable}
    ]

    texts = Enum.map(reasons, &Flags.reason_string/1)
    assert Enum.uniq(texts) == texts
    refute Enum.any?(texts, &(&1 =~ "{:"))
    assert Flags.reason_string({:unsupported, [:a@h]}) =~ "a@h"
  end

  describe "adoption on this node" do
    setup do
      {enabled, paused} = {ClusterFlagsCache.enabled(), ClusterFlagsCache.paused()}
      on_exit(fn -> ClusterFlagsCache.put(enabled, paused) end)
    end

    test "a flag the store does not hold is pending, not a failure" do
      refute ClusterFlagsCache.enabled?(:batch_format)
      assert Malachi.Application.adopt_cluster_flags_now(:batch_format, :on) == :pending
    end

    test "a reconciler that is not running is pending too" do
      :ok = ClusterFlagsPause.pause()
      assert Malachi.Application.adopt_cluster_flags_now(:batch_format, :on) == :pending
    end

    test "a store whose leader is silent holds the reconciler for far less than ra waits" do
      {name, _node} = Malachi.Application.cluster_flags_server()
      :ok = :sys.suspend(name)
      on_exit(fn -> :sys.resume(name) end)

      {took_us, answer} = :timer.tc(fn -> Malachi.Application.adopt_cluster_flags_now(:batch_format, :on) end)
      assert answer == :pending
      # The bound is one second and ra's own wait is five: it waited for the store, and not that long.
      assert took_us in 900_000..4_000_000
    end

    @tag :tmp_dir
    test "a pass of the application's reconciler raises the marker, and publishes the flag only then",
         %{seams: seams, tmp_dir: dir} do
      :ok = ClusterFlagsPause.pause()
      ClusterFlagsCache.forget()
      previous = Application.fetch_env(:malachi, :log_data_dir)

      on_exit(fn ->
        case previous do
          {:ok, value} -> Application.put_env(:malachi, :log_data_dir, value)
          :error -> Application.delete_env(:malachi, :log_data_dir)
        end
      end)

      assert FormatMarker.enforce(dir) == :ok
      {store, _node} = seams[:server_id]
      %{start: {_module, :start_link, [opts]}} = Malachi.Application.cluster_flags_child([node()], store)
      pass = fn directory -> Application.put_env(:malachi, :log_data_dir, directory) && opts[:reconcile].() end

      assert pass.(dir) == :ok
      assert {:ok, {:ok, %{format: 1}}} = FormatMarker.read(dir)
      :ok = ClusterFlagsServer.enable_from(seams[:server_id], "batch_format", :off, [node()], seams[:reads].())

      # A directory whose marker cannot rise withholds the flag, which a pass that asked nothing of it would not.
      assert pass.(Path.join(dir, "missing")) == :ok
      refute ClusterFlagsCache.enabled?(:batch_format)

      assert pass.(dir) == :ok
      assert ClusterFlagsCache.active?(:batch_format)
      activated = FormatMarker.batch_activated_format()
      assert {:ok, {:ok, %{format: ^activated}}} = FormatMarker.read(dir)
    end
  end
end
