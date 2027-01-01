defmodule Mix.Tasks.Malachi.RangeTest do
  # The local-call cases seal a range of a vnode and replication server of this test's own, reached through the
  # `:blocked_ranges` seams; the listing reads the application's metadata sample, seeded here. Global state.
  use ExUnit.Case, async: false

  alias Malachi.BlockedRanges
  alias Malachi.Cluster.MetadataServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Console.BlockedListing
  alias Malachi.Console.Sampler
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.Test.SamplerHelper
  alias Malachi.Test.TmpDir
  alias Mix.Tasks.Malachi.Range, as: Task

  @moduletag :capture_log
  @topic "range-task"
  @id {{@topic, 0}, 0}
  @gone {:range_task_gone, :"gone@range.test"}

  defp answering(result), do: fn _module, _fun, _args -> result end
  defp local_call, do: fn module, fun, args -> {:ok, apply(module, fun, args)} end
  defp never, do: fn module, fun, _args -> flunk("#{inspect(module)}.#{fun} was called") end

  defp blocked!(_context) do
    vnode = :"range_task_#{System.unique_integer([:positive])}"
    {:ok, server_id} = MetadataServer.start(vnode)
    {:ok, {:ok, _root}} = MetadataServer.command(server_id, {:create_topic, @topic, 4})
    directory = TmpDir.path("malachi_range_task")
    name = :"range_task_repl_#{System.unique_integer([:positive])}"
    start_supervised!({ReplicationServer, [name: name, directory: directory]})
    copy = {name, node()}
    {:ok, :ok} = MetadataServer.command(server_id, {:register_segment, {@topic, 0}, @id, [@gone, copy, @gone], 0})
    {:ok, 1} = ReplicationServer.follow(copy, @id, 0, [Record.new("a"), Record.new("b")])

    Application.put_env(:malachi, :blocked_ranges,
      locate: fn _topic -> {:ok, {vnode, server_id}} end,
      live_brokers: fn -> [copy] end,
      replica_floor: fn -> nil end,
      check_placement: fn _live, _policy -> :ok end,
      apply_command: fn command -> with {:ok, reply} <- MetadataServer.command(server_id, command), do: reply end
    )

    on_exit(fn ->
      Application.delete_env(:malachi, :blocked_ranges)
      Application.delete_env(:malachi, :console_fanout)
      Application.delete_env(:malachi, :console_sample_ms)
      Sampler.clear()
      MetadataServer.delete(server_id)
      File.rm_rf!(directory)
    end)

    %{server_id: server_id, copy: copy}
  end

  defp commit!(ctx, group, offset) do
    command = {:commit_offset, group, @topic, %{{@topic, 0} => {0, offset}}}
    {:ok, :ok} = MetadataServer.command(ctx.server_id, command)
  end

  defp code(shown), do: ~r/^plan\t(\w+)$/m |> Regex.run(shown) |> List.last()

  defp state(ctx) do
    {:ok, segment} = MetadataServer.query(ctx.server_id, &Metadata.get_segment(&1, @id))
    segment.state
  end

  describe "seal" do
    setup :blocked!

    test "shows the plan and the command that would carry it out, and does nothing", ctx do
      commit!(ctx, "billing", 5)
      assert {:ok, shown} = Task.execute(["seal", @topic, "0"], [offset: 2], local_call())

      assert shown =~ "range\t#{@topic}/0 segment 0"
      assert shown =~ "records lost\tat least 3"
      assert shown =~ "gone@range.test silent (down)"
      assert shown =~ "ends at 2"

      assert shown =~
               "mix malachi.range seal #{@topic} 0 --offset 2 --discard 3 --plan #{code(shown)} --accept-unknown-loss"

      assert state(ctx) == :active
    end

    test "seals only with the number and the code the plan reported and the loss accepted", ctx do
      commit!(ctx, "billing", 5)
      args = ["seal", @topic, "0"]
      {:ok, shown} = Task.execute(args, [offset: 2], local_call())
      opts = [offset: 2, discard: 3, plan: code(shown)]

      assert {:error, "the plan reports at least 3 records lost, not 0; nothing was done" <> _} =
               Task.execute(args, [accept_unknown_loss: true] ++ Keyword.put(opts, :discard, 0), local_call())

      for half <- [:discard, :plan] do
        assert {:error, "--discard and --plan go together" <> _} =
                 Task.execute(args, [accept_unknown_loss: true] ++ Keyword.delete(opts, half), local_call())
      end

      assert {:error, "loss_not_accepted" <> _} = Task.execute(args, opts, local_call())
      assert state(ctx) == :active

      assert {:ok, "sealed\n" <> _plan} =
               Task.execute(args, opts ++ [accept_unknown_loss: true], local_call())

      assert state(ctx) == :sealed
      assert {:error, "not_blocked" <> _} = Task.execute(args, [offset: 2], local_call())
    end

    test "a plan whose number still fits but that no longer shows the same copies is refused", ctx do
      args = ["seal", @topic, "0"]
      {:ok, shown} = Task.execute(args, [offset: 2], local_call())
      {:ok, 2, _sizes} = ReplicationServer.seal(ctx.copy, @id, 0)

      opts = [offset: 2, discard: 0, plan: code(shown), accept_unknown_loss: true]
      assert {:error, refused} = Task.execute(args, opts, local_call())
      assert refused =~ "the range is no longer as plan #{code(shown)} showed it; nothing was done"
      assert refused =~ "(fenced)"
      assert state(ctx) == :active

      assert {:ok, "sealed" <> _} = Task.execute(args, Keyword.put(opts, :plan, code(refused)), local_call())
    end

    test "a group past the ceiling is named in the command, quoted for a shell, and accepted by name", ctx do
      {:ok, view} = BlockedRanges.inspect_range(@topic, 0, 2)
      commit!(ctx, "it's; far", view.assessment.lost_end + 1)
      args = ["seal", @topic, "0"]

      assert {:ok, shown} = Task.execute(args, [offset: 2], local_call())
      assert shown =~ "group past the ceiling\tit's; far"
      assert shown =~ ~S(--accept-group-beyond 'it'\''s; far')
      [_, discard] = Regex.run(~r/--discard (\d+)/, shown)

      opts = [offset: 2, discard: String.to_integer(discard), plan: code(shown), accept_unknown_loss: true]
      assert {:error, "loss_not_accepted" <> _} = Task.execute(args, opts, local_call())

      assert {:ok, "sealed" <> _} =
               Task.execute(
                 args,
                 opts ++ [accept_group_beyond: "other", accept_group_beyond: "it's; far"],
                 local_call()
               )
    end

    test "a group name made to act on a terminal is shown escaped, and accepted that way", ctx do
      {:ok, view} = BlockedRanges.inspect_range(@topic, 0, 2)
      commit!(ctx, "\e[2Jx", view.assessment.lost_end + 1)
      args = ["seal", @topic, "0"]
      assert {:ok, shown} = Task.execute(args, [offset: 2], local_call())
      refute shown =~ "\e"
      [_, discard, label] = Regex.run(~r/--discard (\d+).*--accept-group-beyond '(.*)'$/, shown)
      opts = [offset: 2, discard: String.to_integer(discard), plan: code(shown), accept_unknown_loss: true]
      opts = opts ++ [accept_group_beyond: label]
      assert {:ok, "sealed" <> _} = Task.execute(args, opts, local_call())
    end

    test "a fenced copy and a loss that is proven none are shown as such" do
      {:ok, view} = BlockedRanges.inspect_range(@topic, 0, 2)

      copies =
        Map.new(view.evidence, fn {ref, seen} -> {ref, with({:ok, copy} <- seen, do: {:ok, %{copy | fenced: true}})} end)

      proven = %{view.assessment | acknowledged_loss: :none, records: {0, :eq}, lost_end: 2}
      call = answering({:ok, {:ok, %{view | evidence: copies, assessment: proven}}})

      assert {:ok, shown} = Task.execute(["seal", @topic, "0"], [offset: 2], call)
      assert shown =~ "ends at 2 (fenced)"
      assert shown =~ "records lost\t0"
      assert String.ends_with?(shown, "--offset 2 --discard 0 --plan #{code(shown)}")
    end
  end

  test "an incomplete or malformed command is refused before anything is sent" do
    assert {:error, "seal needs --offset" <> _} = Task.execute(["seal", "t", "0"], [], never())
    assert {:error, "seal needs --offset" <> _} = Task.execute(["seal", "t", "0"], [offset: -1], never())
    assert {:error, "<range> is the range's number" <> _} = Task.execute(["seal", "t", "x"], [offset: 1], never())
    for args <- [[], ["seal", "t"], ["nope"]], do: assert({:error, "usage:" <> _} = Task.execute(args, [], never()))
  end

  test "a call that fails on the way is told apart from a refusal" do
    lost = answering({:error, :timeout})
    assert {:error, "rpc failed: :timeout"} = Task.execute(["blocked"], [], lost)
    assert {:error, "rpc failed: :timeout"} = Task.execute(["seal", "t", "0"], [offset: 1], lost)
  end

  describe "blocked" do
    setup :blocked!

    defp item(overrides) do
      Map.merge(
        %{
          "topic" => "orders",
          "range" => 0,
          "state" => "blocked",
          "reason" => "primary_dead",
          "accept_offset" => 5,
          "acknowledged_loss" => "unknown",
          "replicas" => [
            %{"node" => "a@h", "state" => "down", "end_offset" => nil},
            %{"node" => "b@h", "state" => "ok", "end_offset" => 5}
          ]
        },
        overrides
      )
    end

    test "prints one line per range, how many are left out and whether some may be missing" do
      ranges = [item(%{}), item(%{"range" => 1, "accept_offset" => nil, "acknowledged_loss" => nil})]
      call = answering({:ok, {:ok, %{ranges: ranges, total: 5, partial: true}}})

      assert {:ok, shown} = Task.execute(["blocked"], [], call)
      assert [first, second, "(3 more)", "(some nodes did not answer" <> _] = String.split(shown, "\n")
      assert first == "orders/0\tblocked\tprimary_dead\taccept_offset=5\tloss=unknown\ta@h=down b@h=5"
      assert second =~ "accept_offset=none\tloss=n/a"

      none = answering({:ok, {:ok, %{ranges: [], total: 0, partial: false}}})
      assert Task.execute(["blocked"], [], none) == {:ok, "(no blocked ranges)"}
    end

    test "reads the cluster as the console does", ctx do
      {:ok, metadata} = MetadataServer.query(ctx.server_id, & &1)
      Application.put_env(:malachi, :console_sample_ms, 600_000)
      Application.put_env(:malachi, :console_fanout, nodes: [node()])
      Sampler.clear()
      SamplerHelper.seed!(:metadata, metadata)

      assert {:ok, %{ranges: [%{"accept_offset" => 2}], total: 1}} = BlockedListing.first()
      assert {:ok, @topic <> "/0\tblocked" <> _} = Task.execute(["blocked"], [], local_call())
    end

    test "a node that cannot say who is alive lists nothing rather than an empty cluster", ctx do
      {:ok, metadata} = MetadataServer.query(ctx.server_id, & &1)
      Application.put_env(:malachi, :console_sample_ms, 600_000)
      Sampler.clear()
      SamplerHelper.seed!(:metadata, metadata)
      Sampler.fetch(:membership, fn -> {:error, :down} end, interval_ms: 0)

      assert BlockedListing.first() == {:error, :unavailable}
      assert {:error, "unavailable" <> _} = Task.execute(["blocked"], [], local_call())
    end
  end

  describe "run/1" do
    setup do
      previous = Mix.shell()
      Mix.shell(Mix.Shell.Process)
      on_exit(fn -> Mix.shell(previous) end)
      %{target: ["--node", Atom.to_string(node()), "--cookie", Atom.to_string(Node.get_cookie())]}
    end

    test "prints the answer of a real node, and a refusal with a non-zero exit", %{target: target} do
      Task.run(["blocked" | target])
      assert_received {:mix_shell, :info, [_listing]}

      assert catch_exit(Task.run(["seal", "absent-topic", "0", "--offset", "1" | target])) == {:shutdown, 1}
      assert_received {:mix_shell, :error, ["topic_not_found" <> _]}
    end

    test "an unknown option or a node that is not there is refused", %{target: [_flag, _node | cookie]} do
      assert_raise Mix.Error, ~r/unknown option\(s\): --force/, fn -> Task.run(["seal", "t", "0", "--force"]) end
      nobody = "nobody_#{System.unique_integer([:positive])}@127.0.0.1"

      assert_raise Mix.Error, ~r/could not connect to #{nobody}/, fn ->
        Task.run(["blocked", "--node", nobody | cookie])
      end
    end
  end
end
