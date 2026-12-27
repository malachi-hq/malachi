defmodule UpgradeChaos.OrphanedFenceFilterTest do
  # scripts/docker-upgrade-chaos.sh: the invariant that no build of this tree left a segment fenced in its store
  # while the control plane still called it active. Run as the drill defines it, its functions lifted from the
  # script and its patterns from chaos_lib.sh, over saved logs written here; the run as a whole is at the end.
  # The repository, stubs and helpers are Malachi.Test.UpgradeChaosCase's.
  #
  # Not async: the patterns are checked against what the node really logs, rendered in en_US, and the locale
  # is global.
  use Malachi.Test.UpgradeChaosCase, async: false

  alias Malachi.I18n

  @segment ~s({{"chaos_upgrade_p3", 0}, 4})

  setup do
    previous = I18n.locale()
    I18n.set_locale("en_US")
    on_exit(fn -> I18n.set_locale(previous) end)

    reconciled =
      I18n.t(:heal_orphaned_fence_reconciled,
        label: ":malachi_log_vn_0",
        count: 1,
        segments: inspect([{{"chaos_upgrade_p3", 0}, 4}]),
        reread_ms: 40,
        probe_ms: 30,
        pass_ms: 90
      )

    unrecorded =
      I18n.t(:heal_orphaned_fence_unrecorded,
        count: 1,
        segments: inspect([{{"chaos_upgrade_p1", 2}, 7}]),
        reread_ms: 40,
        probe_ms: 30,
        pass_ms: 90
      )

    seal_failed = I18n.t(:seal_record_failed, segment_id: inspect({{"chaos_upgrade_p3", 0}, 4}), reason: ":timeout")

    %{
      reconciled: "12:00:00.000 [warning] " <> reconciled,
      unrecorded: "12:00:01.000 [error] " <> unrecorded,
      seal_failed: "12:00:02.000 [error] " <> seal_failed
    }
  end

  # The logs saved so far, as capture_logs writes them: {file, image, step, content}.
  defp check(ctx, logs, env \\ []) do
    work = Path.join(ctx.tmp_dir, "work")
    File.rm_rf!(work)
    File.mkdir_p!(Path.join(work, "logs"))

    for {{name, image, step, content}, n} <- Enum.with_index(logs, 1) do
      seq = n |> Integer.to_string() |> String.pad_leading(2, "0")
      File.write!(Path.join([work, "logs", "#{seq}-#{name}.log"]), content)
      if image, do: File.write!(Path.join([work, "logs", "images.txt"]), "#{seq} #{image}\n", [:append])
      if step, do: File.write!(Path.join([work, "logs", "index.txt"]), "#{seq} #{name} #{step}\n", [:append])
    end

    script = """
    say() { echo "== $1 =="; }
    fail() { echo "FAIL: $1"; FAILED=1; }
    FAILED=0
    eval "$(sed -n '/^ORPHANED_FENCE=/p; /^SEAL_RECORD_FAILED=/p; /^SEGMENT_ID=/p; /^SEAL_RECORDED_BY_ROLL=/p' "$LIB")"
    eval "$(sed -n '/^built_from_tree() {/,/^}/p' "$DRILL")"
    eval "$(sed -n '/^SEAL_RACE_MS=/p; /^ms_between() {/,/^}/p; /^just_sealed() {/,/^}/p' "$UPGRADE_LIB")"
    eval "$(sed -n '/^orphaned_fences() {/,/^}/p' "$UPGRADE_LIB")"
    eval "$(sed -n '/^check_no_orphaned_fence() {/,/^}/p' "$UPGRADE_LIB")"
    OLD_IMAGE=repo-upgrade:old
    DATA_IMAGE="${DATA_IMAGE:-}"
    OLD_FROM_TREE="${OLD_FROM_TREE:-}"
    check_no_orphaned_fence
    echo "failed=$FAILED"
    """

    base = [
      {"LIB", Path.join(scripts_dir(), "chaos_lib.sh")},
      {"DRILL", Path.join(scripts_dir(), "docker-upgrade-chaos.sh")},
      {"UPGRADE_LIB", Path.join(scripts_dir(), "upgrade_lib.sh")},
      {"WORK", work},
      {"OLD_FROM_TREE", nil},
      {"DATA_IMAGE", nil}
    ]

    {output, 0} = System.cmd("bash", ["-c", script], env: base ++ env, stderr_to_stdout: true)
    output
  end

  test "the lines that fail the run are what a node logs for a fence left unsealed", ctx do
    for line <- [ctx.reconciled, ctx.unrecorded] do
      output = check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "end of the drill", "boot\n" <> line <> "\n"}])
      assert output =~ "failed=1", line
      assert output =~ "FAIL: a build of this tree left 1 distinct segment(s) fenced but unsealed, in 1 saved log(s)"
      assert output =~ "--- 01-malachi-cluster-1.log (repo-upgrade:new, end of the drill)"
      assert output =~ line
    end
  end

  test "a roll's seal that failed to record is reported, not failed: the fence is sent again", ctx do
    output = check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "p3", ctx.seal_failed <> "\n"}])
    assert output =~ "1 roll seal(s) failed to record; the fence is sent again, so reported, not failed"
    assert output =~ "1 fence line(s) reported without failing"
    assert output =~ "no build of this tree left a fenced segment unsealed"
    assert output =~ "failed=0"
  end

  test "what a release logged is reported, unless the release is this tree", ctx do
    logs = [{"malachi-cluster-2", "repo-upgrade:old", "p1: node 2 to NEW", ctx.reconciled <> "\n"}]

    output = check(ctx, logs)
    assert output =~ "--- 01-malachi-cluster-2.log (repo-upgrade:old, a release: reported, not failed)"
    assert output =~ "failed=0"

    # OLD built from the working tree is this tree's code: its fence fails the run
    output = check(ctx, logs, [{"OLD_FROM_TREE", "1"}])
    assert output =~ "failed=1"

    # and the release a run built from the working tree carries over, DATA, is still only reported
    data = [{"malachi-cluster-2", "repo-upgrade:data", "p0", ctx.reconciled <> "\n"}]
    output = check(ctx, data, [{"OLD_FROM_TREE", "1"}, {"DATA_IMAGE", "repo-upgrade:data"}])
    assert output =~ "a release: reported, not failed"
    assert output =~ "failed=0"
  end

  test "a line that only looks like one does not match", ctx do
    near = [
      "reconciled 0 replicas whose store was fenced",
      "could not record the seal for the segment",
      "reconciled 2 segment(s) whose store was not fenced"
    ]

    output = check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "x", Enum.join(near, "\n") <> "\n"}])
    assert output =~ "no build of this tree left a fenced segment unsealed"
    assert output =~ "failed=0"
  end

  test "one failure for the run, counting a segment logged in several saved logs once", ctx do
    logs = [
      {"malachi-cluster-1", "repo-upgrade:new", "p3: node 1 without the pin", ctx.reconciled <> "\n"},
      # the same container captured again at the end: the same lines once more
      {"malachi-cluster-1", "repo-upgrade:new", "end of the drill", ctx.reconciled <> "\n" <> ctx.reconciled <> "\n"},
      {"malachi-cluster-3", "repo-upgrade:new", "end of the drill", ctx.unrecorded <> "\n"}
    ]

    output = check(ctx, logs)
    assert [_one] = Regex.scan(~r/^FAIL:/m, output)
    # two segments: the reconciled one (three lines over two files) and the unrecorded one
    assert output =~ "left 2 distinct segment(s) fenced but unsealed, in 3 saved log(s)"
    assert output =~ @segment
  end

  describe "a segment whose own roll recorded its seal" do
    defp sealed_by_roll(at, segment, cached \\ "{:sealed, 28110}") do
      line = I18n.t(:roll_seal_recorded, segment_id: segment, vnode: ":vnode_0", cached: cached)
      "#{at} [info] " <> line <> "\n"
    end

    test "is not an orphan when the heal pass of another node reports it afterwards", ctx do
      output =
        check(ctx, [
          {"malachi-cluster-1", "repo-upgrade:new", "p2", ctx.reconciled <> "\n"},
          {"malachi-cluster-2", "repo-upgrade:new", "p2", sealed_by_roll("11:59:59.700", @segment)}
        ])

      assert output =~ "1 heal report(s) of a segment its own roll had already sealed: not an orphaned fence"
      assert output =~ "no build of this tree left a fenced segment unsealed"
      assert output =~ "failed=0"
    end

    test "is one when the roll recorded it only after the report, or recorded another segment", ctx do
      for seal <- [sealed_by_roll("12:00:00.001", @segment), sealed_by_roll("11:00:00.000", "{{\"t\", 0}, 4}")] do
        output = check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "p2", seal <> ctx.reconciled <> "\n"}])
        assert output =~ "left 1 distinct segment(s) fenced but unsealed", seal
        assert output =~ "failed=1"
      end
    end

    test "is one when the seal is long past, or did not stick in the cache the roll read back", ctx do
      seals = [
        sealed_by_roll("11:59:54.999", @segment),
        sealed_by_roll("11:50:00.000", @segment),
        sealed_by_roll("11:59:59.700", @segment, "{:active, nil}"),
        sealed_by_roll("11:59:59.700", @segment, ":not_cached")
      ]

      for seal <- seals do
        output = check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "p2", seal <> ctx.reconciled <> "\n"}])
        assert output =~ "failed=1", seal
      end

      # the bound itself, and an older seal of the same segment beside the one that counts
      recent = sealed_by_roll("11:00:00.000", @segment) <> sealed_by_roll("11:59:55.000", @segment)
      log = recent <> ctx.reconciled <> "\n"
      assert check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "p2", log}]) =~ "failed=0"
    end

    test "is told apart across midnight, when the clock of the log starts over", ctx do
      at = fn time -> String.replace_prefix(ctx.reconciled, "12:00:00.000", time) <> "\n" end
      before_midnight = sealed_by_roll("23:59:59.900", @segment) <> at.("00:00:00.200")
      assert check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "p2", before_midnight}]) =~ "failed=0"

      after_the_report = at.("23:59:59.900") <> sealed_by_roll("00:00:00.200", @segment)
      assert check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "p2", after_the_report}]) =~ "failed=1"
    end

    test "does not excuse the other segment of the same line, nor a seal the heal could not record", ctx do
      both = String.replace(ctx.reconciled, @segment, ~s(#{@segment}, {{"chaos_upgrade_p3", 1}, 2}))

      seal =
        sealed_by_roll("11:59:59.700", @segment) <> sealed_by_roll("11:59:59.700", ~s({{"chaos_upgrade_p1", 2}, 7}))

      for line <- [both, ctx.unrecorded] do
        assert check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", "p2", seal <> line <> "\n"}]) =~ "failed=1", line
      end
    end
  end

  test "without the index naming the step, the failure still names the file", ctx do
    output = check(ctx, [{"malachi-cluster-1", "repo-upgrade:new", nil, ctx.reconciled <> "\n"}])
    assert output =~ "--- 01-malachi-cluster-1.log (repo-upgrade:new)"
    assert output =~ "failed=1"
  end

  describe "a whole run" do
    test "a NEW node's fence left unsealed fails the drill, once, after the end-of-drill capture", ctx do
      assert {output, 1} = run_drill(ctx, [{"STUB_FENCE", "new"}])
      assert output =~ "invariant: no fenced segment was left unsealed"
      assert output =~ "FAIL: a build of this tree left 1 distinct segment(s) fenced but unsealed"
      assert output =~ "malachi-cluster-1.log (repo-upgrade:new, end of the drill)"
      # read after check_no_crash captured every node at the end
      [crash_check, fence_check] =
        for title <- ["invariant: no process crashed", "invariant: no fenced segment"],
            do: :binary.match(output, title) |> elem(0)

      assert crash_check < fence_check
    end

    test "an OLD node's fence, or a seal that failed to record, is reported and the drill passes", ctx do
      assert {output, 0} = run_drill(ctx, [{"STUB_FENCE", "old"}])
      assert output =~ "(repo-upgrade:old, a release: reported, not failed)"

      assert {output, 0} = run_drill(ctx, [{"STUB_FENCE", "seal_failed"}])
      assert output =~ "roll seal(s) failed to record; the fence is sent again, so reported, not failed"
      assert output =~ "UPGRADE AND ROLLBACK CERTIFICATION PASSED"
    end
  end
end
