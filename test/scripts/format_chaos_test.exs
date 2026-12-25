defmodule FormatChaosTest do
  # scripts/docker-format-chaos.sh: the batch format switched on under load, the next build and back over batch
  # segments, and the rollbacks that must be refused. Run whole in the throwaway repository of
  # Malachi.Test.UpgradeChaosCase, whose tags stand in for the releases and whose docker is a stub.
  use Malachi.Test.UpgradeChaosCase, async: true

  @drill "docker-format-chaos.sh"

  # READER and TREE are both at machine version 3 in the throwaway repository, NEXT at 4.
  @env [
    {"READER_REF", "v0.16.4"},
    {"BLIND_REF", "v0.13.0"},
    {"STUB_EFFECTIVE", "3"},
    {"STUB_FORMAT", "3"},
    {"STUB_MARKER_REFUSAL", "3"}
  ]

  defp run(ctx, env \\ []), do: run_drill(ctx, Enum.uniq_by(env ++ @env, &elem(&1, 0)), @drill)

  defp ups(ctx), do: Enum.filter(docker_calls(ctx), &String.starts_with?(&1, "up "))

  describe "a run that passes" do
    test "moves every node through the builds and the pin in the order it certifies", ctx do
      assert {output, 0} = run(ctx)
      assert output =~ "BATCH FORMAT ACTIVATION CERTIFICATION PASSED"

      assert ups(ctx) == [
               "up -d --force-recreate malachi1 malachi2 malachi3 | pin=3 images=reader,reader,reader restart=on-failure",
               "up -d malachi3 | pin=3 images=reader,reader,tree restart=on-failure",
               "up -d malachi2 | pin=3 images=reader,tree,tree restart=on-failure",
               "up -d malachi1 | pin=3 images=tree,tree,tree restart=on-failure",
               # finalized, and only then switched on
               "up -d malachi3 | pin= images=tree,tree,tree restart=on-failure",
               "up -d malachi2 | pin= images=tree,tree,tree restart=on-failure",
               "up -d malachi1 | pin= images=tree,tree,tree restart=on-failure",
               # the next build and back, under this tree's version
               "up -d malachi3 | pin=3 images=tree,tree,next restart=on-failure",
               "up -d malachi2 | pin=3 images=tree,next,next restart=on-failure",
               "up -d malachi1 | pin=3 images=next,next,next restart=on-failure",
               "up -d malachi3 | pin=3 images=next,next,tree restart=on-failure",
               "up -d malachi2 | pin=3 images=next,tree,tree restart=on-failure",
               "up -d malachi1 | pin=3 images=tree,tree,tree restart=on-failure",
               # refused over the data directory, twice, then over an empty volume, then home
               "up -d malachi3 | pin=3 images=tree,tree,blind restart=on-failure:3",
               "up -d malachi3 | pin=3 images=tree,tree,reader restart=on-failure:3",
               "up -d malachi3 | pin=3 images=tree,tree,blind restart=on-failure:3",
               "up -d malachi3 | pin=3 images=tree,tree,tree restart=on-failure"
             ]
    end

    test "builds each image from the tree it stands for", ctx do
      assert {_output, 0} = run(ctx)
      builds = Enum.filter(docker_calls(ctx), &(&1 =~ ~r/^build -q/))

      assert Enum.map(builds, &hd(Regex.run(~r/ctx=.*$/, &1))) == [
               "ctx=ctx-reader canary=released version=0.16.4",
               "ctx=ctx-tree canary=released version=0.17.0",
               "ctx=ctx-next canary=canary version=0.17.0",
               "ctx=ctx-blind canary=released version=0.13.0"
             ]
    end

    test "never switches verbatim replication on, so the last refusal can only be over batch_format", ctx do
      assert {_output, 0} = run(ctx)
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "malachi.flag enable verbatim_replication"))
    end

    test "puts node 3's data back before it returns, and drops the copy", ctx do
      assert {_output, 0} = run(ctx)
      calls = docker_calls(ctx)
      at = fn pattern -> Enum.find_index(calls, &(&1 =~ pattern)) end

      emptied = at.("find /data -mindepth 1 -delete")
      assert at.("-v vol-3:/from:ro -v vol-3-kept:/to") < emptied
      put_back = at.("-v vol-3-kept:/from:ro -v vol-3:/to")
      assert emptied < put_back
      assert put_back < at.("volume rm vol-3-kept")
      assert at.("volume rm vol-3-kept") < List.last(for {"up " <> _, i} <- Enum.with_index(calls), do: i)
    end

    test "finds what it looks for in a node's log however much follows it", ctx do
      assert {output, 0} = run(ctx, [{"STUB_LONG_LOG", "1"}])
      assert output =~ "node 3 on BLIND refused the cluster with batch_format on with exit 78"
    end

    test "reads every phase's writes again at the end, and records what it certified", ctx do
      assert {_output, 0} = run(ctx)
      verified = for call <- docker_calls(ctx), [_, t] <- [Regex.run(~r/verify \S+ (chaos_format_p\d)/, call)], do: t

      assert verified ==
               ~w(chaos_format_p1 chaos_format_p2 chaos_format_p3 chaos_format_p1 chaos_format_p2 chaos_format_p3)

      assert %{
               "verdict" => "passed",
               "invariants" => %{"acked_writes" => acked},
               "details" => %{
                 "reader_ref" => "v0.16.4",
                 "reader_machine_version" => 3,
                 "blind_ref" => "v0.13.0",
                 "machine_version" => 3,
                 "next_machine_version" => 4,
                 "batch_format" => true,
                 "verbatim_replication" => false,
                 "batch_segments" => "2 active, 3 sealed",
                 "acked_writes_by_phase" => %{"phase1" => p1, "phase2" => p2, "phase3" => p3}
               }
             } = result(ctx)

      assert acked == p1 + p2 + p3
    end
  end

  describe "a run that fails" do
    for {name, env, message} <- [
          {"the flag is accepted under the pin", [{"STUB_BATCH", "pinned"}],
           "batch_format was not refused at machine version 3"},
          {"nothing is printed without the acceptance", [{"STUB_BATCH", "silent"}],
           "enabling batch_format without the acceptance did not print the warning"},
          {"the flag is on though nobody accepted the floor", [{"STUB_BATCH", "eager"}],
           "batch_format is 'on' after an enable nobody accepted"},
          {"the flag is refused once finalized", [{"STUB_BATCH", "refused"}],
           "the batch_format flag could not be enabled"},
          {"a node never sees the flag", [{"STUB_FLAG_UNSEEN_BY", "malachi-cluster-2"}],
           "node 2 never saw the batch_format flag"},
          {"no batch segment is sealed", [{"STUB_BATCH", "unsealed"}],
           "no batch segment was sealed after the flag was switched on"},
          {"a data directory stays at its old format", [{"STUB_FORMAT", "1"}],
           "node 1's data directory did not reach format 3 (at '1')"},
          {"the control plane never moves", [{"STUB_STUCK_VERSION", "2"}],
           "the control plane did not move to machine version 3 (at '2')"},
          {"an old build starts on the directory", [{"STUB_REFUSAL", "healthy"}],
           "node 3 on BLIND did not exit 78 on a format 3 directory"},
          {"the marker's refusal names another format", [{"STUB_MARKER_REFUSAL", "2"}],
           "node 3 on READER exited 78 without the format marker's refusal"},
          {"the refused start touched the data", [{"STUB_MD5_CHANGES", "1"}],
           "node 3's data directory changed across the refused start"},
          {"the refusal over an empty volume is over another flag", [{"STUB_EMPTY_REFUSAL", "verbatim_replication"}],
           "node 3 on BLIND exited 78 without the cluster flag's refusal"},
          {"node 3's data cannot be kept aside", [{"STUB_COPY", "fail"}], "could not keep node 3's data aside"},
          {"a build fails", [{"STUB_BUILD_FAILS", "blind"}], "the BLIND image did not build"},
          {"a release is not there", [{"READER_REF", "v9.9.9"}], "could not export v9.9.9; fetch the tags"}
        ] do
      test "says so when #{name}", ctx do
        assert {output, 1} = run(ctx, unquote(env))
        assert output =~ "FAIL: " <> unquote(message)
        assert %{"verdict" => "failed"} = result(ctx)
      end
    end

    test "never empties node 3's volume without a copy of it", ctx do
      assert {_output, 1} = run(ctx, [{"STUB_COPY", "fail"}])
      refute Enum.any?(docker_calls(ctx), &(&1 =~ "find /data -mindepth 1 -delete"))
    end
  end
end
