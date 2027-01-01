defmodule DockerClusterTest do
  # benchmark/docker-cluster.sh decides where each case's data lives, whether a real-disk case really ran
  # on a real disk with its preallocation, what a hung or silent load generator becomes, and what lands in
  # OUT. None of that needs a cluster to check, and a real run takes minutes per case.
  #
  # The script runs for real in a throwaway tree, with stubs first on the PATH: `docker` logs every call
  # with the environment the case exports and answers from STUB_* variables, `sleep` returns at once (the
  # health poll and the stats snapshot would otherwise wait for real), and `findmnt`/`lsblk` describe a
  # fixed disk. `timeout` is the real coreutils one, which is why this module is Linux only.
  #
  # Not async: every case runs a shell script, and the one real-label case runs the real mix task.
  use ExUnit.Case, async: false

  alias Malachi.Log.Record
  alias Malachi.Storage.ElixirStore
  alias Malachi.Test.MetricsFixtures

  @moduletag :linux
  @moduletag :tmp_dir
  @moduletag timeout: 120_000

  @script Path.expand("../../benchmark/docker-cluster.sh", __DIR__)
  @probe Path.expand("../../benchmark/support/dist_probe.exs", __DIR__)
  @scripts_dir Path.expand("../../scripts", __DIR__)
  @project Path.expand("../..", __DIR__)
  @prealloc 67_108_864
  # The store makes a segment's room this much at a time.
  @step 4_194_304
  @scrape_lib Path.expand("../../scripts/metrics_scrape_lib.sh", __DIR__)

  setup_all do
    # Missing tools fail loudly instead of skipping: a skipped harness test reads as a passing one.
    tools =
      for tool <- ~w(bash jq timeout dirname sleep), into: %{} do
        {tool, System.find_executable(tool) || flunk("#{tool} is required to test benchmark/docker-cluster.sh")}
      end

    %{tools: tools, mix: System.find_executable("mix") || flunk("mix is required")}
  end

  setup %{tmp_dir: dir} do
    root = Path.join(dir, "tree")
    File.mkdir_p!(Path.join(root, "benchmark"))
    File.cp!(@script, Path.join([root, "benchmark", "docker-cluster.sh"]))
    File.mkdir_p!(Path.join([root, "benchmark", "support"]))
    File.cp!(@probe, Path.join([root, "benchmark", "support", "dist_probe.exs"]))
    File.mkdir_p!(Path.join(root, "scripts"))
    File.cp!(@scrape_lib, Path.join([root, "scripts", "metrics_scrape_lib.sh"]))

    for script <- ~w(cluster_lib.sh cluster_dist_lib.sh generate-dist-certs.sh),
        do: File.cp!(Path.join(@scripts_dir, script), Path.join([root, "scripts", script]))

    stubs = Path.join(dir, "stubs")
    File.mkdir_p!(stubs)
    write_stub!(stubs, "docker", docker_stub())
    write_stub!(stubs, "sleep", sleep_stub())
    write_stub!(stubs, "findmnt", findmnt_stub())
    write_stub!(stubs, "lsblk", lsblk_stub())
    MetricsFixtures.write_flush_scrapes!(stubs)

    %{
      root: root,
      stubs: stubs,
      log: Path.join(dir, "docker.log"),
      stdin_log: Path.join(dir, "stdin.log"),
      out: Path.join([dir, "out", "cases.jsonl"])
    }
  end

  describe "refuses invalid knobs before touching docker" do
    for value <- ["2", "yes", "true", ""] do
      test "REAL_DISK=#{inspect(value)}", ctx do
        # Declared inside the shell: an empty value in System.cmd's env removes the variable.
        assert {output, 2} = run_script(ctx, [], "export REAL_DISK=#{inspect(unquote(value))};")
        assert output =~ "REAL_DISK must be 0 or 1, got '#{unquote(value)}'"
        assert docker_calls(ctx) == []
      end
    end

    for {knob, value} <- [
          {"TOPICS", "0"},
          {"BATCH", "-1"},
          {"CASE_TIMEOUT", "5s"},
          {"SCRAPE_TIMEOUT", "0"},
          {"DISK_PREALLOC_BYTES", "0"},
          {"DUR", "007"},
          {"RECORDS", "1e6"},
          {"STALL_SECONDS", "0"}
        ] do
      test "#{knob}=#{value}", ctx do
        assert {output, 2} = run_script(ctx, [{unquote(knob), unquote(value)}])
        assert output =~ "#{unquote(knob)} must be a positive integer, got '#{unquote(value)}'"
        assert docker_calls(ctx) == []
      end
    end

    test "a preallocation above the segment size the broker clamps it to", ctx do
      assert {output, 2} = run_script(ctx, [{"REAL_DISK", "1"}, {"DISK_PREALLOC_BYTES", "67108865"}])
      assert output =~ "DISK_PREALLOC_BYTES must be at most 67108864"
      assert docker_calls(ctx) == []
    end

    test "an RF the three-node cluster cannot hold", ctx do
      assert {output, 2} = run_script(ctx, [{"RFS", "1 4"}])
      assert output =~ "RFS entries must be 1, 2 or 3 (the cluster has three nodes), got '4'"
    end

    test "a probe that is neither on nor off, and an arm name with anything but a name in it", ctx do
      assert {output, 2} = run_script(ctx, [{"DIST_PROBE", "yes"}])
      assert output =~ "DIST_PROBE must be 0 or 1, got 'yes'"
      assert {output, 2} = run_script(ctx, [{"ARM", "8m $(id)"}])
      assert output =~ "ARM may hold letters"
      assert docker_calls(ctx) == []
    end

    test "a stall the distribution would give up on, or longer than the window", ctx do
      assert {output, 2} = run_script(ctx, [{"STALL_SECONDS", "45"}, {"DUR", "60"}])
      assert output =~ "STALL_SECONDS must be under 45 and under DUR (60), got 45"
      assert {output, 2} = run_script(ctx, [{"STALL_SECONDS", "20"}, {"DUR", "20"}])
      assert output =~ "under DUR (20)"
      assert {output, 2} = run_script(ctx, [{"STALL_SECONDS", "20"}, {"DUR", "30"}, {"RFS", "1 3"}])
      assert output =~ "STALL_SECONDS freezes one node of three, so it needs RFS=3, got RFS='1 3'"
      assert docker_calls(ctx) == []
    end

    test "an empty RFS", ctx do
      assert {output, 2} = run_script(ctx, [], "export RFS=' ';")
      assert output =~ "RFS is empty"
    end

    test "a distribution mode other than tls or plain, an empty one, or one named twice", ctx do
      assert {output, 2} = run_script(ctx, [{"DIST_MODES", "tls ssl"}])
      assert output =~ "DIST_MODES entries must be tls or plain, got 'ssl'"

      assert {output, 2} = run_script(ctx, [], "export DIST_MODES=' ';")
      assert output =~ "DIST_MODES is empty"

      assert {output, 2} = run_script(ctx, [{"DIST_MODES", "tls plain tls"}])
      assert output =~ "DIST_MODES names tls twice"
      refute File.exists?(ctx.log)
    end

    test "a segment format or a flag setting that does not exist", ctx do
      assert {output, 2} = run_script(ctx, [{"SEGMENT_FORMAT", "batches"}])
      assert output =~ "SEGMENT_FORMAT must be record or batch, got 'batches'"
      assert {output, 2} = run_script(ctx, [{"SEGMENT_FORMAT_BY", "luck"}])
      assert output =~ "SEGMENT_FORMAT_BY must be flag or env, got 'luck'"
      assert {output, 2} = run_script(ctx, [{"SEGMENT_FORMAT", "batch"}, {"SEGMENT_FORMAT_BY", "env"}])
      assert output =~ "SEGMENT_FORMAT_BY=env needs a NODE_IMAGE"
      assert {output, 2} = run_script(ctx, [{"MALACHI_SEGMENT_FORMAT", "batch"}])
      assert output =~ "MALACHI_SEGMENT_FORMAT is not read here; use SEGMENT_FORMAT"
      assert {output, 2} = run_script(ctx, [{"VERBATIM_REPLICATION", "on"}])
      assert output =~ "VERBATIM_REPLICATION must be 0 or 1, got 'on'"
      assert {output, 2} = run_script(ctx, [{"SETTLE_S", "0"}])
      assert output =~ "SETTLE_S must be a positive integer, got '0'"
      assert docker_calls(ctx) == []
    end

    for knob <- ["MALACHI_SEGMENT_MAX_BYTES", "MALACHI_LOG_ROLL_MAX_BYTES"] do
      test "#{knob}, which moves the preallocation clamp", ctx do
        assert {output, 2} = run_script(ctx, [{unquote(knob), "2048"}])
        assert output =~ "#{unquote(knob)} is not supported by this benchmark"
        assert docker_calls(ctx) == []
      end
    end
  end

  describe "host preconditions" do
    test "a non-Linux host is refused", ctx do
      write_stub!(ctx.stubs, "uname", uname_stub("Darwin"))
      assert {output, 2} = run_script(ctx, [])
      assert output =~ "this benchmark runs on Linux only"
      assert docker_calls(ctx) == []
    end

    test "ALLOW_NON_LINUX runs it as a smoke test and does not ask the host for its disks", ctx do
      write_stub!(ctx.stubs, "uname", uname_stub("Darwin"))
      File.rm!(Path.join(ctx.stubs, "findmnt"))
      File.rm!(Path.join(ctx.stubs, "lsblk"))

      assert {output, 0} = run_script(ctx, [{"ALLOW_NON_LINUX", "1"}, {"RFS", "1"}, {"OUT", ctx.out}])
      assert output =~ "SMOKE TEST: not a Linux host, these numbers are not comparable to anything"
      assert output =~ "on unknown (not a Linux host)"
      assert [%{"smoke_test" => true, "docker_root_backing" => "unknown (not a Linux host)"}] = cases(ctx)
    end

    for tool <- ["timeout", "jq", "findmnt", "lsblk"] do
      test "a missing #{tool} is named", ctx do
        # A PATH holding only what the script needs before its tool check, minus the tool under test.
        bin = Path.join(ctx.stubs, "../bin")
        File.mkdir_p!(bin)

        for {name, path} <- ctx.tools, name != unquote(tool), do: File.ln_s!(path, Path.join(bin, name))

        for name <- ~w(docker findmnt lsblk),
            name != unquote(tool),
            do: File.ln_s!(Path.join(ctx.stubs, name), Path.join(bin, name))

        File.ln_s!(System.find_executable("uname"), Path.join(bin, "uname"))

        assert {output, 2} = run_script(ctx, [{"PATH", bin}])
        assert output =~ "#{unquote(tool)} is required to run this benchmark"
        assert docker_calls(ctx) == []
      end
    end
  end

  describe "the data mode" do
    test "REAL_DISK=0 runs every case on tmpfs with preallocation off and never checks the disk", ctx do
      assert {output, 0} = run_script(ctx, [{"STUB_FSTYPE", "tmpfs"}, {"OUT", ctx.out}])
      assert output =~ "data:    tmpfs (MALACHI_DATA_ROOT=/tmp, preallocation 0 bytes)"

      for call <- compose_calls(ctx, ["up", "run", "exec"]) do
        assert %{"ROOT" => "/tmp", "PREALLOC" => "0", "DIST" => "true"} = call.env
      end

      refute Enum.any?(exec_commands(ctx), &(&1 in ["df", "du"]))
      assert [%{"data_mode" => "tmpfs", "du_bytes" => nil}, %{"data_mode" => "tmpfs"}] = cases(ctx)
    end

    test "REAL_DISK=1 runs every case on /data with the production preallocation", ctx do
      assert {output, 0} = run_script(ctx, [{"REAL_DISK", "1"}, {"OUT", ctx.out}])
      assert output =~ "data:    disk (MALACHI_DATA_ROOT=/data, preallocation #{@prealloc} bytes)"

      for call <- compose_calls(ctx, ["up", "run", "exec"]) do
        assert call.env["ROOT"] == "/data"
        assert call.env["PREALLOC"] == "#{@prealloc}"
      end

      assert [%{"data_mode" => "disk", "prealloc_bytes" => @prealloc}, %{"data_mode" => "disk"}] = cases(ctx)
    end

    test "DISK_PREALLOC_BYTES sets the preallocation and the bytes the disk check expects", ctx do
      assert {output, 0} =
               run_script(ctx, [
                 {"REAL_DISK", "1"},
                 {"RFS", "1"},
                 {"DISK_PREALLOC_BYTES", "8192"},
                 {"STUB_DU_KB", "11"}
               ])

      # 4 topics x RF 1 x 8192 bytes; 3 nodes x 11KB is 33792 bytes.
      assert output =~ "on disk: 33792 bytes across the nodes (at least 32768 expected)"
      assert output =~ "(at least 4 expected)"
      assert Enum.all?(compose_calls(ctx, ["up"]), &(&1.env["PREALLOC"] == "8192"))
    end

    test "the caller's own data root does not leak into a case", ctx do
      assert {_output, 0} = run_script(ctx, [{"MALACHI_DATA_ROOT", "/elsewhere"}, {"RFS", "1"}])
      assert Enum.all?(compose_calls(ctx, ["up"]), &(&1.env["ROOT"] == "/tmp"))
    end
  end

  describe "the distribution (#385)" do
    test "runs on TLS distribution by default, every case recording it", ctx do
      assert {output, 0} = run_script(ctx, [{"OUT", ctx.out}])
      assert output =~ "== Erlang distribution: tls =="
      assert Enum.all?(compose_calls(ctx, ["up"]), &(&1.env["DIST"] == "true"))
      assert [%{"dist" => "tls", "rf" => 1}, %{"dist" => "tls", "rf" => 3}] = cases(ctx)
    end

    test "both modes run every RF, in the order given, each on fresh clusters", ctx do
      assert {_output, 0} = run_script(ctx, [{"DIST_MODES", "plain tls"}, {"OUT", ctx.out}])

      assert Enum.map(compose_calls(ctx, ["up"]), &{&1.env["DIST"], &1.env["RF"]}) == [
               {"false", "1"},
               {"false", "3"},
               {"true", "1"},
               {"true", "3"}
             ]

      assert Enum.map(cases(ctx), &{&1["dist"], &1["rf"]}) == [{"plain", 1}, {"plain", 3}, {"tls", 1}, {"tls", 3}]
    end
  end

  describe "the arms of a comparison" do
    test "a plain run builds this checkout, touches no flag and names no arm", ctx do
      assert {_output, 0} = run_script(ctx, [{"RFS", "3"}, {"OUT", ctx.out}])
      assert [%{args: "build"}] = Enum.filter(docker_calls(ctx), &(&1.verb == "build"))
      refute Enum.any?(docker_calls(ctx), &(&1.args =~ "malachi.flag"))
      assert [%{"arm" => nil, "segment_format" => "record", "verbatim_replication" => nil}] = cases(ctx)
    end

    test "NODE_IMAGE runs that image on the three nodes and builds only the load generator", ctx do
      assert {_output, 0} = run_script(ctx, [{"RFS", "3"}, {"NODE_IMAGE", "other:build"}])
      assert ["build loadtest"] = for(%{verb: "build", args: args} <- docker_calls(ctx), do: args)
      assert [up] = compose_calls(ctx, ["up"])
      assert up.env["IMAGES"] == "other:build,other:build,other:build"
    end

    test "a NODE_IMAGE that does not exist stops the run before any node starts", ctx do
      assert {output, 2} = run_script(ctx, [{"NODE_IMAGE", "bench:gone"}, {"STUB_IMAGE", "missing"}])
      assert output =~ "there is no image bench:gone"
      refute Enum.any?(docker_calls(ctx), &(&1.verb == "up"))
    end

    test "VERBATIM_REPLICATION=1 has every node see the flag before the generator starts", ctx do
      env = [{"RFS", "3"}, {"VERBATIM_REPLICATION", "1"}, {"SEGMENT_FORMAT", "batch"}]
      assert {_output, 0} = run_script(ctx, env ++ [{"ARM", "on"}, {"OUT", ctx.out}])
      args = Enum.map(docker_calls(ctx), & &1.args)

      assert enabled = Enum.find_index(args, &(&1 =~ "malachi.flag enable verbatim_replication"))
      assert generator = Enum.find_index(args, &(&1 =~ "--scenario produce"))

      assert batches = Enum.find_index(args, &(&1 =~ "malachi.flag enable batch_format --accept-floor 0.30.0 "))

      for n <- 1..3, flag <- ~w(verbatim_replication batch_format) do
        seen = for {call, i} <- Enum.with_index(args), call =~ "malachi-cluster-#{n} " and call =~ ":#{flag}]", do: i
        assert [first, second] = seen
        assert enabled < first and batches < first and second < generator
      end

      # A node of this tree refuses to start on the variable.
      assert [up] = compose_calls(ctx, ["up"])
      assert up.env["FORMAT"] in [nil, ""]
      assert [%{"arm" => "on", "segment_format" => "batch", "verbatim_replication" => true}] = cases(ctx)
    end

    test "SEGMENT_FORMAT_BY=env asks an older image for batches through its environment, and touches no flag", ctx do
      env = [{"RFS", "3"}, {"NODE_IMAGE", "other:build"}, {"SEGMENT_FORMAT", "batch"}, {"SEGMENT_FORMAT_BY", "env"}]
      assert {_output, 0} = run_script(ctx, env ++ [{"OUT", ctx.out}])
      refute Enum.any?(docker_calls(ctx), &(&1.args =~ "malachi.flag"))
      assert [up] = compose_calls(ctx, ["up"])
      assert up.env["FORMAT"] == "batch"
      assert [%{"segment_format" => "batch"}] = cases(ctx)
    end

    test "VERBATIM_REPLICATION=0 leaves the flag alone and waits as long", ctx do
      # The stub of `sleep` returns at once and logs what it was asked for.
      waits = Path.join(ctx.tmp_dir, "waits")
      write_stub!(ctx.stubs, "sleep", "#!/usr/bin/env bash\necho \"$1\" >> #{waits}\nexit 0\n")

      assert {_output, 0} =
               run_script(ctx, [{"RFS", "3"}, {"VERBATIM_REPLICATION", "0"}, {"SETTLE_S", "4000"}, {"OUT", ctx.out}])

      refute Enum.any?(docker_calls(ctx), &(&1.args =~ "malachi.flag"))
      assert waits |> File.read!() |> String.split() |> Enum.any?(&(&1 in ~w(3997 3998 3999 4000)))
      assert [%{"verbatim_replication" => false}] = cases(ctx)
    end

    test "a refused flag, or a node that never sees it, fails the case without running the generator", ctx do
      for {stub, why} <- [
            {{"STUB_FLAG", "refused"}, "the verbatim_replication flag could not be enabled"},
            {{"STUB_FLAG_UNSEEN_BY", "malachi-cluster-2"}, "node 2 never saw the verbatim_replication flag"}
          ] do
        File.rm(ctx.log)
        File.rm(ctx.out)
        assert {output, 1} = run_script(ctx, [{"RFS", "3"}, {"VERBATIM_REPLICATION", "1"}, {"OUT", ctx.out}, stub])
        assert output =~ why
        refute Enum.any?(docker_calls(ctx), &(&1.args =~ "--scenario produce"))
        assert [%{"outcome" => "flag not on", "loadtest" => nil}] = cases(ctx)
      end
    end

    test "a flag that took longer than the wait the other arms get fails the case", ctx do
      write_stub!(ctx.stubs, "sleep", "#!/usr/bin/env bash\nexec \"$REAL_SLEEP\" \"$1\"\n")
      env = [{"RFS", "3"}, {"VERBATIM_REPLICATION", "1"}, {"SETTLE_S", "1"}, {"OUT", ctx.out}]
      assert {output, 1} = run_script(ctx, env)
      assert output =~ "longer than SETTLE_S=1; raise it in every arm"
      assert [%{"outcome" => "flag not on"}] = cases(ctx)
    end
  end

  describe "every case" do
    test "starts and ends with the volumes removed, and the RF is passed through", ctx do
      assert {_output, 0} = run_script(ctx, [])

      assert Enum.map(compose_calls(ctx, ["up", "down"]), &{&1.verb, &1.env["RF"], &1.args}) == [
               {"down", "1", "down -v"},
               {"up", "1", "up -d --force-recreate malachi1 malachi2 malachi3"},
               {"down", "1", "down -v"},
               {"down", "3", "down -v"},
               {"up", "3", "up -d --force-recreate malachi1 malachi2 malachi3"},
               {"down", "3", "down -v"}
             ]
    end

    test "creates every segment during setup with one prepopulated batch per topic", ctx do
      assert {_output, 0} = run_script(ctx, [{"RFS", "1"}, {"BATCH", "50"}])
      [run] = loadtest_runs(ctx)
      assert run.args =~ "--batch 50 --topics 4 --prepopulate 50 "
      assert run.args =~ "--name malachi-cluster-loadtest-"
    end

    for {real_disk, prealloc} <- [{"0", "off"}, {"1", "64MB"}] do
      test "names its regime with the ceiling task's words, group commit off above RF 1, " <>
             "preallocation #{prealloc} with REAL_DISK=#{real_disk}",
           ctx do
        assert {output, 0} =
                 run_script(ctx, [{"STUB_REAL_MIX", "1"}, {"REAL_DISK", unquote(real_disk)}, {"OUT", ctx.out}])

        on =
          "batch 100 x 256B (25KB of values per request, group commit on, segment preallocation #{unquote(prealloc)})"

        off =
          "batch 100 x 256B (25KB of values per request, group commit off, segment preallocation #{unquote(prealloc)})"

        assert output =~ "regime: " <> on
        assert output =~ "regime: " <> off
        assert Enum.map(cases(ctx), &{&1["rf"], &1["regime_label"]}) == [{1, on}, {3, off}]
      end
    end

    test "a json payload reaches the generator and the regime label; constant bytes reach neither as a flag",
         ctx do
      assert {output, 0} =
               run_script(ctx, [{"STUB_REAL_MIX", "1"}, {"RFS", "1"}, {"PAYLOAD", "json"}, {"OUT", ctx.out}])

      label =
        "batch 100 x 256B (25KB of values per request, group commit on, segment preallocation off, payload json)"

      assert output =~ "regime: " <> label
      assert [%{"regime_label" => ^label}] = cases(ctx)
      assert [run] = loadtest_runs(ctx)
      assert run.args =~ "--payload json"

      # The stub log keeps the first run's calls, so the second run's case is the last one.
      assert {_output, 0} = run_script(ctx, [{"RFS", "1"}])
      refute List.last(loadtest_runs(ctx)).args =~ "--payload"
    end

    test "a payload the label task refuses stops the run before any case", ctx do
      assert {output, 1} = run_script(ctx, [{"STUB_REAL_MIX", "1"}, {"PAYLOAD", "zip"}])
      assert output =~ "could not name the regime for RF=1"
      assert output =~ ~s(--payload must be one of constant, json, random, got "zip")
      assert compose_calls(ctx, ["up"]) == []
    end

    test "a regime that cannot be named stops the run before any case", ctx do
      assert {output, 1} = run_script(ctx, [{"STUB_LABEL", "fail"}])
      assert output =~ "could not name the regime for RF=1"
      assert output =~ "label exploded"
      assert compose_calls(ctx, ["up"]) == []
    end

    test "prints where the numbers came from", ctx do
      assert {output, 0} = run_script(ctx, [{"RFS", "1"}])
      assert output =~ "host:    Linux"
      assert output =~ "docker:  Stub Linux, kernel 6.8.0, storage driver overlay2"
      assert output =~ "volumes: /var/lib/docker on ext4 rw,relatime on /dev/sda1 (disk sda rota=false model=Stub Disk)"
      assert output =~ "data on: malachi1 ext4, malachi2 ext4, malachi3 ext4"
      assert output =~ "mid-window CPU: malachi-cluster-1 150.00%"
    end

    test "a disk the host cannot describe is recorded as unknown, not fatal", ctx do
      write_stub!(ctx.stubs, "findmnt", "#!/usr/bin/env bash\nexit 1\n")
      assert {output, 0} = run_script(ctx, [{"RFS", "1"}])
      assert output =~ "volumes: /var/lib/docker on unknown (findmnt could not resolve /var/lib/docker)"
    end

    test "a mount without a block device behind it keeps the filesystem and says the disk is unknown", ctx do
      write_stub!(ctx.stubs, "lsblk", ~s(#!/usr/bin/env bash\necho '{"blockdevices": []}'\n))
      assert {output, 0} = run_script(ctx, [{"RFS", "1"}])
      assert output =~ "on ext4 rw,relatime on /dev/sda1 (disk unknown)"
    end
  end

  describe "the CPU snapshot" do
    test "waits for the generator's measure marker, then reads every container", ctx do
      assert {output, 0} = run_script(ctx, [{"RFS", "1"}, {"REAL_DISK", "1"}, {"OUT", ctx.out}])
      [run] = loadtest_runs(ctx)
      assert run.args =~ "--measure-marker /tmp/malachi-measure-window --json"

      verbs = ctx |> docker_calls() |> Enum.map(& &1.args)

      marker =
        Enum.find_index(
          verbs,
          &(&1 =~ ~r/^exec malachi-cluster-loadtest-\d+ sh -c test -e \/tmp\/malachi-measure-window/)
        )

      stats = Enum.find_index(verbs, &String.starts_with?(&1, "stats --no-stream"))
      assert marker && stats && marker < stats

      assert output =~ "mid-window CPU: malachi-cluster-1 150.00%"
      assert [%{"mid_window_cpu" => "malachi-cluster-1 150.00%"}] = cases(ctx)
    end

    test "is left out when the window never opens, and does not hold the run", ctx do
      assert {output, 0} = run_script(ctx, [{"RFS", "1"}, {"STUB_MARKER", "no"}, {"OUT", ctx.out}])
      refute output =~ "mid-window CPU"
      refute Enum.any?(docker_calls(ctx), &(&1.verb == "stats"))
      assert [%{"outcome" => "ok", "mid_window_cpu" => nil}] = cases(ctx)
    end

    test "stops with a generator that hangs before its window", ctx do
      assert {output, 1} =
               run_script(ctx, [
                 {"RFS", "1"},
                 {"STUB_MARKER", "no"},
                 {"STUB_LOADTEST", "hang"},
                 {"CASE_TIMEOUT", "1"},
                 {"OUT", ctx.out}
               ])

      assert output =~ "(timeout after 1s)"
      refute Enum.any?(docker_calls(ctx), &(&1.verb == "stats"))
      assert [%{"outcome" => "timeout after 1s", "mid_window_cpu" => nil}] = cases(ctx)
    end
  end

  describe "a real-disk case that is not what it claims fails" do
    test "when the data root is tmpfs", ctx do
      assert {output, 1} = run_script(ctx, [{"REAL_DISK", "1"}, {"STUB_FSTYPE", "tmpfs"}, {"OUT", ctx.out}])
      assert output =~ "(wrong filesystem)"
      assert output =~ "/data on malachi1 is tmpfs, so this is not a real-disk run"
      assert output =~ "done, WITH FAILED CASES"
      assert loadtest_runs(ctx) == []
      assert Enum.map(cases(ctx), & &1["outcome"]) == ["wrong filesystem", "wrong filesystem"]
      # The failed case still removed its volumes.
      assert length(compose_calls(ctx, ["down"])) == 4
    end

    test "when the mount cannot be read", ctx do
      assert {output, 1} = run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "1"}, {"STUB_FSTYPE", "none"}])
      assert output =~ "could not read the mount holding /data on malachi1"
      assert loadtest_runs(ctx) == []
    end

    test "when the host disk cannot hold the preallocation, with the arithmetic", ctx do
      assert {output, 1} = run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "3"}, {"STUB_DF_KB", "1000"}])
      assert output =~ "(not enough disk)"

      assert output =~
               "need #{4 * 3 * @prealloc + 1024 * 1024 * 1024} bytes (4 topics x RF 3 x #{@prealloc} preallocated + 1GB margin), 1024000 free"

      assert loadtest_runs(ctx) == []
    end

    test "when free space cannot be read", ctx do
      assert {output, 1} = run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "1"}, {"STUB_DF_KB", "none"}])
      assert output =~ "df could not read /data on malachi1"
    end

    test "when the preallocated bytes are not on the volume afterward", ctx do
      assert {output, 1} = run_script(ctx, [{"REAL_DISK", "1"}, {"STUB_DU_KB", "1"}, {"OUT", ctx.out}])
      assert output =~ "on disk: 3072 bytes across the nodes (at least #{4 * @step} expected)"
      assert output =~ "preallocation did not land on the volume"

      assert Enum.map(cases(ctx), &{&1["outcome"], &1["du_bytes"]}) == [
               {"preallocation missing", 3072},
               {"preallocation missing", 3072}
             ]
    end

    test "when the bytes are there but a segment fell back to growing", ctx do
      # 3 nodes with 3 preallocated segments each, where 4 topics at RF 3 make 12 copies.
      assert {output, 1} =
               run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "3"}, {"STUB_PREALLOCATED", "3"}, {"OUT", ctx.out}])

      assert output =~ "9 preallocated segments (at least 12 expected)"
      assert output =~ "4 topics x 3 copies is 12 segments, #{12 * @step} bytes with the first step of each"
      refute output =~ "may be less than one copy received"
      assert [%{"outcome" => "preallocation missing"}] = cases(ctx)
    end

    test "a small DISK_PREALLOC_BYTES is named as a possible reason", ctx do
      env = [{"REAL_DISK", "1"}, {"RFS", "1"}, {"STUB_PREALLOCATED", "0"}, {"DISK_PREALLOC_BYTES", "1048576"}]
      assert {output, 1} = run_script(ctx, env)
      assert output =~ "(a DISK_PREALLOC_BYTES of 1048576 may be less than one copy received"
    end

    test "with node 3 frozen, only the two other nodes are counted", ctx do
      # 4 topics, so the two nodes hold 8 copies with room left; node 3's are not counted
      stalled = [{"REAL_DISK", "1"}, {"RFS", "3"}, {"STALL_SECONDS", "1"}, {"DUR", "2"}]
      assert {output, 0} = run_script(ctx, [{"STUB_PREALLOCATED", "4"} | stalled])
      assert output =~ "8 preallocated segments (at least 8 expected; malachi3, frozen in the window, not counted)"
      assert output =~ "(at least #{8 * @step} expected)"

      assert {output, 1} = run_script(ctx, [{"STUB_PREALLOCATED", "3"} | stalled])
      assert output =~ "6 preallocated segments (at least 8 expected; malachi3"
      assert output =~ "4 topics x 2 copies is 8 segments"
    end

    test "when the preallocated segments cannot be counted", ctx do
      assert {output, 1} = run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "1"}, {"STUB_PREALLOCATED", "none"}])
      assert output =~ "0 preallocated segments (at least 4 expected)"
    end

    test "counted on the store's own files: preallocated ones, not grown, empty or sealed ones", ctx do
      segments = Path.join(ctx.root, "segments")
      record = %Record{value: "v", key: "k", timestamp: 0, headers: []}

      written = fn name, opts ->
        {:ok, store} = ElixirStore.open(Path.join(segments, name), "segment-0", opts)
        {:ok, store, 0, 0} = ElixirStore.append(store, [record])
        {:ok, store} = ElixirStore.sync(store)
        store
      end

      for name <- ["a", "b"], do: written.(name, prealloc_bytes: @prealloc)
      written.("grown", prealloc_bytes: 0)
      {:ok, _empty} = ElixirStore.open(Path.join(segments, "empty"), "segment-0", prealloc_bytes: @prealloc)
      {:ok, _sealed} = ElixirStore.seal(written.("sealed", prealloc_bytes: @prealloc))

      # What the byte floor rests on: the first flush makes a whole step.
      assert File.stat!(Path.join([segments, "a", "segment-0.log"])).size >= @step

      assert {output, 0} =
               run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "1"}, {"STUB_SEGMENTS", segments}])

      # two on each of the three nodes
      assert output =~ " 6 preallocated segments (at least 4 expected)"
    end

    test "a node whose du prints nothing counts as zero bytes", ctx do
      assert {output, 1} = run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "1"}, {"STUB_DU_KB", "none"}])
      assert output =~ "on disk: 0 bytes across the nodes"
    end

    test "sums the volume use of all three nodes", ctx do
      assert {output, 0} = run_script(ctx, [{"REAL_DISK", "1"}, {"RFS", "3"}])

      assert output =~
               "on disk: #{3 * 1_000_000 * 1024} bytes across the nodes (at least #{4 * 3 * @step} expected)"

      assert Enum.count(exec_commands(ctx), &(&1 == "du")) == 3
    end
  end

  describe "load generator outcomes" do
    test "errors are a lower number, not a failed run", ctx do
      assert {output, 0} = run_script(ctx, [{"RFS", "3"}, {"STUB_LOADTEST", "errors"}, {"OUT", ctx.out}])
      assert output =~ ~r/^3\s+\|\s+1000\s+1\.5\s+9\.5\s+0\(err=7\)/m
      assert [%{"outcome" => "ok with errors", "loadtest" => %{"errors" => 7}}] = cases(ctx)
    end

    test "no result fails the run with the generator's stderr", ctx do
      assert {output, 1} = run_script(ctx, [{"RFS", "1 3"}, {"STUB_LOADTEST", "none"}, {"OUT", ctx.out}])
      assert output =~ "(no json)"
      assert output =~ "generator exploded"
      assert Enum.map(cases(ctx), &{&1["outcome"], &1["loadtest"]}) == [{"no json", nil}, {"no json", nil}]
    end

    test "a result line that is not a JSON object is no result", ctx do
      assert {output, 1} = run_script(ctx, [{"RFS", "1"}, {"STUB_LOADTEST", "garbage"}])
      assert output =~ "(no json)"
    end

    test "a hung generator is killed, reported, and the next case still runs", ctx do
      assert {output, 1} =
               run_script(ctx, [{"RFS", "3 1"}, {"STUB_LOADTEST", "hang"}, {"CASE_TIMEOUT", "1"}, {"OUT", ctx.out}])

      assert output =~ "(timeout after 1s)"
      assert output =~ "raise CASE_TIMEOUT if setup is legitimately slow"
      assert length(loadtest_runs(ctx)) == 2
      assert Enum.count(docker_calls(ctx), &String.starts_with?(&1.args, "rm -f malachi-cluster-loadtest-")) == 2
      assert Enum.map(cases(ctx), &{&1["rf"], &1["outcome"]}) == [{3, "timeout after 1s"}, {1, "timeout after 1s"}]
    end

    test "a cluster that never turns healthy fails its case and the next case still runs", ctx do
      assert {output, 1} = run_script(ctx, [{"STUB_HEALTHY", "2"}, {"OUT", ctx.out}])
      assert output =~ "cluster did not converge to healthy (RF=1)"
      assert output =~ "cluster did not converge to healthy (RF=3)"
      assert loadtest_runs(ctx) == []
      assert Enum.map(cases(ctx), & &1["outcome"]) == ["unhealthy", "unhealthy"]
    end
  end

  describe "the nodes' flush latency" do
    test "each node's window and all of them added up land in OUT", ctx do
      assert {output, 0} = run_script(ctx, [{"RFS", "1"}, {"STUB_FLUSH", "real"}, {"OUT", ctx.out}])

      assert [%{"outcome" => "ok", "flush" => flush}] = cases(ctx)
      assert flush["error"] == nil
      assert Map.keys(flush["nodes"]) == ~w(malachi1 malachi2 malachi3)
      # The before scrape already holds 100 slow setup flushes per node; only the 1000 fast ones count.
      assert Enum.all?(Map.values(flush["nodes"]), &(&1["flushes"] == 1000))
      assert %{"flushes" => 3000, "records" => 30_000, "p99" => p99} = flush["all"]
      assert p99 < 0.00025

      assert output =~ ~r/flush latency, all nodes: p50 \d+us, p99 \d+us over 3000 flushes \(30000 records\)/
    end

    test "logs in before the generator, opens the windows at the marker and closes them after the run", ctx do
      assert {_output, 0} =
               run_script(ctx, [{"RFS", "1"}, {"MALACHI_USER", "bench"}, {"MALACHI_PASS", "s3cret"}, {"OUT", ctx.out}])

      calls = Enum.map(docker_calls(ctx), & &1.args)
      index = fn pattern -> Enum.find_index(calls, &(&1 =~ pattern)) end

      indices = fn pattern ->
        calls |> Enum.with_index() |> Enum.filter(&(elem(&1, 0) =~ pattern)) |> Enum.map(&elem(&1, 1))
      end

      logins =
        indices.(~r/^exec -i malachi-cluster-\d wget .*--post-file \/dev\/stdin http:\/\/127\.0\.0\.1:4041\/token$/)

      scrapes = indices.(~r/^exec -i malachi-cluster-\d nc -w 5 127\.0\.0\.1 4041$/)
      generator = index.(~r/^run --rm --name malachi-cluster-loadtest-/)
      marker = index.(~r/sh -c test -e \/tmp\/malachi-measure-window/)

      assert length(logins) == 3
      assert length(scrapes) == 6
      assert Enum.max(logins) < generator
      assert marker < Enum.min(scrapes)

      for node <- 1..3 do
        assert Enum.count(calls, &(&1 =~ ~r/^exec -i malachi-cluster-#{node} nc /)) == 2
      end

      # What travelled on stdin: the login body to wget, the request with its bearer to nc.
      stdin = stdin_calls(ctx)

      for node <- 1..3 do
        assert {"wget", ~s({"username":"bench","password":"s3cret"})} in stdin[node]

        assert Enum.count(stdin[node], fn {tool, request} ->
                 tool == "nc" and
                   request ==
                     "GET /metrics HTTP/1.0 | Host: 127.0.0.1 | Authorization: Bearer stub-token | Accept: text/plain |  | "
               end) == 2
      end

      # The window closes after the generator is done, before the case is torn down.
      teardown = calls |> Enum.with_index() |> Enum.filter(&(elem(&1, 0) == "down -v")) |> List.last() |> elem(1)
      assert Enum.max(scrapes) < teardown
      assert Enum.count(calls, &(&1 =~ "flush-window --stdin")) == 1
    end

    test "a node that refuses the login leaves the aggregate out and says which and why", ctx do
      assert {output, 0} =
               run_script(ctx, [{"RFS", "1"}, {"STUB_FLUSH", "real"}, {"STUB_WGET", "login403:2"}, {"OUT", ctx.out}])

      assert [%{"outcome" => "ok", "loadtest" => %{"records_per_s" => 1000}, "flush" => flush}] = cases(ctx)
      assert flush["all"] == nil
      assert flush["nodes"]["malachi1"]["flushes"] == 1000

      reason = "login failed: HTTP 403 (the dashboard refused the credentials)"
      assert flush["nodes"]["malachi2"] == %{"error" => reason}
      assert flush["error"] == "malachi2: " <> reason
      assert output =~ "flush latency: none (malachi2: #{reason})"
    end

    test "a node wget cannot reach is named with wget's own words", ctx do
      assert {_output, 0} =
               run_script(ctx, [{"RFS", "1"}, {"STUB_FLUSH", "real"}, {"STUB_WGET", "down:3"}, {"OUT", ctx.out}])

      assert [%{"flush" => %{"nodes" => %{"malachi3" => %{"error" => error}}}}] = cases(ctx)

      assert error ==
               "login failed: wget on malachi3 failed: wget: can't connect to remote host (127.0.0.1): Connection refused"
    end

    test "a node whose scrape fails mid-window is recorded with the status", ctx do
      assert {_output, 0} =
               run_script(ctx, [{"RFS", "1"}, {"STUB_FLUSH", "real"}, {"STUB_NC", "scrape429:1"}, {"OUT", ctx.out}])

      assert [%{"flush" => %{"all" => nil, "nodes" => %{"malachi1" => %{"error" => error}}}}] = cases(ctx)
      assert error == "scrape failed: HTTP 429 (the dashboard rate limit tripped)"
    end

    # #180: the host sees every process, the container's included, so neither the password nor the token
    # may be an argument of the docker client or of the tool it runs inside a node.
    test "neither the password nor the session token is ever a process argument", ctx do
      assert {_output, 0} =
               run_script(ctx, [{"RFS", "1"}, {"MALACHI_USER", "bench"}, {"MALACHI_PASS", "s3cret"}, {"OUT", ctx.out}])

      args = Enum.map_join(docker_calls(ctx), "\n", & &1.args)
      assert args =~ "--post-file /dev/stdin"

      for secret <- ["s3cret", "stub-token", "Bearer", "post-data"] do
        refute args =~ secret, "#{inspect(secret)} reached a process argument"
      end

      stdin = File.read!(ctx.stdin_log)
      assert stdin =~ "s3cret"
      assert stdin =~ "Bearer stub-token"
    end

    for {behavior, reason} <- [
          {"down",
           "scrape failed: nc on malachi2 failed: nc: can't connect to remote host (127.0.0.1): Connection refused"},
          {"hang", "scrape failed: nc on malachi2 timed out after 1s"},
          {"silent", "scrape failed: nc on malachi2 gave no HTTP status line"},
          {"garbage", "scrape failed: nc on malachi2 gave no HTTP status line"},
          {"noend", "scrape failed: nc on malachi2 gave a response with no end of headers"},
          {"scrape429", "scrape failed: HTTP 429 (the dashboard rate limit tripped)"}
        ] do
      test "a node whose nc scrape is #{behavior} leaves its window out with why", ctx do
        assert {_output, 0} =
                 run_script(ctx, [
                   {"RFS", "1"},
                   {"STUB_FLUSH", "real"},
                   {"STUB_NC", "#{unquote(behavior)}:2"},
                   {"SCRAPE_TIMEOUT", "1"},
                   {"OUT", ctx.out}
                 ])

        assert [%{"outcome" => "ok", "flush" => %{"all" => nil, "nodes" => nodes}}] = cases(ctx)
        assert nodes["malachi2"] == %{"error" => unquote(reason)}
        assert nodes["malachi1"]["flushes"] == 1000
      end
    end

    test "a login that hangs is cut off by the scrape timeout", ctx do
      assert {_output, 0} =
               run_script(ctx, [
                 {"RFS", "1"},
                 {"STUB_FLUSH", "real"},
                 {"STUB_WGET", "hang:3"},
                 {"SCRAPE_TIMEOUT", "1"},
                 {"OUT", ctx.out}
               ])

      assert [%{"flush" => %{"nodes" => %{"malachi3" => %{"error" => error}}}}] = cases(ctx)
      assert error == "login failed: wget on malachi3 timed out after 1s"
    end

    test "a window that never opens scrapes no node and says so", ctx do
      assert {_output, 0} =
               run_script(ctx, [{"RFS", "1"}, {"STUB_FLUSH", "real"}, {"STUB_MARKER", "no"}, {"OUT", ctx.out}])

      assert [%{"flush" => %{"all" => nil, "nodes" => nodes}}] = cases(ctx)

      assert Map.values(nodes) ==
               List.duplicate(%{"error" => "no measured window was signaled, so nothing opened the flush window"}, 3)

      refute File.exists?(ctx.stdin_log) and File.read!(ctx.stdin_log) =~ "nc "
    end

    test "a flush-window that gives no answer is recorded, not fatal", ctx do
      assert {output, 0} = run_script(ctx, [{"RFS", "1"}, {"STUB_FLUSH", "fail"}, {"OUT", ctx.out}])

      assert [%{"outcome" => "ok", "flush" => %{"nodes" => nil, "all" => nil, "error" => error}}] = cases(ctx)
      assert error == "flush-window gave no answer: flush exploded"
      assert output =~ "flush latency: none (flush-window gave no answer: flush exploded)"
    end

    test "a case whose generator produced nothing records no flush", ctx do
      assert {_output, 1} = run_script(ctx, [{"RFS", "1"}, {"STUB_LOADTEST", "none"}, {"OUT", ctx.out}])
      assert [%{"outcome" => "no json", "flush" => nil}] = cases(ctx)
      refute Enum.any?(docker_calls(ctx), &(&1.args =~ "flush-window"))
    end
  end

  describe "a fixed record count" do
    test "reaches the generator, and a met count is a clean case", ctx do
      assert {_output, 0} = run_script(ctx, [{"RFS", "3"}, {"RECORDS", "1000"}, {"OUT", ctx.out}])
      assert [%{args: args}] = loadtest_runs(ctx)
      assert args =~ "--records 1000"
      assert [%{"outcome" => "ok", "loadtest" => %{"target_reached" => true}}] = cases(ctx)
    end

    test "is not passed unless asked for", ctx do
      assert {_output, 0} = run_script(ctx, [{"RFS", "3"}])
      refute Enum.any?(loadtest_runs(ctx), &(&1.args =~ "--records"))
    end

    test "a count not met within DUR fails the case", ctx do
      env = [{"RFS", "3"}, {"RECORDS", "1000"}, {"STUB_LOADTEST", "short"}, {"OUT", ctx.out}]
      assert {output, 1} = run_script(ctx, env)
      assert output =~ "only 400 of the 1000 records asked for were acknowledged within 1s"
      assert [%{"outcome" => "record count not reached"}] = cases(ctx)
    end
  end

  describe "the distribution buffers" do
    @probed [{"RFS", "3"}, {"DIST_PROBE", "1"}, {"ARM", "8m"}]

    # The scrapes as a server without this module's metrics gives them.
    defp drop_metrics(ctx, file) do
      path = Path.join(ctx.stubs, file)
      kept = path |> File.read!() |> String.split("\n") |> Enum.reject(&(&1 =~ "malachi_dist_bu"))
      File.write!(path, Enum.join(kept, "\n"))
    end

    defp add_metrics(ctx, file, busy, skipped, held) do
      drop_metrics(ctx, file)

      File.write!(
        Path.join(ctx.stubs, file),
        """
        malachi_dist_buffer_busy_limit_bytes 1048576
        malachi_dist_busy_total{peer="a",sender="broker"} #{busy}
        malachi_dist_busy_total{peer="b",sender="other"} 1
        malachi_replication_pushes_refused_total{peer="a",outcome="skipped"} #{skipped}
        malachi_replication_pushes_refused_total{peer="a",outcome="held"} #{held}
        """,
        [:append]
      )
    end

    test "are recorded per node, over the window alone", ctx do
      add_metrics(ctx, "before.prom", 10, 100, 5)
      add_metrics(ctx, "after.prom", 14, 130, 7)
      assert {output, 0} = run_script(ctx, [{"OUT", ctx.out} | @probed])
      assert [%{"outcome" => "ok", "arm" => "8m", "stall_seconds" => nil, "dist_buffer" => buffer}] = cases(ctx)
      assert buffer["limit_bytes"] == 1_048_576
      assert Map.keys(buffer["nodes"]) == ~w(malachi1 malachi2 malachi3)

      for {_node, reading} <- buffer["nodes"] do
        assert reading == %{
                 "suspended" => 3,
                 "dist_busy_total" => 4,
                 "pushes_skipped" => 30,
                 "pushes_held" => 2,
                 "limit_gauge_bytes" => 1_048_576,
                 "rss_open_kb" => 200_000,
                 "rss_peak_kb" => 250_000
               }
      end

      assert output =~ "malachi2: suspended 3, pushes skipped 30 held 2, memory 200000KB at the opening"
    end

    test "memory is read from the process of the VM: resident at the opening, then the peak from there", ctx do
      proc = Path.join(ctx.root, "proc")
      File.mkdir_p!(proc)
      File.write!(Path.join(proc, "status"), "Name:\tbeam.smp\nVmHWM:\t  900000 kB\nVmRSS:\t  123456 kB\n")
      File.write!(Path.join(proc, "clear_refs"), "")

      assert {_output, 0} = run_script(ctx, [{"OUT", ctx.out}, {"STUB_PROC", proc} | @probed])
      [%{"dist_buffer" => %{"nodes" => nodes}}] = cases(ctx)
      for {_node, reading} <- nodes, do: assert(%{"rss_open_kb" => 123_456, "rss_peak_kb" => 900_000} = reading)
      # 5 resets the peak to what is resident now, so the peak read later is the window's alone
      assert File.read!(Path.join(proc, "clear_refs")) == "5\n"

      # process 1 that is not the VM is no reading, and a case without one fails
      File.write!(Path.join(proc, "status"), "Name:\ttini\nVmHWM:\t  900000 kB\nVmRSS:\t  123456 kB\n")
      File.rm!(ctx.out)
      assert {_output, 1} = run_script(ctx, [{"OUT", ctx.out}, {"STUB_PROC", proc} | @probed])

      [%{"outcome" => "no distribution buffer reading", "dist_buffer" => %{"nodes" => %{"malachi1" => reading}}}] =
        cases(ctx)

      assert %{"rss_open_kb" => nil, "rss_peak_kb" => nil} = reading
    end

    test "a build that exports none of it is still read through its VM", ctx do
      for file <- ~w(before.prom after.prom), do: drop_metrics(ctx, file)
      assert {output, 0} = run_script(ctx, [{"OUT", ctx.out} | @probed])
      [%{"dist_buffer" => %{"nodes" => %{"malachi1" => reading}}}] = cases(ctx)
      assert %{"suspended" => 3, "dist_busy_total" => nil, "limit_gauge_bytes" => nil, "pushes_held" => nil} = reading
      assert output =~ "suspended 3, pushes skipped n/a held n/a"
    end

    test "a node that applies another limit fails the case before the load", ctx do
      env = [{"MALACHI_DIST_BUF_BUSY_LIMIT_KB", "8192"}, {"OUT", ctx.out} | @probed]
      assert {output, 1} = run_script(ctx, env)
      assert output =~ "malachi1 applies a busy limit of 1048576 bytes, and 8388608 were asked for"
      assert loadtest_runs(ctx) == []
      assert [%{"outcome" => "wrong distribution buffer"}] = cases(ctx)
    end

    test "a probe without an answer fails the case, with its own words", ctx do
      assert {output, 1} = run_script(ctx, [{"STUB_PROBE", "none"} | @probed])
      assert output =~ "the probe gave no answer on malachi1: probe exploded"
      assert loadtest_runs(ctx) == []
    end

    test "a reading lost after the load fails the case", ctx do
      assert {output, 1} = run_script(ctx, [{"STUB_PROBE", "lost"}, {"OUT", ctx.out} | @probed])
      assert output =~ "a node's distribution buffer reading is missing"
      assert [%{"outcome" => "no distribution buffer reading", "loadtest" => %{}}] = cases(ctx)

      File.rm!(ctx.out)
      assert {_output, 1} = run_script(ctx, [{"STUB_MEMORY", "none"}, {"OUT", ctx.out} | @probed])
      assert [%{"outcome" => "no distribution buffer reading"}] = cases(ctx)
    end

    test "nothing is probed without being asked", ctx do
      assert {_output, 0} = run_script(ctx, [{"RFS", "3"}, {"OUT", ctx.out}])
      assert [%{"dist_buffer" => nil, "arm" => nil}] = cases(ctx)
      refute Enum.any?(docker_calls(ctx), &(&1.args =~ "dist_probe"))
    end
  end

  test "STALL_SECONDS freezes node 3 once the window is open, and lets it go before the readings", ctx do
    env = [{"RFS", "3"}, {"STALL_SECONDS", "40"}, {"DUR", "55"}, {"DIST_PROBE", "1"}, {"OUT", ctx.out}]
    assert {_output, 0} = run_script(ctx, env)
    calls = Enum.map(docker_calls(ctx), & &1.args)
    at = fn text -> Enum.find_index(calls, &(&1 =~ text)) end
    assert at.("malachi-measure-window && echo") < at.("pause malachi-cluster-3")
    assert Enum.filter(calls, &(&1 =~ "pause")) == ["pause malachi-cluster-3", "unpause malachi-cluster-3"]
    assert at.("unpause malachi-cluster-3") < at.("sh stop malachi1")
    assert [%{"stall_seconds" => 40, "outcome" => "ok"}] = cases(ctx)
  end

  describe "OUT" do
    test "appends one complete JSON object per case", ctx do
      File.mkdir_p!(Path.dirname(ctx.out))
      File.write!(ctx.out, ~s({"earlier": true}\n))

      assert {_output, 0} = run_script(ctx, [{"REAL_DISK", "1"}, {"OUT", ctx.out}])
      assert [%{"earlier" => true}, rf1, rf3] = cases(ctx)

      assert %{
               "data_mode" => "disk",
               "rf" => 1,
               "regime_label" => "LABEL batch=100 rsize=256 group_commit=true prealloc=67108864 payload=constant",
               "outcome" => "ok",
               "prealloc_bytes" => @prealloc,
               "du_bytes" => 3_072_000_000,
               "host" => "Linux" <> _,
               "docker" => "Stub Linux, kernel 6.8.0, storage driver overlay2",
               "docker_root_backing" => "ext4 rw,relatime on /dev/sda1 (disk sda rota=false model=Stub Disk)",
               "smoke_test" => false,
               "mid_window_cpu" => "malachi-cluster-1 150.00%",
               "loadtest" => %{"records_per_s" => 1000, "batch" => 100}
             } = rf1

      assert rf1["nodes"] == %{
               "malachi1" => %{"fstype" => "ext4", "mount_options" => "rw,relatime"},
               "malachi2" => %{"fstype" => "ext4", "mount_options" => "rw,relatime"},
               "malachi3" => %{"fstype" => "ext4", "mount_options" => "rw,relatime"}
             }

      assert %{
               "rf" => 3,
               "regime_label" => "LABEL batch=100 rsize=256 group_commit=false prealloc=67108864 payload=constant"
             } = rf3
    end

    test "creates its directory", ctx do
      out = Path.join([ctx.out, "..", "deeper", "cases.jsonl"]) |> Path.expand()
      assert {_output, 0} = run_script(ctx, [{"RFS", "1"}, {"OUT", out}])
      assert [%{"rf" => 1}] = out |> File.read!() |> String.split("\n", trim: true) |> Enum.map(&Jason.decode!/1)
    end

    test "without it nothing is written", ctx do
      assert {_output, 0} = run_script(ctx, [{"RFS", "1"}])
      refute File.exists?(ctx.out)
    end
  end

  # --- helpers ---

  defp run_script(ctx, env, shell_prelude \\ "") do
    base = [
      {"PATH", "#{ctx.stubs}:#{System.get_env("PATH")}"},
      {"STUB_LOG", ctx.log},
      {"STUB_STDIN_LOG", ctx.stdin_log},
      {"REAL_PROJECT", @project},
      {"REAL_MIX", System.find_executable("mix")},
      {"REAL_SLEEP", ctx.tools["sleep"]},
      {"DUR", "1"},
      {"WARM", "1"},
      {"CONNS", "2"},
      {"TOPICS", "4"},
      # Nothing from the environment running the tests may leak into a case.
      {"BATCH", nil},
      {"RSIZE", nil},
      {"PAYLOAD", nil},
      {"RFS", nil},
      {"REAL_DISK", nil},
      {"DISK_PREALLOC_BYTES", nil},
      {"CASE_TIMEOUT", nil},
      {"OUT", nil},
      {"ALLOW_NON_LINUX", nil},
      {"MALACHI_DATA_ROOT", nil},
      {"MALACHI_SEGMENT_PREALLOC_BYTES", nil},
      {"MALACHI_SEGMENT_MAX_BYTES", nil},
      {"MALACHI_LOG_ROLL_MAX_BYTES", nil},
      {"MALACHI_USER", nil},
      {"MALACHI_PASS", nil},
      {"SCRAPE_TIMEOUT", nil},
      {"RECORDS", nil},
      {"DIST_PROBE", nil},
      {"STALL_SECONDS", nil},
      {"MALACHI_DIST_BUF_BUSY_LIMIT_KB", nil},
      {"MALACHI_SEGMENT_FORMAT", nil},
      {"SEGMENT_FORMAT", nil},
      {"SEGMENT_FORMAT_BY", nil},
      {"NODE_IMAGE", nil},
      {"VERBATIM_REPLICATION", nil},
      {"SETTLE_S", nil},
      {"ARM", nil}
    ]

    env = Enum.reduce(env, base, fn {key, value}, acc -> List.keystore(acc, key, 0, {key, value}) end)
    script = Path.join([ctx.root, "benchmark", "docker-cluster.sh"])
    bash = System.find_executable("bash")

    System.cmd(bash, ["-c", ~s(#{shell_prelude} exec "#{bash}" "$0"), script], env: env, stderr_to_stdout: true)
  end

  # {tool, what it read on stdin} per node, in order, from the stub's STUB_STDIN_LOG.
  defp stdin_calls(ctx) do
    ctx.stdin_log
    |> File.read!()
    |> String.split("\n", trim: true)
    |> Enum.map(fn line ->
      [tool, node, input] = String.split(line, " ", parts: 3)
      {String.to_integer(node), {tool, input}}
    end)
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
  end

  # One entry per docker call: `%{verb, args, env}`, where args drops `compose -f <file>`.
  defp docker_calls(ctx) do
    if File.exists?(ctx.log) do
      for line <- String.split(File.read!(ctx.log), "\n", trim: true) do
        # the script sent to a node can hold the separator itself
        {env, args} = line |> String.split(" || ") |> List.pop_at(-1)
        args = Enum.join(args, " || ")

        env =
          for pair <- String.split(env, " ", trim: true), into: %{} do
            [key, value] = String.split(pair, "=", parts: 2)
            {key, value}
          end

        args =
          args
          |> String.replace_prefix("compose -f docker-compose.cluster.yml ", "")
          |> String.replace_prefix("-f docker-compose.upgrade.yml ", "")

        %{verb: args |> String.split(" ") |> hd(), args: args, env: env}
      end
    else
      []
    end
  end

  defp compose_calls(ctx, verbs), do: Enum.filter(docker_calls(ctx), &(&1.verb in verbs and &1.env["RF"] != ""))

  defp loadtest_runs(ctx), do: Enum.filter(compose_calls(ctx, ["run"]), &(not (&1.args =~ "--entrypoint mix")))

  defp exec_commands(ctx) do
    for %{verb: "exec", args: args} <- docker_calls(ctx), do: args |> String.split(" ") |> Enum.at(3)
  end

  defp cases(ctx), do: ctx.out |> File.read!() |> String.split("\n", trim: true) |> Enum.map(&Jason.decode!/1)

  defp write_stub!(dir, name, body) do
    path = Path.join(dir, name)
    File.write!(path, body)
    File.chmod!(path, 0o755)
  end

  # --- stubs ---

  defp uname_stub(system) do
    """
    #!/usr/bin/env bash
    case "$1" in
      -s) echo #{system} ;;
      *) echo "#{system} 25.5.0 arm64" ;;
    esac
    """
  end

  # Answers from STUB_FSTYPE (a filesystem, or `none` for an unreadable mount), STUB_DF_KB and STUB_DU_KB
  # (kilobytes, or `none` for no output), STUB_HEALTHY (healthy node count), STUB_LOADTEST (json, errors,
  # short, garbage, none, hang), STUB_MARKER (yes, or no for a window that never opens), STUB_LABEL (fail) and
  # STUB_REAL_MIX (1 sends the label to the real task), STUB_WGET (ok, or `<behavior>:<node number>` with
  # login403, down or scrape429 for that node) and STUB_FLUSH (canned, real to run the real flush-window
  # task on the scrapes, fail).
  defp docker_stub do
    ~S"""
    #!/usr/bin/env bash
    # One line per call: the awk program the script sends to a node spans several.
    args="$*"
    echo "${args//$'\n'/ } || RF=${RF:-} ROOT=${MALACHI_DATA_ROOT:-} PREALLOC=${MALACHI_SEGMENT_PREALLOC_BYTES:-} DIST=${MALACHI_DIST_TLS:-} FORMAT=${MALACHI_SEGMENT_FORMAT:-} IMAGES=${UPGRADE_IMAGE_1:-},${UPGRADE_IMAGE_2:-},${UPGRADE_IMAGE_3:-}" >> "$STUB_LOG"
    if [ "$1" = compose ]; then
      shift
      while [ "$1" = -f ]; do shift 2; done
    fi
    # The operator tasks run beside a node: the flag, and whether a node sees it (no on the first look).
    case "$*" in
      *"malachi.flag enable verbatim_replication"*)
        [ "${STUB_FLAG:-}" = refused ] && { echo "these nodes are not alive or do not support that flag: x"; exit 1; }
        echo "cluster flag enabled: verbatim_replication"; exit 0 ;;
      *"malachi.flag enable batch_format"*) echo "cluster flag enabled: batch_format"; exit 0 ;;
      *"ClusterFlagsCache, :enabled?, ["*)
        [ "$2" = "${STUB_FLAG_UNSEEN_BY:-}" ] && { echo false; exit 0; }
        seen="$*"; seen="${seen##*:enabled?, [:}"; seen="$STUB_LOG.seen.$2.${seen%%]*}"
        if [ -f "$seen" ]; then echo true; else touch "$seen"; echo false; fi
        exit 0 ;;
    esac

    case "$1" in
      info)
        case "$*" in
          *DockerRootDir*) echo /var/lib/docker ;;
          *) echo "Stub Linux, kernel 6.8.0, storage driver overlay2" ;;
        esac ;;
      ps)
        for i in $(seq 1 "${STUB_HEALTHY:-3}"); do echo "malachi-cluster-$i"; done ;;
      stats) echo "malachi-cluster-1 150.00%" ;;
      build | up | down | logs | rm | pause | unpause) : ;;
      image) [ "${STUB_IMAGE:-}" != missing ] ;;
      exec)
        # `compose exec -T <service> <cmd>` puts the command fourth, and so does the scrape's
        # `exec -i <container> <cmd>`; the sampler's plain `exec <container> sh -c ...` puts it third.
        command="$4" container="$2"
        [ "$2" = -i ] && container="$3"
        [ "$3" = sh ] && command=sh
        node="${container#malachi-cluster-}"
        # STUB_WGET (wget's login) and STUB_NC (nc's scrape) name a behavior for one node: <behavior>:<node>.
        behavior_for() {
          local behavior="$1"
          [ "${behavior#*:}" = "$node" ] || behavior=ok
          echo "${behavior%%:*}"
        }
        stubs="$(dirname "$0")"
        case "$command" in
          wget)
            # The login body comes on stdin (`--post-file /dev/stdin`), never in the arguments.
            post=no
            for arg in "$@"; do
              [ "$arg" = --post-file ] && post=yes
            done
            [ "$post" = yes ] || { echo "stub docker: wget without --post-file" >&2; exit 97; }
            body="$(cat)"
            printf 'wget %s %s\n' "$node" "$body" >> "$STUB_STDIN_LOG"
            behavior="$(behavior_for "${STUB_WGET:-ok}")"
            [ "$behavior" = hang ] && exec "$REAL_SLEEP" 30
            if [ "$behavior" = down ]; then
              echo "wget: can't connect to remote host (127.0.0.1): Connection refused" >&2
              exit 1
            fi
            if [ "$behavior" = login403 ]; then
              echo "wget: server returned error: HTTP/1.1 403 Forbidden" >&2
              exit 1
            fi
            echo '{"s":"ok","token":"stub-token"}'
            exit 0 ;;
          nc)
            # The scrape is a raw HTTP request on stdin; answered the way the dashboard does, a
            # Content-Length body after CRLF headers.
            # Read whole, trailing CRLFs included (a command substitution would drop the last newline).
            request="$(cat; echo .)"
            request="${request%.}"
            printf 'nc %s %s\n' "$node" "${request//$'\r\n'/ | }" >> "$STUB_STDIN_LOG"
            case "$(behavior_for "${STUB_NC:-ok}")" in
              down) echo "nc: can't connect to remote host (127.0.0.1): Connection refused" >&2; exit 1 ;;
              hang) exec "$REAL_SLEEP" 30 ;;
              silent) exit 0 ;;
              garbage) echo "<html>not http</html>"; exit 0 ;;
              noend) printf 'HTTP/1.1 200 OK\r\nContent-Length: 4\r\n'; exit 0 ;;
              scrape429) printf 'HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n'; exit 0 ;;
            esac
            calls="$stubs/scrapes-$node"
            n=$(( $(cat "$calls" 2> /dev/null || echo 0) + 1 ))
            echo "$n" > "$calls"
            if [ $((n % 2)) = 1 ]; then prom="$stubs/before.prom"; else prom="$stubs/after.prom"; fi
            printf 'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %s\r\n\r\n' "$(wc -c < "$prom" | tr -d ' ')"
            cat "$prom"
            exit 0 ;;
          awk)
            [ "${STUB_FSTYPE:-ext4}" = none ] && exit 1
            echo "${STUB_FSTYPE:-ext4} rw,relatime" ;;
          df)
            [ "${STUB_DF_KB:-}" = none ] && exit 1
            echo "Filesystem 1024-blocks Used Available Capacity Mounted on"
            echo "/dev/sda1 200000000 1 ${STUB_DF_KB:-100000000} 1% /data" ;;
          du)
            [ "${STUB_DU_KB:-}" = none ] && exit 0
            echo "${STUB_DU_KB:-1000000} /data/malachi_log" ;;
          sh)
            # The probe of a node's distribution buffers, whose suspensions are one in the window's first second
            # and more outside it, and the node's memory. STUB_PROBE: none, or lost after the load.
            case "$*" in
              *dist_probe*)
                cat > /dev/null
                [ "${STUB_PROBE:-}" = none ] && { echo "probe exploded" >&2; exit 1; }
                if [[ "$*" == *" start "* ]]; then
                  echo 'DIST_PROBE {"limit_bytes":1048576}'
                else
                  [ "${STUB_PROBE:-}" = lost ] && { echo "probe exploded" >&2; exit 1; }
                  echo "DIST_PROBE {\"busy\":{\"100\":50,\"$(cat "$stubs/opened")\":3,\"99999999999\":7}}"
                fi
                exit 0 ;;
              *clear_refs*)
                # The memory reading: the script's own, against the fake process files in STUB_PROC, or canned.
                if [ "$7" = open ]; then
                  date +%s > "$stubs/opened"
                  echo opened >> "$stubs/openings"
                fi
                [ "${STUB_MEMORY:-}" = none ] && exit 1
                [ -n "${STUB_PROC:-}" ] && exec sh -c "${5//"/proc/1"/$STUB_PROC}" sh "$7" "$8"
                if [ "$7" = open ]; then echo 200000; else echo 250000; fi
                exit 0 ;;
            esac
            # The count of preallocated segments: STUB_PREALLOCATED files on each node, `none` for no answer,
            # or what the script's own command finds in STUB_SEGMENTS.
            if [[ "$*" == *"tail -c 16"* ]]; then
              [ -n "${STUB_SEGMENTS:-}" ] && exec sh -c "$6" sh "$STUB_SEGMENTS"
              [ "${STUB_PREALLOCATED:-}" = none ] && exit 1
              echo "${STUB_PREALLOCATED:-64}"
              exit 0
            fi
            [ "${STUB_MARKER:-yes}" = yes ] && echo yes
            exit 0 ;;
          *) echo "stub docker: unexpected exec $*" >&2; exit 97 ;;
        esac ;;
      run)
        case "$*" in
          *flush-window*)
            case "${STUB_FLUSH:-canned}" in
              fail) echo "flush exploded" >&2; exit 1 ;;
              real) cd "$REAL_PROJECT" && MIX_ENV=test exec "$REAL_MIX" malachi.loadtest.ceiling flush-window --stdin ;;
              *)
                cat > /dev/null
                echo "Compiling nothing"
                echo '{"nodes":{},"all":{"p50":0.0001,"p99":0.0004,"p999":0.0005,"mean":0.0002,"flushes":10,"bytes":640,"records":100},"error":null}'
                exit 0 ;;
            esac ;;
        esac
        batch="" rsize="" gc="" prealloc="" entrypoint="" payload=""
        while [ $# -gt 0 ]; do
          case "$1" in
            --entrypoint) entrypoint="$2"; shift ;;
            --payload) payload="$2"; shift ;;
            --batch) batch="$2"; shift ;;
            --record-size) rsize="$2"; shift ;;
            --group-commit) gc="$2"; shift ;;
            --segment-prealloc-bytes) prealloc="$2"; shift ;;
          esac
          shift
        done

        if [ "$entrypoint" = mix ]; then
          if [ "${STUB_LABEL:-}" = fail ]; then echo "label exploded" >&2; exit 1; fi
          if [ "${STUB_REAL_MIX:-}" = 1 ]; then
            cd "$REAL_PROJECT" && MIX_ENV=test exec "$REAL_MIX" malachi.loadtest.ceiling label \
              --batch "$batch" --record-size "$rsize" --group-commit "$gc" --segment-prealloc-bytes "$prealloc" \
              --payload "$payload"
          fi
          echo "Compiling nothing"
          echo "LABEL batch=$batch rsize=$rsize group_commit=$gc prealloc=$prealloc${payload:+ payload=$payload}"
          exit 0
        fi

        # A real window lasts seconds, so the three readings that open it are over long before the generator. Here it
        # lasts no time at all: waiting for them keeps the window from closing in an earlier second than they ran.
        if [ "${DIST_PROBE:-0}" = 1 ]; then
          for _ in $(seq 100); do
            [ "$(wc -l < "$stubs/openings" 2> /dev/null || echo 0)" -ge 3 ] && break
            "$REAL_SLEEP" 0.05
          done
          rm -f "$stubs/openings"
        fi
        echo "starting the generator"
        case "${STUB_LOADTEST:-json}" in
          json) echo "{\"target_reached\":true,\"records_per_s\":1000,\"batch\":$batch,\"latency_ms\":{\"p50\":1.5,\"p99\":9.5},\"errors\":0,\"dropped\":0,\"overloaded\":0}" ;;
          short) echo "{\"records\":400,\"target_reached\":false,\"records_per_s\":1000,\"latency_ms\":{\"p50\":1.5,\"p99\":9.5},\"errors\":0,\"dropped\":0,\"overloaded\":0}" ;;
          errors) echo "{\"records_per_s\":1000,\"batch\":$batch,\"latency_ms\":{\"p50\":1.5,\"p99\":9.5},\"errors\":7,\"dropped\":0,\"overloaded\":0}" ;;
          garbage) echo "{not json" ;;
          none) echo "generator exploded" >&2; exit 1 ;;
          hang) exec "$REAL_SLEEP" 30 ;;
        esac ;;
      *) echo "stub docker: unexpected $*" >&2; exit 97 ;;
    esac
    """
  end

  # The health poll and the snapshot's half-window wait return at once; the marker poll's fractional
  # pause is kept short but real, so the poll does not spin.
  defp sleep_stub do
    ~S"""
    #!/usr/bin/env bash
    case "$1" in
      *.*) exec "$REAL_SLEEP" 0.05 ;;
    esac
    exit 0
    """
  end

  defp findmnt_stub do
    ~S"""
    #!/usr/bin/env bash
    echo "ext4 rw,relatime /dev/sda1 8:1"
    """
  end

  defp lsblk_stub do
    ~S"""
    #!/usr/bin/env bash
    cat <<'JSON'
    {"blockdevices": [
      {"name": "sda", "pkname": null, "maj:min": "8:0", "rota": false, "model": "Stub Disk  "},
      {"name": "sda1", "pkname": "sda", "maj:min": "8:1", "rota": false, "model": null}
    ]}
    JSON
    """
  end
end
