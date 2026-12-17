defmodule DistBufferBenchTest do
  # benchmark/dist-buffer.sh decides which server each arm runs, with which limit and in which order. It runs for real
  # in a throwaway git repository, with stubs for docker and for the cluster benchmark it drives, which log their calls.
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  @script Path.expand("../../benchmark/dist-buffer.sh", __DIR__)

  setup %{tmp_dir: dir} do
    root = Path.join(dir, "tree")
    stubs = Path.join(dir, "stubs")
    for path <- [Path.join(root, "benchmark"), stubs], do: File.mkdir_p!(path)
    File.cp!(@script, Path.join([root, "benchmark", "dist-buffer.sh"]))

    write!(Path.join([root, "benchmark", "docker-cluster.sh"]), ~S"""
    #!/usr/bin/env bash
    echo "case $ARM $SERVER_IMAGE kb=${MALACHI_DIST_BUF_BUSY_LIMIT_KB:-} records=${RECORDS:-} stall=${STALL_SECONDS:-} dur=$DUR disk=$REAL_DISK rfs=$RFS dist=$DIST_MODES probe=$DIST_PROBE" >> "$STUB_LOG"
    [ "$ARM" != "${STUB_FAIL:-}" ]
    """)

    # A server is told by the marker file of the tree it is built from.
    write!(Path.join(stubs, "docker"), ~S"""
    #!/usr/bin/env bash
    for context in "$@"; do :; done
    echo "build $4 from $(cat "$context/marker")" >> "$STUB_LOG"
    [ "${STUB_BUILD:-}" != fail ] || { echo "build exploded"; exit 1; }
    """)

    File.write!(Path.join(root, "marker"), "base tree")
    git!(root, ~w(init -q -b target))
    git!(root, ~w(add -A))
    git!(root, ~w(commit -q -m base))
    git!(root, ~w(checkout -q -b work))
    File.write!(Path.join(root, "marker"), "this branch")
    git!(root, ~w(commit -q -am work))

    %{root: root, stubs: stubs, log: Path.join(dir, "calls.log"), out: Path.join(dir, "cases.jsonl")}
  end

  defp write!(path, body) do
    File.write!(path, body)
    File.chmod!(path, 0o755)
  end

  defp git!(root, args) do
    identity = ~w(-c user.name=test -c user.email=test@example.invalid -c commit.gpgsign=false)
    {_out, 0} = System.cmd("git", identity ++ args, cd: root, stderr_to_stdout: true)
  end

  defp run(ctx, env) do
    clean = for var <- ~w(SCENARIO REPS BASE_REF RECORDS DUR MALACHI_DIST_BUF_BUSY_LIMIT_KB), do: {var, nil}
    base = clean ++ [{"PATH", "#{ctx.stubs}:#{System.get_env("PATH")}"}, {"STUB_LOG", ctx.log}, {"OUT", ctx.out}]
    System.cmd("bash", [Path.join([ctx.root, "benchmark", "dist-buffer.sh"])], env: base ++ env, stderr_to_stdout: true)
  end

  defp calls(ctx),
    do: if(File.exists?(ctx.log), do: ctx.log |> File.read!() |> String.split("\n", trim: true), else: [])

  defp arms(ctx), do: for("case " <> rest <- calls(ctx), do: rest |> String.split(" ") |> hd())

  test "each server comes from its own tree, and each arm runs its limit on it", ctx do
    assert {_out, 0} = run(ctx, [{"BASE_REF", "target"}, {"REPS", "1"}])

    regime = "records=1000000 stall= dur=120 disk=1 rfs=3 dist=tls probe=1"

    assert calls(ctx) == [
             "build malachi-dist-buffer-bench:new from this branch",
             "build malachi-dist-buffer-bench:base from base tree",
             "case A malachi-dist-buffer-bench:new kb=1024 #{regime}",
             "case A2 malachi-dist-buffer-bench:new kb=1024 #{regime}",
             "case 8m malachi-dist-buffer-bench:new kb=8192 #{regime}",
             "case 32m malachi-dist-buffer-bench:new kb=32768 #{regime}",
             "case 128m malachi-dist-buffer-bench:new kb=131072 #{regime}",
             "case base malachi-dist-buffer-bench:base kb=1024 #{regime}"
           ]
  end

  test "the order moves one place per repetition, so every arm runs in every place", ctx do
    assert {_out, 0} = run(ctx, [{"BASE_REF", "target"}, {"REPS", "6"}])
    rounds = ctx |> arms() |> Enum.chunk_every(6)
    assert Enum.at(rounds, 1) == ~w(A2 8m 32m 128m base A)
    for place <- 0..5, do: assert(rounds |> Enum.map(&Enum.at(&1, place)) |> Enum.uniq() |> length() == 6)
  end

  test "a failed case fails the run, and the ones after it still run", ctx do
    assert {out, 1} = run(ctx, [{"BASE_REF", "target"}, {"REPS", "1"}, {"STUB_FAIL", "A2"}])
    assert out =~ "case A2 failed"
    assert length(arms(ctx)) == 6
  end

  test "the stalled scenario runs the limit in force with and without the frozen node, in turns", ctx do
    assert {_out, 0} = run(ctx, [{"SCENARIO", "stalled"}, {"REPS", "2"}])
    assert arms(ctx) == ~w(healthy stalled stalled healthy)
    assert Enum.at(calls(ctx), 1) =~ "case healthy malachi-dist-buffer-bench:new kb= records= stall= dur=55"
    assert Enum.at(calls(ctx), 2) =~ "stall=40 dur=55"
  end

  test "what it cannot use is refused before anything is built", ctx do
    for {env, message} <- [
          {[{"REPS", "0"}], "REPS must be a positive integer, got '0'"},
          {[{"BASE_REF", "target"}, {"RECORDS", "1e6"}], "RECORDS must be a positive integer"},
          {[], "BASE_REF is required"},
          {[{"BASE_REF", "nowhere"}], "there is no merge base with BASE_REF=nowhere"},
          {[{"BASE_REF", "work"}], "BASE_REF=work already holds this branch"},
          {[{"SCENARIO", "other"}], "SCENARIO must be select or stalled, got 'other'"},
          {[{"OUT", nil}], "OUT is required"}
        ] do
      assert {out, 2} = run(ctx, env)
      assert out =~ message
      assert calls(ctx) == []
    end
  end

  test "a server that does not build stops the run with the reason", ctx do
    assert {out, 1} = run(ctx, [{"BASE_REF", "target"}, {"STUB_BUILD", "fail"}])
    assert out =~ "build exploded"
    assert arms(ctx) == []
  end
end
