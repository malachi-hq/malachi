defmodule PrometheusTokenTest do
  # deploy/prometheus/create-token.sh with `docker` replaced by a stub on the PATH: what it asks of compose, in
  # which order, where the token goes, and what it leaves behind when a step fails. write-token.sh, the half that
  # runs inside the container, runs here for real with `chown` stubbed, since only root may give a file away. The
  # real run, against the image, is scripts/docker-api-token-check.sh on CI.
  use ExUnit.Case, async: true

  alias Malachi.Test.TmpDir

  @root Path.expand("../..", __DIR__)
  @create Path.join(@root, "deploy/prometheus/create-token.sh")
  @write Path.join(@root, "deploy/prometheus/write-token.sh")
  @token "mlc_" <> String.duplicate("Z", 43)

  # One line per call: which step it is, then its arguments. `<step>.fail` makes a step fail.
  @docker_stub ~S"""
  #!/usr/bin/env bash
  args=${*//$'\n'/ }
  case "$args" in
    *create_api_token*) step=create ;;
    *list_api_tokens*) step=list ;;
    *revoke_api_token*) step=revoke ;;
    *" rm "*) step=rm ;;
    *" run "*) step=run ;;
    *) step=other ;;
  esac
  printf '%s %s\n' "$step" "$args" >> "$STUB_DIR/calls"
  [ "$step" = run ] && cat > "$STUB_DIR/stdin"
  [ -f "$STUB_DIR/$step.interrupt" ] && { kill -INT "$PPID"; exit 130; }
  [ -f "$STUB_DIR/$step.fail" ] && exit 1
  [ -f "$STUB_DIR/$step.out" ] && cat "$STUB_DIR/$step.out"
  exit 0
  """

  setup do
    root = TmpDir.path("prometheus_token")
    bin = Path.join(root, "bin")
    File.mkdir_p!(bin)
    stub(bin, "docker", @docker_stub)
    File.write!(Path.join(root, "create.out"), "a warning\n#{@token}\n")
    File.write!(Path.join(root, "list.out"), "revoked: 2\n")
    File.write!(Path.join(root, "revoke.out"), ":ok\n")
    on_exit(fn -> File.rm_rf!(root) end)
    %{root: root, bin: bin}
  end

  defp stub(bin, name, text) do
    File.write!(Path.join(bin, name), text)
    File.chmod!(Path.join(bin, name), 0o755)
  end

  defp env(ctx), do: [{"PATH", ctx.bin <> ":" <> System.get_env("PATH")}, {"STUB_DIR", ctx.root}]
  defp create(ctx, args \\ []), do: System.cmd("bash", [@create | args], stderr_to_stdout: true, env: env(ctx))

  defp calls(ctx) do
    case File.read(Path.join(ctx.root, "calls")) do
      {:ok, text} -> text |> String.split("\n", trim: true) |> Enum.map(&List.to_tuple(String.split(&1, " ", parts: 2)))
      {:error, :enoent} -> []
    end
  end

  defp steps(ctx), do: Enum.map(calls(ctx), &elem(&1, 0))
  defp set(ctx, file, text \\ ""), do: File.write!(Path.join(ctx.root, file), text)

  test "creates, writes, and only then revokes the older ones, leaving the token on the volume alone", ctx do
    {out, 0} = create(ctx)

    assert steps(ctx) == ["create", "rm", "run", "list"]
    # Exactly the token: a newline would become part of the header Prometheus sends.
    assert File.read!(Path.join(ctx.root, "stdin")) == @token
    refute out =~ "mlc_"
    for {_step, args} <- calls(ctx), do: refute(args =~ "mlc_")
    assert out =~ "2 older revoked"

    [{_, created}, {_, removed}, {_, written}, {_, listed}] = calls(ctx)
    [_, name] = Regex.run(~r/create_api_token\("admin", "(compose-prometheus-\d+-\d+)", nil, /, created)
    assert created =~ "compose -f docker-compose.yml exec -T malachi bin/malachi rpc "
    assert removed == "compose -f docker-compose.yml rm --stop --force metrics-token"
    assert written == "compose -f docker-compose.yml run --rm --no-deps -T metrics-token"
    # The one just written is left out, and nothing but this script's own names is revoked.
    assert listed =~ ~s(t.name != "#{name}")
    assert listed =~ ~S(~r/\Acompose-prometheus-\d+-\d+\z/)
    assert out =~ name
  end

  test "--cluster goes through the durable stack's first node", ctx do
    {_out, 0} = create(ctx, ["--cluster"])
    for {_step, args} <- calls(ctx), do: assert(args =~ "compose -f docker-compose.cluster-durable.yml ")
    assert [{"create", created} | _rest] = calls(ctx)
    assert created =~ "exec -T malachi1 "
  end

  test "a node that refuses or cannot be reached leaves what was there untouched", ctx do
    set(ctx, "create.out", "refused: :user_not_found\n")
    {out, 1} = create(ctx)
    assert out =~ "the node created no token (refused: :user_not_found)"
    # The name is revoked in case it was created after all (a timeout), and nothing else is touched.
    assert steps(ctx) == ["create", "revoke"]

    set(ctx, "create.fail")
    {out, 1} = create(ctx)
    assert out =~ "could not reach the node: is the stack up?"
    refute "run" in steps(ctx)
  end

  test "only a whole line that is a token is taken for one", ctx do
    for bad <- ["token: #{@token}", @token <> "x", "mlc_short", ""] do
      set(ctx, "create.out", bad <> "\n")
      {out, 1} = create(ctx)
      assert out =~ "the node created no token"
      refute out =~ "mlc_"
    end
  end

  test "a token whose write never started is revoked, and the older ones are kept", ctx do
    set(ctx, "rm.fail")
    {out, 1} = create(ctx)
    assert out =~ "could not remove the metrics-token container"
    refute out =~ "mlc_"
    assert steps(ctx) == ["create", "rm", "revoke"]
    [{_, created} | _] = calls(ctx)
    [name] = Regex.run(~r/compose-prometheus-\d+-\d+/, created)
    assert {"revoke", revoked} = List.last(calls(ctx))
    assert revoked =~ ~s(revoke_api_token("admin", "#{name}")

    # Never created after all, so there is nothing to warn of.
    set(ctx, "revoke.out", "{:error, :token_not_found}\n")
    {out, 1} = create(ctx)
    refute out =~ "no one holds it"

    # A refusal is an answer of a command that succeeded.
    set(ctx, "revoke.out", "{:error, :timeout}\n")
    {out, 1} = create(ctx)
    assert out =~ "no one holds it: revoke it once the node answers"

    set(ctx, "revoke.fail")
    {out, 1} = create(ctx)
    assert out =~ "no one holds it: revoke it once the node answers"
  end

  test "an interrupt before the write revokes the token as well", ctx do
    set(ctx, "rm.interrupt")
    {out, 1} = create(ctx)
    assert steps(ctx) == ["create", "rm", "revoke"]
    refute out =~ "mlc_"
  end

  # The container may have replaced the file before compose failed or the operator pressed Ctrl-C, so the token
  # on the volume may be the new one: revoking it, or an older one, would stop a scrape that works.
  test "once the write has started nothing is revoked, whatever happens to it", ctx do
    for outcome <- ["fail", "interrupt"] do
      File.rm(Path.join(ctx.root, "calls"))
      set(ctx, "run.#{outcome}")
      {out, 1} = create(ctx)
      assert steps(ctx) == ["create", "rm", "run"], outcome
      refute out =~ "mlc_"
      if outcome == "fail", do: assert(out =~ ~r/run this again \(compose-prometheus-\d+-\d+ stays valid/)
      File.rm!(Path.join(ctx.root, "run.#{outcome}"))
    end
  end

  test "older tokens that could not be revoked are a failure that says the new one is in place", ctx do
    set(ctx, "list.out", "failed\n")
    {out, 1} = create(ctx)
    assert out =~ "Prometheus has its new token"
    # The new token is in use: it must not be revoked on the way out.
    refute "revoke" in steps(ctx)
  end

  test "any other argument is a usage error, before anything runs", ctx do
    for args <- [["--all"], ["--cluster", "x"], [""]] do
      {out, 2} = create(ctx, args)
      assert out =~ "usage: deploy/prometheus/create-token.sh [--cluster]"
    end

    assert calls(ctx) == []
  end

  describe "write-token.sh" do
    setup ctx do
      volume = Path.join(ctx.root, "volume")
      File.mkdir_p!(volume)

      stub(ctx.bin, "chown", ~S"""
      #!/bin/sh
      echo "$@" > "$STUB_DIR/chown"
      [ ! -f "$STUB_DIR/chown.fail" ]
      """)

      %{volume: volume}
    end

    # `printf | sh`, as compose hands the container its standard input.
    defp write(ctx, token) do
      command = ~s(printf '%s' "$TOKEN" | sh "$0")
      env = [{"TOKEN", token}, {"TOKEN_DIR", ctx.volume} | env(ctx)]
      System.cmd("sh", ["-c", command, @write], stderr_to_stdout: true, env: env)
    end

    test "leaves one file, whole, read only and the Prometheus user's, and clears the old sidecar's", ctx do
      for old <- ["malachi.token", "malachi1.token", "malachi3.token"],
          do: File.write!(Path.join(ctx.volume, old), "old")

      assert {"", 0} = write(ctx, @token)
      assert File.ls!(ctx.volume) == ["malachi.token"]
      target = Path.join(ctx.volume, "malachi.token")
      assert File.read!(target) == @token
      assert Bitwise.band(File.stat!(target).mode, 0o777) == 0o400
      assert File.read!(Path.join(ctx.root, "chown")) =~ "65534:65534 "
    end

    test "an empty input or a failed step keeps the token that was there, and leaves no partial file", ctx do
      File.write!(Path.join(ctx.volume, "malachi.token"), "old")

      assert {out, 1} = write(ctx, "")
      assert out =~ "no token on standard input"
      set(ctx, "chown.fail")
      assert {_out, 1} = write(ctx, @token)

      assert File.ls!(ctx.volume) == ["malachi.token"]
      assert File.read!(Path.join(ctx.volume, "malachi.token")) == "old"
    end
  end

  describe "what the stacks say" do
    test "both scrape configs read the one file the writer leaves, and the cluster's reads every node with it" do
      for config <- ["single-node.yml", "cluster.yml"] do
        text = File.read!(Path.join(@root, "deploy/prometheus/#{config}"))

        assert Regex.scan(~r/credentials_file: (\S+)/, text) == [
                 ["credentials_file: /etc/prometheus/token/malachi.token", "/etc/prometheus/token/malachi.token"]
               ]
      end

      cluster = File.read!(Path.join(@root, "deploy/prometheus/cluster.yml"))
      for node <- 1..3, do: assert(cluster =~ "targets: [malachi#{node}:4041]\n        labels: { node: malachi#{node},")
    end

    test "the writer is not part of the stack, reaches no network, and runs the image Prometheus runs" do
      writer = File.read!(Path.join(@root, "deploy/prometheus/metrics-token.yml"))
      assert writer =~ "profiles: [tools]"
      assert writer =~ "network_mode: none"
      [image] = Regex.run(~r/image: prom\/prometheus:\S+/, writer)

      for stack <- ["docker-compose.yml", "docker-compose.cluster-durable.yml"],
          do: assert(File.read!(Path.join(@root, stack)) =~ image)
    end
  end
end
