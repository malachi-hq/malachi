defmodule ReleaseEnvTest do
  # rel/env.sh.eex (#385), the release's hook before the VM starts: a clustered node refused before it listens on a
  # cookie anyone can read or on plaintext distribution it did not opt into, a single node given a cookie of its own
  # on every start (the image ships none), the cookie handed to the VM in a private file and never in the
  # environment, and distribution bound to MALACHI_DIST_INTERFACE. The template is rendered
  # as `mix release` renders it, then sourced by sh with the environment each case sets, as bin/malachi sources it.
  # Linux only: the hook reads file owners and modes with GNU/BusyBox stat, and Malachi runs on Linux only.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.DistBuffer
  alias Malachi.Cluster.DistGuard
  alias Malachi.Test.SecretCases

  @moduletag :tmp_dir
  @moduletag :linux

  @template Path.expand("../../rel/env.sh.eex", __DIR__)
  @cookie String.duplicate("c0ffee", 8)

  # Every variable the hook reads, unset unless a case sets it, so the shell running the suite changes nothing.
  @vars ~w(MALACHI_DIST_TLS MALACHI_DIST_TLS_OPTFILE MALACHI_DIST_INTERFACE MALACHI_CLUSTER_STRATEGY MALACHI_LOG_NODES
           RELEASE_COOKIE RELEASE_COOKIE_FILE MALACHI_COOKIE_DIR ELIXIR_ERL_OPTIONS ERL_EPMD_ADDRESS RELEASE_ROOT RELEASE_COMMAND TMPDIR
           RELEASE_NODE RELEASE_NAME MALACHI_DIST_BUF_BUSY_LIMIT_KB HOME IEX_HOME
           malachi_erl_options_given malachi_erl_options_built)

  setup %{tmp_dir: dir} do
    envsh = Path.join(dir, "env.sh")
    File.write!(envsh, EEx.eval_file(@template, []))
    user_home = Path.join(dir, "user")
    File.mkdir_p!(user_home)
    %{envsh: envsh, cookies: Path.join(dir, "cookies"), root: dir, user_home: user_home}
  end

  # Sources the hook as bin/malachi does for `command`, and reads back what it left: {exported, output, status}. COOKIE
  # is the one Erlang would read, from .erlang.cookie under HOME, and VAR whether RELEASE_COOKIE is still set.
  defp source(ctx, command, env) do
    given = Map.new(env, fn {var, value} -> {to_string(var), value} end)

    env =
      Map.merge(%{"MALACHI_COOKIE_DIR" => ctx.cookies, "RELEASE_ROOT" => ctx.root, "HOME" => ctx.user_home}, given)

    env = for var <- @vars, do: {var, env[var]}
    env = [{"RELEASE_COMMAND", command} | Enum.reject(env, &(elem(&1, 0) == "RELEASE_COMMAND"))]

    script =
      ~S|set -e; . "$0"; if [ -e "$HOME/.erlang.cookie" ]; then kept="$(cat "$HOME/.erlang.cookie")"; fi; | <>
        ~S|printf 'COOKIE=%s\nVAR=%s\nHOME=%s\nIEX=%s\nOPTS=%s\nEPMD=%s\nARG1=%s\n' "${kept:-}" "${RELEASE_COOKIE+set}" | <>
        ~S|"$HOME" "${IEX_HOME:-}" "$ELIXIR_ERL_OPTIONS" "$ERL_EPMD_ADDRESS" "$1"|

    {out, status} = System.cmd("sh", ["-c", script, ctx.envsh, command], env: env, stderr_to_stdout: true)

    exported =
      for line <- String.split(out, "\n"),
          [_, k, v] <- [Regex.run(~r/\A([A-Z0-9]+)=(.*)\z/, line)],
          into: %{},
          do: {k, v}

    {exported, out, status}
  end

  defp mode(path), do: Bitwise.band(File.stat!(path).mode, 0o777)

  defp verified_conf(ctx) do
    path = Path.join(ctx.root, "dist_tls.conf")

    File.write!(path, """
    [{server, [{verify, verify_peer}, {fail_if_no_peer_cert, true}]},
     {client, [{verify, verify_peer}]}].
    """)

    path
  end

  describe "a single node without RELEASE_COOKIE" do
    test "start writes a random cookie for its node name, private, and exports it", ctx do
      {%{"COOKIE" => cookie}, _out, 0} = source(ctx, "start", [])
      assert cookie =~ ~r/\A[0-9a-f]{64}\z/
      assert File.read!(Path.join(ctx.cookies, "COOKIE-malachi")) == cookie
      assert mode(ctx.cookies) == 0o700
      assert mode(Path.join(ctx.cookies, "COOKIE-malachi")) == 0o600
      assert Enum.sort(File.ls!(ctx.cookies)) == ["COOKIE-malachi", "home-malachi"]
    end

    test "a second start keeps the cookie, so it cannot lock rpc out of the node already running", ctx do
      {%{"COOKIE" => cookie}, _out, 0} = source(ctx, "daemon", [])
      {%{"COOKIE" => ^cookie}, _out, 0} = source(ctx, "start", [])
      assert {%{"COOKIE" => ^cookie}, _out, 0} = source(ctx, "stop", [])
    end

    test "two node names under one user keep two cookies, neither replacing the other", ctx do
      {%{"COOKIE" => one}, _out, 0} = source(ctx, "start", RELEASE_NODE: "malachi@a")
      {%{"COOKIE" => two}, _out, 0} = source(ctx, "start", RELEASE_NODE: "malachi@b")
      refute one == two

      assert Enum.sort(File.ls!(ctx.cookies)) ==
               ["COOKIE-malachi@a", "COOKIE-malachi@b", "home-malachi@a", "home-malachi@b"]

      assert {%{"COOKIE" => ^one}, _out, 0} = source(ctx, "rpc", RELEASE_NODE: "malachi@a")
      assert {%{"COOKIE" => ^two}, _out, 0} = source(ctx, "rpc", RELEASE_NODE: "malachi@b")
    end

    test "a node name with a path in it cannot leave the cookie directory", ctx do
      {_exported, _out, 0} = source(ctx, "start", RELEASE_NODE: "../../evil")
      assert Enum.sort(File.ls!(ctx.cookies)) == ["COOKIE-.._.._evil", "home-.._.._evil"]
      refute File.exists?(Path.join(ctx.root, "evil"))
    end

    test "a cookie file that holds no cookie this hook wrote is replaced on start", ctx do
      File.mkdir_p!(ctx.cookies)
      File.chmod!(ctx.cookies, 0o700)
      file = Path.join(ctx.cookies, "COOKIE-malachi")
      File.write!(file, "short")
      File.chmod!(file, 0o600)

      {%{"COOKIE" => cookie}, _out, 0} = source(ctx, "start", [])
      assert cookie =~ ~r/\A[0-9a-f]{64}\z/
      assert File.read!(file) == cookie
    end

    test "the kept cookie wins over releases/COOKIE for every command that reaches the node", ctx do
      File.mkdir_p!(Path.join(ctx.root, "releases"))
      File.write!(Path.join([ctx.root, "releases", "COOKIE"]), "BAKED")
      {%{"COOKIE" => cookie}, _out, 0} = source(ctx, "start", [])

      for command <- ~w(rpc remote stop pid restart eval) do
        assert {%{"COOKIE" => ^cookie}, _out, 0} = source(ctx, command, [])
      end
    end

    test "eval reaches the running node with the cookie start kept", ctx do
      {%{"COOKIE" => cookie}, _out, 0} = source(ctx, "daemon", [])
      assert {%{"COOKIE" => ^cookie}, _out, 0} = source(ctx, "eval", [])
    end

    test "a kept cookie that went missing is named, not replaced by releases/COOKIE", ctx do
      File.mkdir_p!(Path.join(ctx.root, "releases"))
      File.write!(Path.join([ctx.root, "releases", "COOKIE"]), "BAKED")
      {_exported, _out, 0} = source(ctx, "start", [])
      File.rm!(Path.join(ctx.cookies, "COOKIE-malachi"))

      {_exported, out, 78} = source(ctx, "stop", [])
      assert out =~ "no cookie of a running node at #{ctx.cookies}/COOKIE-malachi"
      assert out =~ "MALACHI_COOKIE_DIR or TMPDIR"
    end

    test "stop reaches a node a release with a baked cookie started, through releases/COOKIE", ctx do
      File.mkdir_p!(Path.join(ctx.root, "releases"))
      File.write!(Path.join([ctx.root, "releases", "COOKIE"]), "BAKED")

      # twice: the first command leaves nothing that makes the second look for a node of this hook's
      for command <- ~w(rpc stop) do
        assert {%{"COOKIE" => "BAKED"}, _out, 0} = source(ctx, command, [])
      end
    end

    test "rpc, remote and stop reach the running node with the cookie start wrote", ctx do
      {%{"COOKIE" => cookie}, _out, 0} = source(ctx, "start", [])

      for command <- ~w(rpc remote stop pid restart) do
        assert {%{"COOKIE" => ^cookie}, _out, 0} = source(ctx, command, [])
      end
    end

    test "rpc with no running node's cookie refuses with the startup refusal's status, saying where it looked", ctx do
      {_exported, out, 78} = source(ctx, "rpc", [])
      assert out =~ "no cookie of a running node at #{ctx.cookies}/COOKIE-malachi"
    end

    test "a cookie file another user could read, or a link, is refused", ctx do
      {_exported, _out, 0} = source(ctx, "start", [])
      file = Path.join(ctx.cookies, "COOKIE-malachi")

      File.chmod!(file, 0o644)
      assert {_e, _o, 78} = source(ctx, "rpc", [])

      File.chmod!(file, 0o600)
      File.rename!(file, file <> ".real")
      File.ln_s!(file <> ".real", file)
      assert {_e, _o, 78} = source(ctx, "rpc", [])
    end

    test "a cookie directory others can enter is refused on start, and nothing is written in it", ctx do
      File.mkdir_p!(ctx.cookies)
      File.chmod!(ctx.cookies, 0o755)
      {_exported, out, 78} = source(ctx, "start", [])
      assert out =~ "is not a directory of this user's own with mode 700"
      assert File.ls!(ctx.cookies) == []
    end

    test "a cookie directory that is a link is refused on start", ctx do
      target = Path.join(ctx.root, "elsewhere")
      File.mkdir_p!(target)
      File.chmod!(target, 0o700)
      File.ln_s!(target, ctx.cookies)
      assert {_e, _o, 78} = source(ctx, "start", [])
      assert File.ls!(target) == []
    end

    test "eval and version with no running node need no cookie and write nothing", ctx do
      for command <- ~w(eval version) do
        assert {%{"COOKIE" => "", "HOME" => home, "VAR" => ""}, _out, 0} = source(ctx, command, [])
        assert home == ctx.user_home
        refute File.exists?(ctx.cookies)
      end
    end

    test "a RELEASE_COOKIE given is the one handed over, and is not kept as the node's own", ctx do
      assert {%{"COOKIE" => @cookie}, _out, 0} = source(ctx, "start", RELEASE_COOKIE: @cookie)
      assert File.ls!(ctx.cookies) == ["home-malachi"]
    end

    test "the command stays in $1 for bin/malachi after the hook", ctx do
      assert {%{"ARG1" => "start"}, _out, 0} = source(ctx, "start", MALACHI_DIST_INTERFACE: "10.0.0.5")
    end
  end

  describe "the cookie handed to the VM" do
    @reaching ~w(start start_iex daemon daemon_iex rpc remote stop restart pid)

    test "is in a private file under HOME, and in no variable, for every command that starts or reaches a node", ctx do
      for command <- @reaching do
        {exported, out, 0} = source(ctx, command, RELEASE_COOKIE: @cookie)
        assert %{"COOKIE" => @cookie, "VAR" => "", "HOME" => home} = exported
        assert home == Path.join(ctx.cookies, "home-malachi")
        assert mode(home) == 0o700
        assert mode(Path.join(home, ".erlang.cookie")) == 0o600
        # nothing half written is left behind
        assert File.ls!(home) == [".erlang.cookie"]
        # the only time it is printed is this test reading it back
        assert length(String.split(out, @cookie)) == 2
      end
    end

    test "is the one Erlang reads: a VM started with that HOME runs on it", ctx do
      {%{"HOME" => home}, _out, 0} = source(ctx, "start", RELEASE_COOKIE: @cookie)
      name = "hook_#{System.unique_integer([:positive])}"
      print = "io:format(\"~s\", [erlang:get_cookie()]), halt()."

      assert {@cookie, 0} =
               System.cmd("erl", ["-noshell", "-sname", name, "-eval", print],
                 env: [{"HOME", home}, {"ERL_FLAGS", nil}]
               )
    end

    test "a new cookie replaces the one an earlier start left", ctx do
      {_exported, _out, 0} = source(ctx, "start", RELEASE_COOKIE: @cookie)
      other = String.duplicate("d", 32)
      assert {%{"COOKIE" => ^other}, _out, 0} = source(ctx, "start", RELEASE_COOKIE: other)
    end

    test "IEx still looks for .iex.exs where the user's own HOME is, unless IEX_HOME says otherwise", ctx do
      {%{"IEX" => iex}, _out, 0} = source(ctx, "remote", RELEASE_COOKIE: @cookie)
      assert iex == ctx.user_home
      assert {%{"IEX" => "/mine"}, _out, 0} = source(ctx, "remote", RELEASE_COOKIE: @cookie, IEX_HOME: "/mine")
    end

    test "a relative MALACHI_COOKIE_DIR still gives the VM an absolute HOME", ctx do
      relative = Path.relative_to_cwd(ctx.cookies)
      assert Path.type(relative) == :relative
      {%{"HOME" => home}, _out, 0} = source(ctx, "start", RELEASE_COOKIE: @cookie, MALACHI_COOKIE_DIR: relative)
      assert home == Path.join(ctx.cookies, "home-malachi")
    end

    test "a directory under a setgid one, as a Kubernetes volume with fsGroup is, is made private all the same", ctx do
      parent = Path.join(ctx.root, "volume")
      File.mkdir_p!(parent)
      File.chmod!(parent, 0o2777)
      cookies = Path.join(parent, "cookies")

      for _twice <- 1..2 do
        assert {%{"COOKIE" => @cookie}, _out, 0} =
                 source(ctx, "start", RELEASE_COOKIE: @cookie, MALACHI_COOKIE_DIR: cookies)
      end
    end

    test "a home someone else could enter, or a link, is refused, and nothing is written in it", ctx do
      home = Path.join(ctx.cookies, "home-malachi")
      File.mkdir_p!(home)
      File.chmod!(ctx.cookies, 0o700)
      File.chmod!(home, 0o755)
      {_exported, out, 78} = source(ctx, "start", RELEASE_COOKIE: @cookie)
      assert out =~ "#{home} is not a directory of this user's own with mode 700"
      refute out =~ @cookie
      assert File.ls!(home) == []

      File.rmdir!(home)
      target = Path.join(ctx.root, "elsewhere")
      File.mkdir_p!(target)
      File.chmod!(target, 0o700)
      File.ln_s!(target, home)
      assert {_exported, _out, 78} = source(ctx, "start", RELEASE_COOKIE: @cookie)
      assert File.ls!(target) == []
    end

    test "with nowhere to write it the command refuses and says what to set, and eval still runs", ctx do
      # under a file, where no user can make a directory, root included
      blocked = Path.join(ctx.envsh, "cookies")
      {_exported, out, 78} = source(ctx, "start", RELEASE_COOKIE: @cookie, MALACHI_COOKIE_DIR: blocked)
      assert out =~ "cannot create the cookie directory #{blocked}: set MALACHI_COOKIE_DIR"
      refute out =~ @cookie

      for command <- ~w(eval version) do
        assert {%{"VAR" => ""}, _out, 0} =
                 source(ctx, command, RELEASE_COOKIE: @cookie, MALACHI_COOKIE_DIR: blocked)
      end
    end

    test "a cookie Erlang would refuse to read is refused here, by name", ctx do
      for bad <- [String.duplicate("a", 20) <> "é", String.duplicate("a", 20) <> "\tb"] do
        {_exported, out, 78} = source(ctx, "start", RELEASE_COOKIE: bad)
        assert out =~ "RELEASE_COOKIE has a character other than printable ASCII"
        refute out =~ bad
      end
    end
  end

  describe "the cookie from the variable or from a file, the rules of every other secret" do
    # Through env(1): a port drops a variable whose value is empty, so System.cmd/3 cannot pass one.
    defp source_blanks(ctx, pairs) do
      script = ~S|. "$0"; cat "$HOME/.erlang.cookie"|
      base = [{"RELEASE_ROOT", ctx.root}, {"MALACHI_COOKIE_DIR", ctx.cookies}, {"RELEASE_COMMAND", "start"}]
      vars = for {k, v} <- base ++ pairs, do: "#{k}=#{v}"
      unset = Enum.flat_map(@vars -- ["TMPDIR"], &["-u", &1])
      System.cmd("env", unset ++ vars ++ ["sh", "-c", script, ctx.envsh], stderr_to_stdout: true)
    end

    for %{name: name} <- SecretCases.all() do
      test "#{name}", ctx do
        secret_case = SecretCases.named(unquote(name))

        case {secret_case.expect, source_blanks(ctx, SecretCases.env(secret_case, "RELEASE_COOKIE", ctx.root))} do
          # a single node draws one of its own
          {{:ok, nil}, {out, 0}} ->
            assert out =~ ~r/\A[0-9a-f]{64}\z/

          {{:ok, secret}, {out, 0}} ->
            assert out == secret

          {{:error, part}, {out, 78}} ->
            assert out =~ part
            assert out =~ "RELEASE_COOKIE_FILE"
            refute out =~ "c0ffee"
        end
      end
    end

    test "a clustered node judges the one in the file as it judges the variable's", ctx do
      file = Path.join(ctx.root, "cookie")
      env = [MALACHI_CLUSTER_STRATEGY: "epmd", MALACHI_DIST_TLS: "false", RELEASE_COOKIE_FILE: file]
      File.write!(file, @cookie <> "\n")
      assert {%{"COOKIE" => @cookie, "VAR" => ""}, _out, 0} = source(ctx, "start", env)

      File.write!(file, "short\n")
      {_exported, out, 78} = source(ctx, "start", env)
      assert out =~ "shorter than 20 bytes"
    end
  end

  describe "a clustered node" do
    @tls [MALACHI_CLUSTER_STRATEGY: "epmd", MALACHI_DIST_TLS: "true", RELEASE_COOKIE: @cookie]

    test "with its own cookie over verified TLS starts, with inet_tls and the options file", ctx do
      conf = verified_conf(ctx)
      {%{"OPTS" => opts, "COOKIE" => @cookie}, _out, 0} = source(ctx, "start", @tls ++ [MALACHI_DIST_TLS_OPTFILE: conf])
      assert opts =~ "-proto_dist inet_tls -ssl_dist_optfile #{conf}"
      assert File.ls!(ctx.cookies) == ["home-malachi"]
    end

    # heart runs the launcher again from the environment of the node, which the hook has already added to.
    test "started again from its own environment, as heart does, gets the same VM options", ctx do
      cookie = Path.join(ctx.root, "cookie")
      File.write!(cookie, @cookie)

      env =
        Map.merge(Map.new(@vars, &{&1, nil}), %{
          "MALACHI_COOKIE_DIR" => ctx.cookies,
          "RELEASE_ROOT" => ctx.root,
          "HOME" => ctx.user_home,
          "RELEASE_COMMAND" => "daemon",
          "RELEASE_COOKIE_FILE" => cookie,
          "MALACHI_CLUSTER_STRATEGY" => "epmd",
          "MALACHI_DIST_TLS" => "true",
          "MALACHI_DIST_TLS_OPTFILE" => verified_conf(ctx),
          "MALACHI_DIST_INTERFACE" => "10.0.0.5"
        })

      # each boot is a child of the one before; `change` is what somebody does to the environment between two of them
      boots = fn given, change ->
        boot = ~S|. "$0"; echo "OPTS=$ELIXIR_ERL_OPTIONS"; |
        script = boot <> change <> ~S| sh -c '| <> boot <> ~S| sh -c "$1" "$0"' "$0" '| <> boot <> "'"
        env = Map.put(env, "ELIXIR_ERL_OPTIONS", given)
        {out, 0} = System.cmd("sh", ["-c", script, ctx.envsh], env: env, stderr_to_stdout: true)
        for "OPTS=" <> opts <- String.split(out, "\n"), do: opts
      end

      for given <- [nil, "", "-heart +S 2"] do
        assert [first, first, first] = boots.(given, "")
        assert first =~ (given || "")

        for flag <- ["-ssl_dist_optfile", "inet_dist_use_interface", "+zdbbl"],
            do: assert(length(String.split(first, flag)) == 2)
      end

      # what somebody else set since is theirs, and is kept
      assert [_first, second, second] = boots.("+P 262144", "export ELIXIR_ERL_OPTIONS=+S\\ 4;")
      assert second =~ "+S 4"
      refute second =~ "+P 262144"
      assert length(String.split(second, "-ssl_dist_optfile")) == 2
    end

    test "more than one MALACHI_LOG_NODES makes a node clustered, one does not", ctx do
      {_e, out, 78} = source(ctx, "start", MALACHI_LOG_NODES: "malachi@a,malachi@b")
      assert out =~ "RELEASE_COOKIE is not set"

      assert {_e, _o, 0} = source(ctx, "start", MALACHI_LOG_NODES: "malachi@a")
      assert {_e, _o, 0} = source(ctx, "start", MALACHI_LOG_NODES: "malachi@a,")
    end

    test "without RELEASE_COOKIE refuses, on every command", ctx do
      for command <- ~w(start rpc eval) do
        {_e, out, 78} = source(ctx, command, MALACHI_CLUSTER_STRATEGY: "epmd")
        assert out =~ "this node is clustered and RELEASE_COOKIE is not set"
      end
    end

    test "every committed cookie is refused, and the message never holds it", ctx do
      conf = verified_conf(ctx)

      for cookie <- DistGuard.denylist() do
        env = Keyword.merge(@tls, RELEASE_COOKIE: cookie, MALACHI_DIST_TLS_OPTFILE: conf)
        {_e, out, 78} = source(ctx, "start", env)
        assert out =~ "a value committed to the Malachi repository"
        refute out =~ cookie
      end
    end

    test "a cookie under 20 bytes is refused, and one of 20 passes", ctx do
      conf = verified_conf(ctx)
      short = Keyword.merge(@tls, RELEASE_COOKIE: String.duplicate("a", 19), MALACHI_DIST_TLS_OPTFILE: conf)
      assert {_e, _o, 78} = source(ctx, "start", short)
      enough = Keyword.merge(@tls, RELEASE_COOKIE: String.duplicate("a", 20), MALACHI_DIST_TLS_OPTFILE: conf)
      assert {_e, _o, 0} = source(ctx, "start", enough)
    end

    test "the release's baked cookie is refused when it is given back as RELEASE_COOKIE", ctx do
      File.mkdir_p!(Path.join(ctx.root, "releases"))
      File.write!(Path.join([ctx.root, "releases", "COOKIE"]), @cookie)
      {_e, out, 78} = source(ctx, "start", @tls ++ [MALACHI_DIST_TLS_OPTFILE: verified_conf(ctx)])
      assert out =~ "the cookie baked into the release"
    end

    test "plaintext is refused unless MALACHI_DIST_TLS=false, which warns", ctx do
      {_e, out, 78} = source(ctx, "start", MALACHI_CLUSTER_STRATEGY: "epmd", RELEASE_COOKIE: @cookie)
      assert out =~ "would run in plaintext"

      {%{"OPTS" => opts}, out, 0} =
        source(ctx, "start", MALACHI_CLUSTER_STRATEGY: "epmd", RELEASE_COOKIE: @cookie, MALACHI_DIST_TLS: "false")

      assert out =~ "warning: MALACHI_DIST_TLS=false"
      refute opts =~ "inet_tls"
    end

    for {name, conf} <- [
          {"a server that does not ask for a certificate",
           "[{server, [{verify, verify_peer}, {fail_if_no_peer_cert, false}]},\n {client, [{verify, verify_peer}]}].\n"},
          {"a client that does not verify, a comment naming verify_peer",
           "%% {verify, verify_peer} on both sides\n[{server, [{verify, verify_peer}, {fail_if_no_peer_cert, true}]},\n" <>
             " {client, [{verify, verify_none}]}].\n"},
          {"verify_peer named only in a comment",
           "[{server, [{fail_if_no_peer_cert, true}]}, % {verify, verify_peer}\n {client, []}]. % {verify, verify_peer}\n"}
        ] do
      test "#{name} is refused before the VM starts", ctx do
        path = Path.join(ctx.root, "weak.conf")
        File.write!(path, unquote(conf))
        {_e, out, 78} = source(ctx, "start", @tls ++ [MALACHI_DIST_TLS_OPTFILE: path])
        assert out =~ "does not verify the peers both ways"
      end
    end

    test "a verified options file with a term split over two lines is accepted", ctx do
      path = Path.join(ctx.root, "split.conf")

      File.write!(path, """
      [{server, [{verify,
                  verify_peer}, {fail_if_no_peer_cert,
                                 true}]},
       {client, [{verify, verify_peer}]}].
      """)

      assert {_e, _o, 0} = source(ctx, "start", @tls ++ [MALACHI_DIST_TLS_OPTFILE: path])
    end

    test "a verify_none split over two lines is refused all the same", ctx do
      path = Path.join(ctx.root, "split_none.conf")

      File.write!(path, """
      [{server, [{verify, verify_peer}, {fail_if_no_peer_cert, true}]},
       {client, [{verify, verify_peer}, {verify,
                  verify_none}]}].
      """)

      {_e, out, 78} = source(ctx, "start", @tls ++ [MALACHI_DIST_TLS_OPTFILE: path])
      assert out =~ "does not verify the peers both ways"
    end

    test "a verified options file on one line is accepted", ctx do
      path = Path.join(ctx.root, "one_line.conf")

      File.write!(
        path,
        "[{server,[{verify,verify_peer},{fail_if_no_peer_cert,true}]},{client,[{verify,verify_peer}]}].\n"
      )

      assert {_e, _o, 0} = source(ctx, "start", @tls ++ [MALACHI_DIST_TLS_OPTFILE: path])
    end

    test "an options file that does not verify the peers both ways is refused", ctx do
      conf = Path.join(ctx.root, "weak.conf")
      File.write!(conf, "[{server, [{verify, verify_none}]}, {client, [{verify, verify_peer}]}].\n")
      {_e, out, 78} = source(ctx, "start", @tls ++ [MALACHI_DIST_TLS_OPTFILE: conf])
      assert out =~ "does not verify the peers both ways"
    end
  end

  describe "the transport switch and the interface, in every mode" do
    test "MALACHI_DIST_TLS other than true, false or unset is refused", ctx do
      for value <- ~w(TRUE yes 1 off) do
        {_e, out, 78} = source(ctx, "start", MALACHI_DIST_TLS: value)
        assert out =~ "MALACHI_DIST_TLS must be true, false or unset"
      end
    end

    test "TLS without a readable options file is refused", ctx do
      assert {_e, _o, 78} = source(ctx, "start", MALACHI_DIST_TLS: "true")
      assert {_e, _o, 78} = source(ctx, "start", MALACHI_DIST_TLS: "true", MALACHI_DIST_TLS_OPTFILE: "/nowhere.conf")
    end

    test "MALACHI_DIST_INTERFACE binds epmd and distribution to that address", ctx do
      {exported, _out, 0} = source(ctx, "start", MALACHI_DIST_INTERFACE: "10.0.0.5")
      assert exported["EPMD"] == "10.0.0.5"
      assert exported["OPTS"] =~ "-kernel inet_dist_use_interface {10,0,0,5}"
    end

    test "anything but an IPv4 address is refused as the interface", ctx do
      for bad <- ["10.0.0.256", "10.0.0", "10.0.0.5.6", "::1", "10.0.0.5 -eval x", "a.b.c.d", "010.0.0.0005", "."] do
        {_e, out, 78} = source(ctx, "start", MALACHI_DIST_INTERFACE: bad)
        assert out =~ "MALACHI_DIST_INTERFACE must be an IPv4 address", bad
      end
    end
  end

  describe "the distribution buffer busy limit" do
    test "unset takes the default", ctx do
      {%{"OPTS" => opts}, _out, 0} = source(ctx, "start", RELEASE_COOKIE: @cookie)
      assert opts =~ ~r/\A\+zdbbl #{DistBuffer.default_kb()}\s*\z/
    end

    test "a value in the range is passed to the VM, both ends included", ctx do
      for kb <- [DistBuffer.min_kb(), 32_768, DistBuffer.max_kb()] do
        {%{"OPTS" => opts}, _out, 0} =
          source(ctx, "start", RELEASE_COOKIE: @cookie, MALACHI_DIST_BUF_BUSY_LIMIT_KB: "#{kb}")

        assert opts =~ ~r/\A\+zdbbl #{kb}\s*\z/
      end
    end

    test "anything else is refused, with the range in the message", ctx do
      over = [DistBuffer.min_kb() - 1, DistBuffer.max_kb() + 1] |> Enum.map(&Integer.to_string/1)
      bad = ["0", "8M", "0032768", "-2048", "+2048", "2048.5", "2048 4096", " 2048", String.duplicate("9", 40)]

      for value <- over ++ bad do
        {_e, out, 78} = source(ctx, "start", RELEASE_COOKIE: @cookie, MALACHI_DIST_BUF_BUSY_LIMIT_KB: value)
        assert out =~ "MALACHI_DIST_BUF_BUSY_LIMIT_KB must be a whole number of KB from 1024 to 1048576", value
      end
    end

    # Through env(1): a port drops a variable whose value is empty, so System.cmd/3 cannot pass one.
    test "set to nothing is refused, not read as unset", ctx do
      args = ["MALACHI_DIST_BUF_BUSY_LIMIT_KB=", "sh", "-c", ~S|. "$0"|, ctx.envsh]
      env = [{"RELEASE_COOKIE", @cookie}, {"RELEASE_COMMAND", "start"}]
      {out, 78} = System.cmd("env", args, env: env, stderr_to_stdout: true)
      assert out =~ "MALACHI_DIST_BUF_BUSY_LIMIT_KB must be a whole number"
    end

    test "a value holding shell syntax is refused and never run", ctx do
      marker = Path.join(ctx.root, "ran")

      assert {_e, _o, 78} =
               source(ctx, "start", RELEASE_COOKIE: @cookie, MALACHI_DIST_BUF_BUSY_LIMIT_KB: "$(touch #{marker})")

      refute File.exists?(marker)
    end

    test "the flag comes before the operator's own options, so a +zdbbl there is the last one the VM reads", ctx do
      {%{"OPTS" => opts}, _out, 0} = source(ctx, "start", RELEASE_COOKIE: @cookie, ELIXIR_ERL_OPTIONS: "+zdbbl 4096")
      assert opts == "+zdbbl #{DistBuffer.default_kb()} +zdbbl 4096"
    end
  end

  test "the template takes the denylist and the minimum length from Malachi.Cluster.DistGuard", ctx do
    rendered = File.read!(ctx.envsh)
    assert rendered =~ Enum.join(DistGuard.denylist(), " | ")
    assert rendered =~ "-ge #{DistGuard.min_cookie_bytes()} ]"
  end
end
