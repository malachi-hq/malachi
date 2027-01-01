defmodule ClusterDistLibTest do
  # The Docker cluster harnesses' Erlang distribution (#385): scripts/cluster_dist_lib.sh gives every run its own
  # cookie and TLS certificates, and the compose files take both from it, holding neither themselves.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.DistBuffer

  @moduletag :tmp_dir

  @root Path.expand("../..", __DIR__)
  # What each compose file takes from the run. The release image reads its cookie from a file, the benchmark image from
  # its environment.
  @need_vars %{
    "docker-compose.cluster.yml" => ~w(MALACHI_COOKIE MALACHI_DIST_TLS MALACHI_DIST_DIR),
    "docker-compose.cluster-durable.yml" => ~w(MALACHI_SECRETS_DIR MALACHI_DIST_TLS MALACHI_DIST_DIR)
  }

  # Sources the lib from the repository root, runs cluster_dist_setup on `dir`, and prints what it exported.
  defp setup_in(dir, env \\ []) do
    script = ~S"""
    . scripts/cluster_dist_lib.sh
    cluster_dist_setup "$1" || exit $?
    printf 'COOKIE=%s\nTLS=%s\nOPTS=%s\nDIR=%s\nWIRE=%s\n' "$MALACHI_COOKIE" "$MALACHI_DIST_TLS" "$MALACHI_DIST_ERL_OPTIONS" "$MALACHI_DIST_DIR" "${MALACHI_WIRE_DIR:-}"
    """

    {out, status} = System.cmd("bash", ["-c", script, "bash", dir], cd: @root, env: env, stderr_to_stdout: true)

    vars =
      for line <- String.split(out, "\n"), [_, k, v] <- [Regex.run(~r/\A([A-Z]+)=(.*)\z/, line)], into: %{}, do: {k, v}

    {vars, out, status}
  end

  defp mode(path), do: Bitwise.band(File.stat!(path).mode, 0o777)

  describe "cluster_dist_setup" do
    test "TLS by default: certificates for the three nodes, a fresh cookie, the options under /dist", %{tmp_dir: tmp} do
      dir = Path.join(tmp, "dist")
      {vars, _out, 0} = setup_in(dir)

      assert vars["TLS"] == "true"

      assert vars["OPTS"] ==
               "+zdbbl #{DistBuffer.default_kb()} -proto_dist inet_tls -ssl_dist_optfile /dist/dist_tls.conf"

      assert vars["DIR"] == dir
      assert vars["COOKIE"] =~ ~r/\A[0-9a-f]{64}\z/

      assert Enum.sort(File.ls!(dir)) == ~w(ca.crt dist_tls.conf node.crt node.key)
      assert File.read!(Path.join(dir, "dist_tls.conf")) =~ ~s("/dist/node.crt")
      # read by the release image's uid 1000; throwaway material in a directory the caller removes
      assert mode(Path.join(dir, "node.key")) == 0o644
      assert mode(dir) == 0o755

      {text, 0} = System.cmd("openssl", ~w(x509 -noout -text -in #{Path.join(dir, "node.crt")}))
      for host <- ~w(malachi1 malachi2 malachi3), do: assert(text =~ "DNS:#{host}")
    end

    test "without DIST_WIRE_DIR no wire certificates are made and none is exported", %{tmp_dir: tmp} do
      {vars, _out, 0} = setup_in(Path.join(tmp, "dist"))
      assert vars["WIRE"] == ""
    end

    test "DIST_WIRE_DIR adds the client protocol's certificates, readable by the node user", %{tmp_dir: tmp} do
      dir = Path.join(tmp, "dist")
      wire = Path.join(tmp, "wire")
      {vars, _out, 0} = setup_in(dir, [{"DIST_WIRE_DIR", wire}])

      assert vars["WIRE"] == wire
      assert Enum.sort(File.ls!(dir)) == ~w(ca.crt dist_tls.conf node.crt node.key)
      assert Enum.sort(File.ls!(wire)) == ~w(ca.crt client.crt client.key server.crt server.key)
      assert mode(wire) == 0o755
      for key <- ~w(server.key client.key), do: assert(mode(Path.join(wire, key)) == 0o644)

      {text, 0} = System.cmd("openssl", ~w(x509 -noout -text -in #{Path.join(wire, "server.crt")}))
      for host <- ~w(malachi1 malachi2 malachi3), do: assert(text =~ "DNS:#{host}")
    end

    test "DIST_WIRE_DIR with plaintext distribution is refused", %{tmp_dir: tmp} do
      {_vars, out, 1} = setup_in(Path.join(tmp, "dist"), [{"DIST_TLS", "0"}, {"DIST_WIRE_DIR", Path.join(tmp, "w")}])
      assert out =~ "DIST_WIRE_DIR needs DIST_TLS=1"
    end

    test "every run gets another cookie", %{tmp_dir: tmp} do
      {%{"COOKIE" => first}, _, 0} = setup_in(Path.join(tmp, "a"))
      {%{"COOKIE" => second}, _, 0} = setup_in(Path.join(tmp, "b"))
      refute first == second
    end

    test "DIST_TLS=0 is the explicit plaintext baseline, with no certificates", %{tmp_dir: tmp} do
      dir = Path.join(tmp, "dist")
      {vars, _out, 0} = setup_in(dir, [{"DIST_TLS", "0"}])
      assert vars["TLS"] == "false"
      assert vars["OPTS"] == "+zdbbl #{DistBuffer.default_kb()}"
      assert vars["COOKIE"] =~ ~r/\A[0-9a-f]{64}\z/
      assert File.ls!(dir) == []
    end

    test "any other DIST_TLS is refused", %{tmp_dir: tmp} do
      {_vars, out, 1} = setup_in(Path.join(tmp, "dist"), [{"DIST_TLS", "yes"}])
      assert out =~ "DIST_TLS must be 1 (TLS distribution) or 0 (plaintext baseline)"
    end

    test "the buffer busy limit's default and range are the ones the release uses" do
      text = File.read!(Path.join(@root, "scripts/cluster_dist_lib.sh"))
      assert text =~ ~r/^CLUSTER_DIST_BUF_DEFAULT_KB=#{DistBuffer.default_kb()}$/m
      assert text =~ ~r/^CLUSTER_DIST_BUF_MIN_KB=#{DistBuffer.min_kb()}$/m
      assert text =~ ~r/^CLUSTER_DIST_BUF_MAX_KB=#{DistBuffer.max_kb()}$/m
    end

    test "MALACHI_DIST_BUF_BUSY_LIMIT_KB sets the limit over TLS and in plaintext", %{tmp_dir: tmp} do
      for {tls, i} <- Enum.with_index(["1", "0"]), kb <- [DistBuffer.min_kb(), DistBuffer.max_kb()] do
        env = [{"DIST_TLS", tls}, {"MALACHI_DIST_BUF_BUSY_LIMIT_KB", "#{kb}"}]
        {vars, _out, 0} = setup_in(Path.join(tmp, "dist-#{i}-#{kb}"), env)
        assert vars["OPTS"] =~ ~r/\A\+zdbbl #{kb}( -proto_dist|\z)/
      end
    end

    test "a buffer busy limit the release would refuse is refused before anything is written", %{tmp_dir: tmp} do
      dir = Path.join(tmp, "dist")

      for bad <- ["0", "8M", "0032768", "1023", "1048577", String.duplicate("9", 40)] do
        {_vars, out, 1} = setup_in(dir, [{"MALACHI_DIST_BUF_BUSY_LIMIT_KB", bad}])
        assert out =~ "MALACHI_DIST_BUF_BUSY_LIMIT_KB must be a whole number of KB from 1024 to 1048576", bad
        refute File.exists?(dir)
      end
    end

    # Through env(1): a port drops a variable whose value is empty, so System.cmd/3 cannot pass one.
    test "a buffer busy limit set to nothing is refused, not read as unset", %{tmp_dir: tmp} do
      script = ~S|. scripts/cluster_dist_lib.sh; cluster_dist_setup "$0"|
      args = ["MALACHI_DIST_BUF_BUSY_LIMIT_KB=", "bash", "-c", script, Path.join(tmp, "dist")]
      {out, 1} = System.cmd("env", args, cd: @root, stderr_to_stdout: true)
      assert out =~ "MALACHI_DIST_BUF_BUSY_LIMIT_KB must be a whole number"
    end

    test "no directory is refused", _ctx do
      {_vars, out, 1} = setup_in("")
      assert out =~ "no directory given"
    end
  end

  describe "cluster_secrets_setup" do
    # Both setups in one shell, as an operator runs them, and what is left: {vars, output, status}.
    defp secrets_in(tmp, env \\ []) do
      script = ~S"""
      . scripts/cluster_dist_lib.sh
      DIST_TLS=0 cluster_dist_setup "$1/dist" && cluster_secrets_setup "$1/secrets" || exit $?
      printf 'COOKIE=%s\nSECRETS=%s\n' "$MALACHI_COOKIE" "$MALACHI_SECRETS_DIR"
      """

      {out, status} = System.cmd("bash", ["-c", script, "bash", tmp], cd: @root, env: env, stderr_to_stdout: true)
      vars = for [_, k, v] <- Regex.scan(~r/^([A-Z]+)=(.*)$/m, out), into: %{}, do: {k, v}
      {vars, out, status}
    end

    defp secret(tmp, name), do: tmp |> Path.join("secrets/files/#{name}") |> File.read!()

    test "writes the cookie and a random password for each user, behind a directory of this user's own", %{tmp_dir: tmp} do
      {vars, _out, 0} = secrets_in(tmp)
      files = Path.join(tmp, "secrets/files")
      assert vars["SECRETS"] == files
      assert Enum.sort(File.ls!(files)) == ~w(admin-pass app-pass consumer-pass cookie producer-pass)
      assert secret(tmp, "cookie") == vars["COOKIE"] <> "\n"

      passwords = for user <- ~w(admin producer consumer app), do: secret(tmp, "#{user}-pass")
      assert Enum.all?(passwords, &(&1 =~ ~r/\A[0-9a-f]{32}\n\z/))
      assert Enum.uniq(passwords) == passwords

      assert mode(Path.join(tmp, "secrets")) == 0o700
      # the node reads them as uid 1000, through a mount that starts here
      assert mode(files) == 0o755
      for file <- File.ls!(files), do: assert(mode(Path.join(files, file)) == 0o644)
    end

    test "a password given is the one written", %{tmp_dir: tmp} do
      {_vars, out, 0} = secrets_in(tmp, [{"MALACHI_ADMIN_PASS", "given for the admin"}])
      assert secret(tmp, "admin-pass") == "given for the admin\n"
      refute out =~ "given for the admin"
    end

    test "a second setup keeps every file, and the cookie in the environment follows its file", %{tmp_dir: tmp} do
      {%{"COOKIE" => cookie}, _out, 0} = secrets_in(tmp)
      files = Path.join(tmp, "secrets/files")
      before = for file <- File.ls!(files), do: {file, File.read!(Path.join(files, file))}

      {%{"COOKIE" => ^cookie}, _out, 0} = secrets_in(tmp, [{"MALACHI_ADMIN_PASS", "another"}])
      assert before == for(file <- File.ls!(files), do: {file, File.read!(Path.join(files, file))})
    end

    test "without cluster_dist_setup, or a directory, it refuses" do
      script = ~S|. scripts/cluster_dist_lib.sh; cluster_secrets_setup "$0"|
      env = [{"MALACHI_COOKIE", nil}]
      {out, 1} = System.cmd("bash", ["-c", script, "/nowhere"], cd: @root, env: env, stderr_to_stdout: true)
      assert out =~ "run cluster_dist_setup first"
      {out, 1} = System.cmd("bash", ["-c", script, ""], cd: @root, env: env, stderr_to_stdout: true)
      assert out =~ "no directory given"
    end
  end

  describe "the compose files" do
    for file <- ~w(docker-compose.cluster.yml docker-compose.cluster-durable.yml) do
      test "#{file} takes the cookie and the transport from the run, and mounts the certificates on every node" do
        text = File.read!(Path.join(@root, unquote(file)))

        for var <- @need_vars[unquote(file)],
            do: assert(text =~ "${#{var}:?", "#{unquote(file)} does not require #{var}")

        mounts = Regex.scan(~r|"\$\{MALACHI_DIST_DIR:\?[^}]*\}:/dist:ro"|, text)
        assert length(mounts) == 3, "#{unquote(file)} mounts /dist on #{length(mounts)} nodes, not 3"
      end
    end

    for file <- ~w(docker-compose.cluster-durable.yml docker-compose.pentest.yml) do
      test "#{file} gives its nodes every secret in a file, and none in a variable" do
        text = File.read!(Path.join(@root, unquote(file)))

        [_, node_env] =
          Regex.run(~r/environment: &malachi-env\n(.*?)^  restart:|^x-node-env: &node-env\n(.*?)^x-node:/ms, text)
          |> Enum.reject(&(&1 == ""))

        for {var, name} <- [
              {"RELEASE_COOKIE", "cookie"}
              | for(u <- ~w(admin producer consumer app), do: {"MALACHI_#{String.upcase(u)}_PASS", u <> "-pass"})
            ] do
          assert node_env =~ ~r|^ +#{var}_FILE: /run/secrets/#{name}$|m
          refute node_env =~ ~r|^ +#{var}:|m
        end

        assert length(Regex.scan(~r|"\$\{MALACHI_SECRETS_DIR:\?[^}]*\}:/run/secrets:ro"|, text)) == 3
      end
    end

    test "the benchmark cluster starts its nodes with the run's cookie and distribution options" do
      text = File.read!(Path.join(@root, "docker-compose.cluster.yml"))
      assert text =~ ~s(exec elixir --sname malachi --cookie \\"$$MALACHI_COOKIE\\" -S mix run --no-halt)
      assert text =~ ~s(ELIXIR_ERL_OPTIONS: "${MALACHI_DIST_ERL_OPTIONS?)
    end

    test "the load generator service mounts no certificate: it speaks the client protocol, not distribution" do
      text = File.read!(Path.join(@root, "docker-compose.cluster.yml"))
      [_, loadtest] = String.split(text, ~r/^  loadtest:\n/m, parts: 2)
      [service | _] = String.split(loadtest, ~r/^\S/m, parts: 2)
      refute service =~ "/dist"
    end

    test "the durable cluster runs TLS distribution with the options file the run mounts" do
      text = File.read!(Path.join(@root, "docker-compose.cluster-durable.yml"))
      assert text =~ "MALACHI_DIST_TLS_OPTFILE: /dist/dist_tls.conf"
    end
  end
end
