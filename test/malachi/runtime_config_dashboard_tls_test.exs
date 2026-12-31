defmodule Malachi.RuntimeConfigDashboardTlsTest do
  # What MALACHI_DASHBOARD_TLS and the node's own TLS come to, and that the Kubernetes example, evaluated as a
  # production node evaluates it, serves both ports over TLS. The environment is process-global: not async.
  use ExUnit.Case, async: false

  alias Malachi.I18n
  alias Malachi.TLSValidator

  @runtime Path.expand("../../config/runtime.exs", __DIR__)
  @manifest Path.expand("../../deploy/kubernetes/malachi.yaml", __DIR__)
  @vars ~w(MALACHI_DASHBOARD_TLS MALACHI_REQUIRE_TLS MALACHI_ENABLE_TLS MALACHI_CONFIG_ENV MALACHI_TLS_CERTFILE
           MALACHI_TLS_KEYFILE)
  @keys [:enable_tls, :require_tls, :dashboard_tls, :tls_certfile, :tls_keyfile]

  setup do
    previous = for var <- @vars, do: {var, System.get_env(var)}
    settings = for key <- @keys, do: {key, Application.fetch_env(:malachi, key)}

    on_exit(fn ->
      for {var, value} <- previous, do: if(value, do: System.put_env(var, value), else: System.delete_env(var))

      for {key, setting} <- settings do
        case setting do
          {:ok, value} -> Application.put_env(:malachi, key, value)
          :error -> Application.delete_env(:malachi, key)
        end
      end
    end)
  end

  defp settings(env) do
    for var <- @vars, do: System.delete_env(var)
    System.put_env(env)
    @runtime |> Config.Reader.read!(env: :prod, target: :host) |> Keyword.fetch!(:malachi) |> Keyword.take(@keys)
  end

  test "the console follows the node, unless it is told not to" do
    assert settings(%{})[:dashboard_tls]
    refute settings(%{"MALACHI_REQUIRE_TLS" => "false"})[:dashboard_tls]

    opted_out = settings(%{"MALACHI_DASHBOARD_TLS" => "false"})
    assert opted_out[:enable_tls]
    refute opted_out[:dashboard_tls]
  end

  test "asking for it on a node without TLS, or in other words than true and false, stops the boot" do
    assert_raise RuntimeError, ~r/needs the node's own TLS/, fn ->
      settings(%{"MALACHI_DASHBOARD_TLS" => "true", "MALACHI_REQUIRE_TLS" => "false"})
    end

    assert_raise RuntimeError, ~r/invalid MALACHI_DASHBOARD_TLS "off"/, fn ->
      settings(%{"MALACHI_DASHBOARD_TLS" => "off"})
    end
  end

  describe "the Kubernetes example" do
    setup do
      text = File.read!(@manifest)

      env =
        for var <- @vars, [_, value] <- [Regex.run(~r/- name: #{var}\n\s+value: "?([^"\n]+)/, text)], into: %{} do
          {var, value}
        end

      %{text: text, env: env}
    end

    defp validate(settings) do
      for {key, value} <- settings, do: Application.put_env(:malachi, key, value)
      TLSValidator.validate!(:prod)
    end

    test "serves both ports with the certificate of its Secret, and would not start without one", ctx do
      settings = settings(ctx.env)
      assert settings[:enable_tls] and settings[:dashboard_tls]
      assert settings[:tls_certfile] == "/etc/malachi/tls/tls.crt"
      assert settings[:tls_keyfile] == "/etc/malachi/tls/tls.key"
      assert ctx.text =~ ~r|- name: tls\n\s+mountPath: /etc/malachi/tls\n|
      assert ctx.text =~ ~r|- name: tls\n\s+secret:\n\s+secretName: malachi-tls\n\s+defaultMode: 0440|
      assert ctx.text =~ ~r|name: malachi-tls\ntype: kubernetes.io/tls\nstringData:\n  tls.crt: .*\n  tls.key: |

      # past "not configured": what is missing here is the mounted file
      not_found = I18n.t(:tls_cert_file_not_found, path: "/etc/malachi/tls/tls.crt")
      assert_raise RuntimeError, not_found, fn -> validate(settings) end

      without = ctx.env |> Map.drop(["MALACHI_TLS_CERTFILE", "MALACHI_TLS_KEYFILE"]) |> settings()
      assert_raise RuntimeError, I18n.t(:tls_cert_not_configured), fn -> validate(without) end
    end

    test "probes over HTTPS", ctx do
      probes = Regex.scan(~r/(\w+)Probe:\n\s+httpGet:\n\s+path: \S+\n\s+port: 4041\n\s+scheme: (\w+)/, ctx.text)
      assert [[_, "readiness", "HTTPS"], [_, "liveness", "HTTPS"]] = probes
      assert length(Regex.scan(~r/httpGet:/, ctx.text)) == 2
    end
  end

  test "the image's own probe tries HTTP and then HTTPS, on this machine's IPv4 address" do
    dockerfile = File.read!(Path.expand("../../Dockerfile", __DIR__))

    assert dockerfile =~
             "CMD wget -q -O /dev/null http://127.0.0.1:4041/health || " <>
               "wget -q --no-check-certificate -O /dev/null https://127.0.0.1:4041/health || exit 1"
  end
end
