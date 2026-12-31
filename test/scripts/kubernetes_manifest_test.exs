defmodule KubernetesManifestTest do
  # The Kubernetes example's Erlang distribution (#385): TLS between the pods, epmd and distribution bound to the pod
  # IP, only the Malachi pods allowed to reach those two ports, and a cookie placeholder the nodes refuse. Read as
  # text, as the workflow tests are; there is no YAML parser among the test dependencies.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.DistGuard
  alias Malachi.Test.DistOptions

  @manifest Path.expand("../../deploy/kubernetes/malachi.yaml", __DIR__)

  setup_all do
    docs = @manifest |> File.read!() |> String.split(~r/^---$/m)
    {:ok, docs: docs, text: File.read!(@manifest)}
  end

  defp doc(docs, kind, name) do
    Enum.find(docs, &(&1 =~ ~r/^kind: #{kind}$/m and &1 =~ ~r/^  name: #{name}$/m)) ||
      flunk("no #{kind} #{name} in the manifest")
  end

  test "the pods run TLS distribution with the options file of the mounted secret", %{text: text} do
    assert text =~ ~r/- name: MALACHI_DIST_TLS\n\s+value: "true"/
    assert text =~ ~r{- name: MALACHI_DIST_TLS_OPTFILE\n\s+value: /etc/malachi/dist/dist_tls.conf}
  end

  test "the options file verifies the peers both ways over TLS 1.3 only", %{docs: docs} do
    conf = doc(docs, "Secret", "malachi-dist-tls")
    [_, options] = Regex.run(~r/^  dist_tls\.conf: \|\n(.*?\]\.)$/ms, conf)
    options |> DistOptions.parse() |> DistOptions.assert_options()
  end

  test "epmd and distribution bind to the pod IP", %{text: text} do
    assert text =~ ~r/- name: POD_IP\n\s+valueFrom:\n\s+fieldRef:\n\s+fieldPath: status.podIP/
    assert text =~ ~r/- name: MALACHI_DIST_INTERFACE\n\s+value: \$\(POD_IP\)/
  end

  test "only the Malachi pods reach epmd and the distribution port, only named clients the console, and anyone the broker",
       %{docs: docs} do
    policy = doc(docs, "NetworkPolicy", "malachi-distribution")
    assert policy =~ ~r/podSelector:\n\s+matchLabels:\n\s+app: malachi\n\s+policyTypes:\n\s+- Ingress/

    # one entry of `ingress` each, split where an entry starts
    [_, peers, console, open] = String.split(policy, ~r/^    - (?=from:|ports:)/m)
    ports = fn rule -> Regex.scan(~r/^\s+port: (\d+)$/m, rule, capture: :all_but_first) |> List.flatten() end

    assert peers =~ ~r/from:\n\s+- podSelector:\n\s+matchLabels:\n\s+app: malachi$/m
    assert ports.(peers) == ["4369", "9100"]
    assert console =~ ~r/from:\n\s+- namespaceSelector:\n\s+matchLabels:\n\s+kubernetes\.io\/metadata\.name: /
    assert console =~ ~r/- podSelector:\n\s+matchLabels:\n\s+malachi-console-client: "true"/
    assert ports.(console) == ["4041"]
    refute open =~ "from:"
    assert ports.(open) == ["4040"]
  end

  test "the console has a Service of its own that keeps a client on one pod, and the broker's does not carry it",
       %{docs: docs} do
    console = doc(docs, "Service", "malachi-console")
    assert console =~ ~r/^  sessionAffinity: ClientIP$/m
    assert console =~ ~r/^\s+port: 4041$/m
    refute console =~ "4040"
    refute doc(docs, "Service", "malachi") =~ ~r/port: 4041/
  end

  test "every secret is read from the mounted Secret, and none is in the environment", %{docs: docs, text: text} do
    keys = Regex.scan(~r/^  ([a-z-]+): "/m, doc(docs, "Secret", "malachi-secrets"), capture: :all_but_first)
    assert List.flatten(keys) == ~w(release-cookie admin-pass producer-pass consumer-pass app-pass)

    for [key] <- keys do
      var =
        if key == "release-cookie",
          do: "RELEASE_COOKIE",
          else: "MALACHI_" <> (key |> String.upcase() |> String.replace("-", "_"))

      assert text =~ ~r|- name: #{var}_FILE\n\s+value: /etc/malachi/secrets/#{key}$|m
      refute text =~ ~r/- name: #{var}$/m
    end

    refute text =~ "secretKeyRef"
    assert text =~ ~r|- name: secrets\n\s+mountPath: /etc/malachi/secrets\n\s+readOnly: true|
    # readable by the pod's group and by nobody else
    assert text =~ ~r/- name: secrets\n\s+secret:\n\s+secretName: malachi-secrets\n\s+defaultMode: 0440/
  end

  test "the cookie placeholder is one a clustered node refuses", %{docs: docs} do
    [_, cookie] = Regex.run(~r/release-cookie: "([^"]*)"/, doc(docs, "Secret", "malachi-secrets"))
    assert cookie in DistGuard.denylist()
  end
end
