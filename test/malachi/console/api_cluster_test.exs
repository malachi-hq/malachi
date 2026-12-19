defmodule Malachi.Console.ApiClusterTest do
  # `GET /api/v1/cluster` and `GET /api/v1/ring/vnodes` on the test node, which runs no membership.
  # `Malachi.Console.ClusterViewTest` covers every shape a cluster can be in, and the multinode suite the
  # fan-out over real peers.
  #
  # async: false. The fan-out options and the sampler are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Cluster.Ring
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.AppChildren
  alias Malachi.Test.RingFixtures

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    Sampler.clear()
    %{token: AccessHelper.account!("cluster_viewer", [], :viewer)}
  end

  defp get(path, token), do: AccessHelper.call(:console, "GET", path, token, [])

  test "a viewer sees this node with what it says about itself", %{token: token} do
    assert %{status: 200, json: body} = get("/api/v1/cluster", token)
    assert body["node"] == Atom.to_string(node())

    if sharded?() do
      assert body["control_plane"] == "sharded"
      assert %{"state" => _, "fence" => _, "vnodes" => _} = body["ring"]
    else
      assert body["control_plane"] == "unsharded"
      assert body["ring"] == nil and body["lease"] == nil
    end

    assert body["unanswered_nodes"] == [] and body["unsupported_nodes"] == []

    assert [%{"name" => name, "status" => "alive", "answered" => true} = self] = body["nodes"]
    assert name == Atom.to_string(node())
    assert is_integer(self["uptime_seconds"])
    assert self["version"] == :malachi |> Application.spec(:vsn) |> List.to_string()
    assert %{"state" => _state} = self["format"]
    assert is_list(self["machine_versions"])

    for version <- self["machine_versions"] do
      assert %{"machine" => _, "member" => _, "effective" => _, "supported" => _, "stuck" => false} = version
    end
  end

  test "a node that does not answer is named, and listed without its facts", %{token: token} do
    Application.put_env(:malachi, :console_fanout,
      nodes: [node()],
      rpc: fn _node, _module, _function, _args, _timeout -> exit(:noconnection) end
    )

    on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)

    assert %{status: 200, json: body} = get("/api/v1/cluster", token)
    assert body["unanswered_nodes"] == [Atom.to_string(node())]
    assert [%{"answered" => false, "unanswered" => true, "uptime_seconds" => nil}] = body["nodes"]
  end

  # sharded when this node's ring has a topology (every clustered node runs the ring store)
  defp sharded? do
    case Samples.replicated(Malachi.LogRing) do
      {:ok, %{value: %Ring{topology: topology}}} -> topology != nil
      _none -> false
    end
  end

  # Every vnode of the listing, walked one page at a time, and the last page's body.
  defp walk_vnodes(token, query \\ "page_size=1", acc \\ []) do
    assert %{status: 200, json: body} = get("/api/v1/ring/vnodes?" <> query, token)
    acc = acc ++ body["vnodes"]

    case body["next_page_token"] do
      "" -> {acc, body}
      next -> walk_vnodes(token, "page_size=1&page_token=" <> next, acc)
    end
  end

  test "the vnodes of a sharded ring are paged in token order, each with its seed and its mark", %{token: token} do
    # registered first so it runs last: the ring this test seeded must not stay sampled
    on_exit(fn -> Sampler.clear() end)
    AppChildren.borrow_ring()

    AppChildren.start_ring!(
      RingFixtures.topology([{:vn_late, 600, [:b@h]}, {:vn_early, 100, [:a@h, :b@h]}], formed: [:vn_late])
    )

    Sampler.clear()

    {vnodes, last} = walk_vnodes(token)

    # compared whole, so a key added to or left in an entry fails here
    assert vnodes == [
             %{"token" => 100, "vnode" => "vn_early", "seed_nodes" => ["a@h", "b@h"], "formed" => false},
             %{"token" => 600, "vnode" => "vn_late", "seed_nodes" => ["b@h"], "formed" => true}
           ]

    assert %{"control_plane" => "sharded", "complete" => true} = last
    assert last["total"] == %{"count" => 2, "relation" => "eq"}
  end

  test "there are no vnodes to page on an unsharded control plane", %{token: token} do
    assert {[], last} = walk_vnodes(token)
    assert %{"control_plane" => "unsharded", "ring" => nil, "complete" => true} = last
    assert last["total"] == %{"count" => 0, "relation" => "eq"}

    # a token of this listing past the last token resumes after it, and finds nothing
    past = "v1.vnodes.0." <> Base.url_encode64("#{Integer.pow(2, 40)}", padding: false)
    assert %{status: 200, json: %{"vnodes" => []}} = get("/api/v1/ring/vnodes?page_token=" <> b64(past), token)

    for invalid <- ["v1.vnodes.0.x", "v1.vnodes.0." <> b64("x"), "v1.vnodes.0." <> b64("1") <> "." <> b64("2")] do
      assert %{status: 400, json: %{"type" => "errors.http.invalid_request"}} =
               get("/api/v1/ring/vnodes?page_token=" <> b64(invalid), token),
             invalid
    end
  end

  defp b64(text), do: Base.url_encode64(text, padding: false)

  test "both take a viewer", %{token: _token} do
    wire_only = AccessHelper.account!("cluster_wire_only", [:produce], nil)

    for path <- ["/api/v1/cluster", "/api/v1/ring/vnodes"] do
      assert %{status: 401} = get(path, nil)
      assert %{status: 403} = get(path, wire_only)
    end
  end
end
