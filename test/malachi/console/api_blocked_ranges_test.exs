defmodule Malachi.Console.ApiBlockedRangesTest do
  # `GET /api/v1/ranges/blocked` over a seeded metadata sample and stand-ins for the other nodes of the cluster:
  # `:console_fanout` names the alive ones and how each is called. The multinode test covers real nodes.
  #
  # async: false. The sampler and the fan-out settings are the node's.
  use ExUnit.Case, async: false

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Console.BlockedView
  alias Malachi.Console.Page
  alias Malachi.Console.Reads
  alias Malachi.Console.Sampler
  alias Malachi.Console.Samples
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.SamplerHelper
  alias Malachi.Test.TmpDir

  @path "/api/v1/ranges/blocked"
  @a :"a@blocked.test"
  @b :"b@blocked.test"
  @c :"c@blocked.test"
  @d :"d@blocked.test"
  @opened 1_800_000_000_000
  @identity <<1::128>>

  defp ref(node), do: {Malachi.LogReplication, node}

  # `topics`, each with one active segment on `nodes` (the three by default), based at 100, added to `metadata`.
  defp metadata(topics), do: metadata(Metadata.new(), topics, [@a, @b, @c])
  defp metadata(topics, nodes) when is_list(topics), do: metadata(Metadata.new(), topics, nodes)

  defp metadata(%Metadata{} = metadata, topics, nodes) do
    Enum.reduce(topics, metadata, fn topic, acc ->
      {acc, {:ok, root}} = Metadata.apply(acc, {:create_topic, topic, 4})
      command = Metadata.register_command(root, {root, 0}, Enum.map(nodes, &ref/1), 100, :record, @identity)
      {acc, :ok} = Metadata.apply(acc, command, @opened)
      acc
    end)
  end

  defp copy(end_offset, opts \\ []) do
    {:ok, %{end_offset: end_offset, fenced: opts[:fenced] || false, floor: end_offset, identity: @identity}}
  end

  # Only `answers` are alive; each answers its failed copies and where its copies end, or raises what it is given.
  defp cluster!(metadata, answers, failed \\ %{}) do
    test = self()

    rpc = fn
      node, _module, :copy_health, [], _timeout ->
        case Map.get(failed, node, []) do
          # what a healer on that node could not seal; a node from before the listing says nothing about it
          {:healer, ids} -> %{failed: [], damaged: [], blocked: ids}
          ids -> %{failed: ids, damaged: []}
        end

      node, module, :blocked_replica_ends, [blocks], _timeout ->
        send(test, {:asked, node, blocks})

        case Map.fetch!(answers, node) do
          :silent -> :erlang.error({:erpc, :timeout})
          :older -> :erlang.raise(:error, {:exception, :undef, [{module, :blocked_replica_ends, [blocks], []}]}, [])
          ends -> ends
        end
    end

    Application.put_env(:malachi, :console_sample_ms, 600_000)
    Application.put_env(:malachi, :console_fanout, nodes: Map.keys(answers), rpc: rpc)
    Sampler.clear()
    SamplerHelper.seed!(:metadata, metadata)
  end

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)

    on_exit(fn ->
      Application.delete_env(:malachi, :console_sample_ms)
      Application.delete_env(:malachi, :console_fanout)
      Sampler.clear()
    end)

    %{token: AccessHelper.account!("blocked_admin", [], :admin)}
  end

  defp get(path, token), do: AccessHelper.call("GET", path, token, [])
  defp post(path, token), do: AccessHelper.call("POST", path, token, body: %{"offset" => 100})
  defp id(topic), do: {{topic, 0}, 0}

  test "a range with one of three replicas left is listed with what each said", %{token: token} do
    {metadata, :ok} =
      Metadata.apply(metadata(["orders"]), {:commit_offset, "billing", "orders", %{{"orders", 0} => {0, 162}}})

    cluster!(metadata, %{@b => %{id("orders") => copy(150)}})

    assert %{status: 200, json: %{"ranges" => [range]} = body} = get(@path, token)
    assert %{"complete" => true, "total" => %{"count" => 1, "relation" => "eq"}, "stale" => false} = body

    assert %{
             "topic" => "orders",
             "range" => 0,
             "segment" => 0,
             "state" => "blocked",
             "reason" => "primary_dead",
             "start_offset" => 100,
             "answered" => 1,
             "needed" => 2,
             "accept_offset" => 150,
             "acknowledged_loss" => "unknown",
             "records" => %{"count" => 12, "relation" => "gte"},
             "groups_ahead" => %{"count" => 1, "groups" => [%{"group" => "billing", "offset" => 162}]}
           } = range

    assert range["next_offset"] > 150

    assert range["replicas"] == [
             %{"node" => "a@blocked.test", "state" => "down", "end_offset" => nil, "fenced" => nil},
             %{"node" => "b@blocked.test", "state" => "ok", "end_offset" => 150, "fenced" => false},
             %{"node" => "c@blocked.test", "state" => "down", "end_offset" => nil, "fenced" => nil}
           ]

    assert_received {:asked, @b, [[{{Malachi.LogReplication, @b}, [{{{"orders", 0}, 0}, 100}]}]]}
  end

  test "a range that has its majority is not listed", %{token: token} do
    cluster!(metadata(["orders"]), %{@a => %{}, @b => %{}})
    assert %{status: 200, json: %{"ranges" => [], "complete" => true}} = get(@path, token)
  end

  test "a range the healer could not seal is listed although every node counts as alive", %{token: token} do
    hangs = %{id("orders") => copy(150)}
    answers = %{@a => :silent, @b => hangs, @c => :silent}
    cluster!(metadata(["orders", "quiet"]), answers, %{@c => {:healer, [id("orders"), {{"gone", 0}, 0}]}})

    assert %{status: 200, json: %{"ranges" => [range], "total" => %{"count" => 1}}} = get(@path, token)
    assert %{"topic" => "orders", "state" => "blocked", "reason" => "no_answer", "answered" => 1} = range
    assert Enum.map(range["replicas"], & &1["state"]) == ["unanswered", "ok", "unanswered"]
  end

  test "a failed copy blocks a range whose nodes are alive, and says so", %{token: token} do
    answers = %{@a => %{id("orders") => copy(150)}, @b => %{}, @c => %{}}
    cluster!(metadata(["orders"]), answers, %{@b => [id("orders")], @c => [id("orders")]})

    assert %{status: 200, json: %{"ranges" => [range]}} = get(@path, token)
    assert %{"reason" => "copy_failed", "acknowledged_loss" => "none", "records" => %{"count" => 0}} = range
    assert range["next_offset"] == 150
    assert Enum.map(range["replicas"], & &1["state"]) == ["ok", "failed", "failed"]
  end

  test "with every replica gone there is no offset to accept", %{token: token} do
    cluster!(metadata(["orders"]), %{node() => %{}})
    assert %{status: 200, json: %{"ranges" => [range]}} = get(@path, token)
    assert %{"answered" => 0, "accept_offset" => nil, "records" => nil, "acknowledged_loss" => nil} = range
    assert Enum.map(range["replicas"], & &1["state"]) == ["down", "down", "down"]
  end

  test "a copy that already refuses writes shows the range as fenced, and an empty one as empty", %{token: token} do
    cluster!(metadata(["orders"]), %{@b => %{id("orders") => copy(100, fenced: true)}})
    assert %{status: 200, json: %{"ranges" => [%{"state" => "fenced"} = range]}} = get(@path, token)
    assert %{"state" => "empty", "end_offset" => 100, "fenced" => true} = Enum.at(range["replicas"], 1)
  end

  test "each way a node may not answer is told apart, and none counts as a copy", %{token: token} do
    cases = [
      {:silent, "unanswered"},
      {:older, "unsupported"},
      {%{}, "unmeasured"},
      {%{id("orders") => :unmeasured}, "unmeasured"},
      {%{id("orders") => :missing}, "missing"},
      {%{id("orders") => {:error, {:storage, :eio}}}, "failed"},
      {%{id("orders") => {:error, :unknown_call}}, "unsupported"},
      {%{id("orders") => {:error, :declared_holes}}, "unavailable"}
    ]

    for {answer, state} <- cases do
      cluster!(metadata(["orders"]), %{@b => answer})
      assert %{status: 200, json: %{"ranges" => [range]}} = get(@path, token)
      assert %{"state" => ^state, "end_offset" => nil} = Enum.at(range["replicas"], 1)
      assert %{"answered" => 0, "accept_offset" => nil} = range
    end
  end

  test "every page of a block asks about the same copies, whatever its size or position", %{token: token} do
    topics = ["a", "b", "c"]
    cluster!(metadata(topics), %{@b => Map.new(topics, &{id(&1), copy(150)})})
    block = [[{ref(@b), Enum.map(topics, &{id(&1), 100})}]]

    assert %{status: 200, json: first} = get(@path <> "?page_size=2", token)
    assert Enum.map(first["ranges"], & &1["topic"]) == ["a", "b"]
    assert first["total"]["count"] == 3
    assert_received {:asked, @b, ^block}

    next = get(@path <> "?page_size=2&page_token=" <> first["next_page_token"], token)

    assert %{status: 200, json: %{"ranges" => [%{"topic" => "c", "replicas" => replicas}], "next_page_token" => ""}} =
             next

    assert %{"state" => "ok", "end_offset" => 150} = Enum.at(replicas, 1)
    assert_received {:asked, @b, ^block}

    assert %{status: 200, json: %{"ranges" => [_one]}} = get(@path <> "?page_size=1", token)
    assert_received {:asked, @b, ^block}
  end

  test "a page across two blocks asks about both in one question, and one within a block about it alone",
       %{token: token} do
    topics = for i <- 1..101, do: "t" <> String.pad_leading(Integer.to_string(i), 3, "0")
    cluster!(metadata(topics), %{@b => %{}})
    {first, [last]} = Enum.split(topics, 100)

    assert %{status: 200, json: page} = get(@path <> "?page_size=1000", token)
    assert length(page["ranges"]) == 100
    assert page["total"]["count"] == 101
    assert_received {:asked, @b, [[{_ref, asked}]]}
    assert asked == Enum.map(first, &{id(&1), 100})

    resume = Page.encode_token(%{kind: "blocked", encode: & &1}, ["t099", "0", "0"], false)

    assert %{status: 200, json: %{"ranges" => [%{"topic" => "t100"}, %{"topic" => "t101"}]}} =
             get(@path <> "?page_token=" <> resume, token)

    assert_received {:asked, @b, [[{_ref, ^asked}], [{_ref2, [{{{^last, 0}, 0}, 100}]}]]}
  end

  test "a node with no copy in a block is not asked about it", %{token: token} do
    topics = for i <- 1..101, do: "t" <> String.pad_leading(Integer.to_string(i), 3, "0")
    {first, [last]} = Enum.split(topics, 100)
    # the first block on b, the last range on c, and their other copies on nodes that are gone
    metadata = first |> metadata([@a, @b, @d]) |> metadata([last], [@a, @c, @d])
    cluster!(metadata, %{@b => %{}, @c => %{}})

    resume = Page.encode_token(%{kind: "blocked", encode: & &1}, ["t099", "0", "0"], false)
    assert %{status: 200, json: %{"ranges" => [_t100, _t101]}} = get(@path <> "?page_token=" <> resume, token)

    assert_received {:asked, @b, [[{_ref, block}]]}
    assert length(block) == 100
    assert_received {:asked, @c, [[{_ref2, [{{{^last, 0}, 0}, 100}]}]]}
  end

  test "the blocks are cut in the order the listing pages in" do
    # the listing sorts by {topic, range, sequence}, the blocks by segment id, {{topic, range}, sequence}
    metadata = metadata(["b", "a", "c-1", "c.x", "c", "ab", "B"])
    blocked = BlockedView.blocked(metadata, [], MapSet.new())
    key = fn %{segment: %{range_id: {topic, range}, id: id}} -> {topic, range, Metadata.segment_seq(id)} end
    assert length(blocked) == 7
    assert Enum.map(blocked, key) == blocked |> Enum.sort_by(key) |> Enum.map(key)
  end

  test "a membership view that cannot be read is a 503, not a cluster of blocked ranges", %{token: token} do
    cluster!(metadata(["orders"]), %{})
    Application.put_env(:malachi, :console_fanout, [])
    {:error, :unavailable} = Sampler.fetch(:membership, fn -> {:error, :down} end, interval_ms: 0)

    assert %{status: 503, json: %{"membership" => %{"state" => "unavailable"}}} = get(@path, token)
  end

  test "a page parameter that is not one is refused", %{token: token} do
    cluster!(metadata(["orders"]), %{@b => %{}})
    assert %{status: 400} = get(@path <> "?page_size=-1", token)
    assert %{status: 400} = get(@path <> "?page_token=nope", token)

    for fields <- [["orders", "x", "0"], ["orders"]] do
      listing = %{kind: "blocked", encode: & &1}
      token_of = Page.encode_token(listing, fields, false)
      assert %{status: 400} = get(@path <> "?page_token=" <> token_of, token)
    end
  end

  test "a viewer reads the listing, and so does a viewer's API token" do
    cluster!(metadata(["orders"]), %{@b => %{}})
    viewer = AccessHelper.account!("blocked_viewer", [], :viewer)
    assert %{status: 200, json: %{"ranges" => [_range]}} = get(@path, viewer)

    api_token = AccessHelper.api_token!("blocked_viewer")
    assert %{status: 200, json: %{"ranges" => [_range]}} = get(@path, api_token)
  end

  test "an account with no console role may not read the listing" do
    cluster!(metadata(["orders"]), %{@b => %{}})
    nobody = AccessHelper.account!("blocked_nobody", [], nil)
    assert %{status: 403} = get(@path, nobody)
  end

  test "only an admin may seal what the listing shows, and an API token never" do
    cluster!(metadata(["orders"]), %{@b => %{}})
    seal = "/api/v1/topics/orders/ranges/0/seal/dry_run"

    for role <- [:viewer, :editor] do
      account = AccessHelper.account!("blocked_#{role}", [], role)
      assert %{status: 403, json: %{"type" => "errors.auth.missing_role"}} = post(seal, account)
    end

    AccessHelper.account!("blocked_tokened", [], :admin)
    api_token = AccessHelper.api_token!("blocked_tokened")
    assert %{status: 403, json: %{"type" => "errors.auth.read_only_token"}} = post(seal, api_token)
  end

  test "a page larger than a block is lowered to one", %{token: token} do
    topics = for i <- 1..101, do: "t" <> String.pad_leading(Integer.to_string(i), 3, "0")
    cluster!(metadata(topics), %{@b => %{}})

    assert %{status: 200, json: %{"ranges" => ranges, "next_page_token" => next}} =
             get(@path <> "?page_size=1000", token)

    assert length(ranges) == 100
    assert next != ""
  end

  test "this node answers for its own copies through the sampler" do
    {:ok, ref} =
      start_supervised({ReplicationServer, directory: TmpDir.path("blocked_reads")})

    copies = [{ref, [{id("orders"), 100}]}]
    assert Reads.replica_ends(copies) == %{id("orders") => :missing}

    assert catch_exit(Reads.replica_ends([{:no_such_server, [{id("orders"), 100}]}])) ==
             :replica_ends_unavailable
  end

  defmodule CountingServer do
    # A replication server that says every copy it is asked about is missing, and tells the test each time.
    use GenServer

    def init(test), do: {:ok, test}

    def handle_call({:seal_evidence, segments, _budget_ms}, _from, test) do
      send(test, {:read, self(), Enum.map(segments, &elem(&1, 0))})
      {:reply, {:ok, Map.new(segments, fn {id, _start} -> {id, :missing} end), []}, test}
    end
  end

  defp counting_server! do
    {:ok, server} = GenServer.start_link(CountingServer, self())
    server
  end

  test "the listing reads a block once in its interval, however many ask, and each block on its own" do
    Sampler.clear()
    {one, two} = {counting_server!(), counting_server!()}
    first = [{one, [{id("a"), 100}]}]
    second = [{two, [{id("b"), 100}]}]

    assert Reads.blocked_replica_ends([first, second]) == %{id("a") => :missing, id("b") => :missing}
    assert_received {:read, ^one, [_a]}
    assert_received {:read, ^two, [_b]}

    assert Reads.blocked_replica_ends([first]) == %{id("a") => :missing}
    assert Reads.blocked_replica_ends([first, second]) == %{id("a") => :missing, id("b") => :missing}
    refute_received {:read, _server, _ids}
  end

  test "a range that joins a block is read at once, not after the interval" do
    Sampler.clear()
    server = counting_server!()
    assert Reads.blocked_replica_ends([[{server, [{id("a"), 100}]}]]) == %{id("a") => :missing}
    assert_received {:read, ^server, [_a]}

    joined = [[{server, [{id("a"), 100}, {id("b"), 100}]}]]
    assert Reads.blocked_replica_ends(joined) == %{id("a") => :missing, id("b") => :missing}
    assert_received {:read, ^server, [_a2, _b]}
  end

  test "a caller that asks for a younger sample than the listing's reads again" do
    Sampler.clear()
    server = counting_server!()
    copies = [{server, [{id("a"), 100}]}]

    assert Reads.blocked_replica_ends([copies]) == %{id("a") => :missing}
    assert_received {:read, ^server, _ids}
    assert {:ok, %{value: %{}, stale: false}} = Samples.replica_ends(copies, interval_ms: 0)
    assert_received {:read, ^server, _ids2}
  end

  test "the listing's interval is its own, or the sampling interval when that is longer" do
    assert Samples.listing_interval_ms() == 15_000
    Application.put_env(:malachi, :console_sample_ms, 600_000)
    assert Samples.listing_interval_ms() == 600_000
  end

  test "a block that could not be sampled makes the node one that did not answer" do
    Sampler.clear()
    good = [{counting_server!(), [{id("a"), 100}]}]
    gone = [{:no_such_server, [{id("b"), 100}]}]
    assert catch_exit(Reads.blocked_replica_ends([good, gone])) == :replica_ends_unavailable
  end

  test "the view names at most a hundred groups, and a replica on no known node is down" do
    positions = for i <- 1..150, do: {"g#{i}", i}
    assert %{"count" => 150, "groups" => named} = BlockedView.groups(positions)
    assert length(named) == 100
    assert BlockedView.replica_node(self()) == node()
    assert BlockedView.replica_node(:named) == nil
  end

  test "more copies answering than the view counts alive reads as recovering" do
    metadata = metadata(["orders"])
    [item] = BlockedView.blocked(metadata, [@b], MapSet.new())
    evidence = %{ref(@a) => :down, ref(@b) => copy(150), ref(@c) => copy(151)}

    assert %{"state" => "recovering", "answered" => 2, "accept_offset" => 151} =
             BlockedView.render(item, evidence, [])
  end
end
