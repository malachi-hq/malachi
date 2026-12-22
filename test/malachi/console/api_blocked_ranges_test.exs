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
  alias Malachi.Metadata
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.SamplerHelper
  alias Malachi.Test.TmpDir

  @path "/api/v1/ranges/blocked"
  @a :"a@blocked.test"
  @b :"b@blocked.test"
  @c :"c@blocked.test"
  @opened 1_800_000_000_000

  defp ref(node), do: {Malachi.LogReplication, node}

  # `topics`, each with one active segment on the three nodes, based at 100.
  defp metadata(topics) do
    Enum.reduce(topics, Metadata.new(), fn topic, acc ->
      {acc, {:ok, root}} = Metadata.apply(acc, {:create_topic, topic, 4})
      command = {:register_segment, root, {root, 0}, Enum.map([@a, @b, @c], &ref/1), 100}
      {acc, :ok} = Metadata.apply(acc, command, @opened)
      acc
    end)
  end

  defp copy(end_offset, opts \\ []) do
    started_at = opts[:started_at] || @opened - 3_600_000
    {:ok, %{end_offset: end_offset, fenced: opts[:fenced] || false, floor: end_offset, started_at: started_at}}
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

      node, module, :replica_ends, [copies], _timeout ->
        send(test, {:asked, node, copies})

        case Map.fetch!(answers, node) do
          :silent -> :erlang.error({:erpc, :timeout})
          :older -> :erlang.raise(:error, {:exception, :undef, [{module, :replica_ends, [copies], []}]}, [])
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

  defp get(path, token), do: AccessHelper.call(:console, "GET", path, token, [])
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

    assert_received {:asked, @b, [{{Malachi.LogReplication, @b}, [{{{"orders", 0}, 0}, 100}]}]}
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

  test "only the copies of the page are asked about", %{token: token} do
    topics = ["a", "b", "c"]
    cluster!(metadata(topics), %{@b => Map.new(topics, &{id(&1), copy(150)})})

    assert %{status: 200, json: first} = get(@path <> "?page_size=2", token)
    assert Enum.map(first["ranges"], & &1["topic"]) == ["a", "b"]
    assert first["total"]["count"] == 3
    assert_received {:asked, @b, [{_ref, [{{{"a", 0}, 0}, 100}, {{{"b", 0}, 0}, 100}]}]}

    next = get(@path <> "?page_size=2&page_token=" <> first["next_page_token"], token)
    assert %{status: 200, json: %{"ranges" => [%{"topic" => "c"}], "next_page_token" => ""}} = next
    assert_received {:asked, @b, [{_ref, [{{{"c", 0}, 0}, 100}]}]}
  end

  test "a node that cannot say which of its copies failed makes the listing a lower bound", %{token: token} do
    cluster!(metadata(["orders"]), %{@a => %{}, @b => %{}}, %{@a => :unknown})
    assert %{status: 200, json: %{"complete" => false, "total" => %{"relation" => "gte"}}} = get(@path, token)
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

  test "the listing takes the admin role" do
    cluster!(metadata(["orders"]), %{@b => %{}})
    editor = AccessHelper.account!("blocked_editor", [], :editor)
    assert %{status: 403} = get(@path, editor)
  end

  test "this node answers for its own copies through the sampler" do
    {:ok, ref} =
      start_supervised({ReplicationServer, directory: TmpDir.path("blocked_reads")})

    copies = [{ref, [{id("orders"), 100}]}]
    assert Reads.replica_ends(copies) == %{id("orders") => :missing}

    assert catch_exit(Reads.replica_ends([{:no_such_server, [{id("orders"), 100}]}])) ==
             :replica_ends_unavailable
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
