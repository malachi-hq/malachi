defmodule Malachi.Console.ReadApiMultinodeTest do
  # The read API gathers what each node holds for itself through `Malachi.Console.Fanout`, by `:erpc`, so
  # what a single node test cannot show is shown here with real peers: one that answers, one whose read
  # fails there, one that went away, and one whose release lacks the read (a rolling upgrade).
  use ExUnit.Case, async: false

  @moduletag :multinode

  alias Malachi.Console.Fanout
  alias Malachi.Test.AccessHelper
  alias Malachi.Test.Distribution

  setup do
    Distribution.ensure_started()
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)
    on_exit(fn -> Application.delete_env(:malachi, :console_fanout) end)
    :ok
  end

  # A peer running this node's code with a producer directory of its own, which holds no stream, and the
  # console's read side every node runs (`Malachi.Application.console_read_children/0`).
  defp answering_peer(prefix) do
    {peer, node, _name} = Distribution.start_peer(prefix)
    {:ok, _elixir} = :erpc.call(node, :application, :ensure_all_started, [:elixir])

    children = [
      Malachi.ProducerDirectory.child_spec([]),
      Supervisor.child_spec({Task.Supervisor, name: Malachi.Console.SamplerTasks}, []),
      Supervisor.child_spec(Malachi.Console.Sampler, [])
    ]

    for child <- children, do: {:ok, _pid} = :erpc.call(node, :supervisor, :start_child, [:kernel_sup, child])
    {peer, node}
  end

  test "every node is asked, and one that answers counts, while the others are named as they failed" do
    {_peer, answering} = answering_peer("console_ok")
    # no producer directory runs there, so the read raises on that node
    {_peer, failing, _name} = Distribution.start_peer("console_failing")
    {gone_peer, gone, _name} = Distribution.start_peer("console_gone")
    Distribution.stop_peer(gone_peer)
    {_peer, older} = answering_peer("console_older")
    # a release from before the read: the module is there, the function is not. Loaded before the peer
    # ever loads the real one from the shared code path, so nothing has to be purged.

    {:module, _} =
      :erpc.call(older, :code, :load_binary, [Malachi.Console.Reads, ~c"reads.beam", reads_without_producers()])

    nodes = [node(), answering, failing, gone, older]
    result = Fanout.call(:producers, [100], nodes: nodes, timeout_ms: 2_000)

    assert Enum.map(result.answers, &elem(&1, 0)) == Enum.sort([node(), answering])
    assert result.unanswered == Enum.sort([failing, gone])
    assert result.unsupported == [older]

    Application.put_env(:malachi, :console_fanout, nodes: nodes, timeout_ms: 2_000)
    token = AccessHelper.account!("multinode_viewer", [], :viewer)
    response = AccessHelper.call("GET", "/api/v1/producers", token, [])

    assert %{
             status: 200,
             json: %{
               "total" => %{"relation" => "gte"},
               "complete" => false,
               "unanswered_nodes" => unanswered,
               "unsupported_nodes" => [unsupported]
             }
           } = response

    assert Enum.sort(unanswered) == Enum.sort([Atom.to_string(failing), Atom.to_string(gone)])
    assert unsupported == Atom.to_string(older)

    # the cluster view asks the same nodes what each says about itself: the node with no producer directory
    # can answer that one, the node that went away cannot
    cluster = AccessHelper.call("GET", "/api/v1/cluster", token, [])
    assert %{status: 200, json: %{"unsupported_nodes" => [^unsupported]}} = cluster
    assert cluster.json["unanswered_nodes"] == [Atom.to_string(gone)]
  end

  test "a peer answers the node facts read over :erpc with plain data" do
    {_peer, answering} = answering_peer("console_facts")

    assert %{answers: [{^answering, facts}], unanswered: [], unsupported: []} =
             Fanout.call(:node_info, [], nodes: [answering], timeout_ms: 2_000)

    assert %{uptime_seconds: uptime, format: %{state: _}, machine_versions: versions} = facts
    assert is_integer(uptime) and is_list(versions)

    # a peer that runs no broker, no scrubber and no metrics holds no copies and says nothing about damage or blocks
    assert %{answers: [{^answering, %{failed: [], damaged: :not_scrubbed, blocked: []}}]} =
             Fanout.call(:copy_health, [], nodes: [answering], timeout_ms: 2_000)

    # and no group coordinator, so no groups
    assert %{answers: [{^answering, %{groups: [], unanswered: 0}}]} =
             Fanout.call(:groups, [], nodes: [answering], timeout_ms: 2_000)
  end

  test "a request held on one node is read with the outcomes another node wrote for it" do
    {_peer, holder} = answering_peer("console_audit")
    {:ok, _pid} = :erpc.call(holder, :supervisor, :start_child, [:kernel_sup, Malachi.AuditLog.child_spec([])])

    admin = %{username: "multinode_admin", ip: "127.0.0.1"}

    {:ok, audit_id} =
      Malachi.AuditLog.log_event_durably(:mutation_requested, admin, "sessions.revoke.apply", :success, %{
        mutation: "sessions.revoke"
      })

    # The node that held the session wrote its refusal there.
    {:ok, outcome_id} =
      :erpc.call(holder, Malachi.AuditLog, :log_event_durably, [
        :session_revoked,
        admin,
        "revoke_session",
        :failure,
        %{audit_id: audit_id, reason: "session_changed: the session ended", node: Atom.to_string(holder)}
      ])

    Application.put_env(:malachi, :console_fanout, nodes: [node(), holder], timeout_ms: 2_000)
    token = AccessHelper.account!("multinode_admin", [], :admin)

    assert %{status: 200, json: detail} = AccessHelper.call("GET", "/api/v1/audit/#{audit_id}", token, [])
    holder_name = Atom.to_string(holder)

    assert %{
             "request" => %{"node" => here, "outcome" => "failure", "reason" => "errors.mutations.state_changed"},
             "outcomes" => [%{"event_id" => ^outcome_id, "node" => ^holder_name, "status" => "failure"}],
             "unanswered_nodes" => []
           } = detail

    assert here == Atom.to_string(node())

    # The listing reads each node's own links: the request is listed, and says its outcomes may be elsewhere.
    assert %{status: 200, json: %{"entries" => entries}} =
             AccessHelper.call("GET", "/api/v1/audit?mutation=sessions.revoke&actor=multinode_admin", token, [])

    assert [%{"audit_id" => ^audit_id, "outcomes_elsewhere" => true}] = entries
  end

  # The object code of a `Malachi.Console.Reads` that has no `producers/1`, compiled without loading it here.
  defp reads_without_producers do
    forms = [
      {:attribute, 1, :module, Malachi.Console.Reads},
      {:attribute, 1, :export, [other: 0]},
      {:function, 1, :other, 0, [{:clause, 1, [], [], [{:atom, 1, :ok}]}]}
    ]

    {:ok, Malachi.Console.Reads, binary} = :compile.forms(forms)
    binary
  end
end
