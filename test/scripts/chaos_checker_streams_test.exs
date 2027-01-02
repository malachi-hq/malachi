defmodule ChaosCheckerStreamsTest do
  # The checker's produce and verify paths against a real broker serving the stream keys: values produced
  # through producer streams under a window, and read back range by range with fetch_range.
  use ExUnit.Case, async: false

  alias Malachi.BrokerServer
  alias Malachi.DataPlaneRouter
  alias Malachi.Loadtest.Conn
  alias Malachi.Loadtest.Fetcher
  alias Malachi.Loadtest.Router
  alias Malachi.Log.Record
  alias Malachi.TCPAcceptorPool
  alias Malachi.Test.RouterTopology
  alias Malachi.Test.StreamStub
  alias Malachi.Wire
  alias Malachi.Wire.Batch

  setup_all do
    Code.require_file("scripts/chaos_checker.exs")
    :ok
  end

  setup do
    :ok = RouterTopology.clear()
    topic = "chaos_#{System.unique_integer([:positive])}"
    conn = connect!(TCPAcceptorPool.port())
    {:ok, 0, _, conn} = Conn.request(conn, Wire.create_topic_key(), 2, Wire.encode_create_topic_req(topic, 4))
    {:ok, router, conn} = Router.bootstrap(Router.new({"127.0.0.1", TCPAcceptorPool.port()}), conn)
    Conn.close(conn)
    %{topic: topic, router: router}
  end

  defp connect!(port) do
    {:ok, conn} = Conn.connect(port: port)
    {:ok, conn} = Conn.authenticate(conn, user: "admin", pass: "admin123")
    conn
  end

  defp now, do: System.monotonic_time(:millisecond)

  # The values a window acknowledged, in the order their acknowledgements came.
  defp produce(router, topic, window_ms, progress_ms \\ 60_000) do
    parent = self()
    opts = [report: &send(parent, {:report, &1}), progress_ms: progress_ms]
    produced = ChaosChecker.produce_window(router, topic, now() + window_ms, &send(parent, {:acked, &1}), opts)
    {produced, acked()}
  end

  defp acked do
    receive do
      {:acked, value} -> [value | acked()]
    after
      0 -> []
    end
  end

  test "every value the window acknowledged is read back", ctx do
    {produced, acked} = produce(ctx.router, ctx.topic, 1_000)

    assert produced > 0
    assert length(acked) == produced, "every value handed out on a healthy broker is acknowledged"
    assert acked == Enum.uniq(acked)

    {read, _router, scan} = ChaosChecker.read_topic(ctx.router, ctx.topic, now() + 30_000)
    assert scan.status == :settled
    assert MapSet.subset?(MapSet.new(acked), read)
  end

  test "a stamped window hands each value with when it was sent, never after its acknowledgement", ctx do
    parent = self()
    started = System.os_time(:millisecond)
    acked = &send(parent, {:acked, {&1, System.os_time(:millisecond)}})
    opts = [stamped: true, report: fn _line -> :ok end]
    produced = ChaosChecker.produce_window(ctx.router, ctx.topic, now() + 500, acked, opts)

    stamps = acked()
    assert length(stamps) == produced
    assert Enum.all?(stamps, fn {{"c-" <> _, sent_ms}, acked_ms} -> sent_ms in started..acked_ms end)
  end

  test "a split during the window moves the producer, and every acknowledged value is read back across the children",
       ctx do
    parent = self()

    spawn_link(fn ->
      Process.sleep(400)
      send(parent, {:split, BrokerServer.split_range(DataPlaneRouter.shard_for(ctx.topic), {ctx.topic, 0})})
    end)

    {produced, acked} = produce(ctx.router, ctx.topic, 1_500)
    assert_receive {:split, {:ok, _left, _right}}, 5_000
    # every value handed out was acknowledged, and none twice
    assert length(acked) == produced
    assert acked == Enum.uniq(acked)

    {read, _router, scan} = ChaosChecker.read_topic(ctx.router, ctx.topic, now() + 30_000)
    assert scan.status == :settled
    # the producer moved to the children: a child was read past records of its own (an offset above zero
    # in a source past its parent's history), which only an append after the split can have put there
    assert Enum.any?(
             scan.pages,
             &(&1.range != 0 and
                 match?({:ok, %{at: {source, offset}}} when source >= 1 and offset > 0, Malachi.Position.decode(&1.to)))
           )

    assert MapSet.subset?(MapSet.new(acked), read)
  end

  # A page as the releases before 0.30.0 answered a fetch_range: the batch right after the fields.
  defp older_page(next, ack, skip, values, backlog \\ 0) do
    entries = for {value, i} <- Enum.with_index(values), do: {{0, i}, Record.new(value), false}
    batch = Batch.encode(entries, :none, :positioned)
    {source, offset} = ack
    <<byte_size(next)::8, next::binary, source::16, offset::64, skip::32, backlog::64, 3::64, 1::8, batch::binary>>
  end

  test "a page of an older release reads as one of this tree's, empty or not" do
    next = Malachi.Position.encode({"t", 0}, {0, 3})
    page = older_page(next, {0, 3}, 1, ~w(a b c), 7) |> ChaosChecker.page_of_older_release() |> Wire.decode_page()
    assert %{next: ^next, ack: {0, 3}, skip: 1, backlog: 7, expired: 3, expired_exact: true} = page
    assert {:ok, [{{0, 1}, %{value: "b"}, false}, {{0, 2}, %{value: "c"}, false}]} = Wire.page_entries(page, 1_000)

    page = older_page(next, {0, 3}, 0, []) |> ChaosChecker.page_of_older_release() |> Wire.decode_page()
    assert {:ok, []} = Wire.page_entries(page, 1_000)
  end

  test "a topic is read from a node that knows only the older fetch_range key" do
    next = Malachi.Position.encode({"t", 0}, {0, 2})

    stub =
      start_stub(%{
        Wire.fetch_range_key() => {:error, "unknown_api_key"},
        31 =>
          {:after, 1, {:payload, older_page(next, {0, 2}, 0, ~w(c-1 c-2))},
           {:payload, older_page(next, {0, 2}, 2, ~w(c-1 c-2))}}
      })

    {read, _router, scan} = ChaosChecker.read_topic(stub_router(stub), "t", now() + 30_000)
    assert scan.status == :settled
    assert read == MapSet.new(~w(c-1 c-2))
  end

  test "a read refused on both keys, or refused for another reason, is a refusal" do
    reader = fn overrides ->
      Fetcher.new(stub_router(start_stub(overrides)), [user: "admin", pass: "admin123"],
        older: {31, &ChaosChecker.page_of_older_release/1}
      )
    end

    unknown = {:error, "unknown_api_key"}

    for {overrides, reason} <- [
          {%{40 => unknown, 31 => unknown}, "unknown_api_key"},
          {%{40 => {:error, "permission_denied"}, 31 => {:payload, <<>>}}, "permission_denied"}
        ] do
      assert {fetcher, {:error, ^reason}} = Fetcher.fetch(reader.(overrides), "t", now())
      Fetcher.close(fetcher)
    end
  end

  test "appends still in flight when the window ends are waited for, and their values written" do
    # every acknowledgement takes 300 ms, so the window ends with appends on the wire
    stub = StreamStub.start(%{27 => {:delay, 300, :default}})
    on_exit(fn -> StreamStub.stop(stub) end)
    conn = connect!(stub.port)
    {:ok, router, conn} = Router.bootstrap(Router.new({"127.0.0.1", stub.port}), conn)
    Conn.close(conn)

    {produced, acked} = produce(router, "t", 200)
    assert produced > 0
    assert length(acked) == produced
    # the last report is written after the final wait, so it counts its acknowledgements too
    assert List.last(reports()) =~ "handed=#{produced} acked=#{produced} "
  end

  test "a window reports how it goes as it goes, and once at the end", ctx do
    {produced, acked} = produce(ctx.router, ctx.topic, 700, 200)
    lines = reports()

    # one about every 200 ms (two or three in the window), then the last, which counts every value the
    # window handed out and had acknowledged
    assert length(lines) in 3..4
    assert List.last(lines) =~ ~r/^PRODUCE t=\d+s handed=#{produced} acked=#{length(acked)} resend=0 routing=%\{/
    handed = for line <- lines, do: line |> String.replace(~r/.* handed=(\d+) .*/, "\\1") |> String.to_integer()
    assert handed == Enum.sort(handed)
  end

  test "a window woken past its deadline writes only the last report", ctx do
    # the deadline has passed before the first turn of the loop, as when a busy host wakes it late, and a
    # progress report is due at once
    {0, []} = produce(ctx.router, ctx.topic, 0, 0)
    assert [last] = reports()
    assert last =~ ~r/^PRODUCE t=\d+s handed=0 acked=0 resend=0 /
  end

  test "a window with nothing refused counts no refusal on any line", ctx do
    {_produced, _acked} = produce(ctx.router, ctx.topic, 500, 200)
    lines = reports()

    assert lines != []
    for line <- lines, do: assert(line =~ ~r/ refused=%\{\} refused_total=0 at_epoch=\d+/)
  end

  test "refusals are counted by reason on the line after them, and in all" do
    # the first three appends are refused for a reason that is not routing, so the producer fails them
    # and the checker sends their values again; every later one is taken
    stub = start_stub(%{27 => {:after, 3, {:refuse_append, "invalid_record"}, :default}})
    {_produced, acked} = produce(stub_router(stub), "t", 1_000, 100)
    lines = reports()

    assert acked != []
    refused = for line <- lines, do: line |> field(~r/ refused=(%\{[^}]*\})/) |> Code.eval_string() |> elem(0)
    # each line counts only what was refused since the one before it, so the lines add up to the total
    assert refused |> Enum.map(&Map.get(&1, "invalid_record", 0)) |> Enum.sum() == 3
    assert Enum.all?(refused, &(Map.keys(&1) -- ["invalid_record"] == []))
    assert lines |> List.last() |> field(~r/ refused_total=(\d+)/) == "3"
    totals = for line <- lines, do: line |> field(~r/ refused_total=(\d+)/) |> String.to_integer()
    assert totals == Enum.sort(totals)
  end

  test "appends in flight on a dropped connection are counted as connection_lost" do
    # the third append closes the connection with appends on the wire
    stub = start_stub(%{27 => {:after, 2, :default, :close}})
    {_produced, _acked} = produce(stub_router(stub), "t", 1_000, 100)
    lines = reports()

    assert Enum.any?(lines, &(&1 =~ ~r/ refused=%\{[^}]*"connection_lost" => \d+/))
    assert lines |> List.last() |> field(~r/ refused_total=(\d+)/) |> String.to_integer() > 0
  end

  test "the last line names the window in epoch seconds, and is written by its deadline when nothing is in flight",
       ctx do
    {_produced, _acked} = produce(ctx.router, ctx.topic, 600)
    {started, deadline, at} = epochs(List.last(reports()))

    assert started <= deadline
    assert deadline <= at
    assert at <= deadline + div(5_000, 1000) + 1
  end

  test "the last line, written after the wait for appends still in flight, falls within that wait" do
    # nothing is ever answered, so the window ends with appends on the wire and waits for them in vain
    stub = start_stub()
    StreamStub.set_appends(stub, :silent)
    {_produced, acked} = produce(stub_router(stub), "t", 300)
    {started, deadline, at} = epochs(List.last(reports()))

    assert acked == []
    assert started <= deadline
    assert deadline <= at
    assert at <= deadline + div(5_000, 1000) + 1
  end

  defp start_stub(overrides \\ %{}) do
    stub = StreamStub.start(overrides)
    on_exit(fn -> StreamStub.stop(stub) end)
    stub
  end

  defp stub_router(stub) do
    conn = connect!(stub.port)
    {:ok, router, conn} = Router.bootstrap(Router.new({"127.0.0.1", stub.port}), conn)
    Conn.close(conn)
    router
  end

  defp field(line, regex), do: regex |> Regex.run(line, capture: :all_but_first) |> hd()

  defp epochs(line) do
    {at, ""} = Integer.parse(field(line, ~r/ at_epoch=(\d+)/))
    {started, ""} = Integer.parse(field(line, ~r/ started_epoch=(\d+)/))
    {deadline, ""} = Integer.parse(field(line, ~r/ deadline_epoch=(\d+)/))
    {started, deadline, at}
  end

  defp reports do
    receive do
      {:report, line} -> [line | reports()]
    after
      0 -> []
    end
  end

  test "an append the broker refuses is sent again, and its value acknowledged once" do
    # the first append is refused, every later one acknowledged
    stub = StreamStub.start(%{27 => {:after, 1, {:refuse_append, "overloaded"}, :default}})
    on_exit(fn -> StreamStub.stop(stub) end)
    conn = connect!(stub.port)
    {:ok, router, conn} = Router.bootstrap(Router.new({"127.0.0.1", stub.port}), conn)
    Conn.close(conn)

    {produced, acked} = produce(router, "t", 300)

    assert StreamStub.refused(stub) == 1
    assert "c-1" in acked, "the refused value went out again and was acknowledged"
    assert acked == Enum.uniq(acked)
    assert length(acked) == produced
    # sent twice: once refused, once acknowledged
    assert length(StreamStub.appends(stub)) == produced + 1
  end
end
