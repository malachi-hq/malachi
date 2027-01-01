defmodule Malachi.CrashReportTest do
  # async: false. Captures the log of processes it crashes on purpose.
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Malachi.BrokerServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.CrashReport
  alias Malachi.Log.Record

  doctest CrashReport

  @moduletag :tmp_dir
  @canary "canary-of-a-customer"

  # A record no server can store, holding the canary: whatever reads it fails with it in hand.
  defp bad_record, do: %{key: @canary, value: @canary}

  defp crash(pid, act) do
    monitor = Process.monitor(pid)

    capture_log(fn ->
      act.()
      assert_receive {:DOWN, ^monitor, :process, ^pid, _reason}, 5_000
      Logger.flush()
    end)
  end

  describe "a crash with a producer's records in hand" do
    test "the broker says it was appending, and not what", %{tmp_dir: dir} do
      {:ok, broker} = GenServer.start(BrokerServer, {dir, []})
      {:ok, root} = BrokerServer.create_topic(broker, "events", 4)
      {:ok, _placements} = BrokerServer.append(broker, root, [Record.new(@canary, key: @canary)])
      test = self()

      log =
        crash(broker, fn -> send(test, {:answer, BrokerServer.append(broker, root, [bad_record()])}) end)

      assert_received {:answer, {:error, {:no_answer, :crashed}}}
      assert log =~ "terminating"
      assert log =~ "stream_produce"
      refute log =~ @canary
    end

    test "nor does a replica, asked by a primary to store them", %{tmp_dir: dir} do
      {:ok, replica} = GenServer.start(ReplicationServer, directory: dir)
      segment = {{"events", 0}, 0}

      log =
        crash(replica, fn ->
          catch_exit(GenServer.call(replica, {:append, segment, [replica], 0, [bad_record()]}))
        end)

      assert log =~ "terminating"
      refute log =~ @canary
    end
  end

  test "every server's crash is told without the arguments of the call that failed, and nothing else is touched" do
    {:ok, agent} = GenServer.start(Agent.Server, fn -> nil end)
    log = crash(agent, fn -> catch_exit(Agent.get(agent, fn nil -> String.to_integer(%{a: @canary}) end)) end)
    assert log =~ "binary_to_integer/1"
    refute log =~ @canary

    for {kind, message} <- [
          {:report, {:logger, %{label: {:gen_server, :terminate}, reason: :normal}}},
          {:report, {:logger, %{label: {:supervisor, :child_terminated}}}},
          {:format, {~c"text", []}}
        ],
        do: assert(CrashReport.translate(:debug, :error, kind, message) == :none)
  end

  describe "format_status/1" do
    test "keeps the names and the sizes, and nothing that was stored" do
      status = %{
        message: {:"$gen_call", {self(), :tag}, {:stream_produce, {"events", 0}, [@canary]}},
        state: %{one: [@canary], two: %{@canary => 1}, record: Record.new(@canary), three: 3, four: @canary},
        reason: {%KeyError{key: @canary, term: %{}}, [{Map, :fetch!, [%{}, @canary], [error_info: %{cause: @canary}]}]},
        log: [{:in, @canary}],
        other: :kept
      }

      told = CrashReport.format_status(status)
      assert {:"$gen_call", {_pid, :tag}, :stream_produce} = told.message
      assert %{one: {:list, 1}, two: {:map, 1}, record: {:map, _}, three: 3, four: {:bytes, 20}} = told.state
      assert {%RuntimeError{message: "KeyError" <> _}, [{Map, :fetch!, 2, []}]} = told.reason
      assert %{log: [], other: :kept} = told
      refute inspect(told, limit: :infinity, printable_limit: :infinity) =~ @canary
    end

    test "a term of a shape it does not know is withheld rather than shown" do
      for term <- [@canary, [@canary], %{a: @canary}, {@canary, 1}, {}, fn -> @canary end] do
        told = CrashReport.format_status(%{message: term, reason: term, state: term})
        assert %{message: :withheld, reason: :withheld} = told
        refute inspect(told) =~ @canary
      end

      odd = %{@canary => 1, improper: [1 | @canary], pair: {1, 2}, call: self(), empty: [], fun: &is_nil/1}
      told = CrashReport.format_status(%{state: odd, message: {:"$gen_cast", {:push, @canary}}})
      assert told.message == {:"$gen_cast", :push}
      assert %{:withheld => 1, improper: :list, pair: {:tuple, 2}, empty: {:list, 0}, fun: :withheld} = told.state

      assert CrashReport.reason({:function_clause, [:odd, {M, :f, 1, :odd}]}) ==
               {:function_clause, [:withheld, {M, :f, 1, []}]}

      assert CrashReport.reason({:shutdown, {M, :f, :odd}}) == {:shutdown, {M, :f, :withheld}}
    end
  end
end
