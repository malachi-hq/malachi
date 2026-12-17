Code.require_file("../../benchmark/verbatim_backfill.exs", __DIR__)

defmodule Malachi.Benchmark.VerbatimBackfillTest do
  # benchmark/verbatim_backfill.exs runs for hours of runner time nobody watches: here it runs whole between two real
  # servers, on a segment of a few batches.
  #
  # Not async: call tracing is set for the whole VM (`Malachi.Test.CallTrace`).
  use ExUnit.Case, async: false

  alias Malachi.BatchCodec
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.Record
  alias Malachi.Test.CallTrace

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    servers =
      for name <- ~w(source target),
          do: start_supervised!({ReplicationServer, directory: Path.join(dir, name)}, id: name)

    %{servers: servers}
  end

  test "times every arm the asked number of times, for each format and size, and leaves nothing behind", ctx do
    [source, target] = ctx.servers
    test = self()
    opts = [formats: [:record, :batch], record_sizes: [256], reps: 3, segment_bytes: 256 * 250]
    assert :ok = VerbatimBackfill.run(source, target, opts, &send(test, {:line, &1}))
    lines = collect()

    for format <- [:record, :batch] do
      assert [message] = Enum.filter(lines, &(&1.kind == "message" and &1.format == format))
      assert message.records == 100
      # Both carry the same hundred 256 byte values and say different things around them.
      assert message.records_bytes > 25_600 and message.frames_bytes > 25_600
      assert message.frames_bytes < message.records_bytes

      copies = Enum.filter(lines, &(&1.kind == "backfill" and &1.format == format))

      assert Enum.frequencies_by(copies, & &1.arm) == %{"records" => 3, "records-again" => 3, "frames" => 3}
      assert Enum.all?(copies, &(&1.records == 200 and &1.ms > 0))
      assert for(copy <- copies, copy.arm == hd(VerbatimBackfill.arms(copy.rep)) |> elem(0), do: copy.rep) == [1, 2, 3]
    end

    for server <- ctx.servers,
        format <- [:record, :batch],
        do: assert(ReplicationServer.end_offset(server, {{"verbatim-backfill-#{format}-256", 0}, 0}) == :empty)
  end

  # Only the target shows which path an arm took: it encodes what it is sent as records, and writes frames as they are.
  test "the two record arms make the target encode, and the frames arm does not", ctx do
    [source, target] = ctx.servers
    assert VerbatimBackfill.arms(1) == [{"records", false}, {"records-again", false}, {"frames", true}]

    for {format, encoder, per_copy} <- [{:record, {Record, :encode, 1}, 200}, {:batch, {BatchCodec, :build, 2}, 1}] do
      opts = [formats: [format], record_sizes: [256], reps: 1, segment_bytes: 256 * 250]
      calls = CallTrace.calls([encoder], [pids: [target]], fn -> VerbatimBackfill.run(source, target, opts, & &1) end)
      # The messages are sized by servers of their own, which nothing traces; the caller encodes nothing.
      assert length(calls) == 2 * per_copy
    end
  end

  test "each arm leads a repetition in turn" do
    assert for(rep <- 1..4, do: VerbatimBackfill.arms(rep) |> hd() |> elem(0)) ==
             ~w(records records-again frames records)
  end

  defp collect do
    receive do
      {:line, line} -> [line | collect()]
    after
      0 -> []
    end
  end
end
