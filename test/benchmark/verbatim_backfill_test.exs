Code.require_file("../../benchmark/verbatim_backfill.exs", __DIR__)

defmodule Malachi.Benchmark.VerbatimBackfillTest do
  # benchmark/verbatim_backfill.exs runs for hours of runner time nobody watches: here it runs whole between two real
  # servers, on a segment of a few batches.
  use ExUnit.Case, async: true

  alias Malachi.Cluster.ReplicationServer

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
      assert message.records_bytes != message.frames_bytes

      copies = Enum.filter(lines, &(&1.kind == "backfill" and &1.format == format))

      assert Enum.frequencies_by(copies, & &1.arm) == %{"records" => 3, "records-again" => 3, "frames" => 3}
      assert Enum.all?(copies, &(&1.records == 200 and &1.ms > 0))
      assert for(copy <- copies, copy.arm == hd(VerbatimBackfill.arms(copy.rep)) |> elem(0), do: copy.rep) == [1, 2, 3]
    end

    for server <- ctx.servers,
        format <- [:record, :batch],
        do: assert(ReplicationServer.end_offset(server, {{"verbatim-backfill-#{format}-256", 0}, 0}) == :empty)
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
