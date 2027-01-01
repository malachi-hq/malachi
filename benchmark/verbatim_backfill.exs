defmodule VerbatimBackfill do
  @moduledoc """
  What filling a replica costs with records and with the source's own frames, and how big one replication push is
  in each shape. Run by `benchmark/verbatim-backfill.sh` inside a node of a three-node cluster on a real disk.

  A copy made of frames asks for at most 256 KiB at a time and a copy made of records for 1000 records, and the
  target syncs to disk once per round trip: with large records the frame copy makes more round trips, with small
  ones fewer. That count, not the encoding, can decide the time on a real disk, which is why this is timed there.

  One source segment per format and record size, filled in produce-sized batches, then copied to the target over
  and over, the target's copy deleted each time. Three arms: `records`, `records-again` (the same thing, whose
  distance from the first is the noise) and `frames`, in an order that rotates by repetition. The copy runs on the
  target's node, so no third node sits in the data path.

  Prints one JSON object per line.
  """

  alias Malachi.Cluster.Catchup
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Loadtest.Payload
  alias Malachi.Log.Record

  @arms [{"records", false}, {"records-again", false}, {"frames", true}]
  @batch 100
  @seed 1

  @doc "Measures every format and record size between the two servers, calling `emit` with each result."
  @spec run(term(), term(), keyword(), (map() -> any())) :: :ok
  def run(source, target, opts, emit) do
    for format <- Keyword.fetch!(opts, :formats), size <- Keyword.fetch!(opts, :record_sizes) do
      emit.(message_sizes(format, size))
      backfill(source, target, format, size, opts, emit)
    end

    :ok
  end

  @doc "The order the arms run in for repetition `rep`: each one leads in turn."
  @spec arms(pos_integer()) :: [{String.t(), boolean()}]
  def arms(rep) do
    {tail, head} = Enum.split(@arms, rem(rep - 1, length(@arms)))
    head ++ tail
  end

  @doc "The external size of one produce batch's push to a follower, in the shape every release knows and in frames."
  @spec message_sizes(atom(), pos_integer()) :: map()
  def message_sizes(format, size) do
    %{
      kind: "message",
      format: format,
      record_size: size,
      records: @batch,
      records_bytes: push_size(format, size, false),
      frames_bytes: push_size(format, size, true)
    }
  end

  # The push itself, taken from a real server whose follower is this process, so nothing here restates its shape.
  defp push_size(format, size, verbatim?) do
    directory = Path.join(System.tmp_dir!(), "verbatim_message_#{System.unique_integer([:positive])}")
    {:ok, server} = ReplicationServer.start_link(directory: directory, verbatim: fn _format -> verbatim? end)

    try do
      :ok = ReplicationServer.replicate_async(server, segment(format, size), [server, self()], 0, batch(size), self(), :sized, format)

      receive do
        {:"$gen_cast", push} -> :erlang.external_size(push)
      after
        5_000 -> raise "the server pushed nothing"
      end
    after
      GenServer.stop(server)
      File.rm_rf!(directory)
    end
  end

  defp backfill(source, target, format, size, opts, emit) do
    segment = segment(format, size)
    count = fill(source, segment, format, size, Keyword.fetch!(opts, :segment_bytes))

    for rep <- 1..Keyword.fetch!(opts, :reps), {arm, verbatim?} <- arms(rep) do
      copy = [target, source, segment, 0, count, [format: format, verbatim: verbatim?]]
      {micros, result} = :erpc.call(node_of(target), :timer, :tc, [Catchup, :run, copy], :infinity)

      # A copy that stopped short would be the fastest of all.
      {:ok, ^count} = result
      ^count = ReplicationServer.end_offset(target, segment)
      :ok = ReplicationServer.delete(target, segment)

      emit.(%{
        kind: "backfill",
        format: format,
        record_size: size,
        arm: arm,
        rep: rep,
        records: count,
        ms: Float.round(micros / 1000, 1)
      })
    end

    :ok = ReplicationServer.delete(source, segment)
  end

  # Batches of @batch records until their values fill `segment_bytes`; the number of records written.
  defp fill(source, segment, format, size, segment_bytes) do
    records = batch(size)
    batches = max(1, div(segment_bytes, size * @batch))

    for index <- 0..(batches - 1) do
      last = (index + 1) * @batch - 1
      {:ok, ^last} = ReplicationServer.follow(source, segment, index * @batch, records, format)
    end

    batches * @batch
  end

  defp batch(size), do: for(value <- Payload.values(:json, @seed, size, @batch), do: Record.new(value))

  defp segment(format, size), do: {{"verbatim-backfill-#{format}-#{size}", 0}, 0}

  defp node_of({_name, node}), do: node
  defp node_of(pid) when is_pid(pid), do: node(pid)
end

# Only when the harness asks for it: a test requires this file for the module alone.
if System.get_env("VERBATIM_BACKFILL") == "1" do
  {:ok, _apps} = Application.ensure_all_started(:telemetry)
  integers = fn name -> name |> System.fetch_env!() |> String.split() |> Enum.map(&String.to_integer/1) end
  server = fn node -> {Malachi.LogReplication, String.to_atom(node)} end

  VerbatimBackfill.run(
    server.("malachi@malachi1"),
    server.("malachi@malachi2"),
    [
      formats: [:record, :batch],
      record_sizes: integers.("RECORD_SIZES"),
      reps: hd(integers.("REPS")),
      segment_bytes: hd(integers.("SEGMENT_BYTES"))
    ],
    &IO.puts(Jason.encode!(&1))
  )
end
