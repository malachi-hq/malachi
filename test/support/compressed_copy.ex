defmodule Malachi.Test.CompressedCopy do
  @moduledoc """
  Puts a zstd batch in the active segment of a broker, for a test of how one is served: the broker stores what is
  produced uncompressed today, and a reader must still be handed what a copy holds.
  """

  alias Malachi.BatchCodec
  alias Malachi.Broker.ReadView
  alias Malachi.BrokerServer
  alias Malachi.Cluster.ReplicationServer
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Record

  @doc """
  Produces `values` to the still empty range 0 of `topic`, and writes its copy again as one zstd batch of the same
  records. Answers the size of the frame it is stored in.
  """
  @spec produce(GenServer.server(), String.t(), [binary(), ...]) :: pos_integer()
  def produce(broker, topic, values) do
    records = Enum.map(values, &Record.new(&1, key: "k", timestamp: 1))
    {:ok, _placements} = BrokerServer.produce(broker, topic, records)
    {:ok, view} = BrokerServer.scan_view(broker, topic)
    [%{id: id, start_offset: 0, replica_set: [copy]}] = ReadView.segments(view, {topic, 0})

    frame = records |> Enum.map(&{&1, false}) |> BatchCodec.build(:zstd) |> BatchFrame.encode(0)
    last = length(records) - 1
    :ok = ReplicationServer.delete(copy, id)
    run = %{format: :batch, first: 0, last: last, count: last + 1, bytes: IO.iodata_to_binary(frame)}
    {:ok, ^last} = ReplicationServer.follow_frames(copy, id, run)
    byte_size(run.bytes)
  end
end
