defmodule Malachi.Cluster.RottedTailTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.RottedTail
  alias Malachi.Log.Holes
  alias Malachi.Metadata

  # A topic with one segment per `{replica_set, seal}`: `nil` leaves it active, `{length, lost}` seals it.
  # One topic per segment, so each is the active segment of its own range.
  defp metadata_with(segments) do
    Enum.reduce(Enum.with_index(segments), {Metadata.new(), []}, fn {{replica_set, seal}, seq}, {metadata, ids} ->
      {metadata, {:ok, root}} = Metadata.apply(metadata, {:create_topic, "events-#{seq}", 4})
      id = {root, 0}
      start = seq * 100
      {metadata, :ok} = Metadata.apply(metadata, {:register_segment, root, id, replica_set, start})

      # Lost stretches are given from the segment's start.
      metadata =
        case seal do
          nil ->
            metadata

          {length, []} ->
            {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, length, 0, 0})
            metadata

          {length, lost} ->
            lost = for {from, count, bound} <- lost, do: {start + from, count, bound}
            {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, length, 0, 0, 0, lost})
            metadata
        end

      {metadata, ids ++ [id]}
    end)
  end

  defp file(base_offset, logical, stored), do: %{base_offset: base_offset, logical_bytes: logical, stored_bytes: stored}

  describe "candidates/2" do
    test "names only latched copies of active segments they are the one replica of, grouped by replica" do
      {metadata, [single, shared, sealed, other]} =
        metadata_with([{[:a], nil}, {[:a, :b], nil}, {[:a], {5, [{2, 1, :exact}]}}, {[:b], nil}])

      failed = MapSet.new([{single, :a}, {shared, :a}, {sealed, :a}, {other, :b}, {{:gone, 0}, :a}])

      assert RottedTail.candidates(metadata, failed) == [{:a, [single]}, {:b, [other]}]
      assert RottedTail.candidates(metadata, MapSet.new()) == []
    end

    test "a copy latched on a broker that is not the segment's one replica is not one" do
      {metadata, [single]} = metadata_with([{[:a], nil}])

      assert RottedTail.candidates(metadata, [{single, :b}]) == []
    end
  end

  describe "measurements/2" do
    test "measures the copies latched for their damaged tail, and no other" do
      {metadata, [first, second, sealed]} =
        metadata_with([{[:a], nil}, {[:b], nil}, {[:a], {5, [{2, 1, :exact}]}}])

      reasons = %{
        a: %{first => :damaged_tail, sealed => :damaged_tail},
        b: %{second => :eio}
      }

      assert RottedTail.measurements(metadata, reasons) == [{:measure, :a, first}]
    end

    test "a segment sealed or gone since the probe is left alone" do
      {metadata, [id]} = metadata_with([{[:a], {5, []}}])

      assert RottedTail.measurements(metadata, %{a: %{id => :damaged_tail, {:gone, 0} => :damaged_tail}}) == []
    end
  end

  describe "releases/2" do
    test "asks every live replica of each segment sealed with lost stretches, at the recorded end" do
      {metadata, [_active, _clean, lossy]} =
        metadata_with([{[:a], nil}, {[:a], {5, []}}, {[:a], {6, [{2, 1, :exact}]}}])

      # Sealed with one copy, then given more, as raising the replication factor does.
      {metadata, :ok} = Metadata.apply(metadata, {:set_segment_replicas, lossy, [:a, :b, :c]})

      lost = [{202, 1, :exact}]

      assert RottedTail.releases(metadata, [:a, :c]) == [
               {:release, :a, lossy, lost, 206},
               {:release, :c, lossy, lost, 206}
             ]

      assert RottedTail.releases(metadata, []) == []
    end
  end

  describe "seal/3" do
    setup do
      {metadata, [id]} = metadata_with([{[:a], nil}])
      %{segment: Map.fetch!(metadata.segments, id)}
    end

    test "seals at the measured end, declaring what was lost, with both sizes summed over the files", %{
      segment: segment
    } do
      measurement = %{
        end_offset: 9,
        holes: [{2, 1, :exact}, {7, 2, :upper_bound}],
        files: [file(0, 300, 400), file(5, 30, 40)]
      }

      assert {:ok, command, report} = RottedTail.seal(segment, measurement, 77)
      assert command == {:seal_segment, segment.id, 9, 330, 440, 77, [{2, 1, :exact}, {7, 2, :upper_bound}]}
      assert report == %{end_offset: 9, exact: 1, ceiling: 2, stretches: 2, hidden: 0}
    end

    test "joins stretches to fit what a seal may declare, never across a file", %{segment: segment} do
      count = Holes.max() + 1
      holes = for i <- 0..(count - 1), do: {i * 3, 1, :exact}
      end_offset = count * 3

      # The only file boundary sits in the smallest gap of all, which is where joining would otherwise start.
      measurement = %{end_offset: end_offset, holes: holes, files: [file(0, 1, 1), file(2, 1, 1)]}

      assert {:ok, {:seal_segment, _, ^end_offset, 2, 2, 0, lost}, report} = RottedTail.seal(segment, measurement, 0)
      assert length(lost) == Holes.max()
      assert hd(lost) == {0, 1, :exact}
      assert Enum.at(lost, 1) == {3, 4, :exact}
      assert report.hidden == 2
    end

    test "refuses a measurement with nothing lost", %{segment: segment} do
      assert RottedTail.seal(segment, %{end_offset: 5, holes: [], files: [file(0, 1, 1)]}, 0) == {:error, :nothing_lost}
    end

    test "refuses stretches that cannot fit without joining across a file", %{segment: segment} do
      count = Holes.max() + 1
      holes = for i <- 0..(count - 1), do: {i * 3, 1, :exact}
      files = for i <- 0..count, do: file(i * 3 + 2, 1, 1)
      measurement = %{end_offset: count * 3, holes: holes, files: [file(0, 1, 1) | files]}

      assert RottedTail.seal(segment, measurement, 0) == {:error, :too_many_holes}
    end

    test "refuses a measurement that does not fit inside the segment", %{segment: segment} do
      measurement = %{end_offset: 2, holes: [{1, 3, :exact}], files: [file(0, 1, 1)]}

      assert RottedTail.seal(segment, measurement, 0) == {:error, :invalid_measurement}
    end
  end
end
