defmodule Malachi.Log.ReadFramesTest do
  # Committed frames read back as the bytes on disk, and every way a read can stop: the end, a batch that
  # covers the offset, a gap, damage, and a device that fails.
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.BatchCodec
  alias Malachi.Broker.StoredRead
  alias Malachi.Log
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore
  alias Malachi.Test.FaultySegmentStore
  alias Malachi.Test.TmpDir

  @moduletag :tmp_dir
  @id "s"
  @big 1_000_000

  defp rec(value), do: Record.new(value, key: "k", timestamp: 1)
  defp recs(values), do: Enum.map(values, &rec/1)
  defp path(dir), do: SegmentFiles.path(dir, @id, :log)

  # A committed store, still open, with one append per list of values.
  defp seed(dir, format, appends, opts \\ []) do
    {:ok, store} = ElixirStore.open(dir, @id, Keyword.put(opts, :format, format))

    Enum.reduce(appends, store, fn values, store ->
      {:ok, store, _first, _last} = ElixirStore.append(store, recs(values))
      {:ok, store} = ElixirStore.sync(store)
      store
    end)
  end

  defp seed_zstd(dir, appends) do
    {:ok, store} = ElixirStore.open(dir, @id, format: :batch)

    Enum.reduce(appends, store, fn values, store ->
      batch = values |> recs() |> Enum.map(&{&1, false}) |> BatchCodec.build(:zstd)
      {:ok, store, _first, _last} = ElixirStore.append_encoded(store, batch)
      {:ok, store} = ElixirStore.sync(store)
      store
    end)
  end

  # Where each frame starts in the file, with its first offset.
  defp frames(format, binary, position \\ 0) do
    case Frames.summarize_one(format, binary) do
      {:ok, summary, size, rest} -> [{summary.base_offset, position, size} | frames(format, rest, position + size)]
      _end -> []
    end
  end

  defp flip(path, position) do
    {:ok, fd} = :file.open(path, [:read, :write, :raw, :binary])
    {:ok, <<byte>>} = :file.pread(fd, position, 1)
    :ok = :file.pwrite(fd, position, <<Bitwise.bxor(byte, 0xFF)>>)
    :ok = :file.close(fd)
  end

  # Copies a whole range the way a replica does: run after run, each from where the last one ended.
  defp copy(read, offset, to_offset, acc \\ []) do
    case read.(offset, to_offset) do
      {:ok, run} -> copy(read, run.last + 1, to_offset, [run | acc])
      stop -> {Enum.reverse(acc), stop}
    end
  end

  defp joined(runs), do: runs |> Enum.map(& &1.bytes) |> IO.iodata_to_binary()

  describe "a store" do
    for format <- [:record, :batch] do
      test "#{format}: answers the bytes on disk, in one run when they fit", %{tmp_dir: dir} do
        store = seed(dir, unquote(format), [~w(a b c), ~w(d), ~w(e f)], base_offset: 10)

        assert ElixirStore.read_frames(store, 10, 16, @big) ==
                 {:ok,
                  %{format: unquote(format), first: 10, last: 15, count: 6, bytes: File.read!(path(dir)), stamped: 0}}

        # Past the committed end is the committed end.
        assert {:ok, %{last: 15}} = ElixirStore.read_frames(store, 10, 900, @big)
        assert ElixirStore.read_frames(store, 16, 20, @big) == :eof
        assert ElixirStore.read_frames(store, 12, 12, @big) == :eof
        assert ElixirStore.read_frames(store, 9, 16, @big) == {:error, :out_of_range}
      end

      test "#{format}: a small budget still answers one whole frame at a time", %{tmp_dir: dir} do
        store = seed(dir, unquote(format), [[String.duplicate("a", 3000)], [String.duplicate("b", 3000)], ~w(c)])

        assert {[first, second, third], :eof} = copy(&ElixirStore.read_frames(store, &1, &2, 1), 0, 3)
        assert {first.last, second.last, third.last} == {0, 1, 2}
        assert joined([first, second, third]) == File.read!(path(dir))
      end

      test "#{format}: a frame larger than the budget and the read window comes whole", %{tmp_dir: dir} do
        store = seed(dir, unquote(format), [~w(a), [String.duplicate("b", 600_000)], ~w(c)])

        assert {runs, :eof} = copy(&ElixirStore.read_frames(store, &1, &2, 262_144), 0, 3)
        assert joined(runs) == File.read!(path(dir))
      end
    end

    test "buffered records are not read before they are durable", %{tmp_dir: dir} do
      store = seed(dir, :record, [~w(a)])
      {:ok, store, 1, 1} = ElixirStore.append(store, recs(~w(b)))

      assert {:ok, %{last: 0}} = ElixirStore.read_frames(store, 0, 2, @big)
      assert ElixirStore.read_frames(store, 1, 2, @big) == :eof
    end

    test "an offset inside a batch answers where that batch ends", %{tmp_dir: dir} do
      store = seed(dir, :batch, [~w(a b), ~w(c d e), ~w(f)])

      assert ElixirStore.read_frames(store, 1, 6, @big) == {:inside, 1}
      assert ElixirStore.read_frames(store, 3, 6, @big) == {:inside, 4}
      assert ElixirStore.read_frames(store, 4, 6, @big) == {:inside, 4}
      # Both bounds inside one batch: still not a place a run can start.
      assert ElixirStore.read_frames(store, 3, 4, @big) == {:inside, 4}
    end

    test "a batch the end falls inside is cut to the records below it, as a truncation would", %{tmp_dir: dir} do
      batches = for b <- 1..2, do: for(i <- 1..5, do: "value-#{b}-#{i}-" <> String.duplicate("x", 50))
      [source, truncated] = for name <- ["source", "truncated"], do: Path.join(dir, name)
      store = seed_zstd(source, batches)
      {:ok, cut} = truncated |> seed_zstd(batches) |> ElixirStore.truncate_to(7)
      :ok = ElixirStore.close(cut)

      # The whole batches first, then the cut one.
      assert {[whole, partial], :eof} = copy(&ElixirStore.read_frames(store, &1, &2, @big), 0, 7)
      assert {whole.last, partial.first, partial.last, partial.count} == {4, 5, 6, 2}
      assert whole.bytes <> partial.bytes == File.read!(path(truncated))
    end

    test "damage is answered at the frame that has it, after the frames before it", %{tmp_dir: dir} do
      for {format, name} <- [{:record, "r"}, {:batch, "b"}] do
        store = seed(Path.join(dir, name), format, [~w(a), ~w(b), ~w(c), ~w(d)])
        file = path(Path.join(dir, name))
        {2, position, size} = file |> File.read!() |> then(&frames(format, &1)) |> Enum.at(2)
        flip(file, position + size - 1)

        assert {:ok, %{first: 0, last: 1}} = ElixirStore.read_frames(store, 0, 4, @big)
        assert ElixirStore.read_frames(store, 2, 4, @big) == {:error, {:damaged, 2, :bad_crc}}
      end
    end

    test "committed bytes that turned to zeros are damage, not unwritten space", %{tmp_dir: dir} do
      store = seed(dir, :record, [~w(a), ~w(b), ~w(c)])
      file = path(dir)
      {1, position, size} = file |> File.read!() |> then(&frames(:record, &1)) |> Enum.at(1)
      {:ok, fd} = :file.open(file, [:read, :write, :raw, :binary])
      :ok = :file.pwrite(fd, position, :binary.copy(<<0>>, size))
      :ok = :file.close(fd)

      assert ElixirStore.read_frames(store, 1, 3, @big) == {:error, {:damaged, 1, :blank}}
    end

    test "a cut batch whose entries cannot be read is damage", %{tmp_dir: dir} do
      # A frame whose CRC is right over a payload that is not what its header says.
      batch = BatchCodec.build(Enum.map(recs(~w(a b c)), &{&1, false}), :none)
      framed = FrameRun.frame(%{batch | payload: String.duplicate(<<0xFF>>, byte_size(batch.payload))}, 0)
      {:ok, store} = ElixirStore.open(dir, @id, format: :batch)
      {:ok, store, 0, 2} = ElixirStore.append_frames(store, :batch, [framed])
      {:ok, store} = ElixirStore.sync(store)

      assert {:error, {:damaged, 0, _reason}} = ElixirStore.read_frames(store, 0, 2, @big)
    end

    test "a file that ends before the records it should hold is damage, not the end", %{tmp_dir: dir} do
      store = seed(dir, :record, [~w(a b)])
      :ok = ElixirStore.close(store)

      {:ok, store} = ElixirStore.open_read(dir, @id, record_count: 3, format: :record)
      assert {:ok, %{last: 1}} = ElixirStore.read_frames(store, 0, 3, @big)
      assert ElixirStore.read_frames(store, 2, 3, @big) == {:error, {:damaged, 2, :incomplete}}
      :ok = ElixirStore.close(store)
    end

    test "a gap between two batches stops the run before it and is told apart from the end and from damage",
         %{tmp_dir: dir} do
      frames = for {v, offset} <- [{"a", 0}, {"b", 1}, {"c", 5}], do: FrameRun.build(:batch, recs([v]), offset)
      File.write!(path(dir), for([{_, frame, _, _}] <- frames, do: frame))

      {:ok, store} = ElixirStore.open_read(dir, @id, record_count: 6, format: :batch)
      assert {:ok, %{first: 0, last: 1, count: 2}} = ElixirStore.read_frames(store, 0, 6, @big)
      assert ElixirStore.read_frames(store, 2, 6, @big) == {:error, {:offset_gap, 2, 5}}
      :ok = ElixirStore.close(store)
    end

    test "an index that lies costs a rescan and never a wrong answer", %{tmp_dir: dir} do
      store = seed(dir, :record, for(i <- 0..9, do: ["v#{i}"]), index_interval: 1)
      bytes = File.read!(path(dir))
      {5, fifth, _size} = Enum.at(frames(:record, bytes), 5)
      {8, eighth, _size} = Enum.at(frames(:record, bytes), 8)

      expected =
        {:ok,
         %{
           format: :record,
           first: 5,
           last: 9,
           count: 5,
           bytes: binary_part(bytes, fifth, byte_size(bytes) - fifth),
           stamped: 0
         }}

      assert ElixirStore.read_frames(store, 5, 10, @big) == expected

      # Inside a frame, past the frame asked for, and past the end of the file.
      for wrong <- [fifth + 3, eighth, byte_size(bytes) + 100] do
        lying = %{store | index: :array.from_list([{5, wrong}])}
        assert ElixirStore.read_frames(lying, 5, 10, @big) == expected
        assert {:ok, [%Record{offset: 5}]} = ElixirStore.read(lying, 5, 1)
      end
    end

    test "a batch whose base offset was changed is never served under that offset", %{tmp_dir: dir} do
      store = seed(dir, :batch, [~w(a b), ~w(c), ~w(d), ~w(e)], index_interval: 1)
      {2, position, _size} = dir |> path() |> File.read!() |> then(&frames(:batch, &1)) |> Enum.at(1)
      # The base offset is outside the CRC: the frame that holds offset 2 now claims to start at 3.
      {:ok, fd} = :file.open(path(dir), [:read, :write, :raw, :binary])
      :ok = :file.pwrite(fd, position + 2, <<3::64>>)
      :ok = :file.close(fd)

      # Asked for 3 from the entry of 2, only the index's own offset says the frame there is not the one.
      from_that_frame = %{store | index: :array.from_list([{2, position}])}
      assert ElixirStore.read_frames(from_that_frame, 3, 5, @big) == {:error, {:offset_gap, 2, 3}}
      assert ElixirStore.read_frames(store, 2, 5, @big) == {:error, {:offset_gap, 2, 3}}
      assert {:ok, %{first: 0, last: 1}} = ElixirStore.read_frames(store, 0, 5, @big)
    end

    test "an offset far from the nearest index entry is found across several read windows", %{tmp_dir: dir} do
      value = String.duplicate("x", 100_000)
      store = seed(dir, :record, for(_ <- 0..7, do: [value]), index_interval: 100_000_000)

      assert {:ok, %{first: 6, last: 7}} = ElixirStore.read_frames(store, 6, 8, @big)
    end
  end

  describe "a log" do
    for format <- [:record, :batch] do
      test "#{format}: a range over sealed files and the active one copies to the same bytes", %{tmp_dir: dir} do
        {:ok, log} = Log.open(dir, base_offset: 3, format: unquote(format), max_bytes: 200)

        log =
          Enum.reduce(0..9, log, fn i, log ->
            {:ok, log, _first, _last} = Log.append(log, recs(["first-#{i}", "second-#{i}"]))
            {:ok, log} = Log.sync(log)
            log
          end)

        files = dir |> File.ls!() |> Enum.filter(&String.ends_with?(&1, ".log")) |> Enum.sort()
        assert length(files) > 2

        assert {runs, :eof} = copy(&Log.read_frames(log, &1, &2, @big), 3, 23)
        assert joined(runs) == files |> Enum.map(&File.read!(Path.join(dir, &1))) |> IO.iodata_to_binary()

        assert Log.read_frames(log, 2, 23, @big) == {:error, :out_of_range}
        assert Log.read_frames(log, 23, 40, @big) == :eof
        :ok = Log.close(log)
      end
    end

    test "a device that fails answers its own error, from an indexed position too" do
      directory = TmpDir.path("malachi_read_frames")
      on_exit(fn -> File.rm_rf!(directory) end)
      FaultySegmentStore.start()
      {:ok, log} = Log.open(directory, store: FaultySegmentStore, format: :record)
      {:ok, log, 0, 1} = Log.append(log, recs(~w(a b)))
      {:ok, log} = Log.sync(log)

      FaultySegmentStore.fail_reads_from(directory, 1, {:error, :eio})
      assert {:ok, %{first: 0}} = Log.read_frames(log, 0, 2, @big)
      assert Log.read_frames(log, 1, 2, @big) == {:error, :eio}
    end

    test "a closed file is a storage error, never damage", %{tmp_dir: dir} do
      store = seed(dir, :record, for(i <- 0..9, do: ["v#{i}"]), index_interval: 1)
      :ok = ElixirStore.close(store)

      for offset <- [0, 5] do
        assert {:error, reason} = ElixirStore.read_frames(store, offset, 10, @big)
        assert is_atom(reason)
      end
    end
  end

  describe "read_batches/4, for a consumer" do
    @limits %{max_bytes: @big, max_frame: @big}

    test "starts at the batch holding the offset and answers it whole, however few records were asked for",
         %{tmp_dir: dir} do
      store = seed(dir, :batch, [~w(a b c), ~w(d e), ~w(f)], index_interval: 1)

      assert {:ok, %{first: 0, last: 2, count: 3, stamped: 0}} = ElixirStore.read_batches(store, 0, 1, @limits)
      assert {:ok, %{first: 0, last: 2}} = ElixirStore.read_batches(store, 1, 3, @limits)
      assert {:ok, %{first: 0, last: 4}} = ElixirStore.read_batches(store, 1, 4, @limits)
      assert {:ok, %{first: 3, last: 5}} = ElixirStore.read_batches(store, 4, 100, @limits)
      assert {:ok, %{first: 0, last: 2}} = ElixirStore.read_batches(store, 2, 100, %{@limits | max_bytes: 1})
      assert ElixirStore.read_batches(store, 6, 1, @limits) == :eof
    end

    test "a record segment answers the records asked for", %{tmp_dir: dir} do
      store = seed(dir, :record, [~w(a b c d)], base_offset: 10)
      assert {:ok, %{format: :record, first: 11, last: 12}} = ElixirStore.read_batches(store, 11, 2, @limits)
      assert ElixirStore.read_batches(store, 9, 2, @limits) == {:error, :out_of_range}
    end

    test "a frame above the limit is answered with its size, wherever it is on the way", %{tmp_dir: dir} do
      large = String.duplicate("x", 300_000)

      for {format, id} <- [record: "r", batch: "b"] do
        store = seed(Path.join(dir, id), format, [["a"], [large], ["c"]], index_interval: 10_000_000)
        limits = %{max_bytes: 1_000, max_frame: 100_000}
        [_a, {1, _position, size}, _c] = frames(format, File.read!(path(Path.join(dir, id))))

        assert {:ok, %{first: 0, last: 0}} = ElixirStore.read_batches(store, 0, 3, limits)
        assert ElixirStore.read_batches(store, 1, 1, limits) == {:large_frame, size}
        assert ElixirStore.read_batches(store, 2, 1, limits) == {:large_frame, size}
        assert {:ok, %{first: 1, last: 1}} = ElixirStore.read_batches(store, 1, 3, %{limits | max_frame: size})
        assert {:ok, %{first: 2}} = ElixirStore.read_batches(store, 2, 1, %{limits | max_frame: size})
      end
    end

    test "a header that is damaged is reported when the read reaches it, after what comes before", %{tmp_dir: dir} do
      store = seed(dir, :batch, [~w(a b), ~w(c d), ~w(e)], index_interval: 1)
      {2, position, _size} = dir |> path() |> File.read!() |> then(&frames(:batch, &1)) |> Enum.at(1)
      flip(path(dir), position)

      assert {:ok, %{first: 0, last: 1}} = ElixirStore.read_batches(store, 0, 9, @limits)
      assert ElixirStore.read_batches(store, 3, 9, @limits) == {:error, {:damaged, 2, :bad_magic}}
      assert {:ok, %{first: 4}} = ElixirStore.read_batches(store, 4, 9, @limits)
    end

    test "damage only a CRC shows is left to the reader, who takes nothing from that frame on", %{tmp_dir: dir} do
      for {format, id} <- [record: "r", batch: "b"] do
        store = seed(Path.join(dir, id), format, [~w(a b), ~w(c), ~w(d)], index_interval: 1)
        file = path(Path.join(dir, id))
        {2, position, size} = file |> File.read!() |> then(&frames(format, &1)) |> Enum.find(&(elem(&1, 0) == 2))
        flip(file, position + size - 1)

        assert {:ok, %{first: 0, last: 3, bytes: bytes}} = ElixirStore.read_batches(store, 0, 9, @limits)
        assert {:ok, read} = StoredRead.records(format, bytes, 0, 9, @big)
        assert Enum.map(read, & &1.value) == ~w(a b)

        assert {:ok, %{first: 2, bytes: bytes}} = ElixirStore.read_batches(store, 2, 9, @limits)
        assert StoredRead.records(format, bytes, 2, 9, @big) in [{:ok, []}, {:error, :bad_crc}]
      end
    end

    test "the walk to the frame and the run are one read, and the run is as long as asked for", %{tmp_dir: dir} do
      values = for i <- 1..400, do: "#{i}" <> String.duplicate("x", 60)

      for {format, id} <- [record: "r", batch: "b"] do
        store = seed(Path.join(dir, id), format, Enum.map(values, &[&1]), [])
        stored = File.read!(path(Path.join(dir, id)))
        frames = frames(format, stored)

        for offset <- [0, 1, 39, 200, 399], max_bytes <- [1, 500, 5_000, @big] do
          {:ok, run} = ElixirStore.read_batches(store, offset, 1_000, %{@limits | max_bytes: max_bytes})
          {^offset, position, size} = Enum.at(frames, offset)
          assert run.first == offset
          assert run.bytes == binary_part(stored, position, byte_size(run.bytes))
          # no frame that would still have fit was left out
          assert byte_size(run.bytes) + size > max_bytes or run.last == 399
          assert byte_size(run.bytes) <= max(max_bytes, size)
        end
      end
    end

    test "a declared hole is stepped over, and never entered", %{tmp_dir: dir} do
      store = seed(dir, :batch, [~w(a b), ~w(c d), ~w(e)], index_interval: 1)
      [_first, {2, position, size}, _last] = dir |> path() |> File.read!() |> then(&frames(:batch, &1))
      holed = %{store | holes: [{2, 2, :exact, position + size}]}

      assert {:ok, %{first: 0, last: 1}} = ElixirStore.read_batches(holed, 1, 9, @limits)
      assert {:ok, %{first: 4, last: 4}} = ElixirStore.read_batches(holed, 3, 9, @limits)
      # A batch that says it goes on into the hole, and a hole that takes the rest of the file.
      assert ElixirStore.read_batches(%{store | holes: [{1, 3, :exact, position + size}]}, 0, 9, @limits) ==
               {:error, {:damaged, 0, :past_the_readable_end}}

      assert ElixirStore.read_batches(%{store | holes: [{2, 3, :exact, position + size}]}, 2, 9, @limits) ==
               {:error, {:offset_gap, 2, 5}}
    end

    test "an index that lies costs a walk from the start, never another answer", %{tmp_dir: dir} do
      store = seed(dir, :batch, [~w(a b), ~w(c d), ~w(e)], index_interval: 1)
      expected = ElixirStore.read_batches(store, 3, 9, @limits)
      {4, last, _size} = dir |> path() |> File.read!() |> then(&frames(:batch, &1)) |> List.last()

      for wrong <- [last, last + 3, 1_000_000] do
        assert ElixirStore.read_batches(%{store | index: :array.from_list([{2, wrong}])}, 3, 9, @limits) == expected
      end
    end
  end

  property "copying any range, with any budget, gives the frames' own bytes or says where the batch ends" do
    check all(
            format <- member_of([:record, :batch]),
            appends <-
              list_of(list_of(string(:alphanumeric, max_length: 60), min_length: 1, max_length: 6),
                min_length: 1,
                max_length: 12
              ),
            budget <- integer(1..400),
            start <- integer(0..80),
            max_runs: 60
          ) do
      dir = TmpDir.path("malachi_read_frames_prop")
      store = seed(dir, format, appends, index_interval: 64)
      bytes = File.read!(path(dir))
      total = appends |> List.flatten() |> length()
      start = rem(start, total)

      case Enum.find(frames(format, bytes), fn {base, _position, _size} -> base == start end) do
        {_base, position, _size} ->
          assert {runs, :eof} = copy(&ElixirStore.read_frames(store, &1, &2, budget), start, total)
          assert joined(runs) == binary_part(bytes, position, byte_size(bytes) - position)
          assert Enum.sum(for run <- runs, do: run.count) == total - start

        nil ->
          assert {:inside, last} = ElixirStore.read_frames(store, start, total, budget)
          assert last in start..(total - 1)
      end

      :ok = ElixirStore.close(store)
      File.rm_rf!(dir)
    end
  end
end
