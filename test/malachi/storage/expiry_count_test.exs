defmodule Malachi.Storage.ExpiryCountTest do
  @moduledoc "What a segment file and a log say about the expiry of what they hold, whatever happened to them."
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.BatchCodec
  alias Malachi.Log
  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Expiry
  alias Malachi.Log.FrameRun
  alias Malachi.Log.Frames
  alias Malachi.Log.Manifest
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore

  @moduletag :tmp_dir
  @id "00000000000000000000"

  defp rec(value, nil), do: Record.new(value, timestamp: 1)
  defp rec(value, at), do: Record.new(value, timestamp: 1, headers: [{"h", "v"}, {Expiry.stamp_header(), "#{at}"}])

  defp store(dir, format, expiries) do
    {:ok, store} = ElixirStore.open(dir, @id, base_offset: 0, format: format)

    expiries
    |> Enum.chunk_every(3)
    |> Enum.reduce(store, fn chunk, store ->
      {:ok, store, _first, _last} = ElixirStore.append(store, Enum.map(chunk, &rec("v", &1)))
      {:ok, store} = ElixirStore.sync(store)
      store
    end)
  end

  defp count(expiries), do: expiries |> Enum.map(&Expiry.tally/1) |> Enum.reduce(Expiry.empty(), &Expiry.merge/2)

  # What a restart says of records stored in frames of `size`: the count stops after the first frame that holds a
  # record without a stamp, and any frame past it leaves the answer unknown.
  defp recovered(expiries, size) do
    counted = expiries |> Enum.chunk_every(size) |> Enum.drop_while(&Enum.all?/1)
    if length(counted) > 1, do: :unknown, else: count(expiries)
  end

  defp manifest_path(dir), do: SegmentFiles.path(dir, @id, :manifest)

  for format <- [:record, :batch] do
    describe "a #{format} segment" do
      @describetag format: format

      property "counts the same as it is written, verified and cut, and while all are stamped as it is recovered", %{
        tmp_dir: dir,
        format: format
      } do
        check all(
                expiries <- list_of(one_of([constant(nil), integer(0..99)]), min_length: 1, max_length: 10),
                keep <- integer(1..length(expiries)),
                max_runs: 25
              ) do
          dir = Path.join(dir, "#{System.unique_integer([:positive])}")
          recovered = recovered(expiries, if(format == :record, do: 1, else: 3))
          store = store(dir, format, expiries)
          assert ElixirStore.expiry(store) == count(expiries)

          :ok = ElixirStore.close(store)
          assert {:ok, %{expiry: verified}} = ElixirStore.verify(dir, @id, base_offset: 0)
          assert verified == count(expiries)

          {:ok, store} = ElixirStore.recover(dir, @id, base_offset: 0)
          assert ElixirStore.expiry(store) == recovered

          {:ok, store} = ElixirStore.truncate_to(store, keep)
          cut = if keep == length(expiries), do: recovered, else: count(Enum.take(expiries, keep))
          assert ElixirStore.expiry(store) == cut
          :ok = ElixirStore.close(store)
        end
      end

      test "records its count as it seals, and a rebuild finds it again", %{tmp_dir: dir, format: format} do
        store = store(dir, format, [5, nil, 9, 7])
        {:ok, store} = ElixirStore.seal(store)
        :ok = ElixirStore.close(store)

        assert {:ok, %Manifest{expiry: {3, 9}} = manifest} = Manifest.read(manifest_path(dir))
        assert {:ok, %{expiry: {3, 9}}} = ElixirStore.verify(dir, @id, [])

        File.rm!(manifest_path(dir))
        assert :ok = ElixirStore.rebuild_index(dir, @id)
        assert Manifest.read(manifest_path(dir)) == {:ok, manifest}
      end

      test "a manifest from before the count is not damage, and says nothing", %{tmp_dir: dir, format: format} do
        store = store(dir, format, [5, 9])
        {:ok, store} = ElixirStore.seal(store)
        :ok = ElixirStore.close(store)
        {:ok, manifest} = Manifest.read(manifest_path(dir))
        :ok = Manifest.write(manifest_path(dir), %{manifest | expiry: :unknown})

        assert {:ok, _counts} = ElixirStore.verify(dir, @id, [])
        assert Log.directory_expiry(dir) == :unknown

        :ok = Manifest.write(manifest_path(dir), %{manifest | expiry: {1, 9}})
        assert {:error, %{reason: :bad_manifest, detail: :mismatch}} = ElixirStore.verify(dir, @id, [])
      end

      test "hands a copy its frames saying whether any is stamped", %{tmp_dir: dir, format: format} do
        plain = store(Path.join(dir, "plain"), format, [nil, nil])
        assert {:ok, %{stamped: 0}} = ElixirStore.read_frames(plain, 0, 2, 1_000_000)

        stamped = store(Path.join(dir, "stamped"), format, [nil, 4])
        assert {:ok, run} = ElixirStore.read_frames(stamped, 0, 2, 1_000_000)
        refute Map.has_key?(run, :stamped)
      end
    end
  end

  describe "a log" do
    test "adds its files and the segment it is writing", %{tmp_dir: dir} do
      {:ok, log} = Log.open(dir, format: :batch)
      assert Log.expiry(log) == {0, nil}

      {:ok, log, _first, _last} = Log.append(log, [rec("a", 5), rec("b", 9)])
      {:ok, log} = Log.sync(log)
      {:ok, log} = Log.roll(log)
      assert Log.expiry(log) == {2, 9}

      {:ok, log, _first, _last} = Log.append(log, [rec("c", 7), rec("d", nil)])
      {:ok, log} = Log.sync(log)
      assert Log.expiry(log) == {3, 9}

      {:ok, log} = Log.seal(log)
      :ok = Log.close(log)
      assert Log.directory_expiry(dir) == {3, 9}
    end

    # Recovery reads 64 KiB at a time. The sizes are odd so that stamps fall on both sides of a window's end.
    test "a scan finds every stamp, wherever the reads of the file cut it", %{tmp_dir: dir} do
      # stamped every so many records, what a scrub counts, and what a restart does
      for {every, verified, restarted} <- [{1, {150, 150}, {150, 150}}, {3, {50, 150}, :unknown}],
          format <- [:record, :batch],
          size <- [1_013, 65_521] do
        dir = Path.join(dir, "#{every}-#{format}-#{size}")
        {:ok, log} = Log.open(dir, format: format)
        records = for n <- 1..150, do: %{rec("v", if(rem(n, every) == 0, do: n)) | value: String.duplicate("v", size)}

        log =
          Enum.reduce(Enum.chunk_every(records, 2), log, fn batch, log ->
            {:ok, log, _first, _last} = Log.append(log, batch)
            log
          end)

        {:ok, log} = Log.sync(log)
        assert Log.expiry(log) == verified
        :ok = Log.close(log)
        assert {:ok, %{expiry: ^verified}} = ElixirStore.verify(dir, @id, base_offset: 0)

        {:ok, log} = Log.recover(dir, format: format)
        assert Log.expiry(log) == restarted
        :ok = Log.close(log)
      end
    end

    test "a restart that lost count seals a segment that still verifies and can be appended to", %{tmp_dir: dir} do
      for format <- [:record, :batch] do
        dir = Path.join(dir, "#{format}")
        :ok = dir |> store(format, [nil, nil, nil, nil]) |> ElixirStore.close()

        {:ok, store} = ElixirStore.recover(dir, @id, base_offset: 0)
        {:ok, store, 4, 4} = ElixirStore.append(store, [rec("v", 7)])
        {:ok, store} = ElixirStore.seal(store)
        assert ElixirStore.expiry(store) == :unknown
        :ok = ElixirStore.close(store)

        assert {:ok, %{expiry: {1, 7}}} = ElixirStore.verify(dir, @id, [])
        assert Log.directory_expiry(dir) == :unknown
      end
    end

    test "a file that cannot say makes the whole answer unknown", %{tmp_dir: dir} do
      {:ok, log} = Log.open(dir, format: :record)
      {:ok, log, _first, _last} = Log.append(log, [rec("a", 5)])
      {:ok, log} = Log.sync(log)
      {:ok, log} = Log.roll(log)
      File.rm!(manifest_path(dir))

      assert Log.expiry(log) == :unknown
      assert Log.directory_expiry(dir) == :unknown
      :ok = Log.close(log)
    end

    test "a directory with no file, or none at all, is unknown", %{tmp_dir: dir} do
      assert Log.directory_expiry(dir) == :unknown
      assert Log.directory_expiry(Path.join(dir, "absent")) == :unknown
    end
  end

  describe "frames" do
    test "a compressed batch is inflated to be counted, unless told to skip it" do
      entries = for at <- [nil, 3, 8], do: {rec("v", at), false}
      frame = entries |> BatchCodec.build(:zstd) |> BatchFrame.encode(0)

      assert {:ok, %{expiry: {2, 8}}, _size, <<>>} = Frames.summarize_one(:batch, frame)
      assert {:ok, %{expiry: :unknown}, _size, <<>>} = Frames.summarize_one(:batch, frame, :skip)

      # compression can hide the stamp's name from a search of its bytes, which is not taken for its answer
      assert {:ok, %{expiry: {2, 8}}, _size, <<>>} = Frames.summarize_one(:batch, frame, :unstamped)
    end

    test "a batch that checks out and does not read is unknown" do
      built = BatchCodec.build([{rec("v", 3), false}], :none)

      for bad <- [%{built | count: 2}, %{built | codec: :zstd}] do
        assert {:ok, %{expiry: :unknown}, _size, <<>>} =
                 Frames.summarize_one(:batch, BatchFrame.encode(bad, 0))
      end
    end

    test "a record that checks out and does not read is unknown" do
      header = Expiry.stamp_header()
      short = <<0::64, 1::64, 0::8, 0::32, 0::32, 2::32, byte_size(header)::32, header::binary>>

      for payload <- [short, <<0::64, 1::64, 0::8, 900::32, 0::256>>] do
        frame = <<0x4D51::16, byte_size(payload)::32, :erlang.crc32(payload)::32, payload::binary>>
        assert {:ok, %{expiry: :unknown}, _size, <<>>} = Frames.summarize_one(:record, frame)
      end
    end

    test "the stamp's name in a value or a key is not a stamp" do
      name = Expiry.stamp_header()
      record = Record.new(name, key: name, timestamp: 1, headers: [{"x", name}])

      for format <- [:record, :batch] do
        assert [{0, frame, _size, %{expiry: {0, nil}}}] = FrameRun.build(format, [record], 0)
        assert {:ok, %{expiry: {0, nil}}, _size, <<>>} = Frames.summarize_one(format, frame)
      end
    end
  end
end
