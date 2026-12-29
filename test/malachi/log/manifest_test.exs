defmodule Malachi.Log.ManifestTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  import Bitwise

  alias Malachi.Log.Manifest
  alias Malachi.Log.Record
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore

  @moduletag :tmp_dir

  defp manifest(overrides \\ []) do
    struct!(
      Manifest,
      Keyword.merge(
        [format: :batch, record_count: 12, logical_bytes: 900, logical_hash: 0xDEADBEEF, stored_bytes: 400],
        overrides
      )
    )
  end

  property "encode then decode returns the same manifest" do
    check all(
            format <- member_of([:record, :batch]),
            records <- integer(0..1_000_000),
            logical <- integer(0..1_000_000_000),
            hash <- integer(0..0xFFFFFFFF),
            stored <- integer(0..1_000_000_000)
          ) do
      m =
        manifest(
          format: format,
          record_count: records,
          logical_bytes: logical,
          logical_hash: hash,
          stored_bytes: stored
        )

      assert Manifest.decode(Manifest.encode(m)) == {:ok, m}
    end
  end

  test "every single-bit flip, every cut, and anything else is refused" do
    binary = Manifest.encode(manifest())

    for bit <- 0..(byte_size(binary) * 8 - 1) do
      byte = div(bit, 8)
      <<head::binary-size(byte), b::8, tail::binary>> = binary
      assert Manifest.decode(<<head::binary, bxor(b, 1 <<< rem(bit, 8))::8, tail::binary>>) == {:error, :bad_manifest}
    end

    for cut <- 0..(byte_size(binary) - 1),
        do: assert(Manifest.decode(binary_part(binary, 0, cut)) == {:error, :bad_manifest})

    assert Manifest.decode(binary <> <<0>>) == {:error, :bad_manifest}
  end

  test "an unknown version or format is refused even with a valid CRC" do
    <<"MLMF", _version::8, rest::binary-size(29), _crc::32>> = Manifest.encode(manifest())
    body = <<"MLMF", 4::8, rest::binary>>
    assert Manifest.decode(<<body::binary, :erlang.crc32(body)::32>>) == {:error, :bad_manifest}

    <<"MLMF", 1::8, _format::8, rest::binary-size(28), _crc::32>> = Manifest.encode(manifest())
    body = <<"MLMF", 1::8, 7::8, rest::binary>>
    assert Manifest.decode(<<body::binary, :erlang.crc32(body)::32>>) == {:error, :bad_manifest}
  end

  describe "version 3, with what the records say about expiry" do
    test "goes there and back, stamped or not" do
      for expiry <- [{0, nil}, {5, 1_800_000_000_000}, {12, 0}] do
        m = manifest(expiry: expiry)
        assert <<"MLMF", 3::8, _rest::binary>> = binary = Manifest.encode(m)
        assert Manifest.decode(binary) == {:ok, m}
      end
    end

    test "versions 1 and 2 say nothing about expiry, never that there is none" do
      assert <<"MLMF", 1::8, _rest::binary>> = one = Manifest.encode(manifest())
      assert {:ok, %Manifest{expiry: :unknown}} = Manifest.decode(one)

      holes = [holes: [{3, 1, :exact, 120}], segment: "events-0-0", base_offset: 2, expiry: {5, 9}]
      assert <<"MLMF", 2::8, _rest::binary>> = two = Manifest.encode(manifest(holes))
      assert {:ok, %Manifest{expiry: :unknown}} = Manifest.decode(two)
    end

    test "a count its records cannot have is refused even with a valid CRC" do
      size = byte_size(Manifest.encode(manifest(expiry: {5, 9}))) - 20
      <<head::binary-size(size), _tail::binary>> = Manifest.encode(manifest(expiry: {5, 9}))

      for {stamped, at} <- [{13, 9}, {0, 9}] do
        body = <<head::binary, stamped::64, at::64>>
        assert Manifest.decode(<<body::binary, :erlang.crc32(body)::32>>) == {:error, :bad_manifest}
      end
    end
  end

  describe "version 2, for a file with lost stretches" do
    defp with_holes(overrides \\ []) do
      manifest(
        Keyword.merge(
          [holes: [{3, 1, :exact, 120}, {9, 40, :upper_bound, 400}], segment: "events-0-0", base_offset: 2],
          overrides
        )
      )
    end

    defp resealed(body), do: <<body::binary, :erlang.crc32(body)::32>>
    defp body_of(binary), do: binary_part(binary, 0, byte_size(binary) - 4)

    property "encode then decode returns the same manifest" do
      check all(
              holes <-
                list_of(
                  tuple(
                    {integer(0..1_000_000), integer(1..1_000_000), member_of([:exact, :upper_bound]),
                     integer(0..1_000_000)}
                  ),
                  min_length: 1,
                  max_length: 64
                ),
              segment <- string(:alphanumeric, min_length: 1, max_length: 80),
              base_offset <- integer(0..1_000_000_000)
            ) do
        m = with_holes(holes: holes, segment: segment, base_offset: base_offset)
        assert Manifest.decode(Manifest.encode(m)) == {:ok, m}
      end
    end

    test "a manifest with no hole is still written as version 1, byte for byte" do
      plain = Manifest.encode(manifest())

      assert <<"MLMF", 1::8, _rest::binary>> = plain
      assert byte_size(plain) == 38
      assert Manifest.encode(manifest(segment: "events-0-0", base_offset: 2)) == plain
    end

    test "every single-bit flip, every cut, and anything else is refused" do
      binary = Manifest.encode(with_holes())
      assert <<"MLMF", 2::8, _rest::binary>> = binary

      for bit <- 0..(byte_size(binary) * 8 - 1) do
        byte = div(bit, 8)
        <<head::binary-size(byte), b::8, tail::binary>> = binary
        assert Manifest.decode(<<head::binary, bxor(b, 1 <<< rem(bit, 8))::8, tail::binary>>) == {:error, :bad_manifest}
      end

      for cut <- 0..(byte_size(binary) - 1),
          do: assert(Manifest.decode(binary_part(binary, 0, cut)) == {:error, :bad_manifest})
    end

    test "an unknown bound, a hole count that disagrees with its entries, or no hole at all is refused" do
      body = body_of(Manifest.encode(with_holes(holes: [{3, 1, :exact, 120}])))
      bound_at = byte_size(body) - 9
      <<head::binary-size(bound_at), _bound, tail::binary>> = body
      assert Manifest.decode(resealed(<<head::binary, 7, tail::binary>>)) == {:error, :bad_manifest}

      count_at = byte_size(body) - 25 - 2
      <<head::binary-size(count_at), _count::16, entries::binary>> = body
      assert Manifest.decode(resealed(<<head::binary, 2::16, entries::binary>>)) == {:error, :bad_manifest}
      assert Manifest.decode(resealed(<<head::binary, 0::16>>)) == {:error, :bad_manifest}
    end

    test "describes only the file it names, where a version 1 manifest describes any" do
      assert Manifest.describes?(with_holes(), "events-0-0", 2)
      refute Manifest.describes?(with_holes(), "events-0-1", 2)
      refute Manifest.describes?(with_holes(), "events-0-0", 3)
      assert Manifest.describes?(manifest(), "anything", 99)
    end
  end

  test "trusted only while the data file keeps the size it had", %{tmp_dir: dir} do
    log = Path.join(dir, "x.log")
    path = Path.join(dir, "x.manifest")
    File.write!(log, :binary.copy(<<1>>, 400))
    :ok = Manifest.write(path, manifest())

    assert Manifest.trusted(path, log) == {:ok, manifest()}

    File.write!(log, :binary.copy(<<1>>, 200))
    assert Manifest.trusted(path, log) == :untrusted

    File.rm!(log)
    assert Manifest.trusted(path, log) == :untrusted
    assert Manifest.trusted(Path.join(dir, "absent.manifest"), log) == :untrusted
    assert Manifest.read(Path.join(dir, "absent.manifest")) == {:error, :enoent}
  end

  describe "through the store" do
    test "sealing writes a manifest of what the file holds, in either format", %{tmp_dir: dir} do
      for format <- [:record, :batch] do
        sub = Path.join(dir, Atom.to_string(format))
        {:ok, store} = ElixirStore.open(sub, "s", format: format)
        records = for v <- ~w(a b c), do: Record.new(v, timestamp: 1)
        {:ok, store, 0, 2} = ElixirStore.append(store, records)
        {:ok, store} = ElixirStore.seal(store)
        :ok = ElixirStore.close(store)

        assert {:ok, m} = Manifest.read(SegmentFiles.path(sub, "s", :manifest))
        assert m.format == format
        assert m.record_count == 3
        assert m.logical_bytes == records |> Enum.map(&Record.encoded_size/1) |> Enum.sum()
        assert m.stored_bytes == File.stat!(SegmentFiles.path(sub, "s", :log)).size
        assert {:ok, %{logical_hash: hash}} = ElixirStore.verify(sub, "s", [])
        assert m.logical_hash == hash
      end
    end

    test "a manifest that disagrees with its file is damage the index rebuild repairs", %{tmp_dir: dir} do
      {:ok, store} = ElixirStore.open(dir, "s", format: :batch)
      {:ok, store, _, _} = ElixirStore.append(store, [Record.new("a"), Record.new("b")])
      {:ok, store} = ElixirStore.seal(store)
      :ok = ElixirStore.close(store)
      path = SegmentFiles.path(dir, "s", :manifest)
      {:ok, good} = Manifest.read(path)

      :ok = Manifest.write(path, %{good | record_count: 1})
      assert {:error, %{reason: :bad_manifest, detail: :mismatch}} = ElixirStore.verify(dir, "s", [])

      File.write!(path, "garbage")
      assert {:error, %{reason: :bad_manifest, detail: :bad_manifest}} = ElixirStore.verify(dir, "s", [])

      assert ElixirStore.rebuild_index(dir, "s", []) == :ok
      assert Manifest.read(path) == {:ok, good}
      assert {:ok, _counts} = ElixirStore.verify(dir, "s", [])
    end

    test "a missing manifest is not damage, and a rebuild of a sealed segment writes it", %{tmp_dir: dir} do
      {:ok, store} = ElixirStore.open(dir, "s", format: :batch)
      {:ok, store, _, _} = ElixirStore.append(store, [Record.new("a")])
      {:ok, store} = ElixirStore.seal(store)
      :ok = ElixirStore.close(store)
      path = SegmentFiles.path(dir, "s", :manifest)
      {:ok, good} = Manifest.read(path)
      File.rm!(path)

      assert {:ok, _counts} = ElixirStore.verify(dir, "s", [])
      assert ElixirStore.rebuild_index(dir, "s", []) == :ok
      assert Manifest.read(path) == {:ok, good}
    end

    test "an active segment gets no manifest from a rebuild", %{tmp_dir: dir} do
      {:ok, store} = ElixirStore.open(dir, "s", format: :batch)
      {:ok, store, _, _} = ElixirStore.append(store, [Record.new("a")])
      {:ok, store} = ElixirStore.sync(store)
      :ok = ElixirStore.close(store)

      assert ElixirStore.rebuild_index(dir, "s", []) == :ok
      refute File.exists?(SegmentFiles.path(dir, "s", :manifest))
    end

    test "a truncation of a sealed segment rewrites its manifest", %{tmp_dir: dir} do
      {:ok, store} = ElixirStore.open(dir, "s", format: :batch)
      {:ok, store, _, _} = ElixirStore.append(store, for(v <- ~w(a b c d), do: Record.new(v, timestamp: 1)))
      {:ok, store} = ElixirStore.seal(store)
      {:ok, store} = ElixirStore.truncate_to(store, 2)
      :ok = ElixirStore.close(store)

      assert {:ok, %{record_count: 2} = m} = Manifest.read(SegmentFiles.path(dir, "s", :manifest))
      assert m.stored_bytes == File.stat!(SegmentFiles.path(dir, "s", :log)).size
      assert {:ok, %{records: 2}} = ElixirStore.verify(dir, "s", [])
    end
  end

  describe "the manifest a probe caches on a copy its own store never sealed" do
    # A follower's copy: written as a batch segment, never sealed by its store, so no marker and no manifest.
    defp follower_copy(dir, values, opts \\ []) do
      {:ok, store} = ElixirStore.open(dir, SegmentFiles.id(0), [format: :batch] ++ opts)
      {:ok, store, _, _} = ElixirStore.append(store, Enum.map(values, &Record.new(&1, timestamp: 1)))
      {:ok, store} = ElixirStore.sync(store)
      store
    end

    defp logical(dir), do: Malachi.Log.directory_logical_bytes(dir, [])
    defp manifest_path(dir), do: SegmentFiles.path(dir, SegmentFiles.id(0), :manifest)

    test "a copy that kept its preallocated tail is cached too, and then answered without a scan", %{tmp_dir: dir} do
      # A crash leaves the tail: the store trims it only when it seals or closes.
      store = follower_copy(dir, ~w(a b c), prealloc_bytes: 8192)
      log = SegmentFiles.log_path(dir, 0)
      assert File.stat!(log).size == 8192
      expected = ElixirStore.logical_bytes(store)

      assert logical(dir) == {:ok, expected}
      assert {:ok, %Manifest{stored_bytes: 8192, logical_bytes: ^expected}} = Manifest.read(manifest_path(dir))
      refute File.exists?(SegmentFiles.path(dir, SegmentFiles.id(0), :manifest_cache))

      # Answered from the cache: the frames are not read again while the size holds.
      File.write!(log, :binary.copy(<<0xAB>>, 8192))
      assert logical(dir) == {:ok, expected}
    end

    test "a copy that grows after it was cached is scanned and cached again", %{tmp_dir: dir} do
      store = follower_copy(dir, ~w(a))
      first = ElixirStore.logical_bytes(store)
      assert logical(dir) == {:ok, first}

      {:ok, store, _, _} = ElixirStore.append(store, [Record.new("b", timestamp: 1)])
      {:ok, store} = ElixirStore.sync(store)
      grown = ElixirStore.logical_bytes(store)
      assert grown > first

      assert logical(dir) == {:ok, grown}
      assert {:ok, %Manifest{logical_bytes: ^grown}} = Manifest.read(manifest_path(dir))
    end

    test "the scrub does not judge a cache: a stale or torn one on an unsealed copy is not damage", %{tmp_dir: dir} do
      store = follower_copy(dir, ~w(a b))
      :ok = ElixirStore.close(store)
      assert logical(dir) == {:ok, ElixirStore.logical_bytes(store)}

      # Stale: what a catch-up leaves behind before the next probe.
      {:ok, cached} = Manifest.read(manifest_path(dir))
      File.write!(manifest_path(dir), Manifest.encode(%{cached | record_count: 1}))
      assert {:ok, %{records: 2}} = ElixirStore.verify(dir, SegmentFiles.id(0), [])

      # Torn: what a power loss can leave of an unsynced write.
      File.write!(manifest_path(dir), <<>>)
      assert {:ok, %{records: 2}} = ElixirStore.verify(dir, SegmentFiles.id(0), [])

      # And the next probe replaces it with a good one.
      assert logical(dir) == {:ok, ElixirStore.logical_bytes(store)}
      assert {:ok, %Manifest{record_count: 2}} = Manifest.read(manifest_path(dir))
    end
  end
end
