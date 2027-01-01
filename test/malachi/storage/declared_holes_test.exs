defmodule Malachi.Storage.DeclaredHolesTest do
  # A sealed file whose version 2 manifest declares holes is recovered and read across them: every frame
  # past a hole is served, nothing inside one is, and damage the manifest does not declare still stops the
  # file where it always did. The manifest is believed only when it names this file and the file is sealed.
  use ExUnit.Case, async: true

  import Malachi.Test.SegmentBytes

  alias Malachi.Log
  alias Malachi.Log.Manifest
  alias Malachi.Log.SegmentFiles

  @moduletag :tmp_dir

  # A byte inside the CRC of each format, far from every length.
  @inside_crc 20

  defp segment_directory(%{tmp_dir: tmp_dir}) do
    directory = Path.join(tmp_dir, "events-0-0")
    File.mkdir_p!(directory)
    directory
  end

  # `count` one-record frames of `format` from `base`, with the byte `at` bytes into each frame of `damaged`
  # xored with `mask`, written as the file of `base` in `directory`.
  defp write_damaged(directory, format, count, damaged, opts \\ []) do
    base = Keyword.get(opts, :base, 0)
    at = Keyword.get(opts, :at, @inside_crc)
    mask = Keyword.get(opts, :mask, 0x01)

    bytes = for i <- base..(base + count - 1), into: <<>>, do: frame(format, i)
    starts = frame_starts(bytes, format)
    bytes = Enum.reduce(damaged, bytes, fn index, bytes -> xor(bytes, Enum.at(starts, index) + at, mask) end)
    write_segment(directory, bytes, Keyword.get(opts, :prealloc, 0), SegmentFiles.id(base))
  end

  defp frame(:record, offset), do: record_frame(offset, "value-#{offset}")
  defp frame(:batch, offset), do: batch_frame(offset, ["value-#{offset}"])

  # The descriptors a log holds close with the test process that opened them.
  defp recover!(directory, format) do
    {:ok, log} = Log.recover(directory, format: format)
    log
  end

  defp offsets({:ok, records}), do: Enum.map(records, & &1.offset)
  defp offsets(other), do: other

  for format <- [:record, :batch] do
    describe "a #{format} file with one declared hole in the middle" do
      setup context do
        directory = segment_directory(context)
        write_damaged(directory, unquote(format), 6, [2])
        measured = declare_holes!(directory, unquote(format))
        assert [%{from: 2, count: 1, bound: :exact}] = measured.holes
        %{directory: directory, measured: measured}
      end

      test "recovers undamaged, ending where the segment ends", %{directory: directory, measured: measured} do
        log = recover!(directory, unquote(format))

        refute Log.damaged?(log)
        assert log.next_offset == 6
        assert Log.logical_bytes(log) == measured.logical_bytes
      end

      test "serves each side of the hole, and nothing inside it", %{directory: directory} do
        log = recover!(directory, unquote(format))

        assert offsets(Log.read(log, 0, 100)) == [0, 1]
        assert offsets(Log.read(log, 1, 100)) == [1]
        assert offsets(Log.read(log, 3, 100)) == [3, 4, 5]
        assert offsets(Log.read(log, 5, 100)) == [5]
        assert Log.read(log, 6, 100) == :eof
      end

      test "a read inside the hole starts past it", %{directory: directory} do
        log = recover!(directory, unquote(format))
        assert offsets(Log.read(log, 2, 100)) == [3, 4, 5]
      end

      test "a page is cut by its budget on either side", %{directory: directory} do
        log = recover!(directory, unquote(format))

        assert offsets(Log.read(log, 0, 1)) == [0]
        assert offsets(Log.read(log, 3, 2)) == [3, 4]
      end

      test "an index that only reaches the hole is not followed past it", context do
        # An index of every frame before the hole, and none past it.
        directory = segment_directory(%{context | tmp_dir: Path.join(context.tmp_dir, "indexed")})
        path = write_damaged(directory, unquote(format), 6, [2])
        [first, second | _] = frame_starts(File.read!(path), unquote(format))
        File.write!(SegmentFiles.path(directory, SegmentFiles.id(0), :index), <<0::64, first::64, 1::64, second::64>>)
        declare_holes!(directory, unquote(format))
        log = recover!(directory, unquote(format))

        assert offsets(Log.read(log, 4, 100)) == [4, 5]
        assert offsets(Log.read(log, 1, 100)) == [1]
      end

      test "an index entry past the hole is followed, and one that lies is checked from the stretch's start",
           %{directory: directory} do
        [path] = Path.wildcard(Path.join(directory, "*.log"))
        position = Enum.at(frame_starts(File.read!(path), unquote(format)), 4)
        index_path = SegmentFiles.path(directory, SegmentFiles.id(0), :index)

        File.write!(index_path, <<4::64, position::64>>)
        log = recover!(directory, unquote(format))
        assert offsets(Log.read(log, 5, 100)) == [5]

        # Inside the frame it names: the read from it decodes nothing.
        File.write!(index_path, <<4::64, position + 1::64>>)
        log = recover!(directory, unquote(format))
        assert offsets(Log.read(log, 4, 100)) == [4, 5]
      end

      test "damage the manifest does not declare still stops the file there", %{directory: directory} do
        [path] = Path.wildcard(Path.join(directory, "*.log"))
        bytes = File.read!(path)
        position = Enum.at(frame_starts(bytes, unquote(format)), 4) + @inside_crc
        File.write!(path, xor(bytes, position, 0x01))

        log = recover!(directory, unquote(format))
        assert Log.damaged?(log)
        assert log.next_offset == 4
        assert offsets(Log.read(log, 3, 100)) == [3]
      end
    end

    describe "a #{format} file with holes declared elsewhere" do
      test "two holes leave three stretches, each served", context do
        directory = segment_directory(context)
        # A jump lands on a batch frame only with a second one chained behind it, so the holes are two frames
        # apart.
        write_damaged(directory, unquote(format), 6, [1, 4])
        assert [%{from: 1}, %{from: 4}] = declare_holes!(directory, unquote(format)).holes

        log = recover!(directory, unquote(format))
        refute Log.damaged?(log)
        assert offsets(Log.read(log, 0, 100)) == [0]
        assert offsets(Log.read(log, 1, 100)) == [2, 3]
        assert offsets(Log.read(log, 3, 100)) == [3]
        assert offsets(Log.read(log, 4, 100)) == [5]
      end

      test "a hole at the first frame", context do
        directory = segment_directory(context)
        write_damaged(directory, unquote(format), 4, [0])
        assert [%{from: 0, count: 1}] = declare_holes!(directory, unquote(format)).holes

        log = recover!(directory, unquote(format))
        assert offsets(Log.read(log, 0, 100)) == [1, 2, 3]
        assert offsets(Log.read(log, 2, 100)) == [2, 3]
      end

      test "a hole at the last frame ends the segment at its ceiling", context do
        directory = segment_directory(context)
        write_damaged(directory, unquote(format), 4, [3], prealloc: 4096)
        measured = declare_holes!(directory, unquote(format))
        assert [%{from: 3, bound: :upper_bound}] = measured.holes

        log = recover!(directory, unquote(format))
        refute Log.damaged?(log)
        assert log.next_offset == measured.end_offset
        assert offsets(Log.read(log, 0, 100)) == [0, 1, 2]
        assert Log.read(log, 3, 100) == {:ok, []}
        assert Log.read(log, measured.end_offset, 100) == :eof
      end

      test "a hole in a file before the last one", context do
        directory = segment_directory(context)
        write_damaged(directory, unquote(format), 4, [1])
        write_damaged(directory, unquote(format), 3, [], base: 4)
        assert [%{from: 1}] = declare_holes!(directory, unquote(format), 0, end_limit: 4).holes

        log = recover!(directory, unquote(format))
        assert offsets(Log.read(log, 0, 100)) == [0]
        assert offsets(Log.read(log, 1, 100)) == [2, 3]
        assert offsets(Log.read(log, 4, 100)) == [4, 5, 6]
      end
    end

    test "#{format}: damage in a stretch of a file before the last one ends that stretch there", context do
      directory = segment_directory(context)
      path = write_damaged(directory, unquote(format), 5, [1])
      write_damaged(directory, unquote(format), 3, [], base: 5)
      declare_holes!(directory, unquote(format), 0, end_limit: 5)

      # A file before the last one is opened, not recovered, so the damage is met only by the read.
      bytes = File.read!(path)
      File.write!(path, xor(bytes, Enum.at(frame_starts(bytes, unquote(format)), 3) + @inside_crc, 0x01))

      log = recover!(directory, unquote(format))
      assert offsets(Log.read(log, 2, 100)) == [2]
      assert Log.read(log, 3, 100) == {:ok, []}
      assert offsets(Log.read(log, 5, 100)) == [5, 6, 7]
    end

    describe "a #{format} manifest that is not believed" do
      setup context do
        directory = segment_directory(context)
        write_damaged(directory, unquote(format), 6, [2])
        %{directory: directory}
      end

      test "naming another segment directory", %{directory: directory} do
        declare_holes!(directory, unquote(format), 0, manifest: [segment: "events-0-1"])
        assert_unbelieved(directory, unquote(format))
      end

      test "naming another base offset", %{directory: directory} do
        declare_holes!(directory, unquote(format), 0, manifest: [base_offset: 1])
        assert_unbelieved(directory, unquote(format))
      end

      test "for a file whose size changed", %{directory: directory} do
        declare_holes!(directory, unquote(format))
        [path] = Path.wildcard(Path.join(directory, "*.log"))
        File.write!(path, <<0>>, [:append])
        assert_unbelieved(directory, unquote(format))
      end

      test "for a file with no seal marker", %{directory: directory} do
        declare_holes!(directory, unquote(format))
        File.rm!(SegmentFiles.path(directory, SegmentFiles.id(0), :seal_marker))
        {:ok, log} = Log.recover(directory, format: unquote(format))
        assert Log.damaged?(log)
        assert offsets(Log.read(log, 3, 100)) != [3, 4, 5]
        Log.close(log)
      end

      for {name, holes} <- [
            {"out of order", [{3, 1, :exact, 100}, {1, 1, :exact, 50}]},
            {"resuming backwards", [{1, 1, :exact, 100}, {3, 1, :exact, 50}]},
            {"touching", [{1, 1, :exact, 50}, {2, 1, :exact, 100}]},
            {"resuming past the file", [{2, 1, :exact, 1_000_000}]}
          ] do
        test "declaring holes #{name}", %{directory: directory} do
          declare_holes!(directory, unquote(format), 0, manifest: [holes: unquote(Macro.escape(holes))])
          assert_unbelieved(directory, unquote(format))
        end
      end
    end
  end

  for format <- [:record, :batch] do
    describe "scrubbing a #{format} file with a declared hole" do
      setup context do
        directory = segment_directory(context)
        path = write_damaged(directory, unquote(format), 6, [2])
        measured = declare_holes!(directory, unquote(format))
        %{directory: directory, path: path, measured: measured, lost: [{2, 1, :exact}]}
      end

      test "verifies clean across the hole, given the seal's stretches or only the manifest",
           %{directory: directory, measured: measured, lost: lost} do
        for opts <- [[lost: lost], []] do
          assert {:ok, counts} = Log.verify(directory, [format: unquote(format)] ++ opts)
          assert counts.records == 5
          assert counts.logical_bytes == measured.logical_bytes
        end
      end

      test "verifies clean against the seal's stretches with the manifest gone", %{directory: directory, lost: lost} do
        File.rm!(manifest_path(directory))
        assert {:ok, %{records: 5}} = Log.verify(directory, format: unquote(format), lost: lost)
        assert {:error, %{reason: _damaged}} = Log.verify(directory, format: unquote(format))
      end

      test "reports damage the seal did not declare", %{directory: directory, path: path, lost: lost} do
        bytes = File.read!(path)
        File.write!(path, xor(bytes, Enum.at(frame_starts(bytes, unquote(format)), 4) + @inside_crc, 0x01))

        assert {:error, %{position: position}} = Log.verify(directory, format: unquote(format), lost: lost)
        assert position < byte_size(bytes)
      end

      test "a rotted manifest is rebuilt as the version 2 it was, from the seal's stretches",
           %{directory: directory, lost: lost} do
        {:ok, before} = Manifest.read(manifest_path(directory))
        File.write!(manifest_path(directory), "rotted")

        assert {:error, %{reason: :bad_manifest}} = Log.verify(directory, format: unquote(format), lost: lost)
        assert :ok = Log.rebuild_index(directory, format: unquote(format), lost: lost)
        assert Manifest.read(manifest_path(directory)) == {:ok, before}

        log = recover!(directory, unquote(format))
        assert offsets(Log.read(log, 3, 100)) == [3, 4, 5]
      end

      test "a rebuild from the manifest alone keeps its holes, and indexes past them", %{directory: directory} do
        {:ok, before} = Manifest.read(manifest_path(directory))
        assert :ok = Log.rebuild_index(directory, format: unquote(format), index_interval: 1)
        assert Manifest.read(manifest_path(directory)) == {:ok, before}

        index = File.read!(SegmentFiles.path(directory, SegmentFiles.id(0), :index))
        assert for(<<offset::64, _position::64 <- index>>, do: offset) == [0, 1, 3, 4, 5]
        assert {:ok, %{records: 5}} = Log.verify(directory, format: unquote(format))
      end

      test "with neither the seal's stretches nor a believed manifest, nothing is rewritten", %{directory: directory} do
        File.write!(manifest_path(directory), "rotted")

        assert {:error, %{reason: _damaged}} = Log.rebuild_index(directory, format: unquote(format))
        assert File.read!(manifest_path(directory)) == "rotted"
      end

      test "stretches that do not match the damage are refused", %{directory: directory} do
        File.rm!(manifest_path(directory))

        for lost <- [[{1, 2, :exact}], [{2, 2, :exact}], [{2, 1, :exact}, {4, 1, :exact}]] do
          assert {:error, :undeclared_damage} = Log.rebuild_index(directory, format: unquote(format), lost: lost)
          assert {:error, %{reason: _damaged}} = Log.verify(directory, format: unquote(format), lost: lost)
        end

        refute File.exists?(manifest_path(directory))
      end

      test "a log that declares holes is never cut", %{directory: directory} do
        log = recover!(directory, unquote(format))
        assert Log.truncate_to(log, 4) == {:error, :declared_holes}
        assert Log.truncate_to(log, 6) == {:ok, log}
      end
    end
  end

  test "a stretch running across two files is split between them", context do
    directory = segment_directory(context)
    # The last frame of the first file rotted, and the first frame of the second.
    write_damaged(directory, :record, 4, [3])
    write_damaged(directory, :record, 3, [0], base: 4)
    lost = [{3, 2, :exact}]

    assert {:ok, %{records: 5}} = Log.verify(directory, format: :record, lost: lost)
    for base <- [0, 4], do: File.touch!(SegmentFiles.path(directory, SegmentFiles.id(base), :seal_marker))
    assert :ok = Log.rebuild_index(directory, format: :record, lost: lost)

    for {base, hole} <- [{0, {3, 1, :exact}}, {4, {4, 1, :exact}}] do
      assert {:ok, %Manifest{holes: [{from, count, bound, _resume}]}} =
               Manifest.read(SegmentFiles.path(directory, SegmentFiles.id(base), :manifest))

      assert {from, count, bound} == hole
    end
  end

  test "a batch file whose manifest went missing is measured as damaged, and no version 1 is cached", context do
    directory = segment_directory(context)
    write_damaged(directory, :batch, 6, [2])
    declare_holes!(directory, :batch)
    File.rm!(manifest_path(directory))

    log = recover!(directory, :batch)
    assert Log.logical_bytes(log) == 0
    refute File.exists?(manifest_path(directory))
  end

  defp manifest_path(directory), do: SegmentFiles.path(directory, SegmentFiles.id(0), :manifest)

  test "a batch frame whose only damage is its base offset is never served", context do
    directory = segment_directory(context)
    # The last byte of the base offset, outside the CRC: the frame still decodes, one offset too high.
    write_damaged(directory, :batch, 5, [2], at: 9, mask: 0x01)
    assert [%{from: 2, count: 1}] = declare_holes!(directory, :batch).holes

    log = recover!(directory, :batch)
    assert offsets(Log.read(log, 0, 100)) == [0, 1]
    assert offsets(Log.read(log, 3, 100)) == [3, 4]
  end

  # A manifest moved, rewritten or not matching leaves the file damaged at its first damaged frame.
  defp assert_unbelieved(directory, format) do
    manifest_path = SegmentFiles.path(directory, SegmentFiles.id(0), :manifest)
    assert {:ok, %Manifest{}} = Manifest.read(manifest_path)

    {:ok, log} = Log.recover(directory, format: format)
    assert Log.damaged?(log)
    assert log.next_offset == 2
    assert offsets(Log.read(log, 0, 100)) == [0, 1]
    Log.close(log)
  end
end
