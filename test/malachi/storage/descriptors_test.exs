defmodule Malachi.Storage.DescriptorsTest do
  # What an operation answers when the node has no file descriptor left: the refusal itself, never a finding about
  # a file nobody could open.
  use ExUnit.Case, async: true

  import Malachi.Test.SegmentBytes

  alias Malachi.Log
  alias Malachi.Log.Manifest
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.Descriptors
  alias Malachi.Test.DescriptorLimit

  describe "exhausted?/1" do
    test "knows both limits, bare or inside the tag of the step that met them" do
      for reason <- [:emfile, :enfile, {:seal_marker_unsynced, :emfile}, {:storage, {:format_marker, :enfile}}],
          do: assert(Descriptors.exhausted?(reason))
    end

    test "takes nothing else for one" do
      for reason <- [:eio, :enospc, :damaged_tail, {:seal_marker_unsynced, :eio}, {:damaged, 3, :emfile}, "emfile", nil],
          do: refute(Descriptors.exhausted?(reason))
    end
  end

  describe "on a node at its limit" do
    @describetag :tmp_dir

    # Six records with the third one damaged and declared lost by the seal, in a directory of its own.
    setup %{tmp_dir: tmp_dir} do
      directory = Path.join(tmp_dir, "events-0-0")
      File.mkdir_p!(directory)
      bytes = frames(:record, 6)
      third = bytes |> frame_starts(:record) |> Enum.at(2)
      write_segment(directory, xor(bytes, third + 20, 0x01), 0, SegmentFiles.id(0))
      declare_holes!(directory, :record)
      %{directory: directory, peer: DescriptorLimit.start_peer()}
    end

    test "a file whose declared holes cannot be read is refused, not recovered as damaged", context do
      %{directory: directory, peer: peer} = context
      recover = {Log, :recover, [directory, [format: :record]]}

      # The one descriptor left opens the file; the manifest beside it gets none.
      assert DescriptorLimit.apply_with(peer, 1, recover) == {:error, :emfile}

      assert {:ok, log} = DescriptorLimit.apply_with(peer, 2, recover)
      refute Log.damaged?(log)
      assert log.next_offset == 6

      read = {Log, :read, [log, 3, 10]}
      assert DescriptorLimit.apply_with(peer, 0, read) == {:error, :emfile}
      assert DescriptorLimit.apply_with(peer, 1, read) == {:error, :emfile}
      assert {:ok, [%{offset: 3}, %{offset: 4}, %{offset: 5}]} = DescriptorLimit.apply_with(peer, 2, read)
    end

    test "a file that cannot be opened is not measured as empty", %{directory: directory, peer: peer} do
      {:ok, bytes} = Log.directory_logical_bytes(directory)
      assert bytes > 0
      measure = {Log, :directory_logical_bytes, [directory]}

      assert {:error, reason} = DescriptorLimit.apply_with(peer, 0, measure)
      assert Descriptors.exhausted?(reason)
      assert DescriptorLimit.apply_with(peer, 1, measure) == {:ok, bytes}
    end

    test "a manifest nobody could open is not an untrusted one", %{directory: directory, peer: peer} do
      paths = for kind <- [:manifest, :log], do: SegmentFiles.path(directory, SegmentFiles.id(0), kind)

      assert DescriptorLimit.apply_with(peer, 0, {Manifest, :trusted, paths}) == {:error, :emfile}
      assert {:ok, %Manifest{holes: [{2, 1, :exact, _resume}]}} = apply(Manifest, :trusted, paths)
    end
  end
end
