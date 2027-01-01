defmodule Malachi.Storage.StampScanTest do
  @moduledoc "How much a walk over a segment file does to learn what its records say about expiry."
  # async: false. `Malachi.Test.CallTrace` sets its patterns for the whole VM.
  use ExUnit.Case, async: false

  alias Malachi.Log.BatchFrame
  alias Malachi.Log.Expiry
  alias Malachi.Log.Record
  alias Malachi.Storage.ElixirStore
  alias Malachi.Test.CallTrace

  @moduletag :tmp_dir
  @id "00000000000000000000"

  # One frame that takes eight reads of the file (256 KiB each), its headers at the very end.
  defp large(dir, format, headers) do
    record = Record.new(String.duplicate("v", 2_000_000), timestamp: 1, headers: headers)
    {:ok, store} = ElixirStore.open(dir, @id, base_offset: 0, format: format)
    {:ok, store, 0, 0} = ElixirStore.append(store, [record])
    {:ok, store} = ElixirStore.sync(store)
    :ok = ElixirStore.close(store)
  end

  for format <- [:record, :batch] do
    test "a frame read in many pieces is searched for a stamp once it is whole (#{format})", %{tmp_dir: dir} do
      for {name, headers, expiry} <- [
            {"stamped", [{Expiry.stamp_header(), "7"}], {1, 7}},
            {"plain", [{"h", "v"}], {0, nil}}
          ] do
        dir = Path.join(dir, name)
        large(dir, unquote(format), headers)

        searches =
          CallTrace.calls([{Expiry, :maybe_stamped?, 1}], fn ->
            assert {:ok, %{expiry: ^expiry}} = ElixirStore.verify(dir, @id, base_offset: 0)
          end)

        # the frame, and what the file may hold behind it
        assert length(searches) in 1..2
      end
    end
  end

  test "measuring a copy, which does not answer with it, never looks for a stamp", %{tmp_dir: dir} do
    large(dir, :batch, [{Expiry.stamp_header(), "7"}])

    assert [] ==
             CallTrace.calls([{Expiry, :maybe_stamped?, 1}, {BatchFrame, :expiry, 1}], fn ->
               assert {:ok, %{end_offset: 1, records: 1, holes: []}} =
                        ElixirStore.measure(dir, @id, format: :batch, base_offset: 0)
             end)
  end
end
