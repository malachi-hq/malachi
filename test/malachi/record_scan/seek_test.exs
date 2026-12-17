defmodule Malachi.RecordScan.SeekTest do
  use ExUnit.Case, async: true

  alias Malachi.Log.Record
  alias Malachi.RecordScan.Seek

  defp segment(start, length, opened_at, sealed_at) do
    %{
      start_offset: start,
      length: length,
      state: if(sealed_at, do: :sealed, else: :active),
      opened_at: opened_at,
      sealed_at: sealed_at
    }
  end

  defp range(opts \\ []), do: Map.merge(%{id: {"t", 0}, parents: []}, Map.new(opts))

  # Three segments: [0, 10) open 100 to 200, [10, 20) open 200 to 300, and the active one from 20, open at 300.
  defp segments, do: [segment(10, 10, 200, 300), segment(0, 10, 100, 200), segment(20, nil, 300, nil)]

  test "earliest starts at the oldest retained segment, or at the logical start when a purge is past it" do
    assert Seek.earliest(range(), segments()) == %{at: 0, seeking: false}
    assert Seek.earliest(range(), Enum.drop(segments(), 1) |> Enum.drop(-1)) == %{at: 0, seeking: false}
    assert Seek.earliest(range(), [segment(10, 10, 200, 300)]) == %{at: 10, seeking: false}
    assert Seek.earliest(range(logical_start: 14), segments()) == %{at: 14, seeking: false}
    assert Seek.earliest(range(logical_start: 3), []) == %{at: 3, seeking: false}
  end

  test "the sealed end is where the last sealed segment ends" do
    assert Seek.sealed_end(segments()) == 20
    assert Seek.sealed_end([segment(0, nil, 1, nil)]) == 0
    assert Seek.sealed_end([]) == 0
  end

  test "by time, the first segment not sealed before the time is where the range starts looking" do
    assert Seek.timestamp(range(), segments(), 150) == %{at: 0, seeking: true}
    assert Seek.timestamp(range(), segments(), 200) == %{at: 0, seeking: true}
    assert Seek.timestamp(range(), segments(), 250) == %{at: 10, seeking: true}
    assert Seek.timestamp(range(), segments(), 9_999) == %{at: 20, seeking: true}
  end

  test "by time, a range sealed before the time starts at its end with nothing to look for" do
    retired = Enum.drop(segments(), -1)
    assert Seek.timestamp(range(), retired, 9_999) == %{at: 20, seeking: false}
    assert Seek.timestamp(range(logical_start: 30), retired, 9_999) == %{at: 30, seeking: false}
    assert Seek.timestamp(range(logical_start: 15), segments(), 150) == %{at: 15, seeking: true}
  end

  test "the bound is the start of the first segment opened after the time" do
    assert Seek.bound(segments(), 150) == 10
    assert Seek.bound(segments(), 250) == 20
    assert Seek.bound(segments(), 300) == :infinity
    assert Seek.bound([segment(0, 10, nil, 50)], 0) == :infinity
  end

  defp records(spec), do: Enum.map(spec, fn {offset, timestamp} -> %Record{offset: offset, timestamp: timestamp} end)

  test "admit keeps from the first record at or after the time, then everything after it" do
    page = records([{0, 5}, {1, 20}, {2, 3}])
    assert {kept, false} = Seek.admit(page, 10, :infinity, 3)
    assert Enum.map(kept, & &1.offset) == [1, 2]
  end

  test "admit keeps looking while the page holds nothing at or after the time" do
    assert {[], true} = Seek.admit(records([{0, 1}, {1, 2}]), 10, :infinity, 2)
    assert {[], true} = Seek.admit([], 10, 50, 3)
  end

  test "admit stops looking at the bound, whatever the record timestamps say" do
    assert {kept, false} = Seek.admit(records([{8, 1}, {10, 1}, {11, 1}]), 99, 10, 12)
    assert Enum.map(kept, & &1.offset) == [10, 11]
    assert {[], false} = Seek.admit(records([{8, 1}]), 99, 10, 10)
  end
end
