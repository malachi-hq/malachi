defmodule Malachi.RecordScan.EventsTest do
  use ExUnit.Case, async: true

  alias Malachi.Broker.Skip
  alias Malachi.RecordScan.Cursor
  alias Malachi.RecordScan.Events
  alias Malachi.RecordScan.Item

  @range %{id: {"orders/eu", 3}, parents: []}

  defp item(fields),
    do: struct!(%Item{offset: 7, timestamp: 1_000, key: nil, headers: [], value: "v", value_size: 1}, fields)

  defp token(cursor), do: Base.url_decode64!(cursor, padding: false)

  test "an event is its type, its id when it has one, and its JSON data, ended by a blank line" do
    assert IO.iodata_to_binary(Events.event("done", "end", %{"a" => 1})) == "event: done\nid: end\ndata: {\"a\":1}\n\n"
    assert IO.iodata_to_binary(Events.event("gap", nil, %{})) == "event: gap\ndata: {}\n\n"
    assert IO.iodata_to_binary(Events.retry(5_000)) == "retry: 5000\n\n"
  end

  test "a record's cursor is the base64url of its position token, which resolves back to it" do
    cursor = Events.cursor(@range, 7)
    refute cursor =~ ~r/[+\/=]/

    assert {:ok, {"orders/eu", 3}, 7} =
             Cursor.resolve_record(token(cursor), "orders/eu", %{{"orders/eu", 3} => @range})
  end

  test "the value URL escapes the topic" do
    assert Events.value_url("orders/eu", "abc") == "/api/v1/topics/orders%2Feu/records/abc/value"
  end

  test "a record that fits goes out inline, and uses its size from what the response may still carry" do
    item = item(key: "k", headers: [{"trace", <<0xFF>>}], value: "hello", value_size: 5)
    {record, used} = Events.record(item, @range, 100)

    assert used == 5

    assert record == %{
             "range" => 3,
             "cursor" => Events.cursor(@range, 7),
             "timestamp" => "1970-01-01T00:00:01.000Z",
             "timestamp_ms" => 1_000,
             "key" => %{"encoding" => "utf8", "data" => "k"},
             "headers" => [
               %{
                 "name" => %{"encoding" => "utf8", "data" => "trace"},
                 "value" => %{"encoding" => "base64", "data" => "/w=="}
               }
             ],
             "size" => 5,
             "value" => %{"encoding" => "utf8", "data" => "hello"},
             "too_large" => false
           }
  end

  test "a record without a key has a null key, which is not an empty key" do
    assert {%{"key" => nil}, _} = Events.record(item(key: nil), @range, 100)
    assert {%{"key" => %{"encoding" => "utf8", "data" => ""}}, _} = Events.record(item(key: ""), @range, 100)
  end

  test "a value the reader left out, or that no longer fits the response, goes out by URL" do
    for {item, left} <- [{item(value: nil, value_size: 2_000), 100_000}, {item(value: "hello", value_size: 5), 4}] do
      {record, used} = Events.record(item, @range, left)
      assert used == 0
      assert %{"value" => nil, "too_large" => true, "value_url" => url, "cursor" => cursor} = record
      assert url == Events.value_url("orders/eu", cursor)
    end
  end

  test "a timestamp no date holds is null, with the milliseconds kept as the producer sent them" do
    far = 1_000_000_000_000_000_000
    assert {%{"timestamp" => nil, "timestamp_ms" => ^far}, _} = Events.record(item(timestamp: far), @range, 100)
    assert Events.rfc3339(0) == "1970-01-01T00:00:00.000Z"
    assert Events.rfc3339(-far) == nil
  end

  test "a gap names its stretch by cursors, and an unknown length is null" do
    skip = %Skip{
      range_id: {"orders/eu", 3},
      source_range_id: {"orders/eu", 3},
      from: 10,
      offsets: 5,
      origin: :cursor,
      source: :self,
      cause: :purged
    }

    assert Events.gap(skip, @range) == %{
             "range" => 3,
             "from" => Events.cursor(@range, 10),
             "to" => Events.cursor(@range, 15),
             "dropped" => 5,
             "exact" => true,
             "reason" => "purged"
           }

    assert %{"to" => nil, "dropped" => nil, "reason" => "expired"} =
             Events.gap(%{skip | offsets: :unknown, cause: :expired}, @range)
  end

  test "a gap over a stretch declared lost says whether its size is exact or a ceiling" do
    skip = %Skip{
      range_id: {"orders/eu", 3},
      source_range_id: {"orders/eu", 3},
      from: 10,
      offsets: 5,
      origin: :cursor,
      source: :self,
      cause: :lost
    }

    assert %{"dropped" => 5, "exact" => true, "reason" => "lost"} = Events.gap(skip, @range)
    assert %{"dropped" => 5, "exact" => false, "reason" => "lost"} = Events.gap(%{skip | bound: :upper_bound}, @range)
    assert %{"dropped" => nil, "exact" => false} = Events.gap(%{skip | offsets: :unknown}, @range)
  end

  test "a response carries at most 32 MiB of values inline" do
    assert Events.response_values() == 32 * 1024 * 1024
  end
end
