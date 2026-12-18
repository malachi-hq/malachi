defmodule Malachi.RecordScan.QueryTest do
  use ExUnit.Case, async: true

  alias Malachi.RecordScan.Cursor
  alias Malachi.RecordScan.Query

  defp parse(pairs, last_event_id \\ nil), do: Query.parse(pairs, last_event_id)

  defp next(direction \\ :forward) do
    {:ok, token} =
      Cursor.encode(%{
        direction: direction,
        digest: Cursor.digest("orders", nil, nil),
        time: nil,
        focus: nil,
        positions: %{0 => %{at: 4, seeking: false}}
      })

    token
  end

  test "a topic alone searches backwards from the newest record, 100 at most, inlining 64 KiB" do
    assert {:ok, query} = parse([{"topic", "orders"}])

    assert query == %Query{
             topic: "orders",
             seek: :latest,
             key: nil,
             range: nil,
             limit: 100,
             tail: false,
             resume: nil,
             max_inline_bytes: 65_536
           }

    assert Query.backward?(query)
  end

  test "every seek but latest without a tail reads forwards" do
    for seek <- ["earliest"] do
      assert {:ok, query} = parse([{"topic", "t"}, {"seek", seek}])
      refute Query.backward?(query)
    end

    assert {:ok, query} = parse([{"topic", "t"}, {"tail", "true"}])
    assert query.tail and query.limit == nil
    refute Query.backward?(query)
  end

  test "seek by time takes an RFC 3339 instant, as epoch milliseconds" do
    assert {:ok, %{seek: {:timestamp, 1_700_000_000_123}}} =
             parse([{"topic", "t"}, {"seek", "timestamp"}, {"at", "2023-11-14T22:13:20.123Z"}])

    assert {:ok, %{seek: {:timestamp, 0}}} =
             parse([{"topic", "t"}, {"seek", "timestamp"}, {"at", "1960-01-01T00:00:00Z"}])

    assert {:error, {:missing_parameter, "at"}} = parse([{"topic", "t"}, {"seek", "timestamp"}])
    assert {:error, {:invalid_parameter, "at"}} = parse([{"topic", "t"}, {"seek", "timestamp"}, {"at", "yesterday"}])
    assert {:error, {:invalid_parameter, "at"}} = parse([{"topic", "t"}, {"seek", "timestamp"}, {"at", ""}])

    assert {:error, {:conflicting_parameters, "cursor", "seek"}} =
             parse([{"topic", "t"}, {"seek", "timestamp"}, {"at", "2023-11-14T22:13:20Z"}, {"cursor", "x"}])
  end

  test "seek by cursor takes the record's token, at it or after it" do
    assert {:ok, %{seek: {:at_cursor, "abc"}}} = parse([{"topic", "t"}, {"seek", "at_cursor"}, {"cursor", "abc"}])
    assert {:ok, %{seek: {:after_cursor, "abc"}}} = parse([{"topic", "t"}, {"seek", "after_cursor"}, {"cursor", "abc"}])
    assert {:error, {:missing_parameter, "cursor"}} = parse([{"topic", "t"}, {"seek", "at_cursor"}])

    assert {:error, {:conflicting_parameters, "at", "seek"}} =
             parse([{"topic", "t"}, {"seek", "at_cursor"}, {"cursor", "abc"}, {"at", "x"}])
  end

  test "at and cursor belong to their seek and to no other" do
    assert {:error, {:conflicting_parameters, "at", "seek"}} = parse([{"topic", "t"}, {"at", "2023-11-14T22:13:20Z"}])

    assert {:error, {:conflicting_parameters, "cursor", "seek"}} =
             parse([{"topic", "t"}, {"seek", "earliest"}, {"cursor", "c"}])
  end

  test "refuses an unknown, a repeated, an empty or a missing topic, and an unknown seek" do
    assert {:error, {:unknown_parameter, "offset"}} = parse([{"topic", "t"}, {"offset", "5"}])
    assert {:error, {:repeated_parameter, "topic"}} = parse([{"topic", "t"}, {"topic", "u"}])
    assert {:error, {:missing_parameter, "topic"}} = parse([])
    assert {:error, {:invalid_parameter, "topic"}} = parse([{"topic", ""}])
    assert {:error, {:invalid_parameter, "seek"}} = parse([{"topic", "t"}, {"seek", "middle"}])
  end

  test "keys: exact or prefix, never both, in UTF-8 or base64, and an empty exact key is a key" do
    assert {:ok, %{key: {:exact, "a"}}} = parse([{"topic", "t"}, {"key", "a"}])
    assert {:ok, %{key: {:exact, ""}}} = parse([{"topic", "t"}, {"key", ""}])
    assert {:ok, %{key: {:prefix, "ab"}}} = parse([{"topic", "t"}, {"key_prefix", "ab"}])
    assert {:ok, %{key: {:exact, <<0, 255>>}}} = parse([{"topic", "t"}, {"key", "AP8="}, {"key_encoding", "base64"}])
    assert {:ok, %{key: {:exact, <<0, 255>>}}} = parse([{"topic", "t"}, {"key", "AP8"}, {"key_encoding", "base64"}])
    assert {:ok, %{key: {:exact, ""}}} = parse([{"topic", "t"}, {"key", ""}, {"key_encoding", "base64"}])
    assert {:ok, %{key: {:prefix, <<1>>}}} = parse([{"topic", "t"}, {"key_prefix", "AQ=="}, {"key_encoding", "base64"}])

    assert {:error, {:conflicting_parameters, "key", "key_prefix"}} =
             parse([{"topic", "t"}, {"key", "a"}, {"key_prefix", "b"}])

    assert {:error, {:invalid_parameter, "key_prefix"}} = parse([{"topic", "t"}, {"key_prefix", ""}])

    assert {:error, {:invalid_parameter, "key_prefix"}} =
             parse([{"topic", "t"}, {"key_prefix", ""}, {"key_encoding", "base64"}])

    assert {:error, {:invalid_parameter, "key"}} = parse([{"topic", "t"}, {"key", "!!"}, {"key_encoding", "base64"}])

    assert {:error, {:invalid_parameter, "key_prefix"}} =
             parse([{"topic", "t"}, {"key_prefix", "!!"}, {"key_encoding", "base64"}])

    assert {:error, {:invalid_parameter, "key_encoding"}} =
             parse([{"topic", "t"}, {"key", "a"}, {"key_encoding", "hex"}])

    assert {:error, {:invalid_parameter, "key_encoding"}} = parse([{"topic", "t"}, {"key_encoding", "utf8"}])
  end

  test "limit, range and max_inline_bytes are bounded integers" do
    assert {:ok, %{limit: 1}} = parse([{"topic", "t"}, {"limit", "1"}])
    assert {:ok, %{limit: 500}} = parse([{"topic", "t"}, {"limit", "500"}])
    assert {:ok, %{range: 0}} = parse([{"topic", "t"}, {"range", "0"}])
    assert {:ok, %{max_inline_bytes: 1_048_576}} = parse([{"topic", "t"}, {"max_inline_bytes", "1048576"}])

    for {name, value} <- [
          {"limit", "0"},
          {"limit", "501"},
          {"limit", "ten"},
          {"limit", "5 "},
          {"range", "-1"},
          {"range", "4294967296"},
          {"max_inline_bytes", "0"},
          {"max_inline_bytes", "1048577"}
        ] do
      assert {:error, {:invalid_parameter, ^name}} = parse([{"topic", "t"}, {name, value}])
    end
  end

  test "tail is true or false, and excludes a limit" do
    assert {:ok, %{tail: false, limit: 100}} = parse([{"topic", "t"}, {"tail", "false"}])
    assert {:error, {:invalid_parameter, "tail"}} = parse([{"topic", "t"}, {"tail", "yes"}])

    assert {:error, {:conflicting_parameters, "limit", "tail"}} =
             parse([{"topic", "t"}, {"tail", "true"}, {"limit", "5"}])
  end

  describe "resuming" do
    test "next carries the search, and excludes seek, at and cursor" do
      token = next()
      assert {:ok, query} = parse([{"topic", "orders"}, {"next", token}, {"limit", "7"}])
      assert %{resume: %{next: %{direction: :forward}, remaining: nil}, limit: 7} = query
      refute Query.backward?(query)

      for name <- ~w(seek at cursor) do
        assert {:error, {:conflicting_parameters, "next", ^name}} =
                 parse([{"topic", "orders"}, {"next", token}, {name, "earliest"}])
      end

      assert {:error, {:invalid_parameter, "next"}} = parse([{"topic", "orders"}, {"next", "garbage"}])
    end

    test "a backward search's next stays backward, and cannot become a live tail" do
      assert {:ok, query} = parse([{"topic", "orders"}, {"next", next(:backward)}])
      assert Query.backward?(query)

      assert {:error, {:conflicting_parameters, "tail", "next"}} =
               parse([{"topic", "orders"}, {"next", next(:backward)}, {"tail", "true"}])
    end

    test "Last-Event-ID wins over the URL's start, and carries what the limit still owes" do
      token = next()
      pairs = [{"topic", "orders"}, {"seek", "timestamp"}, {"at", "nonsense"}, {"cursor", "x"}, {"next", "old"}]

      assert {:ok, query} = parse(pairs, Cursor.event_id(token, 3))
      assert %{resume: %{remaining: 3}, limit: 3} = query

      assert {:ok, %{limit: 2}} = parse([{"topic", "orders"}, {"limit", "2"}], Cursor.event_id(token, 9))

      assert {:ok, %{tail: true, limit: nil}} =
               parse([{"topic", "orders"}, {"tail", "true"}], Cursor.event_id(token, nil))

      assert {:ok, %{resume: nil}} = parse([{"topic", "orders"}], "")
    end

    test "a reconnection after the end is told the search is finished, and a broken id is refused" do
      assert :finished = parse([{"topic", "orders"}], Cursor.finished_event_id())
      assert :finished = parse([{"topic", "orders"}], next() <> ".0")
      assert {:error, {:invalid_parameter, "Last-Event-ID"}} = parse([{"topic", "orders"}], "no-dot")
      assert {:error, {:invalid_parameter, "next"}} = parse([{"topic", "orders"}], "notatoken.3")
    end
  end
end
