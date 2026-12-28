defmodule Malachi.Log.ExpiryTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Log.Expiry
  alias Malachi.Log.Record

  @ttl "malachi-ttl-ms"
  @stamp "malachi-expires-at-ms"
  @now 1_800_000_000_000

  defp record(headers), do: Record.new("v", headers: headers, timestamp: 7)

  defp stamp_one(headers, default) do
    case Expiry.stamp([record(headers)], default, @now) do
      {:ok, [stamped]} -> stamped.headers
      error -> error
    end
  end

  test "names the reserved headers" do
    assert {Expiry.ttl_header(), Expiry.stamp_header()} == {@ttl, @stamp}
  end

  describe "stamp/3" do
    test "returns records with no lifetime as they came" do
      records = [record([]), record([{"trace", "1"}])]
      assert Expiry.stamp(records, nil, @now) == {:ok, records}
      assert Expiry.stamp([], 5, @now) == {:ok, []}
    end

    test "a header of the producer's own does not have its record rebuilt" do
      records = [Record.new("v", headers: [{"trace", "1"}, {"malachi-ttl", "9"}]), Record.new("w")]
      assert {:ok, same} = Expiry.stamp(records, nil, 1_000)
      assert :erts_debug.same(same, records)
    end

    test "counts the lifetime from the broker's clock, never from the record's timestamp" do
      for timestamp <- [0, @now * 2] do
        record = Record.new("v", headers: [{@ttl, "1000"}], timestamp: timestamp)
        assert {:ok, [%Record{timestamp: ^timestamp} = stamped]} = Expiry.stamp([record], nil, @now)
        assert Expiry.expires_at(stamped.headers) == @now + 1000
      end
    end

    test "writes the stamp last and keeps the other headers in order" do
      assert stamp_one([{"a", "1"}, {@ttl, "5"}, {"b", "2"}], nil) ==
               [{"a", "1"}, {@ttl, "5"}, {"b", "2"}, {@stamp, "#{@now + 5}"}]
    end

    test "uses the topic's value as the default and as the ceiling" do
      assert stamp_one([], 50) == [{@stamp, "#{@now + 50}"}]
      assert {@stamp, "#{@now + 50}"} in stamp_one([{@ttl, "100"}], 50)
      assert {@stamp, "#{@now + 20}"} in stamp_one([{@ttl, "20"}], 50)
    end

    test "cuts a topic's default to the longest lifetime" do
      assert stamp_one([], Expiry.max_ttl_ms() * 10) == [{@stamp, "#{@now + Expiry.max_ttl_ms()}"}]
    end

    test "drops every stamp a client sent" do
      forged = [{@stamp, "1"}, {"a", "1"}, {@stamp, "junk"}]
      assert stamp_one(forged, nil) == [{"a", "1"}]
      assert stamp_one(forged, 10) == [{"a", "1"}, {@stamp, "#{@now + 10}"}]
    end

    test "refuses the append for a lifetime that is not one" do
      too_long = Integer.to_string(Expiry.max_ttl_ms() + 1)

      for value <- ["", "0", "-1", "1.5", " 1", "1s", "+1", too_long, String.duplicate("9", 1_000_000)] do
        assert stamp_one([{@ttl, value}], nil) == {:error, :invalid_ttl}
        assert stamp_one([{@ttl, value}], 10) == {:error, :invalid_ttl}
      end

      assert stamp_one([{@ttl, "1"}, {@ttl, "1"}], nil) == {:error, :invalid_ttl}
      assert Expiry.stamp([record([]), record([{@ttl, "x"}])], nil, @now) == {:error, :invalid_ttl}
    end

    test "accepts the longest lifetime" do
      longest = Expiry.max_ttl_ms()
      assert {@stamp, "#{@now + longest}"} in stamp_one([{@ttl, "#{longest}"}], nil)
    end
  end

  describe "expired?/2" do
    test "holds from the stamped millisecond on" do
      stamped = record([{@stamp, "100"}])
      refute Expiry.expired?(stamped, 99)
      assert Expiry.expired?(stamped, 100)
      refute Expiry.expired?(record([]), @now)
      refute Expiry.expired?(record([{@ttl, "1"}]), @now)
    end

    test "a stored stamp counts wherever it is among the headers, once" do
      assert Expiry.expires_at([{"a", "1"}, {@stamp, "100"}, {"b", "2"}]) == 100
      assert Expiry.expires_at([{@stamp, "100"}, {"b", "2"}, {@stamp, "100"}]) == nil
    end

    test "a stored stamp that does not read as one means no TTL" do
      for value <- ["", "x", "1x", "-1", String.duplicate("0", 16), String.duplicate("1", 1_000_000)] do
        refute Expiry.expired?(record([{@stamp, value}]), @now)
      end

      refute Expiry.expired?(record([{@stamp, "1"}, {@stamp, "1"}]), @now)
    end
  end

  describe "tallies" do
    property "merge agrees with counting all the records at once, in any grouping" do
      check all(expiries <- list_of(one_of([constant(nil), integer(0..1000)])), cut <- integer(0..20)) do
        count = fn list -> list |> Enum.map(&Expiry.tally/1) |> Enum.reduce(Expiry.empty(), &Expiry.merge(&2, &1)) end
        {left, right} = Enum.split(expiries, cut)
        stamped = Enum.reject(expiries, &is_nil/1)

        assert Expiry.merge(count.(left), count.(right)) == count.(expiries)
        assert count.(expiries) == {length(stamped), Enum.max(stamped, fn -> nil end)}
      end
    end

    test "a segment is all stamped only when every record was counted as stamped" do
      assert Expiry.segment({0, nil}, 3) == :none
      assert Expiry.segment({2, 9}, 3) == :some
      assert Expiry.segment({3, 9}, 3) == {:all, 9}
      assert Expiry.segment(:unknown, 3) == :some
      assert Expiry.segment(:unknown, 0) == :some
    end

    test "nothing added to an unknown tally makes it known" do
      assert Expiry.merge(:unknown, {0, nil}) == :unknown
      assert Expiry.merge({1, 5}, :unknown) == :unknown
    end

    test "tells a tally some records can have from anything else" do
      assert Enum.all?([:unknown, {0, nil}, {1, 0}, {3, 9}], &Expiry.tally?(&1, 3))
      refute Enum.any?([{0, 1}, {4, 9}, {1, nil}, {-1, 9}, {1, -1}, nil, 0], &Expiry.tally?(&1, 3))
    end

    test "bytes are searched for the stamp's name alone" do
      assert Expiry.maybe_stamped?("x" <> @stamp <> "y")
      refute Expiry.maybe_stamped?("x" <> @ttl <> "y")
    end

    test "tells a segment's expiry from anything else" do
      assert Enum.all?([:none, :some, {:all, 0}], &Expiry.segment?/1)
      refute Enum.any?([nil, :all, {:all, nil}, {:all, -1}, {:some, 1}], &Expiry.segment?/1)
    end
  end
end
