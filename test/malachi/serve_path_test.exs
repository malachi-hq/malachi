defmodule Malachi.Broker.ServePathTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Broker
  alias Malachi.Broker.ReadView
  alias Malachi.Broker.ServePath
  alias Malachi.Keyspace

  @reader %{id: {"t", 1}, topic: "t", state: :active, parents: [{"t", 0}], key_start: 4, key_end: 8, keyspace_size: 16}
  @sealed %{id: {{"t", 1}, 0}, state: :sealed, format: :batch, start_offset: 0, length: 10, expiry: :none}
  @active %{id: {{"t", 1}, 1}, state: :active, format: :batch, start_offset: 10, length: nil}

  defp segment(changes) do
    %{reader: @reader, source: @reader, segment: @sealed, unstamped?: false, rewrite: :none}
    |> Map.merge(changes)
    |> ServePath.segment()
  end

  defp batch(header, limits \\ %{}) do
    header = Map.merge(%{base_offset: 10, count: 5, codec: :none, inflated_size: 100, payload: <<0::800>>}, header)
    ServePath.batch(header, Map.merge(%{floor: 0, ceiling: 1_000, accept: [:none], max_bytes: 1_000}, limits))
  end

  describe "a segment" do
    test "of the range itself, with no record that can expire, is served as stored" do
      assert segment(%{}) == :stored
      assert segment(%{segment: @active, unstamped?: true}) == :stored
    end

    test "of an ancestor is, when every key of the ancestor is the range's" do
      half = %{@reader | id: {"t", 0}, key_end: 6}
      assert segment(%{source: half}) == :stored
      assert segment(%{source: %{half | key_start: 6, key_end: 8}}) == :stored
    end

    test "may hold keys of another range" do
      assert segment(%{source: %{@reader | key_start: 0}}) == {:inflate, :foreign_keys}
      assert segment(%{source: %{@reader | key_end: 16}}) == {:inflate, :foreign_keys}
      assert segment(%{source: %{@reader | keyspace_size: 32}}) == {:inflate, :foreign_keys}
      assert segment(%{source: nil}) == {:inflate, :foreign_keys}
    end

    test "of single records, or that says no format, is inflated" do
      assert segment(%{segment: %{@sealed | format: :record}}) == {:inflate, :record_format}
      assert segment(%{segment: Map.delete(@sealed, :format)}) == {:inflate, :record_format}
      assert segment(%{segment: %{@sealed | format: :later}}) == {:inflate, :record_format}
    end

    test "with records declared lost is inflated" do
      assert segment(%{segment: Map.put(@sealed, :lost, [{3, 1, :exact}])}) == {:inflate, :lost}
    end

    test "with a record that can expire, or that nobody measured, is inflated" do
      for expiry <- [:some, {:all, 5}, {:all, 9_999_999_999_999}, :later],
          do: assert(segment(%{segment: %{@sealed | expiry: expiry}}) == {:inflate, :ttl})

      assert segment(%{segment: Map.delete(@sealed, :expiry)}) == {:inflate, :ttl}
      # What a copy counted while it wrote does not stand in for what a seal recorded.
      assert segment(%{segment: %{@sealed | expiry: :some}, unstamped?: true}) == {:inflate, :ttl}
      assert segment(%{segment: @active}) == {:inflate, :ttl}
      assert segment(%{segment: @active, unstamped?: nil}) == {:inflate, :ttl}
    end

    test "being rewritten is inflated" do
      assert segment(%{rewrite: {:compacting, 3}}) == {:inflate, :rewrite}
      assert segment(%{rewrite: nil}) == {:inflate, :rewrite}
    end

    test "is inflated when something is not said" do
      assert ServePath.segment(%{}) == {:inflate, :unknown}
      assert ServePath.segment(%{reader: @reader, source: @reader, segment: @sealed}) == {:inflate, :unknown}
      assert ServePath.segment(nil) == {:inflate, :unknown}
    end
  end

  describe "a batch" do
    test "inside every limit is served as stored, up to the limits themselves" do
      assert batch(%{}) == :stored
      assert batch(%{}, %{floor: 10, ceiling: 15, max_bytes: 100}) == :stored
    end

    test "that a purge or an end cuts through is inflated" do
      assert batch(%{}, %{floor: 11}) == {:inflate, :boundary}
      assert batch(%{}, %{ceiling: 14}) == {:inflate, :boundary}
    end

    test "in a codec the consumer does not accept is inflated" do
      assert batch(%{codec: :zstd}) == {:inflate, :codec}
      assert batch(%{codec: :zstd}, %{accept: [:none, :zstd]}) == :stored
      assert batch(%{}, %{accept: []}) == {:inflate, :codec}
    end

    test "larger than asked for, stored or inflated, is inflated" do
      assert batch(%{}, %{max_bytes: 99}) == {:inflate, :budget}
      assert batch(%{inflated_size: 1_001}) == {:inflate, :budget}
    end

    test "is inflated when something is not said" do
      assert ServePath.batch(%{}, %{}) == {:inflate, :unknown}
      limits = %{floor: 0, ceiling: 9, accept: [:none], max_bytes: 9}
      assert ServePath.batch(%{base_offset: 1}, limits) == {:inflate, :unknown}
    end
  end

  property "a segment served as stored holds no key of another range" do
    slice =
      gen all(first <- integer(0..15), last <- integer(first..15), size <- member_of([16, 32])) do
        %{key_start: first, key_end: last + 1, keyspace_size: size}
      end

    check all(reader <- slice, source <- slice) do
      if segment(%{reader: Map.merge(@reader, reader), source: source}) == :stored do
        for key <- 1..200, Keyspace.owns?(source, key), do: assert(Keyspace.owns?(reader, key))
      end
    end
  end

  test "every reason has its row in the documentation" do
    {:docs_v1, _line, :elixir, _format, %{"en" => doc}, _meta, _docs} = Code.fetch_docs(ServePath)
    for reason <- ServePath.reasons(), do: assert(doc =~ "| `:#{reason}` |")
  end

  test "a view knows the keys of a range and of its ancestors, and which ancestors it does not know" do
    {:ok, broker} = Broker.open(brokers: [:primary])
    {broker, {:ok, root}} = Broker.create_topic(broker, "events", 4)
    {broker, {:ok, left, right}} = Broker.split_range(broker, root)
    view = ReadView.new(broker, [left])

    assert ReadView.slice(view, root) == %{key_start: 0, key_end: 16, keyspace_size: 16}
    assert ReadView.slice(view, left) == %{key_start: 0, key_end: 8, keyspace_size: 16}
    assert ReadView.slice(view, right) == nil

    # What a child reads of its parent is never sent whole; what a merged range reads of its halves may be.
    input = %{reader: ReadView.range(view, left), segment: @sealed, unstamped?: false, rewrite: :none}
    assert ServePath.segment(Map.put(input, :source, ReadView.slice(view, root))) == {:inflate, :foreign_keys}

    {broker, {:ok, merged}} = Broker.merge_ranges(broker, left, right)
    view = ReadView.new(broker, [merged])
    input = %{input | reader: ReadView.range(view, merged)}

    for half <- [left, right],
        do: assert(ServePath.segment(Map.put(input, :source, ReadView.slice(view, half))) == :stored)
  end
end
