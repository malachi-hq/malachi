defmodule Malachi.Keyspace do
  @moduledoc """
  Shared keyspace arithmetic: hashing keys into a power-of-two space `[0, 2^bits)` and the
  buddy-allocator block math NorthGuard's ranges use.

  Both the data plane (`Malachi.Broker`, which routes record keys to keyspace slices) and
  the control plane (`Malachi.Cluster.HashRing`/DS-RSM, which routes metadata keys to
  vnodes) hash keys the same way and share the same `1..32` bound (because
  `:erlang.phash2/2` supports a range up to `2^32`). Centralizing it here keeps that rule:
  and the buddy split/merge math, in one place.
  """

  import Bitwise

  # :erlang.phash2/2 supports a range of 1..2^32.
  @max_bits 32

  @doc """
  Returns `{:ok, 2^bits}` for `bits` in `1..32`, or `{:error, :out_of_range}` otherwise.
  Use this when `bits` comes from untrusted input (e.g. a replicated command) and must not
  raise; use `size_for_bits!/2` for trusted callers where bad bits is a programmer error.
  """
  @spec size_for_bits(integer()) :: {:ok, pos_integer()} | {:error, :out_of_range}
  def size_for_bits(bits) when is_integer(bits) and bits >= 1 and bits <= @max_bits,
    do: {:ok, 1 <<< bits}

  def size_for_bits(_bits), do: {:error, :out_of_range}

  @doc """
  Validates `bits` is in `1..32` and returns the keyspace size `2^bits`. Raises
  `ArgumentError` (mentioning `label`) otherwise.
  """
  @spec size_for_bits!(integer(), String.t()) :: pos_integer()
  def size_for_bits!(bits, label \\ "bits") do
    case size_for_bits(bits) do
      {:ok, size} ->
        size

      {:error, :out_of_range} ->
        raise ArgumentError,
              "#{label} must be in 1..#{@max_bits} (got #{inspect(bits)}); " <>
                ":erlang.phash2/2 supports a range up to 2^32"
    end
  end

  @doc "Hashes `key` into `[0, size)`."
  @spec position_of(term(), pos_integer()) :: non_neg_integer()
  def position_of(key, size), do: :erlang.phash2(key, size)

  @doc "Whether `position` falls in the block `[block_start, block_end)`."
  @spec within?(non_neg_integer(), non_neg_integer(), non_neg_integer()) :: boolean()
  def within?(position, block_start, block_end),
    do: position >= block_start and position < block_end

  @typedoc "The part of a keyspace a range covers, as `t:Malachi.Metadata.range_meta/0` holds it."
  @type slice :: %{
          required(:keyspace_size) => pos_integer(),
          required(:key_start) => non_neg_integer(),
          required(:key_end) => non_neg_integer(),
          optional(atom()) => term()
        }

  @doc """
  Whether `key` belongs to the slice of `range`: where a record with that key is written, and which of a parent's
  records a child's history holds.
  """
  @spec owns?(slice(), term()) :: boolean()
  def owns?(range, key), do: within?(position_of(key, range.keyspace_size), range.key_start, range.key_end)

  @doc """
  Whether every key of `inner` is one of `outer`'s. Slices of keyspaces of different sizes are never compared: the
  same key falls on unrelated positions of each.
  """
  @spec contains?(slice(), slice()) :: boolean()
  def contains?(outer, inner) do
    outer.keyspace_size == inner.keyspace_size and outer.key_start <= inner.key_start and
      outer.key_end >= inner.key_end
  end

  @doc "Whether the block `[block_start, block_end)` is large enough to split (size >= 2)."
  @spec splittable?(non_neg_integer(), non_neg_integer()) :: boolean()
  def splittable?(block_start, block_end), do: block_end - block_start >= 2

  @doc "The midpoint that splits a power-of-two block `[block_start, block_end)` in half."
  @spec split_point(non_neg_integer(), non_neg_integer()) :: non_neg_integer()
  def split_point(block_start, block_end), do: block_start + div(block_end - block_start, 2)

  @doc """
  Whether two equal-size, power-of-two-aligned blocks are buddies: the two halves of a
  common parent block (the buddy-allocator rule `start XOR size`).
  """
  @spec buddies?(non_neg_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer()) ::
          boolean()
  def buddies?(start_a, end_a, start_b, end_b) do
    size_a = end_a - start_a
    size_b = end_b - start_b
    size_a == size_b and bxor(start_a, size_a) == start_b
  end
end
