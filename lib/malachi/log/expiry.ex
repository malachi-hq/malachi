defmodule Malachi.Log.Expiry do
  @moduledoc """
  When a record stops being worth delivering: the two reserved headers that carry a per-message TTL, how the
  broker stamps them, and how whoever stores or reads a record asks whether its time has passed.

  A producer asks for a lifetime with `malachi-ttl-ms`, relative, in milliseconds. The broker turns it into
  `malachi-expires-at-ms`, an absolute epoch millisecond by its own clock, once, when the produce arrives. The
  record's `timestamp` belongs to the producer and is never consulted. Both values are ASCII decimal digits, so
  a client in any language reads them without a codec.

  ## Which lifetime applies

  The lower of what the message asks for and what its topic's policy sets (`default_ttl_ms`): the topic's value
  is both the default for a message that asks for nothing and the ceiling for one that asks for more. The stamp
  is what tells a client the lifetime it really got.

  ## What is trusted

  A stamp a client sends is dropped and the broker's is written in its place, so a consumed record can be
  published again as it is and gets a fresh lifetime. A lifetime that is not one (malformed, repeated, zero or
  above `max_ttl_ms/0`) refuses the append.

  Records stored before the broker stamped them, or by an older node, can hold any bytes under the stamp's name.
  A stored stamp that does not read as one means the record has no TTL: it is delivered and never reclaimed for
  its age, which errs towards keeping data. The length is checked before the digits are converted, so no stored
  value costs more than a few bytes to refuse.
  """

  alias Malachi.Log.Record

  @ttl_header "malachi-ttl-ms"
  @stamp_header "malachi-expires-at-ms"

  # Room for any epoch millisecond of the next thirty thousand years, and far below what 64 bits hold.
  @max_digits 15

  # 100 years of 365 days.
  @max_ttl_ms 100 * 365 * 24 * 60 * 60 * 1000

  @typedoc """
  What some records say about expiry: how many carry a readable stamp, and the latest of those stamps (`nil`
  when none does). `:unknown` when some of them were not read, which nothing added to it makes known again.
  """
  @type tally :: {non_neg_integer(), non_neg_integer() | nil} | :unknown

  @typedoc """
  What a whole segment says about expiry. `:none` is a segment known to hold no stamped record; `{:all, at}` one
  where every record is stamped and the last of them expires at `at`; `:some` anything else, including a segment
  nobody could measure in full.
  """
  @type segment :: :none | :some | {:all, non_neg_integer()}

  @doc "This node's wall clock in epoch milliseconds, which stamps and judges every expiry."
  @spec now_ms() :: integer()
  def now_ms, do: System.system_time(:millisecond)

  @doc "The header a producer asks for a lifetime with."
  @spec ttl_header() :: String.t()
  def ttl_header, do: @ttl_header

  @doc "The header the broker writes the expiry in."
  @spec stamp_header() :: String.t()
  def stamp_header, do: @stamp_header

  @doc "The longest lifetime a message may ask for, in milliseconds. A topic's longer default is cut to it."
  @spec max_ttl_ms() :: pos_integer()
  def max_ttl_ms, do: @max_ttl_ms

  @doc """
  `records` with the broker's stamp on each one that has a lifetime, from its own header or from `default_ttl_ms`
  (`nil` for a topic without one), counted from `now_ms`. A record with neither is returned as it came.

  The stamp is the last header, after what the producer sent.
  """
  @spec stamp([Record.t()], pos_integer() | nil, integer()) :: {:ok, [Record.t()]} | {:error, :invalid_ttl}
  def stamp(records, default_ttl_ms, now_ms) do
    if default_ttl_ms == nil and not Enum.any?(records, &reserved?(&1.headers)),
      do: {:ok, records},
      else: stamp_each(records, default_ttl_ms, now_ms, [])
  end

  # Whether a reserved name is among `headers`: without one, and without a default, a record is left as it came.
  defp reserved?([]), do: false
  defp reserved?([{@ttl_header, _value} | _rest]), do: true
  defp reserved?([{@stamp_header, _value} | _rest]), do: true
  defp reserved?([_other | rest]), do: reserved?(rest)

  defp stamp_each([], _default, _now, stamped), do: {:ok, Enum.reverse(stamped)}

  defp stamp_each([record | rest], default, now, stamped) do
    case lifetime(record.headers, default) do
      {:ok, ttl} -> stamp_each(rest, default, now, [put_stamp(record, ttl, now) | stamped])
      :error -> {:error, :invalid_ttl}
    end
  end

  defp lifetime(headers, default) do
    case values(headers, @ttl_header) do
      [] ->
        {:ok, default && min(default, @max_ttl_ms)}

      [value] ->
        case digits(value) do
          ttl when is_integer(ttl) and ttl > 0 and ttl <= @max_ttl_ms -> {:ok, min(ttl, default || ttl)}
          _not_a_lifetime -> :error
        end

      _repeated ->
        :error
    end
  end

  defp put_stamp(%Record{headers: headers} = record, ttl, now) do
    kept = Enum.reject(headers, fn {name, _value} -> name == @stamp_header end)
    if ttl == nil, do: %{record | headers: kept}, else: %{record | headers: kept ++ [{@stamp_header, "#{now + ttl}"}]}
  end

  @doc """
  When a record with these `headers` expires, in epoch milliseconds, or `nil` when it never does: it has no
  stamp, more than one, or one that is not 1 to #{@max_digits} digits.
  """
  @spec expires_at([{binary(), binary()}]) :: non_neg_integer() | nil
  def expires_at([]), do: nil
  def expires_at([{@stamp_header, value} | rest]), do: if(stamp?(rest), do: nil, else: digits(value))
  def expires_at([_other | rest]), do: expires_at(rest)

  # Every read and every append asks this of every record, so nothing is built to answer it.
  defp stamp?([]), do: false
  defp stamp?([{@stamp_header, _value} | _rest]), do: true
  defp stamp?([_other | rest]), do: stamp?(rest)

  @doc "Whether `record`'s time has passed at `now_ms`."
  @spec expired?(Record.t(), integer()) :: boolean()
  def expired?(%Record{headers: []}, _now_ms), do: false

  def expired?(%Record{headers: headers}, now_ms) do
    case expires_at(headers) do
      nil -> false
      at -> at <= now_ms
    end
  end

  @doc "The tally of no records."
  @spec empty() :: tally()
  def empty, do: {0, nil}

  @doc "The tally of one record that expires at `at`, or never (`nil`)."
  @spec tally(non_neg_integer() | nil) :: tally()
  def tally(nil), do: {0, nil}
  def tally(at), do: {1, at}

  @doc "The tally of the records of both."
  @spec merge(tally(), tally()) :: tally()
  def merge(:unknown, _other), do: :unknown
  def merge(_tally, :unknown), do: :unknown
  def merge({0, nil}, other), do: other
  def merge(tally, {0, nil}), do: tally
  def merge({stamped_a, at_a}, {stamped_b, at_b}), do: {stamped_a + stamped_b, max(at_a, at_b)}

  @doc """
  What a segment of `records` records says, from the tally of all of them. An `:unknown` tally (a file that could
  not be measured, or whose measure predates the stamp) is `:some`: neither free of stamps nor all stamped.
  """
  @spec segment(tally(), non_neg_integer()) :: segment()
  def segment(:unknown, _records), do: :some
  def segment({0, nil}, _records), do: :none
  def segment({records, at}, records), do: {:all, at}
  def segment({_stamped, _at}, _records), do: :some

  @doc "Whether `term` is a segment's expiry (`t:segment/0`)."
  @spec segment?(term()) :: boolean()
  def segment?(:none), do: true
  def segment?(:some), do: true
  def segment?({:all, at}), do: is_integer(at) and at >= 0
  def segment?(_other), do: false

  @doc """
  Whether `bytes`, some records as they are encoded, can hold a stamp: a search for its name, far cheaper than
  reading the records. `true` says only that they have to be read, since a key or a value may hold the name too.
  """
  @spec maybe_stamped?(binary()) :: boolean()
  def maybe_stamped?(bytes), do: :binary.match(bytes, @stamp_header) != :nomatch

  @doc "Whether `term` is a tally (`t:tally/0`) that `records` records can have."
  @spec tally?(term(), non_neg_integer()) :: boolean()
  def tally?(:unknown, _records), do: true
  def tally?({0, nil}, _records), do: true

  def tally?({stamped, at}, records),
    do: is_integer(stamped) and stamped > 0 and stamped <= records and is_integer(at) and at >= 0

  def tally?(_other, _records), do: false

  defp values(headers, name), do: for({^name, value} <- headers, do: value)

  defp digits(value) when byte_size(value) in 1..@max_digits//1, do: digits(value, 0)
  defp digits(_value), do: nil

  defp digits(<<digit, rest::binary>>, sum) when digit in ?0..?9, do: digits(rest, sum * 10 + digit - ?0)
  defp digits(<<>>, sum), do: sum
  defp digits(_not_digits, _sum), do: nil
end
