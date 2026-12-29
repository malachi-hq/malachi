defmodule Malachi.Broker.ServePath do
  @moduledoc """
  Whether a consumer may be sent a batch as it is stored, or the broker has to inflate it and send the records that
  are the consumer's.

  A stored batch carries every record it was written with, so it may leave whole only when every one of them may be
  read by this consumer. Each reason not to is one row here, and nothing else decides it: `segment/1` for what holds
  for a whole segment, `batch/2` for what depends on where a batch starts and ends and on what the consumer accepts.
  Both are pure, and both inflate on anything they are not told or do not know: inflating costs CPU, a wrong `:stored`
  hands out records it must not.

  | reason | the batch may hold, or be |
  |---|---|
  | `:foreign_keys` | keys of another range: the segment is an ancestor's, whose slice is not inside this range's |
  | `:record_format` | nothing to send whole: the segment stores single records |
  | `:lost` | a gap: the segment's seal declared some of its records lost |
  | `:ttl` | expired messages: some record of the segment carries an expiry, or nobody can tell |
  | `:rewrite` | records a compaction is taking out |
  | `:boundary` | records a purge removed, or past where the segment, or what is durable of it, ends |
  | `:codec` | compressed with a codec the consumer did not say it accepts |
  | `:budget` | larger than the bytes the consumer asked for, so it has to be cut |
  | `:unknown` | anything: the question itself could not be read |
  """

  alias Malachi.Keyspace
  alias Malachi.Metadata

  @reasons ~w(foreign_keys record_format lost ttl rewrite boundary codec budget unknown)a

  @type reason ::
          :foreign_keys | :record_format | :lost | :ttl | :rewrite | :boundary | :codec | :budget | :unknown
  @type answer :: :stored | {:inflate, reason()}

  @typedoc """
  What decides for a segment: the range read (`reader`) and the one of its history the segment belongs to (`source`,
  `nil` when its metadata is not known), the segment, whether the copy that is writing it says that none of its records
  carries an expiry (`unstamped?`, which a sealed segment does not need), and what compaction is doing to it.
  """
  @type of_segment :: %{
          reader: Metadata.range_meta(),
          source: Keyspace.slice() | nil,
          segment: Metadata.segment_meta(),
          unstamped?: boolean(),
          rewrite: :none | term()
        }

  @typedoc """
  What decides for a batch: the first offset a purge left (`floor`), the offset the reader may read up to (`ceiling`),
  the codecs it accepts, and the bytes it asked for.
  """
  @type of_batch :: %{
          floor: non_neg_integer(),
          ceiling: non_neg_integer(),
          accept: [atom()],
          max_bytes: pos_integer()
        }

  @doc "Every reason, in the order they are looked at."
  @spec reasons() :: [reason()]
  def reasons, do: @reasons

  @doc "Whether the batches of a segment may be sent as stored, as far as the segment tells."
  @spec segment(of_segment()) :: answer()
  def segment(%{reader: reader, source: source, segment: segment, unstamped?: unstamped, rewrite: rewrite}) do
    cond do
      not own_keys?(source, reader) -> {:inflate, :foreign_keys}
      Metadata.segment_format(segment) != :batch -> {:inflate, :record_format}
      Metadata.lost(segment) != [] -> {:inflate, :lost}
      not never_expires?(segment, unstamped) -> {:inflate, :ttl}
      rewrite != :none -> {:inflate, :rewrite}
      true -> :stored
    end
  end

  def segment(_unknown), do: {:inflate, :unknown}

  defp own_keys?(%{key_start: _, key_end: _, keyspace_size: _} = source, reader), do: Keyspace.contains?(reader, source)
  defp own_keys?(_unknown, _reader), do: false

  defp never_expires?(%{state: :sealed} = segment, _unstamped), do: Metadata.expiry(segment) == :none
  defp never_expires?(_active, unstamped), do: unstamped == true

  @doc """
  Whether the batch of `header` (`t:Malachi.Log.BatchFrame.header/0`), from a segment `segment/1` answers `:stored` for,
  may be sent as stored.
  """
  @spec batch(map(), of_batch()) :: answer()
  def batch(
        %{base_offset: base, count: count, codec: codec, inflated_size: _, payload: _} = header,
        %{floor: floor, ceiling: ceiling, accept: accept, max_bytes: max_bytes}
      ) do
    cond do
      base < floor or base + count > ceiling -> {:inflate, :boundary}
      codec not in accept -> {:inflate, :codec}
      weight(header) > max_bytes -> {:inflate, :budget}
      true -> :stored
    end
  end

  def batch(_unknown, _limits), do: {:inflate, :unknown}

  @doc "What a batch counts for against the bytes a consumer asked for: its size stored or inflated, the larger."
  @spec weight(map()) :: non_neg_integer()
  def weight(%{inflated_size: inflated, payload: payload}), do: max(byte_size(payload), inflated)
end
