defmodule Malachi.Storage.TailProof do
  @moduledoc """
  Proof that a tail recovery would discard as a torn write is in fact rot: a frame that was written
  whole, acknowledged, and then went wrong on the disk.

  `Malachi.Storage.ElixirStore.classify_tail/2` calls a tail torn when the zeros past the damage start
  inside the frame its header describes, or when the file ends inside that frame. Both are what an
  interrupted write leaves, and both are also what some rot leaves:

    * an entry with no headers ends in the four zero bytes of its header count, so a last frame whose
      last entry has none ends in zeros that seem to start inside it;
    * a rotted length claims more bytes than the file holds, so the scan runs out inside the frame.

  Discarding a torn tail is safe only because a torn write was never acknowledged. Discarding rot drops
  records that were, and the next append writes their offsets again. So before a torn tail is discarded,
  these rules look for proof that the frame was written whole, and any one of them is enough:

    0. **The CRC verifies** over the extent the header declares. The frame is whole, and it was refused
       for something outside the CRC (a base offset out of place) or after it (a version or attributes
       this release does not know).
    1. **The CRC verifies at the internal length** of a record frame: the length its own fields add up
       to. The length field rotted; the payload did not.
    2. **A valid frame follows** at the end the header declares, carrying the next offset. A write that
       stops is the last thing in the file, so a valid frame after it proves the frame before was whole.
    3. **The frame is complete but for at most its last four bytes**, which are zeros, and its CRC fails.
       The last four bytes of a frame whose last entry has no headers are that entry's header count, zero
       when written; so if the write had stopped there the CRC would match. Lengths in the last entry that
       fit neither an entry without headers nor one with them are rot as well. Record frames and batch
       frames stored without compression.

  What is left unproven stays torn, and is discarded as it always was. Two shapes are known to land
  there: a last frame whose written bytes end in zeros beyond the last four (a value or a timestamp
  ending in zeros, or a compressed payload ending in one), and rot in the length of the last value when
  the value itself reads as a list of headers. With one copy, neither can be told from a write that
  stopped, and the operations guide says so.

  No rule ever looks for a frame by searching the bytes: every position checked comes from a length the
  broker wrote, or one the CRC proves. Reads are bounded by the file's size, checked before reading, and
  CRCs are taken in blocks, so a frame of any size is read through and never held.
  """

  alias Malachi.Log.Frames

  @record_header 10
  @record_fixed 29
  @batch_header 18
  @batch_fixed 44
  @block 65_536

  @typedoc "What one valid frame found at a position holds."
  @type frame :: %{base_offset: non_neg_integer(), count: pos_integer(), size: pos_integer()}

  @doc """
  `{:rot, reason}` when one of the rules proves the frame at `start` was written whole, else `:torn`.

  `start` is where the last valid frame ended, `expected` the offset the damaged frame should hold,
  `file_size` the file's size, and `halt` why the scan stopped there. `reason` is the halt's own
  reason, or `:bad_length` when the scan ran out inside the frame.
  """
  @spec prove(:file.io_device(), non_neg_integer(), non_neg_integer(), non_neg_integer(), term()) ::
          {:rot, atom()} | :torn
  def prove(fd, start, expected, file_size, halt) do
    with {:ok, head} <- read(fd, start, @batch_header + @batch_fixed, file_size),
         kind when kind != nil <- Frames.detect(head) do
      extent = declared_extent(kind, head)
      if whole?(fd, kind, head, start, expected, extent, file_size, halt), do: {:rot, reason(halt)}, else: :torn
    else
      _unreadable_or_not_a_frame -> :torn
    end
  end

  @doc """
  The valid frame of `kind` that starts at `position`, checked through its CRC and read in blocks, or
  `:none`. What a resync lands on: it is the same check whichever rule or scan asks it.
  """
  @spec frame_at(:file.io_device(), :record | :batch, non_neg_integer(), non_neg_integer()) :: {:ok, frame()} | :none
  def frame_at(fd, kind, position, file_size) do
    with {:ok, head} <- read(fd, position, @batch_header + @batch_fixed, file_size),
         ^kind <- Frames.detect(head),
         size when size > 0 and position + size <= file_size <- declared_extent(kind, head),
         true <- crc_verifies?(fd, kind, head, position, size) do
      {:ok, %{base_offset: Frames.first_offset(head), count: count(kind, head), size: size}}
    else
      _no_frame -> :none
    end
  end

  # --- the rules ---

  defp whole?(fd, kind, head, start, expected, extent, file_size, halt) do
    fits? = extent > 0 and start + extent <= file_size

    (fits? and crc_verifies?(fd, kind, head, start, extent)) or
      (fits? and halt == {:error, :bad_crc} and complete_but_count?(fd, kind, head, start, extent)) or
      internal_length_verifies?(fd, kind, head, start, file_size) or
      (fits? and followed_by_next?(fd, kind, start + extent, expected, file_size))
  end

  defp reason({:error, reason}) when is_atom(reason), do: reason
  defp reason(_halt), do: :bad_length

  # Rule 0, and the check every resync lands on.
  defp crc_verifies?(fd, :record, <<_::16, _::32, crc::32, _::binary>>, position, size),
    do: crc_over(fd, position + @record_header, position + size) == {:ok, crc}

  defp crc_verifies?(fd, :batch, <<_::16, _::64, crc::32, _::binary>>, position, size),
    do: crc_over(fd, position + @batch_header, position + size) == {:ok, crc}

  # Rule 1: the length a record's own fields add up to, when its header's length rotted.
  defp internal_length_verifies?(fd, :record, <<_::16, declared::32, crc::32, _::binary>>, start, file_size) do
    payload = start + @record_header

    case record_fields(fd, payload, file_size - payload) do
      {:ok, fixed_end, header_count} ->
        with {:ok, length} <- record_headers_end(fd, payload, fixed_end, header_count, file_size - payload),
             true <- length != declared do
          crc_over(fd, payload, payload + length) == {:ok, crc}
        else
          _not_proven -> false
        end

      :incoherent ->
        false
    end
  end

  # A batch carries its length twice, and the scan checks the two against each other; a header cut short
  # has no length to doubt.
  defp internal_length_verifies?(_fd, _kind, _head, _start, _file_size), do: false

  # Rule 2. A record frame holds exactly one offset, so the next frame carries the one after. A batch's
  # base offset is outside its CRC, so landing on one takes two frames that chain, the end of the data
  # counting as the second.
  defp followed_by_next?(fd, :record, position, expected, file_size) do
    match?({:ok, %{base_offset: base}} when base == expected + 1, frame_at(fd, :record, position, file_size))
  end

  defp followed_by_next?(fd, :batch, position, expected, file_size) do
    case frame_at(fd, :batch, position, file_size) do
      {:ok, %{base_offset: base} = first} when base > expected ->
        chains?(fd, position + first.size, base + first.count, file_size)

      _none_or_behind ->
        false
    end
  end

  defp chains?(fd, position, next, file_size) do
    end_of_data?(fd, position, file_size) or
      match?({:ok, %{base_offset: ^next}}, frame_at(fd, :batch, position, file_size))
  end

  defp end_of_data?(_fd, position, file_size) when position >= file_size, do: true

  defp end_of_data?(fd, position, file_size) do
    case read(fd, position, min(@batch_header, file_size - position), file_size) do
      {:ok, bytes} -> all_zero?(bytes)
      _unreadable -> false
    end
  end

  # Rule 3. Cheap checks first: the last bytes of the frame, then its fields.
  defp complete_but_count?(fd, kind, head, start, extent) do
    with {:ok, last} <- read(fd, start + extent - 5, 5, start + extent),
         true <- trailing_zeros(last) <= 4 do
      incoherent_or_headerless?(fd, kind, head, start, extent)
    else
      _ -> false
    end
  end

  defp incoherent_or_headerless?(fd, :record, <<_::16, length::32, _::32, _::binary>>, start, _extent) do
    payload = start + @record_header

    case record_fields(fd, payload, length) do
      {:ok, fixed_end, _header_count} when length - fixed_end == 0 ->
        true

      {:ok, fixed_end, header_count} ->
        not match?({:ok, ^length}, record_headers_end(fd, payload, fixed_end, header_count, length))

      :incoherent ->
        true
    end
  end

  defp incoherent_or_headerless?(fd, :batch, head, start, extent) do
    <<_::16, _::64, _::32, _::32, _version::8, _attributes::16, codec::8, _::binary>> = head
    codec == 0 and batch_entries_headerless_or_incoherent?(fd, start + @batch_header + @batch_fixed, start + extent)
  end

  # Where a record payload's fixed fields and value end (just past the header count), and the count, or
  # `:incoherent` when the lengths run past `limit` bytes of payload.
  defp record_fields(fd, payload, limit) do
    with {:ok, <<key_length::32>>} <- field(fd, payload + 17, 4, payload + limit),
         value_at = 21 + key_length,
         {:ok, <<value_length::32>>} <- field(fd, payload + value_at, 4, payload + limit),
         count_at = value_at + 4 + value_length,
         {:ok, <<header_count::32>>} <- field(fd, payload + count_at, 4, payload + limit) do
      {:ok, count_at + 4, header_count}
    else
      _ -> :incoherent
    end
  end

  # Where `header_count` record headers that start at `from` end, within `limit` bytes of payload.
  defp record_headers_end(_fd, _payload, from, 0, _limit), do: {:ok, from}

  defp record_headers_end(fd, payload, from, remaining, limit) do
    with {:ok, <<key_length::32>>} <- field(fd, payload + from, 4, payload + limit),
         value_at = from + 4 + key_length,
         {:ok, <<value_length::32>>} <- field(fd, payload + value_at, 4, payload + limit),
         next = value_at + 4 + value_length,
         true <- next <= limit do
      record_headers_end(fd, payload, next, remaining - 1, limit)
    else
      _ -> :incoherent
    end
  end

  # A batch payload stored without compression is its entries, back to back, up to `limit`. Walks them by
  # their lengths: an entry whose fields end exactly four bytes before the payload does is the last one
  # with no headers, and lengths that run past the payload or name an unknown flag are incoherent. Both
  # prove rot. Entries that fill the payload exactly, the last with headers, are what a stopped write can
  # leave, so they prove nothing.
  defp batch_entries_headerless_or_incoherent?(fd, position, limit) do
    case batch_entry(fd, position, limit) do
      :headerless_last -> true
      :incoherent -> true
      {:next, next} when next == limit -> false
      {:next, next} -> batch_entries_headerless_or_incoherent?(fd, next, limit)
    end
  end

  defp batch_entry(fd, position, limit) do
    with {:ok, <<flags::8>>} when flags in [0, 1] <- field(fd, position, 1, limit),
         {:ok, after_key} <- optional_string(fd, position + 1, limit),
         {:ok, <<value_length::32>>} <- field(fd, after_key, 4, limit),
         count_at = after_key + 4 + value_length + 8,
         true <- count_at + 4 <= limit do
      if count_at + 4 == limit, do: :headerless_last, else: batch_headers(fd, count_at, limit)
    else
      _ -> :incoherent
    end
  end

  defp batch_headers(fd, count_at, limit) do
    {:ok, <<count::32>>} = field(fd, count_at, 4, limit)
    walk_batch_headers(fd, count_at + 4, count, limit)
  end

  defp walk_batch_headers(_fd, position, 0, _limit), do: {:next, position}

  defp walk_batch_headers(fd, position, remaining, limit) do
    with {:ok, after_name} <- present_string(fd, position, limit),
         {:ok, after_value} <- present_string(fd, after_name, limit) do
      walk_batch_headers(fd, after_value, remaining - 1, limit)
    else
      _ -> :incoherent
    end
  end

  defp optional_string(fd, position, limit) do
    case field(fd, position, 1, limit) do
      {:ok, <<0>>} -> {:ok, position + 1}
      {:ok, <<1>>} -> present_string(fd, position, limit)
      _ -> :incoherent
    end
  end

  defp present_string(fd, position, limit) do
    with {:ok, <<1, length::32>>} <- field(fd, position, 5, limit),
         next = position + 5 + length,
         true <- next <= limit do
      {:ok, next}
    else
      _ -> :incoherent
    end
  end

  # --- reading ---

  # The extent the header declares, or 0 when it is below the smallest frame of its kind (a header cut
  # short claims only itself, and is not a frame any rule can check).
  defp declared_extent(kind, head) do
    extent = Frames.claimed_size(head, byte_size(head))
    if extent >= minimum(kind), do: extent, else: 0
  end

  defp minimum(:record), do: @record_header + @record_fixed
  defp minimum(:batch), do: @batch_header + @batch_fixed

  defp count(:record, _head), do: 1
  defp count(:batch, <<_::binary-size(@batch_header + 4), count::32, _::binary>>), do: count

  # `length` bytes at `position`, all of them before `limit`, or `:incoherent`.
  defp field(_fd, position, length, limit) when position + length > limit, do: :incoherent
  defp field(fd, position, length, _limit), do: read_exact(fd, position, length)

  # Up to `length` bytes at `position`, never past `limit`.
  defp read(_fd, position, _length, limit) when position >= limit, do: :eof
  defp read(fd, position, length, limit), do: pread(fd, position, min(length, limit - position))

  defp read_exact(fd, position, length) do
    case pread(fd, position, length) do
      {:ok, bytes} when byte_size(bytes) == length -> {:ok, bytes}
      _short_or_error -> :incoherent
    end
  end

  defp pread(fd, position, length) do
    case :file.pread(fd, position, length) do
      {:ok, bytes} -> {:ok, bytes}
      :eof -> :eof
      {:error, _reason} = error -> error
    end
  end

  # The CRC of the bytes in `[from, to)`, read a block at a time.
  defp crc_over(fd, from, to), do: crc_over(fd, from, to, :erlang.crc32(<<>>))

  defp crc_over(_fd, from, to, crc) when from >= to, do: {:ok, crc}

  defp crc_over(fd, from, to, crc) do
    case read_exact(fd, from, min(@block, to - from)) do
      {:ok, bytes} -> crc_over(fd, from + byte_size(bytes), to, :erlang.crc32(crc, bytes))
      _short_or_error -> :error
    end
  end

  defp trailing_zeros(bytes), do: trailing_zeros(bytes, byte_size(bytes), 0)
  defp trailing_zeros(_bytes, 0, zeros), do: zeros

  defp trailing_zeros(bytes, length, zeros) do
    if :binary.at(bytes, length - 1) == 0, do: trailing_zeros(bytes, length - 1, zeros + 1), else: zeros
  end

  defp all_zero?(bytes), do: bytes == :binary.copy(<<0>>, byte_size(bytes))
end
