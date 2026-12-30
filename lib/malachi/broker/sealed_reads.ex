defmodule Malachi.Broker.SealedReads do
  @moduledoc """
  The sealed segment a consumer is going through, kept open between its pages (`Malachi.Log.SealedReader`).

  Each consume stream, or `fetch_range`, reads under a `key` of its own and has at most one segment open. The state is
  kept in the process dictionary because it belongs to the process and to nothing else: a raw descriptor answers only
  the process that opened it and closes with it, and a page that fails halfway must not lose track of what it opened.

  ## How long a file stays open

  Until the stream moves to another segment, is handed the last record of this one, closes, or #{div(30_000, 1000)}
  seconds pass since it was opened, whether or not it is in use. Opening it again makes every check again, so a segment
  that retention deleted stops being read, and frees its disk, within that time. The deadline comes as the message
  `{:sealed_read_due, key, ref}`, for `expire/2`.

  ## When it does not read

  `:server` tells the caller to ask the segment's copies through their servers, as for a segment still being written:
  this node holds no copy, the copy does not qualify, no slot is left (`Malachi.ConsumeLimits.open_file/1`), or a read
  of it failed. A failed read is logged, and that stream does not try the segment again. Running out of descriptors is
  the one failure answered as an error: a server on this node would need one too, and only one on another node is worth
  asking.
  """

  alias Malachi.Cluster.ReplicationServer
  alias Malachi.ConsumeLimits
  alias Malachi.I18n
  alias Malachi.Log.SealedReader
  alias Malachi.Metadata
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Storage.Descriptors
  alias Malachi.Storage.SegmentStore

  require Logger

  @open_ms 30_000

  @type key :: term()

  @doc "Reads frames of `segment` for the reader `key` from this node's copy, or says that the servers must."
  @spec read(key(), Metadata.segment_meta(), non_neg_integer(), pos_integer(), SegmentStore.read_limits()) ::
          {:ok, Malachi.Log.FrameRun.run()} | {:large_frame, pos_integer()} | {:error, {:storage, term()}} | :server
  def read(_key, %{length: nil}, _offset, _max_records, _limits), do: :server

  def read(key, segment, offset, max_records, limits) do
    answer =
      case held(key, identity(segment)) || open(key, segment) do
        %{reader: %SealedReader{} = reader} = held -> read_held(key, held, reader, offset, max_records, limits)
        :refused -> :server
        {:error, reason} -> {:error, {:storage, reason}}
      end

    count(answer)
    answer
  end

  defp count({:ok, _run}), do: ConsumeCounters.add({:sealed_read, :local})
  defp count(:server), do: ConsumeCounters.add({:sealed_read, :server})
  defp count(_no_records), do: :ok

  defp identity(segment), do: {segment.id, segment.start_offset, segment.length, segment.byte_size}

  # What `key` holds on this very segment: its open reader, or that it gave up on it.
  defp held(key, identity) do
    case Process.get({__MODULE__, key}) do
      %{identity: ^identity, reader: nil} -> :refused
      %{identity: ^identity} = held -> held
      _another_or_none -> nil
    end
  end

  defp open(key, segment) do
    close(key)

    with {:ok, directory} <- local_directory(segment.replica_set),
         {:ok, hold} <- ConsumeLimits.open_file() do
      case SealedReader.open(directory, segment) do
        {:ok, reader} ->
          due = make_ref()
          timer = Process.send_after(self(), {:sealed_read_due, key, due}, @open_ms)
          put(key, %{identity: identity(segment), reader: reader, hold: hold, due: due, timer: timer})

        {:error, reason} ->
          ConsumeLimits.give_back(hold)
          not_opened(key, segment, reason)
      end
    else
      # Another stream may close its file before the next page.
      _no_copy_or_no_slot -> :refused
    end
  end

  # A copy that does not qualify is ordinary, one a follower has not sealed yet: only a failure is worth a line.
  defp not_opened(key, segment, {:unqualified, _what}), do: give_up(key, identity(segment))

  defp not_opened(key, segment, reason) do
    if Descriptors.exhausted?(reason) do
      {:error, reason}
    else
      log_failure(segment.id, reason)
      give_up(key, identity(segment))
    end
  end

  defp read_held(key, held, reader, offset, max_records, limits) do
    {answer, reader} = SealedReader.read(reader, offset, max_records, limits)
    put(key, %{held | reader: reader})

    case answer do
      {:error, reason} ->
        if Descriptors.exhausted?(reason) do
          close(key)
          {:error, {:storage, reason}}
        else
          fail(key, reason)
          :server
        end

      read ->
        read
    end
  end

  @doc "Closes what `key` has open after a read of it that did not hold up, and reads that segment no more."
  @spec fail(key(), term()) :: :ok
  def fail(key, reason) do
    %{identity: {segment_id, _start, _length, _bytes} = identity} = Process.get({__MODULE__, key})
    log_failure(segment_id, reason)
    close(key)
    :refused = give_up(key, identity)
    :ok
  end

  @doc "Tells that `key` was handed the record at `offset`: the segment's last one closes it."
  @spec served(key(), non_neg_integer()) :: :ok
  def served(key, offset) do
    case Process.get({__MODULE__, key}) do
      %{identity: {_id, start, length, _bytes}} when offset + 1 >= start + length -> close(key)
      _more_to_read -> :ok
    end
  end

  @doc "Closes what `key` has open when `due` is its deadline, which a later opening replaced otherwise."
  @spec expire(key(), reference()) :: :ok
  def expire(key, due) do
    case Process.get({__MODULE__, key}) do
      %{due: ^due} -> close(key)
      _closed_or_opened_again -> :ok
    end
  end

  @doc "Closes what `key` has open and forgets it."
  @spec close(key()) :: :ok
  def close(key) do
    case Process.delete({__MODULE__, key}) do
      %{reader: %SealedReader{} = reader} = held ->
        _closed = SealedReader.close(reader)
        ConsumeLimits.give_back(held.hold)
        cancel(key, held)

      _nothing_open ->
        :ok
    end
  end

  defp cancel(key, %{timer: timer, due: due}) do
    if Process.cancel_timer(timer) == false do
      receive do
        {:sealed_read_due, ^key, ^due} -> :ok
      after
        0 -> :ok
      end
    end

    :ok
  end

  defp put(key, held) do
    Process.put({__MODULE__, key}, held)
    held
  end

  defp give_up(key, identity) do
    put(key, %{identity: identity, reader: nil})
    :refused
  end

  defp log_failure(segment_id, reason) do
    Logger.warning(I18n.t(:sealed_read_failed, segment_id: inspect(segment_id), reason: inspect(reason)))
  end

  # The data directory of this node's copy: the one of the server the replica set names, as every shard has its own.
  defp local_directory(replica_set), do: Enum.find_value(replica_set, :none, &found(ReplicationServer.directory(&1)))

  defp found({:ok, _directory} = found), do: found
  defp found(:error), do: nil
end
