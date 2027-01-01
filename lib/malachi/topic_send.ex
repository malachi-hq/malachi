defmodule Malachi.TopicSend do
  @moduledoc """
  One record sent to a topic by a person, from the console: `inspect/3` says where it would go, `send/5` stores it.

  A producer keeps a stream open to the broker that leads its range and sends there. A record sent by hand has no
  stream, so each send does once what the stream's client does: reads the topic's routes from the vnode that owns it
  (`Malachi.Routing.read_topic_metadata/1`), finds the active range that owns the key and the node that leads its
  active segment, and gives that node's broker the append (`Malachi.BrokerServer.append/4`). A range with no active
  segment is given to this node's broker, which places one.

  ## When the route moved

  A broker that does not lead the segment, a segment sealed meanwhile and a key outside the range are refusals that
  prove nothing was stored, since the append is one record into one segment. Then the route is read and tried again,
  #{3} times in all and never sooner than a broker's refresh of its own metadata: a node that has just become the leader
  may still be reading the state from before. A topic that was deleted, or created again under its name, is not
  written to: `root` is the one the caller was shown.

  A broker that leads the child of a range split meanwhile stores the record there, although the append named the
  parent. The answer is then the child's, whose own metadata is read for it.

  ## What is not known

  Only the reasons listed here as refusals are answered as one. Anything else (no answer in time, a node lost with the
  append in flight, a quorum that did not close, a disk error) may follow a write, so it is answered as
  `{:unknown, reason}` and never sent again: the reader looks for the record instead. A topic deleted while its append
  is in flight can still confirm a record that goes with it, as it can for a producer.

  ## What it costs whom

  The topic's backlog quota is asked first and the sender's publish quotas are charged once, right before the first
  append (`Malachi.PublishQuota`), however many times the route moves.

  Nothing here logs, or gives a span, any part of the record but its size.
  """

  alias Malachi.BrokerServer
  alias Malachi.DataPlaneRouter
  alias Malachi.Log.Record
  alias Malachi.Metadata
  alias Malachi.PublishQuota
  alias Malachi.RecordScan.Nodes
  alias Malachi.RecordScan.Scope
  alias Malachi.Retention.BacklogQuota
  alias Malachi.Routing
  alias Malachi.Telemetry
  alias Malachi.Wire.Batch
  alias OpenTelemetry.Span
  alias OpenTelemetry.Tracer

  require Tracer

  @attempts 3
  # A broker refreshes its metadata every second.
  @retry_pause_ms 1_100
  # As long as a producer's in-process call waits: past the broker's own timer, so its answer comes first.
  @append_timeout_ms 10_000
  # No append starts later than this, so the whole answer comes within twenty seconds: a client waits thirty.
  @start_within_ms 10_000

  @refusals [:overloaded, :insufficient_replicas, :policy_unavailable, :invalid_ttl, :no_such_topic]

  @typedoc """
  Where a record goes: the topic's root (`Malachi.Metadata.root_seq/1`), the range that owns the key, its leader, and the
  policy the topic is bound to.
  """
  @type route :: %{
          root: non_neg_integer(),
          range: Metadata.range_meta(),
          node: node(),
          policy: Metadata.policy_name() | nil
        }

  @typedoc "Why nothing was stored."
  @type refusal ::
          :no_such_topic
          | :topic_changed
          | :unavailable
          | :backlog_full
          | :quota_too_small
          | {:rate_limited, non_neg_integer()}
          | :route_moved
          | :overloaded
          | :insufficient_replicas
          | :policy_unavailable
          | :invalid_ttl

  @doc """
  Where `record` would go now, or the refusal a send would get that can be told without sending: no such topic, a topic
  over its backlog quota, a record bigger than a whole window of a publish quota.
  """
  @spec inspect(Metadata.topic_name(), Record.t(), keyword()) :: {:ok, route()} | {:error, refusal()}
  def inspect(topic, %Record{} = record, opts \\ []) do
    opts = seams(opts)

    with {:ok, route} <- route(topic, record.key, opts),
         :ok <- BacklogQuota.check(topic),
         :ok <- PublishQuota.fits(1, charged_bytes(record)),
         do: {:ok, route}
  end

  @doc """
  Stores `record` in `topic` for `username`, if the topic is still the one whose root is `root`. Answers the range it
  is in and its offset there. Options, for tests, which the application env `:topic_sends` gives too: `:read` (the
  topic's metadata), `:append`, `:pause_ms` and `:start_within_ms` (how long after the send began an append may start).
  """
  @spec send(String.t(), Metadata.topic_name(), non_neg_integer(), Record.t(), keyword()) ::
          {:ok, %{range: Metadata.range_meta(), offset: non_neg_integer()}}
          | {:error, refusal()}
          | {:unknown, atom()}
  def send(username, topic, root, %Record{} = record, opts \\ []) do
    opts = seams(opts)
    span = Tracer.start_span("malachi.console.send", %{attributes: %{"malachi.topic" => topic, "malachi.records" => 1}})
    previous = Tracer.set_current_span(span)

    try do
      result = checked(username, topic, root, record, opts)
      Span.set_attributes(span, %{"malachi.bytes" => byte_size(record.value), "malachi.result" => outcome(result)})
      if match?({:ok, _stored}, result), do: Telemetry.produce(topic, 1, byte_size(record.value))
      result
    after
      Span.end_span(span)
      Tracer.set_current_span(previous)
    end
  end

  @doc "The bytes `record` is charged for: what its batch holds before it is compressed, as a producer's is."
  @spec charged_bytes(Record.t()) :: non_neg_integer()
  def charged_bytes(record) do
    {%{inflated_size: size}, <<>>} = [{record, false}] |> Batch.encode(:none) |> Batch.split()
    size
  end

  defp seams(opts), do: Keyword.merge(Application.get_env(:malachi, :topic_sends, []), opts)

  defp checked(username, topic, root, record, opts) do
    give_up_at = now_ms() + Keyword.get(opts, :start_within_ms, @start_within_ms)

    with {:ok, route} <- same_topic(topic, root, record, opts),
         :ok <- BacklogQuota.check(topic),
         :ok <- PublishQuota.charge(username, 1, charged_bytes(record)),
         do: attempt(route, topic, record, @attempts, give_up_at, opts)
  end

  defp attempt(%{range: range} = route, topic, record, attempts, give_up_at, opts) do
    append = Keyword.get(opts, :append, &BrokerServer.append/4)

    case append.({DataPlaneRouter.shard_for(topic), route.node}, range.id, [record], @append_timeout_ms) do
      {:ok, placements} ->
        [{stored_in, {offset, _last}}] = Map.to_list(placements)
        with {:ok, range} <- range_stored_in(stored_in, range, topic, opts), do: {:ok, %{range: range, offset: offset}}

      {:error, reason} when reason in @refusals ->
        {:error, reason}

      {:error, reason} ->
        if moved?(reason),
          do: again(route, topic, record, attempts - 1, give_up_at, opts),
          else: {:unknown, reason_name(reason)}
    end
  end

  # The record is stored whatever this finds, so a range that cannot be named leaves the send unknown, never refused.
  defp range_stored_in(id, %{id: id} = range, _topic, _opts), do: {:ok, range}

  defp range_stored_in(id, _parent, topic, opts) do
    with {:ok, metadata} <- read(topic, opts),
         %{} = range <- metadata |> Metadata.ranges_of_topic(topic) |> Enum.find(&(&1.id == id)) do
      {:ok, range}
    else
      _unread_or_gone -> {:unknown, :range_unread}
    end
  end

  defp again(_route, _topic, _record, 0, _give_up_at, _opts), do: {:error, :route_moved}

  defp again(%{root: root}, topic, record, attempts, give_up_at, opts) do
    Process.sleep(Keyword.get(opts, :pause_ms, @retry_pause_ms))

    with {:ok, route} <- same_topic(topic, root, record, opts) do
      if now_ms() < give_up_at,
        do: attempt(route, topic, record, attempts, give_up_at, opts),
        else: {:error, :route_moved}
    end
  end

  # What a broker answers when it stored nothing because the range is served elsewhere, or no longer.
  defp moved?({:sealed, _end_offset}), do: true
  defp moved?(reason), do: reason in [:not_primary, :key_outside_range]

  defp same_topic(topic, root, record, opts) do
    case route(topic, record.key, opts) do
      {:ok, %{root: ^root} = route} -> {:ok, route}
      {:ok, _another} -> {:error, :topic_changed}
      {:error, _reason} = error -> error
    end
  end

  defp route(topic, key, opts) do
    case read(topic, opts) do
      {:ok, metadata} -> metadata |> Metadata.get_topic(topic) |> route_in(metadata, key)
      {:error, _reason} -> {:error, :unavailable}
    end
  end

  defp read(topic, opts), do: Keyword.get(opts, :read, &Routing.read_topic_metadata/1).(topic)

  defp route_in(nil, _metadata, _key), do: {:error, :no_such_topic}

  defp route_in(%{name: topic, policy: policy}, metadata, key) do
    ranges = Metadata.ranges_of_topic(metadata, topic)

    case Scope.owner(ranges, key) do
      # the active ranges of a topic cover its keyspace, but for one being deleted
      nil -> {:error, :no_such_topic}
      range -> {:ok, %{root: Metadata.root_seq(ranges), range: range, node: leader(metadata, range), policy: policy}}
    end
  end

  defp leader(metadata, range) do
    segments = %{range.id => Metadata.segments_of_range(metadata, range.id)}
    {_topic, seq} = range.id
    [{node, [^seq]}] = [range] |> Nodes.assign(segments, [seq], node()) |> Map.to_list()
    node
  end

  defp reason_name({:no_answer, why}), do: why
  defp reason_name(reason) when is_atom(reason), do: reason
  defp reason_name(reason) when is_tuple(reason) and is_atom(elem(reason, 0)), do: elem(reason, 0)
  defp reason_name(_reason), do: :failed

  defp outcome({:ok, _stored}), do: "ok"
  defp outcome({_error_or_unknown, reason}), do: reason |> reason_name() |> Atom.to_string()

  defp now_ms, do: System.monotonic_time(:millisecond)
end
