defmodule Malachi.Console.Records do
  @moduledoc """
  `GET /api/v1/records`: the record search of the console, as a Server-Sent Events stream
  (`Malachi.RecordScan.Search`); and `GET /api/v1/topics/:topic/records/:cursor` with its `/value`, the
  one record a cursor names (`Malachi.RecordScan.Lookup`).

  Reading records shows the producers' data, so the route asks for more than its `editor` role: the user
  must also hold the topic's consume permission, under the same rules the wire protocol applies
  (`Malachi.Auth.Authorization.topic_access/3`). A user without it is answered 403 whether or not the topic
  exists, so the answer does not tell which topics do. With authentication disabled the route answers 403:
  there is no user whose permission could be checked, nor anyone to record in the audit log.

  Everything that refuses the search answers before the stream opens, as `application/problem+json`: a
  parameter that is unknown, repeated, missing, malformed or in conflict with another (400), a `next` or a
  cursor that does not belong to the search (400), a search that needs a `range` or a `key` to stay within
  what one search interleaves (400), no slot on a node (429), and a node, the control plane or the audit log
  that cannot take part (503). A reconnection whose `Last-Event-ID` says the search ended is answered 204.

  The parameters, the events and the limits are in `docs/design/operator-interfaces.md`, section 10.5.
  """

  import Plug.Conn

  alias Malachi.AdminCall
  alias Malachi.AuditLog
  alias Malachi.Auth.Authorization
  alias Malachi.BrokerServer
  alias Malachi.Console.Access
  alias Malachi.Console.Samples
  alias Malachi.DataPlaneRouter
  alias Malachi.Metadata
  alias Malachi.RecordScan.Events
  alias Malachi.RecordScan.Lookup
  alias Malachi.RecordScan.Query
  alias Malachi.RecordScan.Search
  alias Malachi.Routing

  @typedoc "The request's credentials and origin, for the checks a search repeats while it runs."
  @type origin :: Access.origin()

  @doc """
  Answers a search for `subject`, whose session `origin` describes. Returns the connection with the
  response sent, or `{:error, reason}` for the console to answer as a problem.
  """
  @spec search(Plug.Conn.t(), Access.subject(), origin()) :: Plug.Conn.t() | {:error, term()}
  def search(conn, subject, origin) do
    with :ok <- authenticated(subject),
         {:ok, query} <- parse(conn),
         :ok <- may_read(subject, query.topic, origin),
         {:ok, ranges, segments} <- topic_metadata(query.topic, &sampled/1),
         {:ok, state} <- open(query, ranges, segments, subject, origin) do
      conn
      |> put_resp_header("content-type", "text/event-stream")
      |> put_resp_header("cache-control", "no-store")
      |> put_resp_header("x-accel-buffering", "no")
      |> send_chunked(200)
      |> Search.stream(state)
    else
      :finished -> send_resp(conn, 204, "")
      {:error, _reason} = error -> error
    end
  end

  @doc """
  Answers the record `cursor` names in `topic` for `subject`: as JSON (`:json`, with the value inline up to
  65536 bytes and by URL above that) or its whole value (`:value`, as an attachment). The same rights
  as a search, and the same durable audit entry, written before the record is read. Returns the connection
  with the response sent, or `{:error, reason}` for the console to answer as a problem: 400 for a cursor
  that is not one of the topic's, 404 where no record was ever written, 410 for a record retention or a
  purge removed, 429 with no slot for a record read, 503 when a node or the audit log cannot take part.
  """
  @spec record(Plug.Conn.t(), Access.subject(), origin(), String.t(), String.t(), :json | :value) ::
          Plug.Conn.t() | {:error, term()}
  def record(conn, subject, origin, topic, cursor, form) do
    with :ok <- authenticated(subject),
         :ok <- may_read(subject, topic, origin),
         {:ok, ranges, segments} <- topic_metadata(topic, &current/1),
         {:ok, range, offset} <- records_error(Lookup.resolve(topic, cursor, ranges)),
         args = %{topic: topic, cursor: cursor, ranges: ranges, segments: segments, username: subject.username},
         {:ok, lookup} <- records_error(Lookup.start(args, range, inline_limit(form))),
         :ok <- audit_record(lookup, subject, topic, range, form),
         {:ok, item} <- records_error(Lookup.read(lookup, offset)) do
      answer(conn, form, item, range)
    end
  end

  @json_inline_bytes 65_536

  # A value goes whole only to the value route; no record holds more than the largest batch a node inflates.
  defp inline_limit(:json), do: @json_inline_bytes
  defp inline_limit(:value), do: Application.get_env(:malachi, :max_inflated_batch_bytes, 16 * 1024 * 1024)

  defp records_error({:error, reason}), do: {:error, {:records, reason}}
  defp records_error(ok), do: ok

  defp audit_record(lookup, subject, topic, %{id: {_topic, seq}}, form) do
    read = %{topic: topic, mode: "record_#{form}", range: seq, key_filter: "none"}
    metadata = Map.merge(Access.credential(subject), read)

    case AdminCall.audit_durably(:records_inspected, subject.username, "record_read", :ok, metadata) do
      {:ok, _event_id} ->
        :ok

      {:error, :audit_unavailable} ->
        Lookup.close(lookup)
        {:error, {:records, :audit_unavailable}}
    end
  end

  defp answer(conn, :json, item, %{id: {topic, _seq}} = range) do
    {record, _used} = Events.record(item, range, @json_inline_bytes)

    conn
    |> put_resp_header("content-type", "application/json")
    |> put_resp_header("cache-control", "no-store")
    |> send_resp(200, Jason.encode!(Map.put(record, "topic", topic)))
  end

  # The value is the producer's bytes: never rendered, only saved, under a name of the server's choosing.
  defp answer(conn, :value, %{value: value}, _range) when is_binary(value) do
    conn
    |> put_resp_header("content-type", "application/octet-stream")
    |> put_resp_header("content-disposition", ~s(attachment; filename="record-value.bin"))
    |> put_resp_header("x-content-type-options", "nosniff")
    |> put_resp_header("cache-control", "no-store")
    |> send_resp(200, value)
  end

  defp answer(_conn, :value, _too_large, _range), do: {:error, {:records, :read_failed}}

  defp authenticated(%{authenticated: true, username: username}) when is_binary(username), do: :ok
  defp authenticated(_anonymous), do: {:error, {:records, :forbidden}}

  defp parse(conn) do
    pairs = conn.query_string |> URI.query_decoder() |> Enum.to_list()

    case Query.parse(pairs, conn |> get_req_header("last-event-id") |> List.first()) do
      {:ok, query} -> {:ok, query}
      :finished -> :finished
      {:error, reason} -> {:error, {:records, reason}}
    end
  end

  defp may_read(subject, topic, origin) do
    case Authorization.topic_access(subject, :consume, topic) do
      {:ok, true} ->
        :ok

      {:ok, false} ->
        AuditLog.log_event(
          :dashboard_auth_failure,
          %{username: subject.username, ip: origin.ip},
          "records_search",
          :failure,
          Map.merge(Access.credential(subject), %{reason: :missing_consume, topic: topic})
        )

        {:error, {:records, :forbidden}}

      {:error, :unavailable} ->
        {:error, :principal_unavailable}
    end
  end

  defp topic_metadata(topic, read) do
    with {:ok, metadata} <- read.(topic) do
      case Metadata.ranges_of_topic(metadata, topic) do
        [] -> {:error, {:topic_not_found, topic}}
        ranges -> {:ok, ranges, Map.new(ranges, &{&1.id, Metadata.segments_of_range(metadata, &1.id)})}
      end
    end
  end

  # A cursor may be of a record stored a moment ago, in a topic, a range or a segment the sample does not have yet: a
  # send offers to open what it stored. So it is read where the send found its route, one read per record someone opens,
  # and from the sample when that does not answer.
  defp current(topic) do
    with {:error, _unavailable} <- Routing.read_topic_metadata(topic), do: sampled(topic)
  catch
    :exit, _reason -> sampled(topic)
  end

  # One data shard reads the topic's lineage from the sampled metadata, at most one broker read a second;
  # several shards without a cluster each hold their own topics, so the topic's shard is asked.
  defp sampled(topic) do
    if DataPlaneRouter.shard_count() > 1 do
      {:ok, BrokerServer.metadata(DataPlaneRouter.shard_for(topic))}
    else
      # `:none` is a node without a broker, which can serve no search
      case Samples.metadata() do
        {:ok, %{value: metadata}} -> {:ok, metadata}
        _unavailable -> {:error, {:records, :unavailable}}
      end
    end
  catch
    :exit, _reason -> {:error, {:records, :unavailable}}
  end

  defp open(query, ranges, segments, subject, origin) do
    request = %{
      username: subject.username,
      credential: Access.credential(subject),
      check: &check(&1, subject, query.topic, origin)
    }

    case Search.open(%{query: query, ranges: ranges, segments: segments, request: request}) do
      {:ok, state} -> {:ok, state}
      {:error, reason} -> {:error, {:records, reason}}
    end
  end

  @doc false
  # What a running search checks: before each page, that the user may still read the topic; every ten
  # seconds, that the session still holds and the registry still gives the user a role that reads records.
  @spec check(:page | :session, Access.subject(), String.t(), origin()) :: :ok | :revoked | {:error, :unavailable}
  def check(:page, subject, topic, _origin), do: consume(subject, topic)

  def check(:session, subject, topic, origin) do
    case Access.recheck(subject, :editor, origin) do
      {:ok, current} -> consume(current, topic)
      {:error, :principal_unavailable} -> {:error, :unavailable}
      {:error, _no_longer_admitted} -> :revoked
    end
  end

  defp consume(subject, topic) do
    case Authorization.topic_access(subject, :consume, topic) do
      {:ok, true} -> :ok
      {:ok, false} -> :revoked
      {:error, :unavailable} -> {:error, :unavailable}
    end
  end
end
