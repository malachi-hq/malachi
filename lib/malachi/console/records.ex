defmodule Malachi.Console.Records do
  @moduledoc """
  `GET /api/v1/records`: the record search of the console, as a Server-Sent Events stream
  (`Malachi.RecordScan.Search`).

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

  alias Malachi.AuditLog
  alias Malachi.Auth
  alias Malachi.Auth.Authorization
  alias Malachi.Auth.ConsoleRole
  alias Malachi.Auth.UserStore
  alias Malachi.BrokerServer
  alias Malachi.Console.Access
  alias Malachi.Console.Samples
  alias Malachi.DataPlaneRouter
  alias Malachi.Metadata
  alias Malachi.RecordScan.Query
  alias Malachi.RecordScan.Search

  @typedoc "The request's credentials and origin, for the checks a search repeats while it runs."
  @type origin :: %{token: String.t() | nil, ip: String.t(), user_agent: String.t()}

  @doc """
  Answers a search for `subject`, whose session `origin` describes. Returns the connection with the
  response sent, or `{:error, reason}` for the console to answer as a problem.
  """
  @spec search(Plug.Conn.t(), Access.subject(), origin()) :: Plug.Conn.t() | {:error, term()}
  def search(conn, subject, origin) do
    with :ok <- authenticated(subject),
         {:ok, query} <- parse(conn),
         :ok <- may_read(subject, query.topic, origin),
         {:ok, ranges, segments} <- topic_metadata(query.topic),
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
          %{reason: :missing_consume, topic: topic}
        )

        {:error, {:records, :forbidden}}

      {:error, :unavailable} ->
        {:error, :principal_unavailable}
    end
  end

  defp topic_metadata(topic) do
    with {:ok, metadata} <- metadata(topic) do
      case Metadata.ranges_of_topic(metadata, topic) do
        [] -> {:error, {:topic_not_found, topic}}
        ranges -> {:ok, ranges, Map.new(ranges, &{&1.id, Metadata.segments_of_range(metadata, &1.id)})}
      end
    end
  end

  # One data shard reads the topic's lineage from the sampled metadata, at most one broker read a second;
  # several shards without a cluster each hold their own topics, so the topic's shard is asked.
  defp metadata(topic) do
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
    request = %{username: subject.username, check: &check(&1, subject, query.topic, origin)}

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
    with true <- Auth.session_valid?(origin.token, origin.ip, origin.user_agent) || :revoked,
         {:ok, %{permissions: permissions, role: role}} <- UserStore.get_principal(subject.username),
         true <- ConsoleRole.includes?(Access.effective_role(permissions, role), :editor) || :revoked do
      consume(%{subject | permissions: permissions}, topic)
    else
      :revoked -> :revoked
      {:error, :user_not_found} -> :revoked
      {:error, _unreachable} -> {:error, :unavailable}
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
