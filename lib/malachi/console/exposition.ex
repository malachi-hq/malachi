defmodule Malachi.Console.Exposition do
  @moduledoc """
  The node's operational state for machines: what a Prometheus scraper, a harness or a script reads, outside
  the paged reads of `/api/v1`.

    * `GET /metrics` is the Prometheus text exposition for a caller whose `Accept` asks for `text/plain` or
      OpenMetrics, and otherwise a JSON snapshot of the system with a summary per topic.
    * `GET /topic?name=` is one topic's ranges and segments.
    * `GET /rate_limits` is every limit in force and who it is blocking.
  """

  import Plug.Conn

  alias Malachi.BrokerServer
  alias Malachi.Console.Access
  alias Malachi.Console.Admission
  alias Malachi.Console.Reads
  alias Malachi.Console.Response
  alias Malachi.Console.Samples
  alias Malachi.Metadata
  alias Malachi.Metrics
  alias Malachi.Metrics.ConsumeCounters
  alias Malachi.Metrics.Prometheus
  alias Malachi.RateLimiter

  @doc "Answers `GET /metrics`, in the format the `Accept` header asks for."
  @spec metrics(Plug.Conn.t()) :: Plug.Conn.t()
  def metrics(conn) do
    if prometheus?(Admission.header(conn, "accept")) do
      conn
      |> put_resp_header("content-type", Prometheus.content_type())
      |> put_resp_header("cache-control", "no-store")
      |> send_resp(200, prometheus())
      |> halt()
    else
      Response.json(conn, 200, snapshot())
    end
  end

  @doc "Answers `GET /topic`, which names the topic in its query."
  @spec topic(Plug.Conn.t()) :: Plug.Conn.t()
  def topic(conn) do
    case conn |> fetch_query_params() |> Map.fetch!(:query_params) |> Map.get("name") |> topic_detail() do
      nil -> Response.problem(conn, :not_found)
      detail -> Response.json(conn, 200, detail)
    end
  end

  @doc "Answers `GET /rate_limits`."
  @spec rate_limits(Plug.Conn.t()) :: Plug.Conn.t()
  def rate_limits(conn), do: Response.json(conn, 200, rate_limits())

  @doc """
  Whether an `Accept` header asks for the Prometheus exposition.

      iex> Malachi.Console.Exposition.prometheus?("application/openmetrics-text;version=1.0.0,text/plain;q=0.5")
      true

      iex> Malachi.Console.Exposition.prometheus?("application/json")
      false

      iex> Malachi.Console.Exposition.prometheus?(nil)
      false

  """
  @spec prometheus?(String.t() | nil) :: boolean()
  def prometheus?(nil), do: false
  def prometheus?(accept), do: String.contains?(accept, ["text/plain", "openmetrics"])

  @doc """
  The system snapshot and a summary per topic (counts, bytes, groups, and the segments that span too few failure
  domains, `nil` when they could not be counted now), with no range or segment: those are read a topic at a time
  (`topic_detail/1`), so this stays small as segments grow.
  """
  @spec snapshot() :: map()
  def snapshot, do: %{system: Metrics.get_system_metrics(), topics: topics_overview()}

  @doc "The Prometheus text exposition of this node."
  @spec prometheus() :: String.t()
  def prometheus do
    Metrics.get_system_metrics()
    |> Prometheus.export(
      topics_overview(),
      Metrics.storage_flush_histogram(),
      Metrics.retention_snapshot(),
      Reads.machine_versions(),
      Metrics.group_lag_snapshot(),
      Metrics.blocked_ranges(),
      ConsumeCounters.snapshot()
    )
    |> IO.iodata_to_binary()
  end

  @doc "One topic's ranges and segments, or `nil` when there is no such topic or no broker on this node."
  @spec topic_detail(String.t() | nil) :: map() | nil
  def topic_detail(name) when is_binary(name) do
    if Process.whereis(Malachi.LogBroker),
      do: Malachi.LogBroker |> BrokerServer.metadata() |> Metadata.topic_detail(name)
  end

  def topic_detail(_absent), do: nil

  # Every topic with its failure-domain violation count, or [] when the broker is not running (a minimal test
  # boot), so the answer degrades rather than crashes. The count is the console's sample, so however often this is
  # scraped the broker is not asked for its segments.
  defp topics_overview do
    if Process.whereis(Malachi.LogBroker) do
      violations = violations_by_topic(Samples.domain_violations())
      Enum.map(BrokerServer.topics_overview(Malachi.LogBroker), &Map.put(&1, :domain_violations, violations.(&1.name)))
    else
      []
    end
  end

  # 0 where nothing is checked, and `nil`, no measurement, where the count could not be made now.
  defp violations_by_topic({:ok, %{value: :off}}), do: fn _topic -> 0 end
  defp violations_by_topic({:ok, %{value: counted, stale: false}}), do: &Map.get(counted, &1, 0)
  defp violations_by_topic(_stale_or_unread), do: fn _topic -> nil end

  @doc "Every rate limit in force, with its configuration and the identifiers it blocked most."
  @spec rate_limits() :: map()
  def rate_limits do
    %{
      enabled: Application.get_env(:malachi, :rate_limit_enabled, true),
      top_blocked: %{
        auth: format_top_blocked(RateLimiter.get_top_blocked(:auth, 20)),
        dashboard_auth: format_top_blocked(RateLimiter.get_top_blocked(:dashboard_auth, 20)),
        dashboard_api: format_top_blocked(RateLimiter.get_top_blocked(:dashboard_api, 20)),
        api_token: format_top_blocked(RateLimiter.get_top_blocked(:api_token, 20)),
        publish: format_top_blocked(RateLimiter.get_top_blocked(:publish, 20)),
        publish_bytes: format_top_blocked(RateLimiter.get_top_blocked(:publish_bytes, 20)),
        subscribe: format_top_blocked(RateLimiter.get_top_blocked(:subscribe, 20)),
        channel_publish: format_top_blocked(RateLimiter.get_top_blocked(:channel_publish, 20)),
        channel_subscribe: format_top_blocked(RateLimiter.get_top_blocked(:channel_subscribe, 20))
      },
      config: %{
        auth: %{
          limit: Application.get_env(:malachi, :auth_rate_limit, 10),
          window_ms: Application.get_env(:malachi, :auth_rate_window_ms, 60_000)
        },
        # Read through the limiter so the dashboard cannot disagree with what is actually enforced;
        # an unconfigured action reports a null limit rather than a default nobody applies.
        dashboard_auth: Access.login_bucket_config(),
        publish: action_config_json(:publish),
        publish_bytes: action_config_json(:publish_bytes),
        subscribe: action_config_json(:subscribe),
        dashboard_api: action_config_json(:dashboard_api),
        api_token: action_config_json(:api_token)
      }
    }
  end

  # The enforced limit for an opt-in action, or nulls when it is not limited.
  defp action_config_json(action), do: RateLimiter.action_config(action) || %{limit: nil, window_ms: nil}

  defp format_top_blocked(entries) do
    Enum.map(entries, fn {identifier, count} -> %{"identifier" => to_string(identifier), "count" => count} end)
  end
end
