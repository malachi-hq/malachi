defmodule Malachi.Console.Probes do
  @moduledoc """
  The two probes, public so an orchestrator needs no credentials.

    * `GET /health` is liveness: the HTTP server answered, so the node is up. Always 200.
    * `GET /ready` is readiness: 200 once the log broker is running and has read every metadata vnode at least
      once, else 503, so a load balancer stops routing to a node that is still booting, has lost its broker, or
      holds an empty placeholder for a vnode and would answer reads of its topics with an empty page.

  Readiness deliberately does not wait on the cluster feature flags. A node that has not read them is not yet
  sure what the cluster has committed to, and gating on that sounds right until you follow it through the
  release that introduces the flag store: the store cannot reach a quorum until enough nodes run a build that
  has its machine module, and a StatefulSet rolling update will not start the second pod until the first is
  Ready, so the rollout would stall on its first step. See `Malachi.Cluster.ClusterFlagsCache.read?/0`, which
  is the hook the first feature to need one will use.
  """

  alias Malachi.Console.Response
  alias Malachi.Console.Samples

  @doc "Answers `GET /health`."
  @spec health(Plug.Conn.t()) :: Plug.Conn.t()
  def health(conn), do: Response.json(conn, 200, %{"status" => "ok"})

  @doc "Answers `GET /ready`."
  @spec ready(Plug.Conn.t()) :: Plug.Conn.t()
  def ready(conn) do
    if ready?(),
      do: Response.json(conn, 200, %{"status" => "ready"}),
      else: Response.json(conn, 503, %{"status" => "not_ready"})
  end

  @doc """
  Whether the node is ready, from a sample at most a second old (`Malachi.Console.Samples.ready/0`): the route is
  public and the answer comes from the process that serves appends, which anyone could otherwise keep busy. A busy
  broker counts as not ready, and so does an answer that is no longer current.
  """
  @spec ready?() :: boolean()
  def ready? do
    Process.whereis(Malachi.LogBroker) != nil and match?({:ok, %{value: true, stale: false}}, Samples.ready())
  catch
    # no sampler to ask, while the node starts or stops
    :exit, _reason -> false
  end
end
