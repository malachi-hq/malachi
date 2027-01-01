defmodule Malachi.Test.FlagsSeams do
  @moduledoc """
  The seams of `Malachi.Flags` over a flag store of the test's own, for a cluster that is ready for every flag: this
  node is the whole of it, advertises what this build does, and its groups are at the version this build supports.
  """

  alias Malachi.Cluster.Capabilities
  alias Malachi.Cluster.ClusterFlagsServer
  alias Malachi.Cluster.MachineVersion
  alias Malachi.Metadata

  @doc "Starts a flag store, deleted when the test exits, and returns the seams over it."
  @spec start!() :: keyword()
  def start! do
    cluster = :"flags_seams_#{System.unique_integer([:positive])}"
    {:ok, server_id} = ClusterFlagsServer.start(cluster, [node()])
    ExUnit.Callbacks.on_exit(fn -> ClusterFlagsServer.delete(cluster) end)
    reads = fn _node -> {:alive, Capabilities.attributes(%{}, Capabilities.known())} end
    sampled = fn read -> %{value: read, sampled_at: DateTime.utc_now(), stale: false} end

    [
      server_id: server_id,
      nodes: [node()],
      known: Capabilities.known(),
      reads: fn -> reads end,
      sampled_reads: fn -> reads end,
      sampled_flags: fn ->
        with {:ok, flags} <- ClusterFlagsServer.read(server_id, :consistent), do: {:ok, sampled.(flags)}
      end,
      survey: survey([{node(), answer()}]),
      vnodes: fn -> {:ok, ["vnode_a"]} end,
      metadata: fn -> {:ok, sampled.(Metadata.new())} end,
      adopt: fn _flag, _state -> :adopted end
    ]
  end

  @doc "A `:survey` seam that answers with `answers`, and with `others`, such as `unanswered: [node]`."
  @spec survey([{node(), map()}], keyword()) :: (list() -> map())
  def survey(answers, others \\ []),
    do: fn _nodes -> Map.merge(%{answers: answers, unanswered: [], unsupported: []}, Map.new(others)) end

  @doc "What a node says of itself (`Malachi.Console.Reads.flag_adoption/0`), with its groups at the given versions."
  @spec answer(keyword()) :: map()
  def answer(opts \\ []) do
    current = MachineVersion.version()
    versions = Keyword.merge([cluster_flags: current, vnode_a: current], Keyword.get(opts, :versions, []))

    %{
      read: true,
      enabled: Keyword.get(opts, :enabled, []),
      paused: Keyword.get(opts, :paused, []),
      format: Keyword.get(opts, :format, %{state: "none"}),
      machine_versions:
        for {member, effective} <- versions, effective != nil do
          machine = if member == :cluster_flags, do: "cluster_flags", else: "metadata"
          %{machine: machine, member: to_string(member), effective: effective, supported: current, stuck: false}
        end
    }
  end
end
