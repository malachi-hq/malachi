defmodule Malachi.Cluster.PolicyServer do
  @moduledoc """
  A thin named facade over `Malachi.Cluster.RaCluster` for the cluster's storage policy store
  (`Malachi.Cluster.PolicyMachine`): start the dedicated Raft cluster, submit policy commands through the
  log, and read the replicated definitions. Mirrors `Malachi.Auth.AclServer`; `ra` must already be
  running. This module owns only the policy cluster, not ra's lifecycle.

  **Writes** (`define/3`, `delete/2`) go through the log, replicated by consensus, so every node reads
  the same definition. **Reads** (`get/2`, `all/1`) use `:ra.local_query` against the **local** replica:
  no consensus round trip, which is what lets the placement path resolve a topic's spread attribute on
  every segment creation without a cross-node hop. They are eventually consistent, and a policy edit
  reaching a node within replication lag is the same guarantee ACL grants get.
  """

  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyMachine
  alias Malachi.Cluster.PolicyRegistry
  alias Malachi.Cluster.RaCluster

  @type cluster_name :: atom()
  @type server_id :: {cluster_name(), node()}

  @doc """
  Starts the policy store's Raft cluster named `cluster_name` across `nodes` (default the local node) and
  returns a `server_id` addressing a real member (the local node when it is one, else the first).

  `verdict` is what the boot's registration probe said of the store (`Malachi.Cluster.RaCluster.start/4`):
  a node joining a running cluster waits to be added rather than forming it.
  """
  @spec start(cluster_name(), [node()], RaCluster.verdict() | nil) ::
          {:ok, server_id()} | {:awaiting, server_id() | :silent} | {:error, term()}
  def start(cluster_name, nodes \\ [node()], verdict \\ nil) do
    RaCluster.start(PolicyMachine, cluster_name, nodes, verdict)
  end

  @doc """
  Keeps this node in the policy cluster and the cluster at the configured `nodes`
  (`Malachi.Cluster.RaCluster.reconcile/3`). Idempotent and best-effort. Mirrors
  `Malachi.Auth.AclServer.reconcile/2`.
  """
  @spec reconcile(cluster_name(), [node()]) :: :ok
  def reconcile(cluster_name, nodes), do: RaCluster.reconcile(PolicyMachine, cluster_name, nodes)

  @doc "Defines (or replaces) the policy named `name`. Reply `:ok`, or `{:error, :invalid_policy}`."
  @spec define(server_id(), Policy.name(), Policy.t()) :: {:ok, term()} | {:error, term()}
  def define(server_id, name, policy), do: RaCluster.command(server_id, {:define_policy, name, policy})

  @doc "Removes the policy named `name` (idempotent). Reply `:ok`."
  @spec delete(server_id(), Policy.name()) :: {:ok, term()} | {:error, term()}
  def delete(server_id, name), do: RaCluster.command(server_id, {:delete_policy, name})

  @doc """
  Defines the policy `name` only while its stored definition is still `expected` (`nil`: undefined).
  Reply `:ok`, `{:error, :policy_changed}`, or the refusals of `define/3`.
  """
  @spec define(server_id(), Policy.name(), Policy.t(), Policy.t() | nil) :: {:ok, term()} | {:error, term()}
  def define(server_id, name, policy, expected),
    do: RaCluster.command(server_id, {:define_policy, name, policy, expected})

  @doc "Removes the policy `name` only while its stored definition is still `expected`. Reply `:ok` or `{:error, :policy_changed}`."
  @spec delete(server_id(), Policy.name(), Policy.t() | nil) :: {:ok, term()} | {:error, term()}
  def delete(server_id, name, expected), do: RaCluster.command(server_id, {:delete_policy, name, expected})

  @doc """
  Every definition, read linearizably through the leader rather than from the local replica: what a
  check that must see every committed change reads. The projection is a standard-library function, so
  it cannot take the leader down (`Malachi.Cluster.RaCluster.project/3`).
  """
  @spec all_linearizable(server_id(), timeout()) :: {:ok, %{Policy.name() => Policy.t()}} | {:error, term()}
  def all_linearizable(server_id, timeout) do
    case RaCluster.project(server_id, {:maps, :with, [[:policies]]}, timeout) do
      {:ok, %{policies: policies}} when is_map(policies) -> {:ok, policies}
      {:ok, other} -> {:error, {:unexpected_state, other}}
      {:error, _reason} = error -> error
    end
  end

  @doc "The policy named `name`, read from the local replica (`nil` when undefined), which has `timeout` to answer."
  @spec get(server_id(), Policy.name(), timeout()) :: {:ok, Policy.t() | nil} | {:error, term()}
  def get(server_id, name, timeout \\ 5_000),
    do: RaCluster.local_query(server_id, &PolicyRegistry.get(&1, name), timeout)

  @doc "Every definition as a map from name to policy, read from the local replica."
  @spec all(server_id()) :: {:ok, %{Policy.name() => Policy.t()}} | {:error, term()}
  def all(server_id), do: RaCluster.local_query(server_id, &PolicyRegistry.all/1)

  @doc "Stops and deletes the policy store's Raft cluster (removing its on-disk state)."
  @spec delete_cluster(cluster_name()) :: :ok
  def delete_cluster(cluster_name) do
    _ = RaCluster.delete(cluster_name)
    :ok
  end
end
