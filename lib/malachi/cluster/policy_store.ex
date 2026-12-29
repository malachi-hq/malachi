defmodule Malachi.Cluster.PolicyStore do
  @moduledoc """
  The cluster's storage policy definitions: a thin **facade** over the ra-replicated policy cluster
  (`Malachi.Cluster.PolicyServer`), the counterpart of `Malachi.Auth.AclStore`. `Malachi.Application`
  starts the ra cluster at boot; this module routes definitions through the log (consensus) and reads to
  the local replica.

  **Placement reads fail open; retention and append reads fail closed.** The callers get opposite treatment
  on purpose, because the cost of being wrong is not symmetric.

  `get/1` answers `nil` when the store cannot be read, which is the same answer a topic with no policy
  gets, so placement falls back to the cluster-wide spread. A segment placed without its operator's rack
  rule is a worse placement, and nothing moves it later: healing replenishes a set around the replicas it
  still has (`Malachi.Cluster.Placement.replenish/5`), so the same holds for a replica healed while the
  store could not be read. Healing reads through `fetch/1`, which hands the error back, only so that a pass
  stops asking a store that does not answer: it still places such a segment under the cluster-wide spread.

  `fetch_all/0` hands the read error back instead, and `Malachi.Cluster.RetentionCoordinator` skips the
  whole sweep on it. Falling back there would expire under the cluster-wide limits exactly the data a
  more permissive policy was written to keep, on every replica, with no way back. A sweep that did not
  run is recovered by the next one. A deletion is not recovered at all.

  `fetch_confirmed/2` is what an append's default TTL is read through (`Malachi.BrokerServer`). A record
  stored without its lifetime never gets one, so neither an error nor a local replica that has not received
  the definition yet may pass for a policy that sets none. An append to a topic bound to a policy this
  broker never read waits for the read, and is refused when the read fails, whatever that policy sets.

  There is no wire key, mix task or dashboard route reaching these yet: #194 is what opens the door. This
  module is where it will knock.
  """

  alias Malachi.Cluster.Policy
  alias Malachi.Cluster.PolicyServer

  # The dedicated ra cluster's name (see `Malachi.Application`). Reads and writes address the local member.
  @cluster Malachi.LogPolicies

  # What `fetch_confirmed/2` waits for the local replica, and then for the leader. An append waits for both before the
  # broker's own bound on it starts, so together they stay inside the `Malachi.BrokerServer` produce call's timeout.
  @confirm_local_timeout 1_000
  @confirm_leader_timeout 2_000

  @doc "The policy store's ra cluster name."
  @spec cluster_name() :: atom()
  def cluster_name, do: @cluster

  @doc "Defines (or replaces) the policy named `name`. Returns `:ok` or `{:error, reason}`."
  @spec define(Policy.name(), Policy.t()) :: :ok | {:error, term()}
  def define(name, policy), do: unwrap(PolicyServer.define(server_id(), name, policy))

  @doc "Removes the policy named `name` (idempotent). Returns `:ok` or `{:error, reason}`."
  @spec delete(Policy.name()) :: :ok | {:error, term()}
  def delete(name), do: unwrap(PolicyServer.delete(server_id(), name))

  @doc "Defines `name` only while its definition is still `expected` (`Malachi.Cluster.PolicyServer.define/4`)."
  @spec define(Policy.name(), Policy.t(), Policy.t() | nil) :: :ok | {:error, term()}
  def define(name, policy, expected), do: unwrap(PolicyServer.define(server_id(), name, policy, expected))

  @doc "Removes `name` only while its definition is still `expected` (`Malachi.Cluster.PolicyServer.delete/3`)."
  @spec delete(Policy.name(), Policy.t() | nil) :: :ok | {:error, term()}
  def delete(name, expected), do: unwrap(PolicyServer.delete(server_id(), name, expected))

  @doc """
  Every definition, read linearizably (`Malachi.Cluster.PolicyServer.all_linearizable/2`): what a preview
  and the check before a compare-and-set read, where `fetch_all/0` would answer from a replica that may
  not have seen the last change.
  """
  @spec fetch_all_linearizable(timeout()) :: {:ok, %{Policy.name() => Policy.t()}} | {:error, term()}
  def fetch_all_linearizable(timeout \\ 2_000), do: PolicyServer.all_linearizable(server_id(), timeout)

  @doc "The policy named `name`, or `nil` when it is undefined or the store cannot be read."
  @spec get(Policy.name() | nil) :: Policy.t() | nil
  def get(name) do
    case fetch(name) do
      {:ok, policy} -> policy
      {:error, _reason} -> nil
    end
  end

  @doc """
  The policy named `name` (`nil` when it is undefined, or when `name` is `nil`), or the read error.

  `get/1` folds the error into `nil`. This is for a caller that resolves many names in a row and must not
  wait on a store that does not answer once per name.
  """
  @spec fetch(Policy.name() | nil) :: {:ok, Policy.t() | nil} | {:error, term()}
  def fetch(nil), do: {:ok, nil}
  def fetch(name), do: PolicyServer.get(server_id(), name)

  @doc """
  The policy named `name` as `fetch/1` reads it, except that `nil` means the cluster defines none.

  The local replica answers `nil` both for a name nothing defines and for a definition it has not received
  yet, so that answer is asked again of the leader (`fetch_all_linearizable/1`), whose failure is the error
  answered. A name the local replica holds costs no more than `fetch/1`. An append can be waiting for this, so
  neither read may take long: the local replica has #{@confirm_local_timeout} ms, the leader
  #{@confirm_leader_timeout}. Options, for a test: `:local` and `:linearizable`, the two reads.
  """
  @spec fetch_confirmed(Policy.name(), keyword()) :: {:ok, Policy.t() | nil} | {:error, term()}
  def fetch_confirmed(name, opts \\ []) do
    local = Keyword.get(opts, :local, &PolicyServer.get(server_id(), &1, @confirm_local_timeout))
    linearizable = Keyword.get(opts, :linearizable, fn -> fetch_all_linearizable(@confirm_leader_timeout) end)

    with {:ok, nil} <- local.(name),
         {:ok, policies} <- linearizable.(),
         do: {:ok, Map.get(policies, name)}
  end

  @doc """
  Every definition as a map from name to policy, or the read error.

  Hands the failure back rather than answering with an empty map, which a caller cannot tell from a
  cluster that has defined no policies. Retention is that caller: see the module doc for why the two
  answers must not look the same there.
  """
  @spec fetch_all() :: {:ok, %{Policy.name() => Policy.t()}} | {:error, term()}
  def fetch_all, do: PolicyServer.all(server_id())

  defp server_id, do: {@cluster, node()}

  defp unwrap({:ok, :ok}), do: :ok
  defp unwrap({:ok, {:error, reason}}), do: {:error, reason}
  defp unwrap({:error, reason}), do: {:error, reason}
end
