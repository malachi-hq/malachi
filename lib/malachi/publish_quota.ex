defmodule Malachi.PublishQuota do
  @moduledoc """
  A user's publish quotas on this node: records under `:publish` and bytes under `:publish_bytes`
  (`Malachi.RateLimiter`), spent by whoever produces for them, a producer stream (`Malachi.TCPProtocol`) or the
  console. Both spend the same counters, so the console is no way around a quota.

  The counters are of one node: a user who produces through two nodes has the quota on each.
  """

  alias Malachi.Metrics
  alias Malachi.RateLimiter

  @typedoc "Why a produce was refused: `retry_after_ms` until the window that refused it ends."
  @type refusal :: {:error, {:rate_limited, retry_after_ms :: non_neg_integer()} | :quota_too_small}

  @doc """
  Charges a produce's records and inflated bytes to `username`, both or neither. A cost bigger than a whole window of
  its quota can never be admitted, so it is refused as `quota_too_small` rather than as a `rate_limited` the client
  would retry forever.

  The quota charges the attempt: a produce the broker then refuses (overloaded, sealed, a key outside its range) has
  spent its records and bytes all the same, since on a path that can fail after the batch was written (a replication
  timeout) no refund could tell whether it landed. Unconfigured quotas, the default, cost five config reads (each
  quota's limit and window, and whether limiting is on) and touch no table.
  """
  @spec charge(String.t(), non_neg_integer(), non_neg_integer()) :: :ok | refusal()
  def charge(username, records, bytes) do
    charges = [
      {:publish, RateLimiter.action_config(:publish), records},
      {:publish_bytes, RateLimiter.action_config(:publish_bytes), bytes}
    ]

    case RateLimiter.charge_in_caller(username, charges) do
      :ok ->
        :ok

      {:error, :rate_limit_exceeded, action, retry_after_ms} ->
        Metrics.increment_rate_limit_blocked(action)
        {:error, {:rate_limited, retry_after_ms}}

      {:error, :cost_exceeds_limit, action} ->
        Metrics.increment_rate_limit_blocked(action)
        {:error, :quota_too_small}
    end
  end

  @doc """
  Whether a produce of that size could ever be charged, spending nothing: `quota_too_small` when it is bigger than a
  whole window. What is left of the window now is not looked at, since it says nothing of a moment later.
  """
  @spec fits(non_neg_integer(), non_neg_integer()) :: :ok | {:error, :quota_too_small}
  def fits(records, bytes) do
    over? = fn action, cost ->
      match?(%{limit: limit} when cost > limit, RateLimiter.action_config(action))
    end

    if RateLimiter.enabled?() and (over?.(:publish, records) or over?.(:publish_bytes, bytes)),
      do: {:error, :quota_too_small},
      else: :ok
  end
end
