defmodule Malachi.LogThrottle do
  @moduledoc """
  Bounds how often a log line may be written when whoever causes it is not trusted: a refusal that comes before any
  authentication can be provoked as fast as a client connects, and the log must not grow at that pace.
  """

  @doc """
  True when `interval_ms` have passed since the last claim of `key`, and marks now as the last. Two callers racing
  may both win once; the bound is on the rate, not an exact count. `:persistent_term` is written at most once an
  interval, so its global cost on update stays negligible.
  """
  @spec claim?(term(), non_neg_integer()) :: boolean()
  def claim?(key, interval_ms) do
    now = System.monotonic_time(:millisecond)

    case :persistent_term.get(key, nil) do
      last when is_integer(last) and now - last < interval_ms ->
        false

      _never_or_stale ->
        :persistent_term.put(key, now)
        true
    end
  end
end
