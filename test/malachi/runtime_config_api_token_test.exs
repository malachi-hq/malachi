defmodule Malachi.RuntimeConfigApiTokenTest do
  # The two environment variables an operator sets the API token budget with reach the limiter. config/runtime.exs
  # is evaluated for real: the environment is process-global, so this module is not async.
  use ExUnit.Case, async: false

  alias Malachi.RateLimiter

  @limit "MALACHI_API_TOKEN_RATE_LIMIT"
  @window "MALACHI_API_TOKEN_RATE_WINDOW_MS"
  @runtime Path.expand("../../config/runtime.exs", __DIR__)

  setup do
    previous = for var <- [@limit, @window], do: {var, System.get_env(var)}
    keys = [:api_token_rate_limit, :api_token_rate_window_ms]
    settings = for key <- keys, do: {key, Application.fetch_env(:malachi, key)}

    on_exit(fn ->
      for {var, value} <- previous, do: if(value, do: System.put_env(var, value), else: System.delete_env(var))

      for {key, setting} <- settings do
        case setting do
          {:ok, value} -> Application.put_env(:malachi, key, value)
          :error -> Application.delete_env(:malachi, key)
        end
      end
    end)
  end

  # What the limiter enforces on a node booted with this environment.
  defp enforced(env) do
    for var <- [@limit, @window], do: System.delete_env(var)
    System.put_env(env)
    config = Config.Reader.read!(@runtime, env: :test, target: :host)[:malachi]

    for key <- [:api_token_rate_limit, :api_token_rate_window_ms],
        do: Application.put_env(:malachi, key, Keyword.fetch!(config, key))

    RateLimiter.action_config(:api_token)
  end

  test "unset, the documented defaults apply" do
    assert %{limit: 300, window_ms: 60_000} = enforced(%{})
  end

  test "each variable sets its half, and a limit of 0 turns the budget off" do
    assert %{limit: 7, window_ms: 1_500} = enforced(%{@limit => "7", @window => "1500"})
    assert enforced(%{@limit => "0"}) == nil
  end
end
