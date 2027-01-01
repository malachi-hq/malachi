defmodule Malachi.LogThrottleTest do
  use ExUnit.Case, async: true

  alias Malachi.LogThrottle

  test "one claim an interval, for each key apart" do
    key = {__MODULE__, make_ref()}
    on_exit(fn -> :persistent_term.erase(key) end)

    assert LogThrottle.claim?(key, 60_000)
    refute LogThrottle.claim?(key, 60_000)
    assert LogThrottle.claim?(key, 0)

    other = {__MODULE__, make_ref()}
    on_exit(fn -> :persistent_term.erase(other) end)
    assert LogThrottle.claim?(other, 60_000)
  end
end
