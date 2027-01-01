defmodule Malachi.RecordScan.LimitsTest do
  # async: false: `get/0` reads the application environment, which one test sets.
  use ExUnit.Case, async: false

  alias Malachi.RecordScan.Limits

  test "the defaults" do
    assert %Limits{
             read_bytes_per_sec: 1_048_576,
             readers: 8,
             searches: 8,
             searches_per_user: 2,
             record_reads: 4,
             record_reads_per_user: 2,
             lag_reads: 2,
             request_bytes: 268_435_456,
             request_ms: 60_000
           } = Limits.defaults()

    assert Limits.new() == Limits.defaults()
  end

  test "overrides replace a default, and a wrong one is refused naming its variable" do
    assert %Limits{readers: 3, searches: 2} = Limits.new(readers: 3, searches: 2)

    assert_raise ArgumentError, ~r/MALACHI_RECORD_SCAN_READERS must be a positive whole number/, fn ->
      Limits.new(readers: 0)
    end

    assert_raise ArgumentError, ~r/positive whole number, got: "8"/, fn -> Limits.new(searches: "8") end
    assert_raise ArgumentError, ~r/unknown record scan limit :speed/, fn -> Limits.new(speed: 1) end
  end

  test "from_env reads every variable, keeps the default for one absent or blank, and stops on a bad one" do
    env = %{"MALACHI_RECORD_SCAN_READ_BYTES_PER_SEC" => "1048576", "MALACHI_RECORD_SCAN_REQUEST_MS" => " "}
    assert Limits.from_env(&Map.get(env, &1)) == [read_bytes_per_sec: 1_048_576]

    assert_raise ArgumentError, fn -> Limits.from_env(&Map.get(%{"MALACHI_RECORD_SCAN_READERS" => "-1"}, &1)) end
    assert_raise RuntimeError, fn -> Limits.from_env(&Map.get(%{"MALACHI_RECORD_SCAN_READERS" => "8x"}, &1)) end
  end

  test "get reads the overrides in the application environment" do
    prior = Application.fetch_env(:malachi, :record_scan)

    on_exit(fn ->
      case prior do
        {:ok, value} -> Application.put_env(:malachi, :record_scan, value)
        :error -> Application.delete_env(:malachi, :record_scan)
      end
    end)

    Application.put_env(:malachi, :record_scan, request_ms: 5)
    assert %Limits{request_ms: 5, readers: 8} = Limits.get()
    Application.delete_env(:malachi, :record_scan)
    assert Limits.get() == Limits.defaults()
  end

  test "env_var names the variable of a field" do
    assert Limits.env_var(:request_bytes) == "MALACHI_RECORD_SCAN_REQUEST_BYTES"
  end
end
