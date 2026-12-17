defmodule Malachi.RecordScan.Limits do
  @moduledoc """
  What a record search may cost a node: the read rate it shares with every other search, how many searches
  and readers a node takes at once, and how far one request goes before it stops and hands back a cursor.

  Each limit is set from an environment variable named `MALACHI_RECORD_SCAN_` and the field in upper case
  (`from_env/1`, called from `config/runtime.exs`), and a value that is not a positive whole number, or a
  set that contradicts itself, stops the node at boot. `get/0` reads them back from the application
  environment, where a test may also put them.

  | Field | Default | Where it holds |
  |---|---|---|
  | `read_bytes_per_sec` | 8 MiB | the node that runs the reads, all searches together |
  | `readers` | 8 | readers running on a node, tails included |
  | `tail_readers` | 4 | of those, readers following a live tail |
  | `searches` | 8 | searches a node has received and is answering |
  | `searches_per_user` | 2 | searches of one user on one node, counted once per search |
  | `record_reads` | 4 | single record reads on a node |
  | `record_reads_per_user` | 2 | single record reads of one user on one node |
  | `request_bytes` | 256 MiB | read cost one request may charge before it stops |
  | `request_ms` | 60 s | how long one request reads before it stops |
  | `tail_ms` | 30 min | how long a live tail runs |
  | `tail_lag_ms` | 30 s | how long a live tail may stay behind before it jumps to the end |
  """

  alias Malachi.Config

  @mib 1024 * 1024

  @defaults [
    read_bytes_per_sec: 8 * @mib,
    readers: 8,
    tail_readers: 4,
    searches: 8,
    searches_per_user: 2,
    record_reads: 4,
    record_reads_per_user: 2,
    request_bytes: 256 * @mib,
    request_ms: 60_000,
    tail_ms: 30 * 60_000,
    tail_lag_ms: 30_000
  ]

  @fields Keyword.keys(@defaults)

  @enforce_keys @fields
  defstruct @fields

  @type t :: %__MODULE__{
          read_bytes_per_sec: pos_integer(),
          readers: pos_integer(),
          tail_readers: pos_integer(),
          searches: pos_integer(),
          searches_per_user: pos_integer(),
          record_reads: pos_integer(),
          record_reads_per_user: pos_integer(),
          request_bytes: pos_integer(),
          request_ms: pos_integer(),
          tail_ms: pos_integer(),
          tail_lag_ms: pos_integer()
        }

  @doc "The limits with every field at its default."
  @spec defaults() :: t()
  def defaults, do: struct!(__MODULE__, @defaults)

  @doc """
  The limits from `overrides` over the defaults. Raises `ArgumentError` for a field that does not exist, a
  value that is not a positive whole number, or more tail readers than readers.
  """
  @spec new(keyword()) :: t()
  def new(overrides \\ []) do
    Enum.each(overrides, fn {field, value} ->
      unless field in @fields, do: raise(ArgumentError, "unknown record scan limit #{inspect(field)}")

      unless is_integer(value) and value > 0 do
        raise ArgumentError, "#{env_var(field)} must be a positive whole number, got: #{inspect(value)}"
      end
    end)

    limits = struct!(__MODULE__, Keyword.merge(@defaults, overrides))

    if limits.tail_readers > limits.readers do
      raise ArgumentError,
            "#{env_var(:tail_readers)} (#{limits.tail_readers}) is above #{env_var(:readers)} (#{limits.readers})"
    end

    limits
  end

  @doc """
  The overrides set in the environment, read through `getenv` (`System.get_env/1` at boot), checked as
  `new/1` checks them, so a bad value stops the node at boot rather than at the first search. A variable
  that is absent or blank keeps the default.
  """
  @spec from_env((String.t() -> String.t() | nil)) :: keyword()
  def from_env(getenv) do
    overrides =
      for field <- @fields, value = Config.integer(env_var(field), getenv.(env_var(field)), nil), value != nil do
        {field, value}
      end

    _checked = new(overrides)
    overrides
  end

  @doc "The limits in force: the application environment's `:record_scan` overrides over the defaults."
  @spec get() :: t()
  def get, do: new(Application.get_env(:malachi, :record_scan, []))

  @doc "The environment variable that sets `field`."
  @spec env_var(atom()) :: String.t()
  def env_var(field), do: "MALACHI_RECORD_SCAN_" <> String.upcase(Atom.to_string(field))
end
