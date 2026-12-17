defmodule Malachi.Cluster.DistBuffer do
  @moduledoc """
  The distribution buffer busy limit (`+zdbbl`): how much the VM buffers for one peer before it suspends a process
  that sends to it. `MALACHI_DIST_BUF_BUSY_LIMIT_KB` sets it, in whole kilobytes.

  The VM takes the limit only when it starts, so nothing here sets it. `rel/env.sh.eex` validates the variable and
  passes the flag for a release, and `scripts/cluster_dist_lib.sh` does the same for the Docker harnesses, whose
  nodes `mix run` starts. The release template takes the default and the range from this module; the shell library
  repeats them, and a test holds the two together.

  The value is validated before the VM sees it because the VM is not strict about it: `+zdbbl 8M` starts with a limit
  of 8 KB and says nothing. A `+zdbbl` an operator passes in `ELIXIR_ERL_OPTIONS`, `ERL_FLAGS` or `ERL_ZFLAGS` still
  wins over the variable (one in `ERL_AFLAGS` does not: the VM reads it before the command line), so
  `effective_bytes/0`, what the running VM applies, is the only answer to which limit is in force.

  Each peer that stops reading can hold up to the limit in the buffers, so a node can hold it once per peer. That is
  the buffers alone: what the processes the VM suspended keep receiving meanwhile is not bounded by it (see the
  operations guide).
  """

  @default_kb 1024
  @min_kb 1024
  @max_kb 1_048_576

  @doc "The limit a node starts with when `MALACHI_DIST_BUF_BUSY_LIMIT_KB` is not set, in KB."
  @spec default_kb() :: pos_integer()
  def default_kb, do: @default_kb

  @doc "The smallest limit the variable accepts, in KB: the VM's own default, below which senders are suspended sooner."
  @spec min_kb() :: pos_integer()
  def min_kb, do: @min_kb

  @doc "The largest limit the variable accepts, in KB (1 GB per peer). The VM itself accepts just under 2 GB."
  @spec max_kb() :: pos_integer()
  def max_kb, do: @max_kb

  @doc "The limit the running VM applies, in bytes, wherever it came from."
  @spec effective_bytes() :: pos_integer()
  def effective_bytes, do: :erlang.system_info(:dist_buf_busy_limit)

  @doc """
  The peers a suspension is counted under by name: the nodes of `MALACHI_LOG_NODES` but this one. Any other node
  counts as `:other`, since an operator's `rpc` or `remote` node takes a new name every time and would add a series
  for each.
  """
  @spec peers([node()]) :: [node()]
  def peers(nodes \\ Application.get_env(:malachi, :log_nodes, [])), do: nodes |> Enum.uniq() |> List.delete(node())
end
