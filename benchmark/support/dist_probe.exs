# What a running node's VM does with its distribution buffers, read from outside the node by a short-lived VM of its
# own, so it answers the same on a build that exports no metric for it (benchmark/docker-cluster.sh, DIST_PROBE=1).
#
#   elixir --hidden --sname|--name <name> --cookie <cookie> dist_probe.exs start <node>
#   elixir --hidden --sname|--name <name> --cookie <cookie> dist_probe.exs stop <node>
#
# `start` prints `DIST_PROBE {"limit_bytes": N}`, the busy limit the VM applies, and leaves a process on the node
# counting the suspensions the VM reports. It listens on a trace session of its own, because the VM has one system
# monitor and the node uses it. `stop` ends that process and prints `DIST_PROBE {"busy": {"<unix second>": count}}`:
# by second, so the caller keeps the ones of its window without talking to the node while it is measured.
defmodule DistProbe do
  @counter ~S"""
  caller = self()

  pid =
    spawn(fn ->
      Process.register(self(), :malachi_bench_dist_probe)
      session = :trace.session_create(:malachi_bench_dist_probe, self(), [])
      :trace.system(session, :busy_dist_port, true)
      send(caller, {:counting, self()})

      # the session lives for as long as something holds its reference, which this loop does
      loop = fn loop, counts ->
        receive do
          {:monitor, _suspended, :busy_dist_port, _port} ->
            loop.(loop, Map.update(counts, Integer.to_string(System.os_time(:second)), 1, &(&1 + 1)))

          {:stop, from} ->
            :trace.session_destroy(session)
            send(from, {:counted, counts})

          _other ->
            loop.(loop, counts)
        end
      end

      loop.(loop, %{})
    end)

  receive do
    {:counting, ^pid} -> :ok
  after
    5_000 -> raise "the counter did not start"
  end
  """

  @stop ~S"""
  send(:malachi_bench_dist_probe, {:stop, self()})

  receive do
    {:counted, counts} -> counts
  after
    5_000 -> raise "the counter did not answer"
  end
  """

  def run(["start", node]) do
    :ok = eval(node, @counter)
    answer(%{limit_bytes: :erpc.call(connect(node), :erlang, :system_info, [:dist_buf_busy_limit])})
  end

  def run(["stop", node]), do: answer(%{busy: eval(node, @stop)})

  defp eval(node, source), do: node |> connect() |> :erpc.call(Code, :eval_string, [source], 15_000) |> elem(0)

  defp connect(node) do
    node = String.to_atom(node)
    true = Node.connect(node)
    node
  end

  defp answer(map), do: IO.puts(["DIST_PROBE ", :json.encode(map)])
end

DistProbe.run(System.argv())
