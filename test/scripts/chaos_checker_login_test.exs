defmodule ChaosCheckerLoginTest do
  # The checker reads the topology from a dashboard, logging in on /token, the scripts' login, and on /login
  # only when a node from an older release answers 404 on /token. A fake dashboard on a loopback port
  # answers each path as the test says and records the paths it was asked for.
  use ExUnit.Case, async: true

  setup_all do
    Code.require_file("scripts/chaos_checker.exs")
    {:ok, _apps} = Application.ensure_all_started(:inets)
    :ok
  end

  @body ~s({"username":"admin","password":"admin123"})

  test "a node with /token is logged in there and nowhere else" do
    base = fake_dashboard(%{"/token" => {200, ~s({"s":"ok","token":"new"})}})
    assert {:ok, ~s({"s":"ok","token":"new"})} = login(base)
    assert paths_asked() == ["/token"]
  end

  test "a node without /token is logged in on /login" do
    base = fake_dashboard(%{"/token" => {404, "{}"}, "/login" => {200, ~s({"s":"ok","token":"old"})}})
    assert {:ok, ~s({"s":"ok","token":"old"})} = login(base)
    assert paths_asked() == ["/token", "/login"]
  end

  test "a refusal on /token is not retried on /login" do
    base = fake_dashboard(%{"/token" => {401, "{}"}, "/login" => {200, ~s({"token":"x"})}})
    assert {:error, _} = login(base)
    assert paths_asked() == ["/token"]
  end

  test "a failed fallback is an error" do
    base = fake_dashboard(%{"/token" => {404, "{}"}, "/login" => {403, "{}"}})
    assert {:error, _} = login(base)
    assert paths_asked() == ["/token", "/login"]
  end

  defp login(base), do: ChaosChecker.dashboard_login(base, @body, [timeout: 2_000], body_format: :binary)

  # A listener that answers one request per connection from `routes` (path => {status, body}), 404 for any
  # other path, and sends each path it was asked for to the test process.
  defp fake_dashboard(routes) do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, packet: :http_bin, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    test = self()

    spawn_link(fn -> serve(listen, routes, test) end)
    "http://127.0.0.1:#{port}"
  end

  defp serve(listen, routes, test) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        {:ok, {:http_request, _method, {:abs_path, path}, _version}} = :gen_tcp.recv(socket, 0, 2_000)
        send(test, {:asked, path})
        drain_headers(socket)
        {status, body} = Map.get(routes, path, {404, "{}"})

        :gen_tcp.send(
          socket,
          "HTTP/1.1 #{status} X\r\nContent-Type: application/json\r\nContent-Length: #{byte_size(body)}\r\n" <>
            "Connection: close\r\n\r\n" <> body
        )

        :gen_tcp.close(socket)
        serve(listen, routes, test)

      {:error, _closed} ->
        :ok
    end
  end

  defp drain_headers(socket) do
    case :gen_tcp.recv(socket, 0, 2_000) do
      {:ok, :http_eoh} -> :ok
      {:ok, _header} -> drain_headers(socket)
      _other -> :ok
    end
  end

  defp paths_asked(acc \\ []) do
    receive do
      {:asked, path} -> paths_asked([path | acc])
    after
      200 -> Enum.reverse(acc)
    end
  end
end
