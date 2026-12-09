defmodule ChaosCheckerLoginTest do
  # The checker reads the topology from a dashboard, logging in on /token, the scripts' login, and on /login
  # when /token answers anything but a 200: a node from an older release has no /token, asks for a session
  # before it routes, and so answers it 401. A fake dashboard on a loopback port answers each path as the
  # test says and records the paths it was asked for.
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

  # What a release without the route answers: 401, the session it asks for before routing.
  test "a node from an older release, which answers 401 on /token, is logged in on /login" do
    base =
      fake_dashboard(%{
        "/token" => {401, ~s({"type":"errors.auth.unauthenticated"})},
        "/login" => {200, ~s({"s":"ok","token":"old"})}
      })

    assert {:ok, ~s({"s":"ok","token":"old"})} = login(base)
    assert paths_asked() == ["/token", "/login"]
  end

  test "any other refusal on /token is tried on /login too" do
    for status <- [404, 403, 500] do
      base = fake_dashboard(%{"/token" => {status, "{}"}, "/login" => {200, ~s({"token":"old"})}})
      assert {:ok, ~s({"token":"old"})} = login(base), "status #{status}"
      assert paths_asked() == ["/token", "/login"], "status #{status}"
    end
  end

  # A current node with a wrong password: /token says so, and /login refuses a script for want of the page's
  # CSRF token. The reason given is /token's, not the refusal that would hide it.
  test "when both refuse, the error is /token's answer" do
    base =
      fake_dashboard(%{
        "/token" => {401, ~s({"type":"errors.auth.invalid_credentials"})},
        "/login" => {403, ~s({"type":"errors.auth.csrf_rejected"})}
      })

    assert {:error, {:ok, {{_http, 401, _msg}, _hdrs, body}}} = login(base)
    assert body =~ "invalid_credentials"
    assert paths_asked() == ["/token", "/login"]
  end

  # A transport error is not a refusal: /login would fail the same way, so the node is asked once.
  test "a node that does not answer is not asked twice" do
    base = fake_dashboard(%{"/token" => :hang_up, "/login" => {200, ~s({"token":"old"})}})

    assert {:error, {:error, _reason}} = login(base)
    assert paths_asked() == ["/token"]
  end

  defp login(base), do: ChaosChecker.dashboard_login(base, @body, [timeout: 2_000], body_format: :binary)

  # A listener that answers one request per connection from `routes` (path => {status, body}, or :hang_up to
  # close the connection with no answer), 404 for any other path, and sends each path it was asked for to the
  # test process.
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
        answer(socket, Map.get(routes, path, {404, "{}"}))
        :gen_tcp.close(socket)
        serve(listen, routes, test)

      {:error, _closed} ->
        :ok
    end
  end

  defp answer(_socket, :hang_up), do: :ok

  defp answer(socket, {status, body}) do
    :gen_tcp.send(
      socket,
      "HTTP/1.1 #{status} X\r\nContent-Type: application/json\r\nContent-Length: #{byte_size(body)}\r\n" <>
        "Connection: close\r\n\r\n" <> body
    )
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
