defmodule Malachi.Console.RouterCorsTest do
  # Not async: CORS is switched on in application env, which the async router tests must not see.
  use ExUnit.Case, async: false

  import Plug.Conn
  import Plug.Test

  alias Malachi.Console.Assets
  alias Malachi.Console.Router
  alias Malachi.Test.ConsoleFixture

  setup do
    originals = Map.new([:dashboard_cors_enabled, :dashboard_cors_origins], &{&1, Application.fetch_env(:malachi, &1)})

    on_exit(fn ->
      Enum.each(originals, fn
        {key, {:ok, value}} -> Application.put_env(:malachi, key, value)
        {key, :error} -> Application.delete_env(:malachi, key)
      end)
    end)

    Application.put_env(:malachi, :dashboard_cors_enabled, true)
    Application.put_env(:malachi, :dashboard_cors_origins, ["*"])

    %{
      opts:
        Router.init(%{
          manifest: Assets.publish(Assets.build(ConsoleFixture.bundle!())),
          max_header_bytes: 32_768,
          console: true
        })
    }
  end

  test "/metrics, and only /metrics, grants CORS when it is on", %{opts: opts} do
    # The preflight and the refusal carry the same grant, so a cross-origin caller can read why it failed.
    for {method, status} <- [{:options, 204}, {:get, 401}] do
      conn = Router.call(conn(method, "/metrics") |> put_req_header("origin", "https://elsewhere"), opts)
      assert conn.status == status
      assert get_resp_header(conn, "access-control-allow-origin") == ["*"]
      assert get_resp_header(conn, "access-control-allow-methods") == ["GET, OPTIONS"]
    end

    for path <- ["/stream", "/login", "/users", "/api/v1/topics"], method <- [:get, :options] do
      conn = Router.call(conn(method, path) |> put_req_header("origin", "https://elsewhere"), opts)
      assert get_resp_header(conn, "access-control-allow-origin") == [], path
    end
  end

  test "an explicit whitelist echoes the origin only when it is listed", %{opts: opts} do
    Application.put_env(:malachi, :dashboard_cors_origins, ["https://a.example"])

    for {origin, allowed} <- [{"https://a.example", ["https://a.example"]}, {"https://b.example", []}] do
      conn = Router.call(conn(:get, "/metrics") |> put_req_header("origin", origin), opts)
      assert get_resp_header(conn, "access-control-allow-origin") == allowed
      assert get_resp_header(conn, "vary") == ["origin"]
    end
  end
end
