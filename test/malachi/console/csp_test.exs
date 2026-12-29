defmodule Malachi.Console.CSPTest do
  # Not async: it clears :dashboard_csp, which every response reads.
  use ExUnit.Case, async: false

  alias Malachi.HTTP.SecurityHeaders
  alias Malachi.Test.ConsoleFixture
  alias Malachi.Test.HttpClient

  # The browser half, every screen working under the policy with no violation reported, is assets/e2e.

  setup do
    original = Application.fetch_env(:malachi, :dashboard_csp)
    Application.delete_env(:malachi, :dashboard_csp)
    on_exit(fn -> with {:ok, value} <- original, do: Application.put_env(:malachi, :dashboard_csp, value) end)
    %{port: ConsoleFixture.start_endpoint!(:"csp_#{System.unique_integer([:positive])}", ConsoleFixture.bundle!())}
  end

  test "the application, its files, the routes and the refusals all carry the default policy", %{port: port} do
    for path <- ["/", "/topics", "/assets/app-3f2aB9x1.js", "/assets/missing.js", "/csrf", "/health", "/metrics"] do
      response = HttpClient.get(port, path)
      policies = for {"content-security-policy", value} <- response.headers, do: value
      assert policies == [SecurityHeaders.default_csp()], path
    end
  end

  # The README quotes the default word for word, and an operator who extends it copies that line into
  # MALACHI_DASHBOARD_CSP, which replaces the whole policy: a stale quote would drop what the default holds.
  test "the README quotes the default policy as the code has it" do
    [_, section] = "README.md" |> File.read!() |> String.split("### Content Security Policy (CSP)", parts: 2)
    [_block, quoted] = Regex.run(~r/```\n([^\n]+)\n```/, section)

    assert quoted == SecurityHeaders.default_csp()
  end
end
