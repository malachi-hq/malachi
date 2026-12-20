defmodule DashboardLoginClientsTest do
  # POST /login is the browser's login: it asks for the CSRF token its page sets and answers with a cookie,
  # never with the token in its body. A script that logs in there gets a 403 and, reading no token, fails in
  # whatever quiet way it fails. Scripts log in on POST /token, so
  # this scans every script the repository ships for a path to /login. The only ones allowed are the
  # fallbacks for a node of an older release, which has no /token.
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)
  @dirs ~w(deploy scripts benchmark loadtest rel)
  @extensions ~w(.sh .exs .ex .js .cjs .mjs .py .yml .yaml)

  # file => {why it may name /login, its call on /token, its call on /login}. The calls are the code itself,
  # never a word a comment could also hold, so their order is the order the fallback asks in.
  @allowed %{
    "scripts/chaos_checker.exs" =>
      {"falls back to /login on a node of an older release", ~S|~c"#{base}/token"|, ~S|~c"#{base}/login"|},
    "scripts/docker-upgrade-chaos.sh" =>
      {"falls back to /login on a node of an older release", "token=$(login token)", "token=$(login login)"}
  }

  defp scripts do
    for dir <- @dirs,
        path = Path.join(@root, dir),
        File.dir?(path),
        file <- Path.wildcard(Path.join(path, "**/*")),
        Path.extname(file) in @extensions,
        File.regular?(file),
        do: Path.relative_to(file, @root)
  end

  test "no shipped script logs in on /login, but the older-release fallbacks" do
    assert length(scripts()) > 20, "the scan found too few scripts: #{inspect(@dirs)}"

    offenders =
      for file <- scripts(),
          not Map.has_key?(@allowed, file),
          {line, number} <- @root |> Path.join(file) |> File.read!() |> String.split("\n") |> Enum.with_index(1),
          line =~ ~r{/login\b},
          do: "#{file}:#{number}: #{String.trim(line)}"

    assert offenders == [], "log in on POST /token instead:\n" <> Enum.join(offenders, "\n")
  end

  test "each allowed fallback tries /token first" do
    for {file, {_why, token_call, login_call}} <- @allowed do
      text = File.read!(Path.join(@root, file))
      assert [{token_at, _}] = :binary.matches(text, token_call), "#{file} has no single #{token_call}"
      assert [{login_at, _}] = :binary.matches(text, login_call), "#{file} has no single #{login_call}"
      assert token_at < login_at, "#{file} asks #{login_call} before #{token_call}"
    end
  end

  test "the Prometheus stack logs in nowhere and holds no password: it scrapes with an API token" do
    files = Path.wildcard(Path.join(@root, "deploy/prometheus/*"))
    assert length(files) >= 5

    for file <- files do
      text = File.read!(file)
      refute text =~ ~r/_PASS\b|-X POST/, "#{file} logs in"
    end
  end
end
