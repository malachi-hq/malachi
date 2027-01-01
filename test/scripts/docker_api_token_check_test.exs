defmodule DockerApiTokenCheckTest do
  # scripts/docker-api-token-check.sh with `docker` and `curl` stubbed: CI runs it for real against the image, so
  # what is tested here is that it fails when the image is wrong, and that the token never reaches an argument.
  use ExUnit.Case, async: true

  alias Malachi.Test.TmpDir

  @script Path.expand("../../scripts/docker-api-token-check.sh", __DIR__)
  @token "mlc_" <> String.duplicate("q", 43)

  @docker_stub ~S"""
  #!/usr/bin/env bash
  printf '%s\n' "${*//$'\n'/ }" >> "$STUB_DIR/args"
  case "$*" in
    *create_api_token*) cat "$STUB_DIR/create.out" ;;
    *revoke_api_token*) touch "$STUB_DIR/revoked"; cat "$STUB_DIR/revoke.out" ;;
  esac
  """

  # Answers by path, and by whether the token was revoked; the credential comes on standard input.
  @curl_stub ~S"""
  #!/usr/bin/env bash
  printf '%s\n' "$*" >> "$STUB_DIR/args"
  cat >> "$STUB_DIR/bearer"
  url=${!#}
  status=200
  case "$url" in
    */users) status=$(cat "$STUB_DIR/users.status") ;;
    */metrics) [ -f "$STUB_DIR/revoked" ] && status=$(cat "$STUB_DIR/after.status") ;;
  esac
  printf '%s\n%s' "$(cat "$STUB_DIR/body")" "$status"
  """

  setup do
    root = TmpDir.path("api_token_check")
    bin = Path.join(root, "bin")
    File.mkdir_p!(bin)

    for {name, text} <- [{"docker", @docker_stub}, {"curl", @curl_stub}] do
      File.write!(Path.join(bin, name), text)
      File.chmod!(Path.join(bin, name), 0o755)
    end

    for {file, text} <- [
          {"create.out", @token <> "\n"},
          {"revoke.out", ":ok\n"},
          {"users.status", "403"},
          {"after.status", "401"},
          {"body", "malachi_up 1"}
        ],
        do: File.write!(Path.join(root, file), text)

    on_exit(fn -> File.rm_rf!(root) end)
    %{root: root, bin: bin}
  end

  defp run(ctx, args \\ ["box", "http://127.0.0.1:4041/"]) do
    env = [{"PATH", ctx.bin <> ":" <> System.get_env("PATH")}, {"STUB_DIR", ctx.root}]
    System.cmd("bash", [@script | args], stderr_to_stdout: true, env: env)
  end

  test "passes against an image that behaves, sending the token on standard input only", ctx do
    assert {out, 0} = run(ctx)
    assert out =~ "stopped working once revoked"
    assert File.read!(Path.join(ctx.root, "bearer")) =~ "Authorization: Bearer #{@token}"
    refute File.read!(Path.join(ctx.root, "args")) =~ "mlc_"
    refute out =~ "mlc_"
  end

  for {what, file, text, message} <- [
        {"creates no token", "create.out", "refused: :user_not_found\n", "answered no token: refused: :user_not_found"},
        {"lets the token write", "users.status", "200", "GET /users answered 200, not 403"},
        {"serves no metrics", "body", "{}", "carried no malachi_ series"},
        {"cannot revoke", "revoke.out", "{:error, :timeout}\n", "could not revoke"},
        {"still admits it once revoked", "after.status", "200", "GET /metrics answered 200, not 401"}
      ] do
    test "fails an image that #{what}", ctx do
      File.write!(Path.join(ctx.root, unquote(file)), unquote(text))
      assert {out, 1} = run(ctx)
      assert out =~ unquote(message)
    end
  end

  test "a missing argument is a usage error", ctx do
    for args <- [[], ["box"], ["box", ""]], do: assert({"usage: " <> _, 2} = run(ctx, args))
  end
end
