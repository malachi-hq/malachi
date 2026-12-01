defmodule BranchBaseTest do
  # scripts/branch-base.sh is the one place the review tooling learns what a branch was cut from:
  # origin/main for a hotfix, origin/release/vX.Y.Z for an issue of that release. review-state.sh, the Stop hook
  # and pin-diff.sh all ask it, so a wrong answer reviews the wrong diff everywhere at once. It runs for real
  # here, against throwaway repositories whose remote branches are refs, as a clone's are.
  use ExUnit.Case, async: true

  alias Malachi.Test.TmpDir

  @script Path.expand("../../scripts/branch-base.sh", __DIR__)

  @no_git_env [
    {"GIT_DIR", nil},
    {"GIT_WORK_TREE", nil},
    {"GIT_COMMON_DIR", nil},
    {"GIT_INDEX_FILE", nil},
    {"GIT_CONFIG_GLOBAL", "/dev/null"},
    {"GIT_CONFIG_NOSYSTEM", "1"}
  ]

  setup do
    dir = TmpDir.path("branch-base")
    File.mkdir!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)

    repo = Path.join(dir, "repo")
    File.mkdir!(repo)
    git!(repo, ["init", "-q", "-b", "main"])
    root = commit!(repo, "base")
    remote!(repo, "main", root)
    %{repo: repo, root: root}
  end

  defp git!(repo, args) do
    {out, 0} =
      System.cmd("git", ["-c", "user.name=t", "-c", "user.email=t@example.com" | args],
        cd: repo,
        env: @no_git_env,
        stderr_to_stdout: true
      )

    String.trim(out)
  end

  defp commit!(repo, subject) do
    git!(repo, ["commit", "-q", "--allow-empty", "-m", subject])
    git!(repo, ["rev-parse", "HEAD"])
  end

  # A remote-tracking branch at `sha`, as a fetch leaves it.
  defp remote!(repo, name, sha), do: git!(repo, ["update-ref", "refs/remotes/origin/#{name}", sha])

  # A remote branch `name` cut from `from` with `commits` of its own; returns its tip.
  defp remote_branch!(repo, name, from, commits) do
    git!(repo, ["checkout", "-q", "--detach", from])
    tip = Enum.reduce(1..commits//1, from, fn i, _ -> commit!(repo, "#{name} #{i}") end)
    remote!(repo, name, tip)
    tip
  end

  # The issue branch: cut from `from`, with `commits` of its own, checked out.
  defp work_on!(repo, from, commits) do
    git!(repo, ["checkout", "-q", "-B", "work", from])
    for i <- 1..commits//1, do: commit!(repo, "work #{i}")
    :ok
  end

  defp base(repo, args \\ []) do
    {out, code} = System.cmd("bash", ["-c", ~s("$0" "$@" 2>&1), @script | args], cd: repo, env: @no_git_env)
    {code, String.trim(out)}
  end

  test "a branch cut from main has origin/main as its base, even with a release branch elsewhere", ctx do
    main = remote_branch!(ctx.repo, "main", ctx.root, 2)
    remote_branch!(ctx.repo, "release/v0.2.0", ctx.root, 3)
    work_on!(ctx.repo, main, 1)
    assert base(ctx.repo) == {0, "origin/main #{main}"}
  end

  test "a branch cut from a release branch has that release as its base", ctx do
    remote_branch!(ctx.repo, "main", ctx.root, 2)
    release = remote_branch!(ctx.repo, "release/v0.2.0", ctx.root, 3)
    work_on!(ctx.repo, release, 2)
    assert base(ctx.repo) == {0, "origin/release/v0.2.0 #{release}"}
  end

  test "of two release branches, the one the branch left is the base", ctx do
    older = remote_branch!(ctx.repo, "release/v0.2.0", ctx.root, 1)
    newer = remote_branch!(ctx.repo, "release/v0.10.0", ctx.root, 1)
    work_on!(ctx.repo, older, 1)
    assert base(ctx.repo) == {0, "origin/release/v0.2.0 #{older}"}
    work_on!(ctx.repo, newer, 1)
    assert base(ctx.repo) == {0, "origin/release/v0.10.0 #{newer}"}
  end

  test "the base moves with the release branch once main is merged into the issue branch", ctx do
    release = remote_branch!(ctx.repo, "release/v0.2.0", ctx.root, 1)
    work_on!(ctx.repo, release, 1)
    moved = remote_branch!(ctx.repo, "release/v0.2.0", release, 2)
    git!(ctx.repo, ["checkout", "-q", "work"])
    git!(ctx.repo, ["merge", "-q", "--no-ff", "-m", "merge the release", moved])
    assert base(ctx.repo) == {0, "origin/release/v0.2.0 #{moved}"}
  end

  test "a release branch no issue merged into yet ties with main: the release wins, with no warning", ctx do
    remote!(ctx.repo, "release/v0.2.0", ctx.root)
    work_on!(ctx.repo, ctx.root, 1)
    assert base(ctx.repo) == {0, "origin/release/v0.2.0 #{ctx.root}"}
  end

  describe "--prefer, for a caller that knows the expected base" do
    test "a hotfix cut from main when a release branch sits on the same commit is main's", ctx do
      remote!(ctx.repo, "release/v0.2.0", ctx.root)
      work_on!(ctx.repo, ctx.root, 1)
      assert base(ctx.repo, ["--prefer", "origin/main"]) == {0, "origin/main #{ctx.root}"}
    end

    test "an issue of the lower of two releases cut from the same main is that release's", ctx do
      remote!(ctx.repo, "release/v0.2.0", ctx.root)
      remote!(ctx.repo, "release/v0.3.0", ctx.root)
      work_on!(ctx.repo, ctx.root, 1)
      assert base(ctx.repo) == {0, "origin/release/v0.3.0 #{ctx.root}"}
      assert base(ctx.repo, ["--prefer", "origin/release/v0.2.0"]) == {0, "origin/release/v0.2.0 #{ctx.root}"}
    end

    test "only wins a tie: a closer base still wins, as a branch cut from another base", ctx do
      release = remote_branch!(ctx.repo, "release/v0.2.0", ctx.root, 1)
      work_on!(ctx.repo, release, 1)
      assert base(ctx.repo, ["--prefer", "origin/main"]) == {0, "origin/release/v0.2.0 #{release}"}
    end

    test "takes a revision after it", ctx do
      remote!(ctx.repo, "release/v0.2.0", ctx.root)
      work_on!(ctx.repo, ctx.root, 1)
      git!(ctx.repo, ["checkout", "-q", "main"])
      assert base(ctx.repo, ["--prefer", "origin/main", "work"]) == {0, "origin/main #{ctx.root}"}
    end

    test "refuses a ref that is no base, or no ref at all", ctx do
      for bad <- [
            ["--prefer", "origin/feat/x"],
            ["--prefer", "release/v0.2.0"],
            ["--prefer", "origin/release/v0.2"],
            ["--prefer"]
          ] do
        assert {2, _} = base(ctx.repo, bad), inspect(bad)
      end
    end
  end

  test "a tie between releases goes to the highest version, warning when the merge bases differ", ctx do
    a = remote_branch!(ctx.repo, "release/v0.9.0", ctx.root, 1)
    git!(ctx.repo, ["checkout", "-q", "--detach", a])
    work = commit!(ctx.repo, "work")
    # Another release at a different commit, as far from `work` as release/v0.9.0 is.
    b = remote_branch!(ctx.repo, "release/v0.10.0", ctx.root, 1)
    git!(ctx.repo, ["checkout", "-q", "--detach", work])
    git!(ctx.repo, ["merge", "-q", "--no-ff", "-m", "both", b])

    assert {0, out} = base(ctx.repo)
    assert out =~ "branch-base: warning: origin/release/v0.10.0 is the base, but origin/release/v0.9.0"
    assert String.ends_with?(out, "origin/release/v0.10.0 #{b}")
  end

  test "a remote branch under release/ not named vX.Y.Z is never a base", ctx do
    main = remote_branch!(ctx.repo, "main", ctx.root, 3)

    for name <- ["release/vfoo", "release/v0.2", "release/v0.2.0-rc1", "release/v01.2.0", "release/0.2.0"] do
      tip = remote_branch!(ctx.repo, name, main, 1)
      work_on!(ctx.repo, tip, 1)
      assert base(ctx.repo) == {0, "origin/main #{main}"}, name
    end
  end

  test "a release branch is a base when origin/main was never fetched", ctx do
    git!(ctx.repo, ["update-ref", "-d", "refs/remotes/origin/main"])
    release = remote_branch!(ctx.repo, "release/v0.2.0", ctx.root, 1)
    work_on!(ctx.repo, release, 1)
    assert base(ctx.repo) == {0, "origin/release/v0.2.0 #{release}"}
  end

  test "with nothing fetched there is no base, and it exits 1 saying so", ctx do
    git!(ctx.repo, ["update-ref", "-d", "refs/remotes/origin/main"])
    work_on!(ctx.repo, ctx.root, 1)
    assert {1, out} = base(ctx.repo)
    assert out =~ "no origin/main nor origin/release/vX.Y.Z shares history"
  end

  test "a remote branch with no history in common is passed over", ctx do
    git!(ctx.repo, ["checkout", "-q", "--orphan", "other"])
    unrelated = commit!(ctx.repo, "unrelated")
    remote!(ctx.repo, "release/v0.2.0", unrelated)
    work_on!(ctx.repo, ctx.root, 1)
    assert base(ctx.repo) == {0, "origin/main #{ctx.root}"}
  end

  test "takes another revision than HEAD, and refuses one that names no commit or a second argument", ctx do
    release = remote_branch!(ctx.repo, "release/v0.2.0", ctx.root, 1)
    work_on!(ctx.repo, release, 1)
    git!(ctx.repo, ["checkout", "-q", "main"])
    assert base(ctx.repo, ["work"]) == {0, "origin/release/v0.2.0 #{release}"}
    assert {2, out} = base(ctx.repo, ["nope"])
    assert out =~ "nope names no commit"
    assert {2, _} = base(ctx.repo, ["work", "extra"])
  end
end
