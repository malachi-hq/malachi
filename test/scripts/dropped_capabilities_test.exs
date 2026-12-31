defmodule DroppedCapabilitiesTest do
  # The node runs as a user of its own and binds ports above 1024, so it needs no Linux capability. Capabilities
  # are not a property of the image: whoever starts a container decides them. So every file and every command an
  # operator copies has to drop them, and this reads each one as text (there is no YAML parser among the test
  # dependencies, and CI's test job has no Docker).
  use ExUnit.Case, async: true

  @root Path.expand("../..", __DIR__)

  # The compose files a deployment starts from, and the one the pentest attacks. The benchmark and drill files
  # are not copied by operators.
  @compose ["docker-compose.yml", "docker-compose.cluster-durable.yml", "docker-compose.pentest.yml"]
  # Every page but the posts of the blog and the changelog, which keep what was published.
  @guides ["*.md", "docs/**/*.md", "deploy/**/*.md"]
          |> Enum.flat_map(&Path.wildcard(Path.join(@root, &1)))
          |> Enum.map(&Path.relative_to(&1, @root))
          |> Enum.reject(&(&1 == "CHANGELOG.md"))

  defp read(path), do: @root |> Path.join(path) |> File.read!()

  for file <- @compose do
    test "#{file} drops every capability of the node" do
      # beside the node's own no-new-privileges, whatever the indentation of the block it is in
      assert read(unquote(file)) =~
               ~r/^( +)security_opt:\n\1  - no-new-privileges:true\n(?:\1#[^\n]*\n)*\1cap_drop:\n\1  - ALL$/m
    end
  end

  test "both containers of the Kubernetes pod drop them, cannot gain any, and have a read-only root" do
    manifest = read("deploy/kubernetes/malachi.yaml")

    blocks =
      Regex.scan(
        ~r/^          securityContext:\n            allowPrivilegeEscalation: false\n            readOnlyRootFilesystem: true\n            capabilities:\n              drop: \["ALL"\]$/m,
        manifest
      )

    containers = Regex.scan(~r/^          image: /m, manifest)
    assert length(containers) == 2
    assert length(blocks) == length(containers)

    # with a read-only root, each needs somewhere to write its temporary files
    assert length(Regex.scan(~r/^              mountPath: \/tmp$/m, manifest)) == length(containers)
    assert manifest =~ ~r/- name: HOME\n\s+value: \/tmp/
  end

  test "every documented command that starts a node drops them" do
    commands =
      for guide <- @guides,
          [command] <- Regex.scan(~r/^[ \t]*docker run (?:[^\n]*\\\n)*[^\n]*$/m, read(guide)),
          # with a command after the image, the container runs that instead of a node
          command =~ ~r{hectorcardoso/malachi(?::\S+)?\s*\z},
          do: {guide, command}

    assert length(commands) >= 15
    assert "docs/MULTI_ARCH_BUILD.md" in Enum.map(commands, &elem(&1, 0))

    for {guide, command} <- commands do
      assert command =~ "--cap-drop ALL", "#{guide} starts a node with Docker's default capabilities:\n#{command}"
    end
  end
end
