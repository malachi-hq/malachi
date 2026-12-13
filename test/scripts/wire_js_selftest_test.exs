defmodule WireJsSelftestTest do
  # The Node client's wire codec self-test (`node scripts/lib/wire.js`): the frame length cap a server cannot
  # drive past, a frame at the cap waiting for more bytes, a normal frame round-tripping, and the ordering of
  # position tokens. The file carries its own assertions, which nothing ran until this test.
  use ExUnit.Case, async: true

  @wire_js Path.expand("../../scripts/lib/wire.js", __DIR__)

  setup_all do
    # A missing runtime fails loudly instead of skipping: a skipped client test reads as a passing one.
    %{node: System.find_executable("node") || flunk("node is required; install Node 22.15+ (zstd in zlib)")}
  end

  test "the Node wire codec's self-test passes", %{node: node} do
    {out, status} = System.cmd(node, [@wire_js], stderr_to_stdout: true)

    assert status == 0, out
    assert out =~ "wire.js self-test passed"
  end

  test "the self-test still guards the frame length cap", _ctx do
    # The cap is the point of the self-test: a server-controlled length past it must throw before any
    # buffering. If the assertion were dropped, the run above would still pass.
    source = File.read!(@wire_js)
    assert source =~ "require.main === module"
    assert source =~ ~r/assert\.throws\(\(\) => decodeFrame\(oversized\), \/frame_too_large\//
  end
end
