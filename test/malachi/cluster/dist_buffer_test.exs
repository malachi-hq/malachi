defmodule Malachi.Cluster.DistBufferTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.DistBuffer

  test "the default is inside the range the variable accepts" do
    assert DistBuffer.default_kb() in DistBuffer.min_kb()..DistBuffer.max_kb()
  end

  test "the whole range is one the VM accepts (1 to 2097151 KB)" do
    assert DistBuffer.min_kb() >= 1
    assert DistBuffer.max_kb() <= 2_097_151
  end

  test "peers/1 names the configured nodes but this one, once each" do
    assert DistBuffer.peers([]) == []
    assert DistBuffer.peers([node(), :malachi@b, :malachi@c, :malachi@b]) == [:malachi@b, :malachi@c]
  end

  test "effective_bytes/0 is the limit the running VM applies" do
    assert DistBuffer.effective_bytes() == :erlang.system_info(:dist_buf_busy_limit)
  end
end
