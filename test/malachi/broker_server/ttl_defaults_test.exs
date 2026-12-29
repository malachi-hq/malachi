defmodule Malachi.BrokerServer.TtlDefaultsTest do
  use ExUnit.Case, async: true

  alias Malachi.BrokerServer.TtlDefaults

  setup do
    ref = make_ref()
    {:ok, ref: ref, reading: TtlDefaults.reading(TtlDefaults.new(), ref, "p")}
  end

  test "a policy never read waits, and only one read of it is due at a time", ctx do
    assert TtlDefaults.lookup(TtlDefaults.new(), "p", 0) == {:wait, :read}
    assert TtlDefaults.lookup(ctx.reading, "p", 0) == {:wait, :keep}
    assert TtlDefaults.lookup(ctx.reading, "other", 0) == {:wait, :read}
    assert TtlDefaults.reading?(ctx.reading, ctx.ref)
    refute TtlDefaults.reading?(ctx.reading, make_ref())
  end

  test "what waited runs in order once the value is known", ctx do
    waiting = Enum.reduce([1, 2, 3], ctx.reading, &TtlDefaults.wait(&2, "p", &1))
    assert {:run, [1, 2, 3], known} = TtlDefaults.finish(waiting, ctx.ref, {:ok, 50}, 100)
    assert TtlDefaults.lookup(known, "p", 100) == {{:ok, 50}, :keep}
    refute TtlDefaults.reading?(known, ctx.ref)
  end

  test "a value ages from used, to used while read again, to waited for", ctx do
    {:run, [], known} = TtlDefaults.finish(ctx.reading, ctx.ref, {:ok, nil}, 0)
    assert TtlDefaults.lookup(known, "p", TtlDefaults.refresh_ms() - 1) == {{:ok, nil}, :keep}
    assert TtlDefaults.lookup(known, "p", TtlDefaults.refresh_ms()) == {{:ok, nil}, :read}
    assert TtlDefaults.lookup(known, "p", TtlDefaults.stale_ms()) == {:wait, :read}

    again = TtlDefaults.reading(known, make_ref(), "p")
    assert TtlDefaults.lookup(again, "p", TtlDefaults.refresh_ms()) == {{:ok, nil}, :keep}
  end

  test "a failed read keeps the value held, and refuses what waited when there is none", ctx do
    waiting = TtlDefaults.wait(ctx.reading, "p", :item)
    assert {:refuse, [:item], unknown} = TtlDefaults.finish(waiting, ctx.ref, :error, 0)
    assert TtlDefaults.lookup(unknown, "p", 0) == {:wait, :read}

    {:run, [], known} = TtlDefaults.finish(ctx.reading, ctx.ref, {:ok, 7}, 0)
    late = TtlDefaults.stale_ms() * 2
    again = make_ref()
    waiting = known |> TtlDefaults.reading(again, "p") |> TtlDefaults.wait("p", :item)
    assert {:run, [:item], kept} = TtlDefaults.finish(waiting, again, :error, late)
    assert TtlDefaults.lookup(kept, "p", late) == {{:ok, 7}, :keep}
  end
end
