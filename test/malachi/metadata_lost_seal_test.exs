defmodule Malachi.MetadataLostSealTest do
  # The control plane's half of a seal that declares lost offsets: the command a single copy whose tail rotted is
  # sealed with. Every replica of the vnode decides alone whether the list is acceptable, so the check is the
  # pure one in `Malachi.Log.Holes` and a refusal leaves the state exactly as it was.
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias Malachi.Cluster.MachineVersion
  alias Malachi.Log.Holes
  alias Malachi.Metadata

  @start 100
  @length 50

  # A topic with one active segment of `replicas`, starting at @start, in `format`.
  defp active(replicas \\ [:a], format \\ :record) do
    {state, {:ok, root}} = Metadata.apply(Metadata.new(), {:create_topic, "events", 2})
    id = {root, 0}
    {state, :ok} = Metadata.apply(state, Metadata.register_command(root, id, replicas, @start, format), 1_000)
    {state, id}
  end

  defp seal(state, id, lost, length \\ @length),
    do: Metadata.apply(state, {:seal_segment, id, length, 4_000, 3_000, 77, lost})

  describe "sealing with lost offsets" do
    test "a single-copy segment is sealed with its length, both sizes and the stretches" do
      {state, id} = active()
      lost = [{103, 2, :exact}, {140, 10, :upper_bound}]

      assert {state, :ok} = seal(state, id, lost)
      segment = Metadata.get_segment(state, id)

      assert %{state: :sealed, length: @length, byte_size: 4_000, stored_bytes: 3_000, sealed_at: 77} = segment
      assert Metadata.lost(segment) == lost
      assert Holes.held(@length, Metadata.lost(segment)) == 38
    end

    test "a batch segment takes the same shape" do
      {state, id} = active([:a], :batch)
      assert {state, :ok} = seal(state, id, [{100, 1, :exact}])
      assert state |> Metadata.get_segment(id) |> Metadata.lost() == [{100, 1, :exact}]
    end

    test "a segment with more than one copy is refused, with the state unchanged" do
      {state, id} = active([:a, :b])
      assert {^state, {:error, :invalid_lost}} = seal(state, id, [{103, 2, :exact}])
    end

    test "a malformed list is refused, with the state unchanged" do
      {state, id} = active()
      too_many = for n <- 0..64, do: {@start + n * 2, 1, :exact}

      for lost <- [
            [],
            [{99, 2, :exact}],
            [{148, 3, :exact}],
            [{110, 0, :exact}],
            [{110, 2, :lost}],
            [{120, 2, :exact}, {110, 2, :exact}],
            [{110, 2, :exact}, {112, 2, :exact}],
            [{110, 4, :exact}, {112, 2, :exact}],
            [{110, 2}],
            [:not_a_hole],
            :not_a_list,
            too_many
          ] do
        assert {^state, {:error, :invalid_lost}} = seal(state, id, lost), "accepted #{inspect(lost)}"
      end
    end

    test "64 stretches are accepted" do
      {state, id} = active()
      lost = for n <- 0..63, do: {@start + n * 2, 1, :exact}
      assert {_state, :ok} = Metadata.apply(state, {:seal_segment, id, 128, 1, 1, 1, lost})
    end

    test "a segment that does not exist is refused" do
      {state, {root, 0}} = active()
      assert {^state, {:error, :no_such_segment}} = seal(state, {root, 9}, [{103, 2, :exact}])
    end

    test "a retry at the same length answers ok and keeps the first seal, whatever it declares" do
      {state, id} = active()
      {sealed, :ok} = seal(state, id, [{103, 2, :exact}])

      assert {^sealed, :ok} = seal(sealed, id, [{110, 1, :exact}])
      assert {^sealed, :ok} = seal(sealed, id, [])
    end

    test "a seal at another length is refused with the length the segment has" do
      {state, id} = active()
      {sealed, :ok} = seal(state, id, [{103, 2, :exact}])
      assert {^sealed, {:error, {:already_sealed, @length}}} = seal(sealed, id, [{103, 2, :exact}], 40)
    end

    test "a segment sealed without losses declares none" do
      {state, id} = active()
      {state, :ok} = Metadata.apply(state, {:seal_segment, id, @length, 1, 1})
      assert state |> Metadata.get_segment(id) |> Metadata.lost() == []
      assert {^state, :ok} = seal(state, id, [{103, 2, :exact}])
    end

    property "a list is accepted exactly when the holes module accepts it, on every replica alike" do
      {state, id} = active()

      check all(lost <- list_of(hole_gen(), max_length: 4)) do
        expected = if Holes.valid?(lost, @start, @length), do: :ok, else: {:error, :invalid_lost}
        assert {after_seal, ^expected} = seal(state, id, lost)
        if expected != :ok, do: assert(after_seal == state)
      end
    end
  end

  defp hole_gen do
    tuple({integer(90..160), integer(0..12), member_of([:exact, :upper_bound, :other])})
  end

  describe "seal_command/5" do
    test "with nothing lost it builds the command seal_command/4 builds" do
      for format <- [:record, :batch], sizes <- [7, %{logical: 7, stored: 5}] do
        segment = %{id: :s, start_offset: 10, format: format}
        assert Metadata.seal_command(segment, 30, sizes, 9, []) == Metadata.seal_command(segment, 30, sizes, 9)
      end
    end

    test "with anything lost it builds the shape that carries the list, both sizes included" do
      lost = [{12, 1, :exact}]

      for format <- [:record, :batch] do
        segment = %{id: :s, start_offset: 10, format: format}
        assert Metadata.seal_command(segment, 30, 7, 9, lost) == {:seal_segment, :s, 20, 7, 7, 9, lost}

        assert Metadata.seal_command(segment, 30, %{logical: 7, stored: 5}, 9, lost) ==
                 {:seal_segment, :s, 20, 7, 5, 9, lost}
      end
    end
  end

  describe "routing" do
    test "the shape names its segment and routes to the segment's topic" do
      {state, id} = active()
      command = {:seal_segment, id, @length, 1, 1, 1, [{103, 2, :exact}]}

      assert Metadata.sealed_segment_id(command) == id
      assert Metadata.routed_range_topics(command) == ["events"]
      assert Metadata.command_target_topic(command) == "events"

      {state, _} = Metadata.apply(state, {:begin_migration, "events"})
      assert {_state, {:error, :migrating}} = Metadata.apply(state, command)
    end
  end

  describe "the machine version gate" do
    defp gated(version, state, command) do
      meta = %{machine_version: version, index: 1, term: 1, system_time: 0}

      MachineVersion.apply(meta, command, state, Metadata.command_versions(), fn _meta, command, state ->
        Metadata.apply(state, command, 1)
      end)
    end

    test "below version 15 the shape is refused with the state unchanged; at 15 it applies" do
      {state, id} = active()
      command = {:seal_segment, id, @length, 1, 1, 1, [{103, 2, :exact}]}

      assert {^state, {:error, {:unsupported_command, {:seal_segment, 7}, 15, 14}}} = gated(14, state, command)
      assert {_state, :ok} = gated(15, state, command)
      assert MachineVersion.code_version() >= 15
    end
  end
end
