defmodule Malachi.Console.Mutations.PolicyEffectsTest do
  use ExUnit.Case, async: true

  alias Malachi.Cluster.Retention
  alias Malachi.Console.Mutations.PolicyEffects
  alias Malachi.HTTP.Problem
  alias Malachi.Metadata

  doctest PolicyEffects

  @inputs %{now_ms: 100_000, global: %{}, unresolved_max_age_ms: nil}

  # Topics "t" and "u" bound to "p", and "free" bound to nothing, each with two sealed segments of 10 records
  # sealed at 1_000 and 90_000. One segment of "t" declared 3 of its offsets lost.
  defp metadata do
    base =
      Enum.reduce(["t", "u", "free"], Metadata.new(), fn topic, metadata ->
        {metadata, {:ok, _root}} = Metadata.apply(metadata, {:create_topic, topic, 1})
        if topic == "free", do: metadata, else: elem(Metadata.apply(metadata, {:bind_topic_policy, topic, "p"}), 0)
      end)

    for topic <- ["t", "u", "free"],
        {suffix, start, sealed_at} <- [{"old", 0, 1_000}, {"new", 10, 90_000}],
        reduce: base do
      metadata ->
        id = "#{topic}-#{suffix}"
        range = metadata.topic_ranges[topic] |> Enum.at(0)
        {metadata, :ok} = Metadata.apply(metadata, {:register_segment, range, id, [:b1], start})
        {metadata, :ok} = Metadata.apply(metadata, {:seal_segment, id, 10, 100, sealed_at})

        if id == "t-old",
          do: put_in(metadata.segments[id][:lost], [{2, 3, 5}]),
          else: metadata
    end
  end

  defp policies(max_age_ms), do: %{"p" => %{retention: %{max_age_ms: max_age_ms}}}

  defp expired(metadata, policies) do
    metadata
    |> Retention.plan(@inputs.now_ms, @inputs.global, policies, @inputs.unresolved_max_age_ms)
    |> Map.fetch!(:expired)
    |> MapSet.new()
  end

  test "the records a stricter policy starts expiring match a sweep over the whole metadata" do
    metadata = metadata()
    estimate = PolicyEffects.estimate(metadata, ["t", "u"], &{&1, policies(nil)}, &{&1, policies(50_000)}, @inputs)

    starting = MapSet.difference(expired(metadata, policies(50_000)), expired(metadata, policies(nil)))
    assert starting == MapSet.new(["t-old", "u-old"])

    # 10 records each, less the 3 "t-old" lost.
    assert estimate == %{
             "records" => %{"count" => 17, "relation" => "eq"},
             "records_kept" => %{"count" => 0, "relation" => "eq"},
             "segments_expiring" => 2
           }
  end

  test "a looser policy is counted in records_kept, not as nothing" do
    estimate = PolicyEffects.estimate(metadata(), ["t", "u"], &{&1, policies(50_000)}, &{&1, policies(nil)}, @inputs)

    assert %{"records" => %{"count" => 0}, "records_kept" => %{"count" => 17}, "segments_expiring" => 0} = estimate
  end

  test "only the topics named are judged" do
    estimate = PolicyEffects.estimate(metadata(), ["u"], &{&1, policies(nil)}, &{&1, policies(50_000)}, @inputs)
    assert %{"records" => %{"count" => 10}, "segments_expiring" => 1} = estimate
  end

  test "the plan carries every member, and says when there is no sample to estimate from" do
    fresh = %{value: metadata(), sampled_at: 1_700_000_000_000, stale: false}
    same = &{&1, policies(nil)}

    {plan, extra} = PolicyEffects.plan(["policies"], [], ["t"], same, same, {:ok, fresh})

    assert plan |> Map.keys() |> Enum.sort() ==
             ~w(changes copies_fenced cursors_moved records records_kept segments_expiring segments_sealed state_machines topics)

    assert extra == %{"sampled_at" => "2023-11-14T22:13:20.000Z"}

    for unavailable <- [:none, {:error, :unavailable}, {:ok, %{fresh | stale: true}}] do
      {plan, extra} = PolicyEffects.plan(["policies"], [], ["t"], same, same, unavailable)

      assert %{"records" => nil, "records_kept" => nil, "segments_expiring" => nil, "estimate" => "unavailable"} = plan
      assert extra == %{"sampled_at" => nil}
    end
  end

  test "topics that could not be read leave the plan without them and without an estimate, even with a sample" do
    fresh = %{value: metadata(), sampled_at: 1_700_000_000_000, stale: false}
    same = &{&1, policies(nil)}

    {plan, extra} = PolicyEffects.plan(["policies"], [], :unavailable, same, same, {:ok, fresh})

    assert %{"topics" => nil, "records" => nil, "segments_expiring" => nil, "estimate" => "unavailable"} = plan
    assert extra == %{"sampled_at" => nil}
  end

  test "a dry run refuses what the store's effective version would, as the apply's problem" do
    {:error, refusal} = PolicyEffects.check_version({:define_policy, 4}, 17, 16)

    assert {409, "errors.cluster.upgrade_pending", %{"introduced" => 17, "effective" => 16}} =
             Problem.from_error(refusal)

    # consumer_groups is admitted from version 14: below it, the store's own refusal, with the version it runs.
    policy = %{consumer_groups: ["g"]}
    assert PolicyEffects.validate(policy, 13) == {:error, {:unsupported_policy_field, "consumer_groups", 14, 13}}
    assert PolicyEffects.validate(policy, 14) == :ok

    assert {409, "errors.policies.unsupported_policy_field", _members} =
             Problem.from_error({:unsupported_policy_field, "consumer_groups", 14, 13})
  end

  test "topics are counted and the first hundred named, in order" do
    names = for i <- 150..1//-1, do: "t#{String.pad_leading("#{i}", 3, "0")}"
    assert %{"count" => 150, "names" => named} = PolicyEffects.topics(names)
    assert named == names |> Enum.sort() |> Enum.take(100)
  end

  test "bound topics are a count and the digest of the sorted names" do
    assert PolicyEffects.bound_expected(["b", "a"]) == %{
             "count" => 2,
             "digest" => :crypto.hash(:sha256, "a\nb") |> Base.encode16(case: :lower)
           }
  end

  test "changes are field by field, both ways, and none for the same definition" do
    from = %{retention: %{max_age_ms: 1, max_bytes: 2}}
    to = %{retention: %{max_age_ms: 1}, consumer_groups: ["g"]}

    changes =
      for change <- PolicyEffects.changes("policy:p", from, to), do: {change["field"], change["from"], change["to"]}

    assert Enum.sort(changes) == Enum.sort([{"retention.max_bytes", 2, nil}, {"consumer_groups", nil, ["g"]}])

    assert PolicyEffects.changes("policy:p", from, from) == []
  end
end
