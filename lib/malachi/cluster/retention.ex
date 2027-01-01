defmodule Malachi.Cluster.Retention do
  @moduledoc """
  Pure retention policy for **sealed** segments: the decision layer, no storage or timers.

  Given the control-plane `Malachi.Metadata`, the current time, and a policy, it returns the sealed
  segment ids to expire. Independent rules, unioned (a segment any of them picks expires):

    * **age**. A sealed segment older than `:max_age_ms` (by its `sealed_at`) expires;
    * **size**. Per range, if the sealed segments total more than `:max_bytes`, the oldest expire
      until the range is back under the limit: the range keeps **at most** that many bytes;
    * **record count**. Per range, the oldest sealed segment expires only while the sealed segments newer
      than it still hold `:max_records` offsets: the range keeps **at least** that many (see below);
    * **purge**. A sealed segment wholly below its range's logical start expires (see `expired/5`);
    * **message TTL**. A sealed segment whose messages are all past their TTL goes, whatever the bounds say (see
      below).

  Size and count are scoped **per range** (the natural unit; a range's segments have contiguous offsets),
  age is per segment. The **active** segment is never returned: it is still being written, and its length
  is unknown until it seals, so neither bound counts it. A `nil` bound disables that rule.
  `Malachi.Cluster.RetentionCoordinator` executes the returned ids.

  ## Record count

  The count rule is the one place a bound reads "at least" rather than "at most", because it exists to keep
  the last N records. Read as "at most", a range whose segments each hold hundreds of thousands of records
  would expire every sealed segment under `max_records: 1_000` and keep only the active one. `0` keeps
  nothing sealed, as `max_bytes: 0` does.

  It counts **offsets**, from each segment's sealed `length`, and only those at or above the range's
  logical start, so a purge does not inflate the count. An offset is a record unless a produce that failed
  burned it, so a range can hold fewer readable records than the offsets counted; once log compaction
  separates a segment's span from what survives in it, `records/2` is the one place to change.

  A topic that split or merged keeps its retired ranges, and a reader of a range is served their history
  before its own, filtered to the reader's key slice (`Malachi.Metadata` seals a parent before it creates
  its children). A retired range's segments mix every child's keys, so counting them says nothing about any
  one reader. The rule therefore treats the two kinds of range apart:

    * a range nothing descends from (a live range, or the last of a sealed topic) keeps at least
      `max_records` of its own offsets, whatever its ancestors keep;
    * a range something descends from expires whole once every range descending from it with nothing
      below it holds `max_records` on its own, counting only what the other rules leave of it in the same
      sweep, since all of its history is then older than the last `max_records` of every reader of those
      ranges; until then it is kept whole.

  Every reader of the ranges as they stand at the sweep therefore keeps at least its last `max_records`. A
  later split hands each child only its key slice of what its parent kept, so a reader of a range split
  after the sweep can hold fewer until the child fills. A topic with R live ranges keeps up to R times the
  bound plus one segment each, and the history of the retired ranges not yet covered; the number moves
  with every split and merge, as the size rule's does. A reader's history can have a hole older than its
  last `max_records`, where a retired range expired while an older one is kept for another reader. A
  consumer steps over it as over a hole the size rule or a purge leaves, which, read from offset 0 after a
  frontend restart, is passed without a skip being reported.

  The record count bound is set by a policy only. The global policy never carries one (`effective/4`
  reports it off), so a policy written before the field existed never inherits a rule that deletes.

  The bound applied to each range is its **topic's policy retention merged over the global policy**
  (the policy overrides only the keys it sets), or the global policy passed in when the topic points at
  no policy, so retention is per-topic (C3c-2b). The topic's metadata says which policy NAME it points
  at (`Malachi.Metadata.topic_policy_name/2`); the definitions come from the cluster's policy store and
  are passed in already resolved, which keeps this module pure. A name the caller could not resolve
  expires nothing rather than falling back to the global limits: see `expired/5`.

  ## Message TTL

  A segment's seal says when the last of its messages expires, when all of them do (`Malachi.Metadata.expiry/1`).
  A minute after that the segment goes: no reader is given any of it by then, and the minute covers a sweep whose
  clock is ahead of the clocks the readers are judged by, since a removal cannot be taken back. One message with no TTL
  keeps the whole segment under the other rules.

  These segments are taken out first and the other rules judge what is left, so expired messages never push live
  ones over `max_bytes` nor count toward `max_records`. No consumer group holds them back; a legal hold does.

  An active range keeps the sealed segment it ends with while nothing follows it
  (`Malachi.Metadata.range_end_holder?/2`): it is what says where the range goes on from.

  ## Consumer groups

  A policy that lists `consumer_groups` and sets both `max_pin_age_ms` and `max_pin_bytes` keeps the sealed
  segments those groups have not read, past the age, size and count rules. The pin only takes away from what
  the rules picked, so a sweep with it expires a subset of what it would without it, and it is bounded twice:

    * **age**. A group holds a segment for `max_pin_age_ms` from the later of the segment's seal and the last
      time the group was seen on the topic (`Malachi.Metadata.group_active_at/3`). A group that died keeps a
      window of that length rolling, until the policy stops listing it;
    * **bytes**. Per range, the oldest segments go once what the groups hold past the rules is over
      `max_pin_bytes`.

  A group counts on a topic once it has opened or committed there; one the topic does not know holds nothing.
  After a split, a child range nobody committed in holds its whole history, since its reader is served that
  first (`Malachi.Retention.ConsumerMarks`). A purge and a deleted segment are an operator's decision and no
  group holds them back.

  ## Legal hold

  A topic under a legal hold (#307, `Malachi.Metadata.legal_hold/2`) expires nothing, whatever its policy,
  its age, its size or its purged start say: `plan/5` reports what each rule would have expired as held
  instead, so the disk a hold keeps is visible, and the first sweep after the hold is released expires
  the same segments. The control plane refuses a `{:delete_segment, id}` of a held topic too, so a
  sweep planned before a hold landed cannot delete under it. A hold covers segment data only: it does
  not stop `ra` from snapshotting and truncating the control plane's own log.
  """

  alias Malachi.Cluster.Policy
  alias Malachi.Log.Holes
  alias Malachi.Metadata
  alias Malachi.RangeHistory
  alias Malachi.Retention.ConsumerMarks

  # How long after its last message expired a segment goes.
  @ttl_grace_ms 60_000

  @typedoc "A retention policy. A `nil` (or absent) bound disables that rule."
  @type policy :: %{
          optional(:max_age_ms) => non_neg_integer() | nil,
          optional(:max_bytes) => non_neg_integer() | nil,
          optional(:segment_max_age_ms) => pos_integer() | nil
        }

  # The retention bounds a policy can set, read from the one table of policy fields, so a bound added
  # there is reported and applied without a second list to keep in step.
  @retention_keys for %{path: [:retention, key]} <- Policy.fields(), do: key
  @policy_only_keys for %{path: [:retention, key], policy_only: true} <- Policy.fields(), do: key

  @typedoc "Where an effective bound came from."
  @type origin :: :policy | :global | :unresolved_backstop

  @typedoc "How a topic's policy name resolved: no name, a defined name, or a name nothing defines."
  @type resolution :: :none | :resolved | :unresolved

  @typedoc "A topic's effective retention, as `effective/4` reports it."
  @type effective :: %{
          resolution: resolution(),
          retention: %{atom() => {non_neg_integer() | nil, origin()}}
        }

  @typedoc """
  What an expire answered, as a closed set so it can label a metric: the control plane's own replies to a
  delete, and `:other` for anything else (a Raft timeout, an unexpected term).
  """
  @type reply_label :: :ok | :no_such_segment | :migrating | :segment_active | :legal_hold | :last_segment | :other

  @typedoc "Why a segment goes: its messages' TTL, or any other rule."
  @type cause :: :retention | :ttl

  @typedoc "What a legal hold keeps of one topic in a sweep: the segments the rules would have expired."
  @type held :: %{segments: pos_integer(), bytes: non_neg_integer()}

  @typedoc """
  How far one listed group is behind the retention rules: the sealed bytes it has not read, how long until
  the age rule removes the first of them, the pin's age included when it is on (`nil` when nothing unread can
  expire by age), and whether less than a fifth of the time it had is left. The headroom is 0 in a sweep where
  `max_pin_bytes` releases something the group has not read; how far off that is, only `t:pin/0` says.
  """
  @type lag :: %{unread_bytes: non_neg_integer(), headroom_ms: non_neg_integer() | nil, near_expiry: boolean()}

  @typedoc """
  What one listed group keeps of a topic past the other rules, and whether a range of it is over four fifths
  of `max_pin_bytes` (or went past it in this sweep).
  """
  @type pin :: %{segments: pos_integer(), bytes: non_neg_integer(), near_cap: boolean()}

  @typedoc "Which of the pin's two caps released a segment: `max_pin_age_ms` or `max_pin_bytes`."
  @type pin_cap :: :age | :bytes

  @typedoc """
  One sweep's decision (`plan/5`): the segments to expire, which of them for their messages' TTL (`ttl`), what each held topic keeps, what each listed group
  keeps (`pinned`), which of the expired segments a cap released although a listed group has not read them
  (`overridden`), and how far behind each listed group is (`lags`).
  """
  @type plan :: %{
          expired: [Metadata.segment_id()],
          ttl: [Metadata.segment_id()],
          held: %{Metadata.topic_name() => held()},
          pinned: %{Metadata.group_topic() => pin()},
          overridden: %{{Metadata.topic_name(), pin_cap()} => [Metadata.segment_id(), ...]},
          lags: %{Metadata.group_topic() => lag()}
        }

  @doc """
  The `reply_label` of an expire's answer. `:ok` deleted the segment; `:no_such_segment` means it was
  already gone (a retried sweep), which is neither an expiry nor a failure; `:migrating` (the topic is
  moving between vnodes), `:segment_active` (the segment is still the write head), `:legal_hold` (a
  hold landed after the sweep read the metadata) and `:last_segment` (its range now ends with it, see "Message TTL" in
  the module doc) are refusals.
  """
  @spec reply_label(term()) :: reply_label()
  def reply_label(:ok), do: :ok
  def reply_label({:error, :no_such_segment}), do: :no_such_segment
  def reply_label({:error, :migrating}), do: :migrating
  def reply_label({:error, :segment_active}), do: :segment_active
  def reply_label({:error, :legal_hold}), do: :legal_hold
  def reply_label({:error, :last_segment}), do: :last_segment
  def reply_label(_other), do: :other

  @doc """
  Whether a control-plane answer authorizes deleting the segment's stored bytes on its replicas.

  Only two do, and both mean the same thing: the control plane no longer lists the segment, so no read
  can be served from it and nothing will ever repair it. `:ok` is this sweep having removed it;
  `:no_such_segment` is an earlier sweep having removed it and died before deleting the files, which is
  the only retry the files ever get, since a segment gone from the control plane never comes back from
  `expired/3`.

  Every other answer keeps the files. A refusal (`:migrating`, `:segment_active`, `:legal_hold`, `:last_segment`) leaves the segment
  listed with its replica set intact, and deleting the bytes under it would leave every replica short
  of its recorded `byte_size`: `Malachi.Cluster.SelfHealing` then finds no intact copy to repair from,
  and a consumer positioned in that segment reads `:eof` until some later sweep finally gets `:ok`.
  `:other` covers a Raft timeout, where the command may still have committed and may not: skipping the
  delete is the recoverable side of that ambiguity, because the next sweep gets `:no_such_segment` and
  deletes then, while deleting now cannot be undone.
  """
  @spec delete_replicas?(term()) :: boolean()
  def delete_replicas?(reply), do: reply_label(reply) in [:ok, :no_such_segment]

  @doc """
  The sealed segment ids to expire at `now_ms` (epoch ms): `plan/5`'s `expired`, which leaves out every
  segment of a topic under a legal hold. `global_policy` is the fallback; each range uses its topic's
  policy retention merged over it (see the module doc).

  A sealed segment wholly below its range's logical start (#198) expires too, whatever its age and
  size: an operator purged every record in it, and no reader is served any of them. The segment holding
  the logical start is kept until the start passes its end, so a purge reclaims disk segment by segment.

  `policies` maps a policy NAME to its definition. The metadata says which name a topic points at, and
  the definitions are an administrative object of the cluster
  (`Malachi.Cluster.PolicyStore.fetch_all/0`), so the caller resolves them once per sweep and hands
  them in:
  this stays pure, and a sweep costs one read of the policy store rather than one per range.
  """
  @spec expired(
          Metadata.t(),
          non_neg_integer(),
          policy(),
          %{Metadata.policy_name() => Policy.t()},
          non_neg_integer() | nil
        ) :: [Metadata.segment_id()]
  def expired(%Metadata{} = metadata, now_ms, global_policy, policies \\ %{}, unresolved_max_age_ms \\ nil),
    do: plan(metadata, now_ms, global_policy, policies, unresolved_max_age_ms).expired

  @doc """
  One sweep's decision at `now_ms`, in a single pass over the sealed segments: what to expire, and what
  a legal hold keeps.

  Every range is judged by the same rules (`expired/5`). The segments a rule picks in a range of a
  held topic go to `held`, counted with their bytes on disk under the topic, instead of to `expired`; a
  held topic no rule would touch is not listed. So `expired` without the hold is `expired` with it plus
  exactly the segments `held` counts.

  What the rules picked is then held back for the consumer groups the topic's policy lists (see "Consumer
  groups" in the module doc), unless the topic is under a hold, whose segments are all `held`.
  """
  @spec plan(
          Metadata.t(),
          non_neg_integer(),
          policy(),
          %{Metadata.policy_name() => Policy.t()},
          non_neg_integer() | nil
        ) :: plan()
  def plan(%Metadata{} = metadata, now_ms, global_policy, policies \\ %{}, unresolved_max_age_ms \\ nil) do
    %{by_range: by_range, listed: listed, pins: pins} =
      judge(metadata, now_ms, global_policy, policies, unresolved_max_age_ms)

    ttl = for {_range_id, false, _ids, ttl} <- by_range, id <- ttl, do: id
    ruled = Enum.uniq(for({_range_id, false, ids, _ttl} <- by_range, id <- unpinned(ids, pins.kept), do: id))

    %{
      expired: ttl ++ ruled,
      ttl: ttl,
      held: held(metadata, by_range),
      pinned: pins.pinned,
      overridden: pins.overridden,
      lags: for(topic <- listed, {key, lag} <- topic_lags(topic, pins.overridden, now_ms), into: %{}, do: {key, lag})
    }
  end

  # A sweep can expire every segment of the cluster at once, so one where no group keeps any does not ask
  # about each of them.
  defp unpinned(ids, kept),
    do: if(MapSet.size(kept) == 0, do: ids, else: Enum.reject(ids, &MapSet.member?(kept, &1)))

  @typedoc """
  What a sweep does with a sealed segment its rules picked: expires it, or keeps it for a listed consumer group
  (`:pinned`) or under a legal hold (`:held`).
  """
  @type fate :: :expires | :pinned | :held

  @doc """
  What a sweep at `now_ms` would do with each sealed segment of `topic` its rules pick, with `plan/5`'s
  arguments. A segment no rule picks is not in the answer.
  """
  @spec fates(
          Metadata.t(),
          Metadata.topic_name(),
          non_neg_integer(),
          policy(),
          %{Metadata.policy_name() => Policy.t()},
          non_neg_integer() | nil
        ) :: %{Metadata.segment_id() => fate()}
  def fates(%Metadata{} = metadata, topic, now_ms, global_policy, policies, unresolved_max_age_ms) do
    metadata = restrict(metadata, [topic])
    %{by_range: by_range, pins: pins} = judge(metadata, now_ms, global_policy, policies, unresolved_max_age_ms)

    for {_range_id, held?, ids, ttl} <- by_range, id <- ttl ++ ids, into: %{} do
      cond do
        held? -> {id, :held}
        MapSet.member?(pins.kept, id) -> {id, :pinned}
        true -> {id, :expires}
      end
    end
  end

  @doc """
  `metadata` with only the topics named in `topics`, their ranges and their segments: what `plan/5` and
  `fates/6` judge a set of topics by, in one pass over the ranges and segments whatever the size of the set.

      iex> metadata = %Malachi.Metadata{
      ...>   topics: %{"a" => %{}, "b" => %{}},
      ...>   ranges: %{{"a", 0} => %{topic: "a"}, {"b", 0} => %{topic: "b"}},
      ...>   segments: %{{{"a", 0}, 0} => %{range_id: {"a", 0}}, {{"b", 0}, 0} => %{range_id: {"b", 0}}}
      ...> }
      iex> restricted = Malachi.Cluster.Retention.restrict(metadata, ["b"])
      iex> {Map.keys(restricted.topics), Map.keys(restricted.ranges), Map.keys(restricted.segments)}
      {["b"], [{"b", 0}], [{{"b", 0}, 0}]}

  """
  @spec restrict(Metadata.t(), Enumerable.t(Metadata.topic_name())) :: Metadata.t()
  def restrict(%Metadata{} = metadata, topics) do
    keep = MapSet.new(topics)

    of = fn objects, topic_of ->
      Map.filter(objects, fn {_id, object} -> MapSet.member?(keep, topic_of.(object)) end)
    end

    %{
      metadata
      | topics: Map.filter(metadata.topics, fn {topic, _record} -> MapSet.member?(keep, topic) end),
        ranges: of.(metadata.ranges, & &1.topic),
        segments: of.(metadata.segments, &elem(&1.range_id, 0))
    }
  end

  # What the rules pick in each range (`by_range`, with whether its topic is under a legal hold, and apart from the
  # rest what goes for its messages' TTL), the topics whose policy lists groups, and what those groups keep of it.
  defp judge(metadata, now_ms, global_policy, policies, unresolved_max_age_ms) do
    # One pass over the ranges for the rules that judge a range alone, as the sweep always made. The count
    # rule reads a topic's ranges together and runs after, only for the topics whose policy sets it, so a
    # sweep where none does costs what it cost before the rule existed.
    judged =
      metadata.segments
      |> Map.values()
      |> Enum.filter(&(&1.state == :sealed))
      |> Enum.group_by(& &1.range_id)
      |> Enum.map(fn {range_id, sealed} ->
        topic = elem(range_id, 0)

        retention =
          bounds(effective(Metadata.topic_policy_name(metadata, topic), policies, global_policy, unresolved_max_age_ms))

        oldest_first = Enum.sort_by(sealed, & &1.start_offset)
        ttl = expired_by_ttl(metadata, oldest_first, now_ms)
        ids = range_expired(metadata, range_id, surviving(oldest_first, ttl), now_ms, retention)
        {range_id, retention, oldest_first, ids, ttl}
      end)

    by_count = expired_by_count(metadata, judged)

    by_range =
      for {range_id, _retention, _oldest_first, ids, ttl} <- judged do
        topic = elem(range_id, 0)
        {range_id, Metadata.legal_hold(metadata, topic) != nil, ids ++ Map.get(by_count, range_id, []), ttl}
      end

    listed = listed_topics(metadata, judged, policies)
    %{by_range: by_range, listed: listed, pins: pins(listed, by_range, now_ms)}
  end

  # The topics bound to a policy that lists consumer groups, each with what judging its groups takes: the
  # topic's effective bounds (off under a legal hold, which no rule reaches), the view of its sealed
  # segments, and the listed groups it knows. A listed group the topic does not know has nothing to lose
  # there. Only these topics are walked, so a cluster that lists no group pays one look at each policy.
  defp listed_topics(metadata, judged, policies) do
    listing = for {name, %{consumer_groups: [_ | _] = groups}} <- policies, into: %{}, do: {name, groups}

    if listing == %{} do
      []
    else
      judged =
        Map.new(judged, fn {range_id, retention, oldest_first, _ids, _ttl} -> {range_id, {retention, oldest_first}} end)

      for {topic, _meta} <- metadata.topics, groups = Map.get(listing, Metadata.topic_policy_name(metadata, topic)) do
        listed_topic(metadata, topic, groups, judged)
      end
    end
  end

  defp listed_topic(metadata, topic, groups, judged) do
    ranges = Metadata.ranges_of_topic(metadata, topic)
    judged = Map.take(judged, Enum.map(ranges, & &1.id))

    # a topic's ranges share one policy, so any of them carries its bounds; none does with nothing sealed
    bounds =
      case {Map.values(judged), Metadata.legal_hold(metadata, topic)} do
        {[{retention, _oldest_first} | _ranges], nil} -> retention
        _nothing_expires -> %{}
      end

    %{
      topic: topic,
      bounds: bounds,
      view: ConsumerMarks.view(ranges, Map.new(judged, fn {id, {_retention, oldest_first}} -> {id, oldest_first} end)),
      groups:
        for group <- groups, Metadata.group_known?(metadata, group, topic) do
          %{
            name: group,
            commits: Metadata.committed_offsets(metadata, group, topic),
            stopped_at: Metadata.last_positions(metadata, group, topic),
            active_at: Metadata.group_active_at(metadata, group, topic)
          }
        end
    }
  end

  # --- the pin ---

  # What the groups of each listed topic keep of the segments the rules picked (`by_range`), and what a cap
  # released although a group had not read it. Only ever takes from what the rules picked, so a sweep with a
  # pin expires a subset of what it would without one.
  defp pins([], _by_range, _now_ms), do: no_pins()

  defp pins(listed, by_range, now_ms) do
    picked = Map.new(by_range, fn {range_id, _held?, ids, _ttl} -> {range_id, ids} end)

    for %{bounds: %{max_pin_age_ms: age, max_pin_bytes: bytes}} = topic when is_integer(age) and is_integer(bytes) <-
          listed,
        topic.groups != [],
        reduce: no_pins() do
      pins -> pin_topic(pins, topic, picked, now_ms)
    end
  end

  defp no_pins, do: %{kept: MapSet.new(), pinned: %{}, overridden: %{}}

  defp pin_topic(pins, topic, picked, now_ms) do
    marks = for group <- topic.groups, do: {group, ConsumerMarks.marks(topic.view, group.commits, :lineage)}

    Enum.reduce(topic.view.sealed, pins, fn {range_id, oldest_first}, pins ->
      case Map.get(picked, range_id, []) do
        [] ->
          pins

        ids ->
          # Below the logical start is nobody's to read, so a purge expires it whoever is behind.
          start = Map.fetch!(topic.view.starts, range_id)
          from = for {group, %{^range_id => mark}} <- marks, do: {group, max(mark, start)}
          pin_range(pins, topic, picked_unread(oldest_first, MapSet.new(ids), from), now_ms)
      end
    end)
  end

  # The segments of a range the rules picked and some group has not read, oldest first, with those groups. A
  # group's reads are a prefix of the range, so this is a suffix of what the rules picked, and so is what is
  # left of it after each cap: the pin leaves no hole.
  defp picked_unread(oldest_first, picked, from) do
    for segment <- oldest_first,
        MapSet.member?(picked, segment.id),
        groups = for({group, mark} <- from, not ConsumerMarks.read?(segment, mark), do: group),
        groups != [],
        do: {segment, groups}
  end

  defp pin_range(pins, %{topic: topic, bounds: bounds}, wanted, now_ms) do
    {young, lapsed} =
      wanted
      |> Enum.map(fn {segment, groups} ->
        {segment, Enum.filter(groups, &(now_ms <= pin_deadline(segment, &1, bounds.max_pin_age_ms)))}
      end)
      |> Enum.split_with(fn {_segment, groups} -> groups != [] end)

    over_bytes = young |> Enum.map(&elem(&1, 0)) |> expire_oldest(&bytes/1, bounds.max_pin_bytes, :at_most)
    released = MapSet.new(over_bytes)
    kept = Enum.reject(young, fn {segment, _groups} -> segment.id in released end)
    kept_bytes = Enum.reduce(kept, 0, fn {segment, _groups}, total -> bytes(segment) + total end)
    near_cap = over_bytes != [] or kept_bytes * 5 > bounds.max_pin_bytes * 4

    %{
      kept: Enum.reduce(kept, pins.kept, fn {segment, _groups}, ids -> MapSet.put(ids, segment.id) end),
      pinned:
        for {segment, groups} <- kept, group <- groups, reduce: pins.pinned do
          pinned -> add_pin(pinned, {group.name, topic}, bytes(segment), near_cap)
        end,
      overridden:
        pins.overridden
        |> override({topic, :age}, Enum.map(lapsed, fn {segment, _groups} -> segment.id end))
        |> override({topic, :bytes}, over_bytes)
    }
  end

  # A group holds a segment for `max_pin_age_ms` from whichever came last: the segment's seal, or the last time
  # the group was seen. Neither is known only for a segment of no date, read by a group older than its dates.
  defp pin_deadline(segment, group, max_pin_age_ms),
    do: max(group.active_at || 0, segment.sealed_at || 0) + max_pin_age_ms

  defp add_pin(pinned, key, bytes, near_cap) do
    Map.update(pinned, key, %{segments: 1, bytes: bytes, near_cap: near_cap}, fn so_far ->
      %{segments: so_far.segments + 1, bytes: so_far.bytes + bytes, near_cap: so_far.near_cap or near_cap}
    end)
  end

  defp override(overridden, _key, []), do: overridden
  defp override(overridden, key, ids), do: Map.update(overridden, key, ids, &(ids ++ &1))

  # --- how far behind the listed groups are ---

  defp topic_lags(%{topic: topic, bounds: bounds, view: view, groups: groups}, overridden, now_ms) do
    over_bytes = overridden |> Map.get({topic, :bytes}, []) |> MapSet.new()

    for group <- groups do
      unread = ConsumerMarks.unread(view, ConsumerMarks.marks(view, group.stopped_at, :own))
      lag = unread |> headroom(group, bounds, now_ms) |> released(unread, over_bytes)
      {{group.name, topic}, Map.put(lag, :unread_bytes, ConsumerMarks.total_bytes(unread))}
    end
  end

  # What the byte cap releases in this sweep has no time left, whatever its age. `near_expiry` stays the age
  # rule's: the cap has warnings of its own (`near_cap`, `overridden`). A cap that released nothing, as in most
  # sweeps, is not asked about every unread segment.
  defp released(lag, unread, over_bytes) do
    gone? =
      MapSet.size(over_bytes) > 0 and
        Enum.any?(unread, fn {_id, segments} -> Enum.any?(segments, &(elem(&1, 0).id in over_bytes)) end)

    if gone?, do: %{lag | headroom_ms: 0}, else: lag
  end

  # The least time any unread segment has left, and whether that is under a fifth of what it was given.
  defp headroom(unread, group, bounds, now_ms) do
    times = for {_range_id, segments} <- unread, {segment, _bytes} <- segments, do: released_at(segment, group, bounds)

    case Enum.reject(times, &is_nil/1) do
      [] ->
        %{headroom_ms: nil, near_expiry: false}

      times ->
        {at, given_ms} = Enum.min(times)
        left = max(0, at - now_ms)
        %{headroom_ms: left, near_expiry: left * 5 < given_ms or left == 0}
    end
  end

  # When the age rule can remove `segment` from under `group`, and how long that gives it from the moment the
  # time started to run: once it is over `max_age_ms`, or over the pin's age too when the pin is on and later.
  defp released_at(%{sealed_at: sealed_at} = segment, group, %{max_age_ms: max_age_ms} = bounds)
       when is_integer(sealed_at) and is_integer(max_age_ms) do
    expiry = {sealed_at + max_age_ms, max_age_ms}

    case bounds do
      %{max_pin_age_ms: pin_age_ms, max_pin_bytes: bytes} when is_integer(pin_age_ms) and is_integer(bytes) ->
        max(expiry, {pin_deadline(segment, group, pin_age_ms), pin_age_ms})

      _no_pin ->
        expiry
    end
  end

  defp released_at(_segment, _group, _no_age_rule), do: nil

  # The ids the rules that judge one range alone pick in it, a segment two rules pick listed twice: the sweep
  # dedups once over every range, as it always has, and only a held range (rare) is deduplicated on its own.
  # The count rule is not among them, since it reads a range's descendants (`expired_by_count/2`).
  defp range_expired(metadata, range_id, oldest_first, now_ms, retention) do
    expired_by_age(oldest_first, now_ms, Map.get(retention, :max_age_ms)) ++
      expired_by_size(oldest_first, Map.get(retention, :max_bytes)) ++
      expired_by_purge(oldest_first, logical_start(metadata, range_id))
  end

  defp held(metadata, by_range) do
    for {{topic, _seq}, true, ids, ttl} <- by_range, ids != [] or ttl != [], reduce: %{} do
      held ->
        ids = ttl ++ Enum.uniq(ids)
        bytes = Enum.reduce(ids, 0, &(bytes(Map.fetch!(metadata.segments, &1)) + &2))

        Map.update(held, topic, %{segments: length(ids), bytes: bytes}, fn so_far ->
          %{segments: so_far.segments + length(ids), bytes: so_far.bytes + bytes}
        end)
    end
  end

  @doc """
  A topic's effective retention: each bound's value and where it came from, and how the topic's policy
  NAME resolved against `policies`.

  The one place that decides what a topic's retention is. The sweep applies it (`expired/5`) and the
  admin read-back reports it (`Malachi.Policies.topic_policy/1`), so what an operator is told is what the
  data sees. Three cases, and the third is the one worth spelling out.

  A topic that points at no policy (`name` is `nil`) uses the global limits, as it always has. A topic
  whose policy resolves takes the bounds that policy sets, `nil` and `0` included, and inherits the
  others from the global limits.

  A topic that points at a NAME `policies` does not hold is neither. Falling back to the global limits
  there is what the administrator did not ask for: the name exists because they wanted something other
  than the default, and the most common reason a more permissive policy is asked for is to keep data
  longer. Expiring under the global bound would then delete exactly the data the policy existed to hold.
  So nothing expires, unless the operator has set a backstop bound for this case
  (`:retention_unresolved_policy_max_age_ms`), which is the only bound anyone has stated for it.

  ## Examples

      iex> Malachi.Cluster.Retention.effective(nil, %{}, %{max_age_ms: 1_000}, nil)
      %{
        resolution: :none,
        retention: %{
          max_age_ms: {1_000, :global},
          max_bytes: {nil, :global},
          max_pin_age_ms: {nil, :global},
          max_pin_bytes: {nil, :global},
          max_records: {nil, :global},
          segment_max_age_ms: {nil, :global}
        }
      }

      iex> policies = %{"keep" => %{retention: %{max_bytes: 0}}}
      iex> Malachi.Cluster.Retention.effective("keep", policies, %{max_age_ms: 1_000}, nil)
      %{
        resolution: :resolved,
        retention: %{
          max_age_ms: {1_000, :global},
          max_bytes: {0, :policy},
          max_pin_age_ms: {nil, :global},
          max_pin_bytes: {nil, :global},
          max_records: {nil, :global},
          segment_max_age_ms: {nil, :global}
        }
      }

  """
  @spec effective(
          Metadata.policy_name() | nil,
          %{Metadata.policy_name() => Policy.t()},
          policy(),
          non_neg_integer() | nil
        ) :: effective()
  def effective(nil, _policies, global_policy, _unresolved_max_age_ms),
    do: %{resolution: :none, retention: from_global(global_policy)}

  def effective(name, policies, global_policy, unresolved_max_age_ms) do
    case Map.fetch(policies, name) do
      {:ok, policy} ->
        overrides = Map.get(policy, :retention, %{})
        global = from_global(global_policy)

        retention =
          Map.new(global, fn {key, inherited} ->
            case Map.fetch(overrides, key) do
              {:ok, value} -> {key, {value, :policy}}
              :error -> {key, inherited}
            end
          end)

        %{resolution: :resolved, retention: retention}

      :error ->
        backstop = Map.new(@retention_keys, &{&1, {nil, :unresolved_backstop}})
        %{resolution: :unresolved, retention: %{backstop | max_age_ms: {unresolved_max_age_ms, :unresolved_backstop}}}
    end
  end

  defp from_global(global_policy), do: Map.new(@retention_keys, &{&1, {global_value(global_policy, &1), :global}})

  # A bound that comes from a policy only (the record count, see the module doc, and the pin caps), whatever the
  # global map carries, so no wiring mistake can make every policy that leaves it out inherit the rule.
  defp global_value(_global_policy, key) when key in @policy_only_keys, do: nil
  defp global_value(global_policy, key), do: Map.get(global_policy, key)

  # The bounds alone, which is all the sweep needs.
  defp bounds(%{retention: retention}), do: Map.new(retention, fn {key, {value, _origin}} -> {key, value} end)

  @doc """
  The topics whose bound policy name `policies` does not resolve, sorted.

  What `effective/4` refuses to expire under the global limits, named so a caller can count
  it. A name that stays unresolved is a misconfiguration (a policy deleted, or a typo in the binding)
  and the disk it holds is invisible otherwise.

  Sorted explicitly, not by accident: `metadata.topics` is a map, and above 32 keys it iterates in hash
  order rather than key order, so the same set of topics would come back in a different order on a
  cluster large enough to matter and in a stable one on every cluster small enough to test.
  """
  @spec unresolved_policies(Metadata.t(), %{Metadata.policy_name() => Policy.t()}) :: [Metadata.topic_name()]
  def unresolved_policies(%Metadata{} = metadata, policies) do
    unresolved =
      for {topic, _meta} <- metadata.topics,
          name = Metadata.topic_policy_name(metadata, topic),
          name != nil and not Map.has_key?(policies, name),
          do: topic

    Enum.sort(unresolved)
  end

  defp expired_by_age(_segments, _now_ms, nil), do: []

  defp expired_by_age(segments, now_ms, max_age_ms) do
    for segment <- segments, is_integer(segment.sealed_at), now_ms - segment.sealed_at > max_age_ms do
      segment.id
    end
  end

  # Every sealed segment that ends at or below the logical start. Nothing for a range never purged.
  defp expired_by_purge(_segments, 0), do: []

  defp expired_by_purge(segments, logical_start) do
    for segment <- segments, segment.start_offset + segment.length <= logical_start, do: segment.id
  end

  # A segment always names a range the metadata holds; an absent one reads as never purged.
  defp logical_start(metadata, range_id), do: metadata.ranges |> Map.get(range_id, %{}) |> Metadata.logical_start()

  # The segments whose messages were all past their TTL a minute ago, less the one an active range ends with.
  defp expired_by_ttl(metadata, oldest_first, now_ms) do
    expired =
      for segment <- oldest_first,
          {:all, latest} <- [Metadata.expiry(segment)],
          latest + @ttl_grace_ms <= now_ms,
          do: segment

    # Only one that ends as far as any can be the one the range ends with, so no other is asked about.
    last = if expired == [], do: 0, else: oldest_first |> Enum.map(&(&1.start_offset + &1.length)) |> Enum.max()

    for segment <- expired,
        segment.start_offset + segment.length < last or not Metadata.range_end_holder?(metadata, segment),
        do: segment.id
  end

  defp expired_by_size(_segments, nil), do: []
  defp expired_by_size(segments, max_bytes), do: expire_oldest(segments, &bytes/1, max_bytes, :at_most)

  # The record count rule over every topic whose policy sets it, as `%{range_id => ids}`. Nothing is grouped
  # or walked for a topic that does not set it, so a cluster that never uses the field pays nothing here.
  defp expired_by_count(metadata, judged) do
    counted =
      for {{topic, _seq}, %{max_records: max_records}, _sealed, _ids, _ttl} when is_integer(max_records) <- judged,
          into: %{},
          do: {topic, max_records}

    if counted == %{} do
      %{}
    else
      ranges_by_topic =
        metadata.ranges |> Map.values() |> Enum.filter(&Map.has_key?(counted, &1.topic)) |> Enum.group_by(& &1.topic)

      sealed_by_range =
        for {{topic, _seq} = range_id, _retention, oldest_first, ids, ttl} <- judged,
            Map.has_key?(counted, topic),
            left = surviving(oldest_first, ttl),
            into: %{},
            do: {range_id, {left, surviving(left, ids)}}

      sealed_ids_by_topic = sealed_by_range |> Map.keys() |> Enum.group_by(&elem(&1, 0))

      for {topic, max_records} <- counted, reduce: %{} do
        picked ->
          ranges = with_unknown_ranges(Map.get(ranges_by_topic, topic, []), Map.get(sealed_ids_by_topic, topic, []))
          Map.merge(picked, topic_expired_by_count(ranges, sealed_by_range, max_records))
      end
    end
  end

  # A segment always names a range the metadata holds; one that does not is judged as a range nothing
  # descends from, with no history, which is what the other rules already assume of it (`logical_start/2`).
  defp with_unknown_ranges(ranges, sealed_range_ids) do
    known = MapSet.new(ranges, & &1.id)

    unknown =
      for {topic, _seq} = range_id <- sealed_range_ids,
          not MapSet.member?(known, range_id),
          do: %{id: range_id, topic: topic, parents: []}

    ranges ++ unknown
  end

  defp topic_expired_by_count(ranges, sealed_by_range, max_records) do
    # The ranges nothing descends from, under each range they descend from. Parents lists are transitive (a
    # split or a merge gives a child its parents' lists plus the parents themselves), so this is every
    # descendant at the bottom of each line, however deep.
    leaves = RangeHistory.readers(ranges)

    leaves_under =
      for leaf <- leaves, parent <- leaf.parents, reduce: %{} do
        index -> Map.update(index, parent, [leaf.id], &[leaf.id | &1])
      end

    # What each of those ranges still holds after this sweep: a segment another rule expires in it now is not
    # counted toward covering its ancestors, or the two rules together would expire history that neither
    # would on its own (a size cut on a child plus its whole parent).
    readable =
      Map.new(leaves, fn leaf ->
        {_sealed, surviving} = Map.get(sealed_by_range, leaf.id, {[], []})
        {leaf.id, readable_offsets(surviving, leaf)}
      end)

    Map.new(ranges, fn range ->
      {sealed, _surviving} = Map.get(sealed_by_range, range.id, {[], []})
      {range.id, count_pick(range, sealed, Map.get(leaves_under, range.id, []), readable, max_records)}
    end)
  end

  # `sealed` without the ids the rules that judge a range alone expire from it in this sweep.
  defp surviving(sealed, []), do: sealed

  defp surviving(sealed, expired) do
    expired = MapSet.new(expired)
    Enum.reject(sealed, &MapSet.member?(expired, &1.id))
  end

  # A range nothing descends from keeps at least `max_records` of its own offsets.
  defp count_pick(range, sealed, [], _readable, max_records) do
    start = Metadata.logical_start(range)
    expire_oldest(sealed, &records(&1, start), max_records, :at_least)
  end

  # A range something descends from goes whole once every range at the bottom of its lines holds
  # `max_records` on its own after this sweep's other rules (`readable`): all of its history is then older
  # than the last `max_records` of every reader of those ranges as they stand now (a later split hands each
  # child only its slice of what they keep).
  # Never in part, since its segments mix every child's key slice and no count of them is any one reader's.
  defp count_pick(_range, sealed, leaves, readable, max_records) do
    if Enum.all?(leaves, &(Map.fetch!(readable, &1) >= max_records)), do: Enum.map(sealed, & &1.id), else: []
  end

  defp readable_offsets(sealed, range) do
    start = Metadata.logical_start(range)
    Enum.reduce(sealed, 0, &(records(&1, start) + &2))
  end

  # The oldest-first walk the size and count bounds share (`segments` is oldest-first), stopping at the first
  # segment it keeps, so what it returns is always a prefix of `segments`. `:at_most` drops while the
  # segments left weigh more than `limit`; `:at_least` drops while the segments newer than the next one still
  # weigh at least `limit`.
  defp expire_oldest(segments, weight, limit, bound) do
    total = Enum.reduce(segments, 0, &(weight.(&1) + &2))

    {expired, _left} =
      Enum.reduce_while(segments, {[], total}, fn segment, {expired, left} ->
        newer = left - weight.(segment)

        if drop?(bound, left, newer, limit),
          do: {:cont, {[segment.id | expired], newer}},
          else: {:halt, {expired, left}}
      end)

    expired
  end

  defp drop?(:at_most, left, _newer, limit), do: left > limit
  defp drop?(:at_least, _left, newer, limit), do: newer >= limit

  # The bytes the segment takes on disk, not its logical size: a size limit exists to bound the disk, so a
  # compressed segment counts what it actually occupies (`Malachi.Metadata.stored_bytes/1`).
  defp bytes(segment), do: Malachi.Metadata.stored_bytes(segment)

  # The records of `segment` at or above its range's logical start `start`: its offsets there, less those its seal
  # declared lost (`Malachi.Metadata.lost/1`). A ceiling of a lost stretch can be far larger than what the frames
  # held, and counting it as records would expire every older segment of the range under `max_records`.
  defp records(segment, start) do
    from = max(segment.start_offset, start)
    to = segment.start_offset + segment.length
    max(0, to - from - Holes.lost_between(from, to, Metadata.lost(segment)))
  end
end
