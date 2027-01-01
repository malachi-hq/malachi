defmodule Malachi.Console.GroupsView do
  @moduledoc """
  The Consumers view's data (section 6.5 of `docs/design/operator-interfaces.md`), for `GET /api/v1/groups`
  and `GET /api/v1/groups/:group?topic=`.

  A consumer group is keyed by `{group, topic}`, and two sources describe it:

    * **its coordinator**, which holds who is in the group, what each member was assigned and the
      generation (`Malachi.Consumer.GroupCoordinator.describe/2`, gathered from every node by
      `Malachi.Console.Reads.groups/0`). That state is soft: a coordinator that restarted knows only the
      members that joined since, and a group whose members all left is not listed by it;
    * **the control plane**, which holds each range's committed position and the group's fence epoch
      (`Malachi.Metadata.committed_offsets/3`, `Malachi.Metadata.group_fence/3`), read from this node's
      sampled metadata. A group that committed once is listed for as long as its positions are kept.

  A group either source knows is listed. A position is shown decomposed (`start`, or a source index and
  offset within the range), never as a number to subtract, and as the cursor of the record there, which the
  record routes open and a record search starts at (`Malachi.Console.Records`). A group that is caught up
  sits past the last record, where the record route answers 404. What it would be subtracted for is served beside it,
  computed here (`standings/4`): how far `behind` the range's reader is, in records (the active segment
  included, `Malachi.Consumer.Lag`) and in sealed bytes, and the `headroom` before retention removes what it has
  still to read:

    * `reserved` - no retention rule reaches it yet, or there is nothing sealed to read;
    * `extended` - a rule does, and something keeps it: the pin for the consumer groups the topic's policy
      lists (`reason` is `pin`) or a legal hold (`legal_hold`);
    * `unreserved` - the next retention sweep removes some of it;
    * `lost` - some of it is gone, by retention (`expired`) or by an operator's purge (`purged`).

  The worst of a range's unread segments is the one shown. A range whose segments all expired is not reported
  as lost, an ancestor or the reader's own: nothing in the control plane tells one whose records expired unread
  from one the group had finished. So a group of a quiet topic that lost everything it had left shows
  `reserved` and nothing behind. Its own range shows `lost` once the next segment opens there; an ancestor never
  gets another, so a loss in one that emptied is never shown. A purge is told apart from the range's logical
  start, so it shows as `lost` with no segment left too. The active
  segment counts in neither the bytes nor the headroom, since its size is not known until it seals.

  The records are `null` while the node that leads the range did not say where it ends, and an estimate when some
  of them are in a range that split, whose records the range shares with its siblings
  (`Malachi.Retention.ConsumerMarks.unread_records/3`). A range the group has not committed in since a split has no
  row: the row of the range that split keeps what is left there until the group commits in a range after it.

  `time_lag_ms` is there only when it was asked for, since it takes a read of stored records: how long ago, by the
  producer's clock, the first unread record was produced. It is `null` when there is none (zero records behind),
  and also when it could not be read in time. Whoever may see the group sees it, although the record routes
  take the editor role and leave an audit event: it is a time, and never a key or a value.
  """

  alias Malachi.Cluster.Retention
  alias Malachi.Console.Fanout
  alias Malachi.Consumer.Lag
  alias Malachi.Metadata
  alias Malachi.Position
  alias Malachi.RangeHistory
  alias Malachi.Retention.ConsumerMarks
  alias Malachi.Text

  @typedoc "What the view is built from: the coordinators' groups by node, and the metadata."
  @type gathered :: %{fanout: Fanout.result(), metadata: Metadata.t()}

  @typedoc "How close a range's reader is to losing what it has not read, and why when that is known."
  @type headroom :: %{
          state: :reserved | :extended | :unreserved | :lost,
          reason: :pin | :legal_hold | :expired | :purged | nil
        }

  @typedoc """
  How far behind a range's reader is, in records and in sealed bytes, when the first record it has not read was
  produced (epoch ms, `nil` when that was not read), and its headroom (`nil` when no policies say what it is).
  """
  @type standing :: %{
          records: ConsumerMarks.records() | :unknown,
          sealed_bytes: non_neg_integer(),
          first_unread_at: integer() | nil,
          headroom: headroom() | nil
        }

  @typedoc "What the retention sweep would do with the segments its rules pick (`Malachi.Cluster.Retention.fates/6`)."
  @type fates :: %{Metadata.segment_id() => Retention.fate()}

  @doc """
  Every group either source knows, as `{group, topic}` order sorts them, each with its coordinator's view
  when one holds it. Where two coordinators hold the same group (a leadership change in flight), the one
  with the higher generation is the current one.
  """
  @spec groups(gathered()) :: [map()]
  def groups(%{fanout: fanout, metadata: metadata}) do
    coordinated = coordinated(fanout)
    committed = Map.keys(metadata.committed_offsets)

    (Map.keys(coordinated) ++ committed)
    |> Enum.uniq()
    |> Enum.sort()
    |> Enum.map(fn {group, topic} = key ->
      %{
        group: group,
        topic: topic,
        coordinator: Map.get(coordinated, key),
        positions: Metadata.committed_offsets(metadata, group, topic),
        epoch: Metadata.group_fence(metadata, group, topic).epoch,
        last_commit_at: Map.get(Metadata.group_fence(metadata, group, topic), :last_commit_at)
      }
    end)
  end

  @doc """
  The `t:standing/0` of each range `group` (a row of `groups/1`) committed a position in, from the metadata, the
  `fates` of the topic's segments (`nil` when the policies they come from could not be read) and the group's `lag`.
  A range the topic no longer has gets none.
  """
  @spec standings(map(), Metadata.t() | segments_view(), fates() | nil, Lag.group_lag()) ::
          %{Metadata.range_id() => standing()}
  def standings(%{topic: topic} = group, %Metadata{} = metadata, fates, lag),
    do: standings(group, segments_view(metadata, topic), fates, lag)

  def standings(%{positions: positions}, %{ranges: ranges, view: view} = segments, fates, lag) do
    for range <- ranges, is_map_key(positions, range.id), into: %{} do
      marks = ConsumerMarks.marks(%{view | readers: [range]}, positions, :lineage)
      unread = ConsumerMarks.unread(view, marks)

      {range.id,
       %{
         records: Map.get(lag.records, range.id, :unknown),
         sealed_bytes: ConsumerMarks.total_bytes(unread),
         first_unread_at: Map.get(lag.times, range.id),
         headroom:
           fates && (lost(range, marks, view.starts, segments.firsts, segments.ttl_spans) || headroom(unread, fates))
       }}
    end
  end

  @typedoc "What `standings/4` reads of a topic's segments, the same for each of its groups."
  @type segments_view :: %{
          ranges: [Metadata.range_meta()],
          view: ConsumerMarks.view(),
          firsts: %{Metadata.range_id() => non_neg_integer()},
          ttl_spans: %{Metadata.range_id() => Metadata.ttl_span()}
        }

  @doc "The `t:segments_view/0` of `topic`, to work out several of its groups from one pass over its segments."
  @spec segments_view(Metadata.t(), Metadata.topic_name()) :: segments_view()
  def segments_view(metadata, topic) do
    ranges = Metadata.ranges_of_topic(metadata, topic)
    segments = Map.new(ranges, &{&1.id, Metadata.segments_of_range(metadata, &1.id)})
    sealed = Map.new(segments, fn {id, all} -> {id, Enum.filter(all, &(&1.state == :sealed))} end)

    # Once per range: after many splits every reader shares the same long ancestors.
    firsts = for {id, [_ | _] = all} <- segments, into: %{}, do: {id, all |> Enum.map(& &1.start_offset) |> Enum.min()}

    ttl_spans = for range <- ranges, span = Metadata.ttl_span(range), into: %{}, do: {range.id, span}

    %{ranges: ranges, view: ConsumerMarks.view(ranges, sealed), firsts: firsts, ttl_spans: ttl_spans}
  end

  # Whether records the reader still needs of some source are gone: below the range's logical start, or below
  # the first offset the range has left (`firsts`, without an entry for a range with no segment), unless they went
  # because of their TTL (`ttl_spans`).
  defp lost(range, marks, starts, firsts, ttl_spans) do
    Enum.find_value(RangeHistory.sources(range), fn source_id ->
      mark = Map.get(marks, source_id)

      cond do
        mark == nil -> nil
        mark < Map.get(starts, source_id, 0) -> %{state: :lost, reason: :purged}
        ttl_covers?(Map.get(ttl_spans, source_id), mark, Map.get(firsts, source_id, 0)) -> nil
        mark < Map.get(firsts, source_id, 0) -> %{state: :lost, reason: :expired}
        true -> nil
      end
    end)
  end

  # Messages removed after their TTL are not data the reader lost: it would not have been given them.
  defp ttl_covers?({from, to}, mark, first), do: from <= mark and first <= to
  defp ttl_covers?(nil, _mark, _first), do: false

  defp headroom(unread, fates) do
    met = for {_range_id, segments} <- unread, {segment, _bytes} <- segments, uniq: true, do: Map.get(fates, segment.id)

    cond do
      :expires in met -> %{state: :unreserved, reason: nil}
      :pinned in met -> %{state: :extended, reason: :pin}
      :held in met -> %{state: :extended, reason: :legal_hold}
      true -> %{state: :reserved, reason: nil}
    end
  end

  defp coordinated(%{answers: answers}) do
    answers
    |> Enum.flat_map(fn {node, %{groups: groups}} -> Enum.map(groups, &Map.put(&1, :node, node)) end)
    |> Enum.group_by(&{&1.group, &1.topic})
    |> Map.new(fn {key, held} -> {key, Enum.max_by(held, &(&1.generation || -1))} end)
  end

  @doc "How many coordinators did not answer across the nodes that did."
  @spec unanswered_coordinators(Fanout.result()) :: non_neg_integer()
  def unanswered_coordinators(%{answers: answers}),
    do: answers |> Enum.map(fn {_node, %{unanswered: n}} -> n end) |> Enum.sum()

  @doc "A group as a listing row."
  @spec render_summary(map()) :: map()
  def render_summary(%{group: group, topic: topic, coordinator: coordinator, positions: positions, epoch: epoch}) do
    %{
      "group" => to_text(group),
      "topic" => topic,
      "coordinator" => coordinator && Atom.to_string(coordinator.node),
      "generation" => coordinator && coordinator.generation,
      "members" => if(coordinator, do: length(coordinator.members), else: 0),
      "committed_ranges" => map_size(positions),
      "epoch" => epoch
    }
  end

  @doc """
  A group in full at `now_ms`: how long ago it last committed on any range (`null` if it never did, or only
  before that was recorded), its members and their ranges, and the committed position of each range with its
  entry of `standings` (`standings/4`; `null` for a range without one). `time_lag?` says whether the time lag was
  asked for, and so whether the positions carry it.
  """
  @spec render_detail(map(), %{Metadata.range_id() => standing()}, non_neg_integer(), boolean()) :: map()
  def render_detail(%{coordinator: coordinator, positions: positions} = group, standings, now_ms, time_lag? \\ false) do
    group
    |> render_summary()
    |> Map.merge(%{
      # the commit's time is the control plane leader's clock and this one is this node's
      "last_commit_age_ms" => group.last_commit_at && max(0, now_ms - group.last_commit_at),
      "members" => if(coordinator, do: Enum.map(coordinator.members, &render_member/1), else: []),
      "positions" =>
        positions
        |> Enum.map(fn {{_topic, range} = range_id, position} ->
          standing = Map.get(standings, range_id)

          range_id
          |> render_position(range, position)
          |> Map.merge(render_standing(standing))
          |> Map.merge(if(time_lag?, do: %{"time_lag_ms" => time_lag_ms(standing, now_ms)}, else: %{}))
        end)
        |> Enum.sort_by(& &1["range"])
    })
  end

  defp render_member(%{member: member, idle_ms: idle_ms, ranges: ranges}) do
    %{"member" => to_text(member), "idle_ms" => idle_ms, "ranges" => Enum.map(ranges, &range_seq/1)}
  end

  defp render_position(range_id, range, position) do
    decoded =
      case position do
        :start ->
          %{"at" => "start", "source_index" => nil, "source_offset" => nil, "cursor" => nil}

        {index, offset} ->
          %{
            "at" => "position",
            "source_index" => index,
            "source_offset" => offset,
            "cursor" => range_id |> Position.encode(position) |> Base.url_encode64(padding: false)
          }
      end

    Map.put(decoded, "range", range)
  end

  defp render_standing(nil), do: %{"behind" => nil, "headroom" => nil}

  defp render_standing(%{records: records, sealed_bytes: bytes, headroom: headroom}) do
    %{
      "behind" => %{
        "records" => if(records != :unknown, do: %{"count" => records.count, "estimate" => records.estimate}),
        # the control plane holds no size per record, so a segment read in part counts in proportion
        "sealed_bytes" => %{"count" => bytes, "estimate" => true}
      },
      "headroom" =>
        headroom &&
          %{"state" => Atom.to_string(headroom.state), "reason" => headroom.reason && Atom.to_string(headroom.reason)}
    }
  end

  # The time was read a few seconds ago at most, and the group may have caught up since.
  defp time_lag_ms(%{first_unread_at: at, records: records}, now_ms) when is_integer(at) do
    if not match?(%{count: 0}, records), do: max(0, now_ms - at)
  end

  defp time_lag_ms(_none_or_not_read, _now_ms), do: nil

  defp range_seq({_topic, seq}) when is_integer(seq), do: seq
  defp range_seq(other), do: to_text(other)

  # A group that committed under a name no join takes now keeps its row: the bytes that are not text are
  # replaced, since a JSON body cannot carry them.
  defp to_text(value) when is_binary(value), do: Text.printable(value)
  defp to_text(value) when is_atom(value), do: Atom.to_string(value)
  defp to_text(value), do: inspect(value)
end
