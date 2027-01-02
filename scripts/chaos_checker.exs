# Jepsen-style acked-durability checker for the chaos certification harness.
#
# produce mode: reads the cluster's state from the first host that answers (the cluster must serve the
# stream keys), creates the topic, and produces sequential values c-1, c-2, ... at a steady rate for the
# whole window, on a producer stream per range opened where the routes say, with a few appends in flight,
# RESENDING every value whose append failed or was in flight on a dropped connection (chaos is happening
# on purpose). A value is appended to the acked file ONLY when the cluster acknowledged it, so the file is
# the exact set of writes the cluster acknowledged.
#
# verify mode: reads the whole topic, range by range with `fetch_range` from the start of each range's
# history, and asserts every acked value is present. The invariant under test: an acknowledged write
# survives any single-node kill, partition, or stall (rf=3 quorum durability). Exit 0 on success, 1 with a
# summary of missing values otherwise.
#
# Reading is deliberately patient, and separates two things a naive scan conflates:
#
#   * an acknowledged write that is GONE (the durability failure this drill exists to catch), and
#   * an acknowledged write not YET VISIBLE where the range is read.
#
# The second is not a bug: a range read right after a failover is read where its new segment is led, and
# what that node makes visible can trail what the cluster acknowledged for a moment (issue #75 is that
# window mistaken for loss). So an empty page only ends the scan after pages keep coming back empty for
# `@drain_settle_ms` and every range has answered one in that stretch, and a missing set is re-read for
# `@revisit_ms` before any verdict, with the outcome naming which of the two it was.
#
# There is a third thing, and it is neither of those: an acknowledged write that EXISTS on disk but
# cannot be reached through the API. Two segments owning the same offsets (a sealed segment whose log
# kept growing under a stale primary, and the next segment starting where the seal said the first one
# ended) make a scan deliver one owner's records for those offsets and hand out a position past the
# other's. Re-reading never helps: every pass returns the same pages, so the revisit would spend its
# whole budget and report inconclusive, wording that says the opposite of what happened. That case
# has a signature a lag cannot produce, a contiguous block of missing values strictly between two
# consecutive pages of a range in a scan that reached the end, and it is measured twice, by two reads
# that both reached the end, before it is called: see `confirmed_boundary/3`.
#
# So verify ends in one of these, and the line it prints names which:
#
#   VERIFY OK            every acknowledged value was read (possibly after waiting out a lag).
#   VERIFY INCONCLUSIVE  the scan was cut short by its ceiling, so unread values are unread, not lost.
#   VERIFY FAILED ... unreachable
#                        a settled scan skipped a block at a page boundary and a second read that
#                        also reached the end skipped the same one: the values are behind the API,
#                        not behind a clock.
#   VERIFY FAILED, missing ...
#                        a settled re-read within the budget still could not find them, and no page
#                        boundary explains it: the values are gone.
#
# topology mode: queries the dashboard's /topic drill-down and prints one SEGMENT line per segment
# with its range/seq (which name the on-disk directory), state, primary, replica set and, for a segment sealed
# with a loss, the stretches it declared lost (lost=from:count:bound,...). The
# storage-chaos harness uses it to pick a FOLLOWER copy to damage: primary damage is seal-on-failure
# territory (a separate roadmap item), while follower copies must self-repair.
#
# Usage (run inside the cluster network or anywhere that reaches the hosts):
#   mix run --no-start scripts/chaos_checker.exs produce  host1,host2,host3 topic duration_s acked_file
#   mix run --no-start scripts/chaos_checker.exs verify   host1,host2,host3 topic acked_file [allow=<file>]
#   mix run --no-start scripts/chaos_checker.exs topology host1,host2,host3 topic
#   mix run --no-start scripts/chaos_checker.exs records  copy_dir out_file
#   mix run --no-start scripts/chaos_checker.exs lost     records_file copy_dir from:count:bound,... lost_values_out
#   mix run --no-start scripts/chaos_checker.exs copies   host1,host2,host3 topic attempts interval_ms \
#     [segment=<dir>] node1=/path/to/its/log/root node2=... node3=...
#   elixir --sname chaoschk --cookie <cookie> -S mix run --no-start scripts/chaos_checker.exs control-plane \
#     malachi@malachi1,malachi@malachi2,malachi@malachi3 [--project all|topics] [--attempts N] [--interval-ms N]
#
# control-plane mode: reads every `ra` group on every node over Erlang distribution and compares the members of
# each group at equal applied indexes, so a control plane whose replicas diverged fails even with every node
# healthy. See `ChaosChecker.ControlPlane`.
#
# retention modes (ChaosChecker.Retention): what scripts/docker-retention-chaos.sh asks. `verify-retention` and
# `follow-retention` read over the wire like any client; the rest run in a VM of the cluster's distribution, as
# control-plane does, and load scripts/retention_seam.exs into the nodes they ask.
#   ... verify-retention <nodes> <hosts> <topic> <acked_file> <max_age_ms> <margin_ms> <held_at_ms> <min_due>
#   ... follow-retention <hosts> <topic> <acked_file> <stop_file> <max_stall_ms>
#   ... slow-group       <hosts> <topic> <group> <acked_file> <stop_file> <behind_ms>
#   ... watch-retention  <nodes> <topic>,... <history_file> <stop_file>
#   ... history          <history_file> <topic> <max_age_ms> <overdue_ms> <hole_allowed_ms>
#   ... orphans          <nodes> <topic>,... none|some <budget_ms>
#   ... seam-arm         <nodes> <topic> before_control_plane|before_replicas <budget_ms>
#   ... seam-release     <nodes>
#   ... open-head        <nodes> <topic>
#   ... moved-by         <nodes> <vnode_count> <topic>,...
#   ... clocks           <nodes>
#   ... counters         <nodes>
#   ... create-topics    <hosts> <topic>,...
# `produce ... <acked_file> sent` writes the epoch millisecond each value was sent at after it, for the age arithmetic.
#
# records and lost modes: the single-copy phase of the storage drill. `records` writes what a copy serves, one
# `offset value` line each, read without writing to the copy; `lost` compares a copy with what `records` wrote
# before its tail rotted, given the stretches its seal declared lost, and writes the values held inside them,
# which `verify ... allow=<file>` then does not require. See `ChaosChecker.Lost`.
#
# copies mode: reads every copy of every <topic>-r<R>-s<S> segment directory under each node's log root
# (the drill mounts the per-node data volumes read-only) and prints, per segment and per node, what the
# copy holds, then one verdict per segment naming the nodes that disagree. See `ChaosChecker.Copies`.

defmodule ChaosChecker.Copies do
  @moduledoc """
  What each node holds for a segment, and whether the copies agree (issue #152).

  Comparing whole files is not the question the log model answers. A copy's file layout depends on how
  that copy came to exist: a produce roll fences only the primary, so only the primary's store trims its
  preallocated tail; a restart re-preallocates an unmarked last file; and each node rolls its internal
  files at its own sync points. Two copies holding the same records can therefore differ as files. What
  the model does promise is the records, so a copy is summarized by:

    * `records` and `bytes`: what `Malachi.Storage.ElixirStore.verify/3` accepts as valid, per file;
    * `digest`: the md5 of every record's offset and wire encoding, in offset order, which is the same for
      two copies holding the same records however their files and, in the batch format, their batches are
      cut;
    * `trailing`: non-zero bytes past a file's valid end, which no writer leaves there;
    * `files`: each file's base offset, size and whole-file md5, so a report still shows the raw layout.

  The verdict is `:identical` or `:benign` (same records, different files) for copies that agree, and
  one named failure otherwise. Reading is separate from classifying so the rule is testable without a
  cluster.
  """

  alias Malachi.Log
  alias Malachi.Log.Frames
  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore

  @chunk_bytes 65_536
  @short_md5 12
  # Where a file's first record offset sits: past the frame header (magic, payload length, CRC) at the head
  # of the payload, per `Malachi.Log.Record`. Read only once `verify/3` has accepted that frame, CRC included.

  @passing [:identical, :benign]

  @typedoc "Whether a copy could be read, and what was wrong when it could not."
  @type status :: :ok | :missing | :empty | {:damaged, map()}

  @typedoc "One node's copy of one segment directory."
  @type copy :: %{
          status: status(),
          marker?: boolean(),
          files: [map()],
          records: non_neg_integer(),
          bytes: non_neg_integer(),
          digest: String.t() | nil,
          trailing: non_neg_integer()
        }

  @typedoc """
  What the control plane says about a segment: its state and length, `:absent` when the topology does not
  list it, or `:unavailable` when the topology could not be read on that try. Copies are still compared with
  each other under `:unavailable`, since that is the diagnosis, but nothing checked against a sealed length
  can be certified, so such a report never passes (`passed?/1`); a later try reads the topology again.
  """
  @type control :: %{state: String.t(), length: non_neg_integer()} | :absent | :unavailable

  @type verdict ::
          :identical
          | :benign
          | :damaged
          | :trailing_garbage
          | :missing
          | :empty
          | :extra
          | :ahead
          | :behind
          | :record_count_split
          | :length_mismatch
          | :content

  @doc "Whether `verdict` means the copies agree on their records."
  @spec passing?(verdict()) :: boolean()
  def passing?(verdict), do: verdict in @passing

  @doc """
  Whether a survey `report` certifies the copies: it covers at least one segment, the control plane's view
  of every segment was read, and every segment's copies agree.

  An empty report compared nothing, which is what a log root read from the wrong path looks like. A report
  without the control plane compared the copies only with each other, so every copy carrying the same
  record past a sealed end would agree, which is the divergence a sealed length exists to catch. Neither
  passes: a check that could not check must not read as one that found nothing wrong.
  """
  @spec passed?([map()]) :: boolean()
  def passed?([]), do: false
  def passed?(report), do: Enum.all?(report, &(passing?(&1.verdict) and &1.control != :unavailable))

  @doc """
  Checks the `{node, log_root}` list a comparison is asked to run over. Fewer than two nodes compare
  nothing, since a lone copy agrees with itself; a repeated node name would silently merge two roots into
  one copy; and one root under two names would read one physical copy twice and call it two replicas that
  agree. All three would pass without checking anything, so all three are refused. Roots are compared
  expanded, so a trailing slash or a `..` cannot make one directory look like two.
  """
  @spec validate_nodes([{String.t(), Path.t()}]) :: :ok | {:error, String.t()}
  def validate_nodes(nodes) do
    names = Enum.map(nodes, &elem(&1, 0))
    roots = Enum.map(nodes, fn {_node, root} -> Path.expand(root) end)

    cond do
      length(nodes) < 2 -> {:error, "copies needs at least two <node>=<log root> arguments, got #{length(nodes)}"}
      length(Enum.uniq(names)) != length(names) -> {:error, "copies got a node name twice: #{Enum.join(names, ",")}"}
      length(Enum.uniq(roots)) != length(roots) -> {:error, "copies got a log root twice: #{Enum.join(roots, ",")}"}
      true -> :ok
    end
  end

  @doc """
  Reads one node's copy of one segment directory, without writing anything.

  An absent directory is `:missing`, one with no `.log` is `:empty`, and anything `verify/3` refuses (or a
  directory or file that cannot be read) is `{:damaged, details}`, keeping the files read up to that point.

  The files must also chain: each one is named for the offset its first record carries, and starts where
  the previous one ended. `verify/3` checks every file on its own, so without this a file renamed to
  another base offset, a file missing from the middle, or two files covering the same offsets would still
  add up to the same records and the same digest as an intact copy. Such a copy is `{:damaged, details}`
  too, with the reason `:misplaced` or `:discontiguous`.
  """
  @spec read_copy(Path.t()) :: copy()
  def read_copy(dir) do
    marker? = File.exists?(Log.seal_marker_path(dir))
    blank = %{status: :ok, marker?: marker?, files: [], records: 0, bytes: 0, digest: nil, trailing: 0}

    if File.exists?(dir), do: read_present(dir, blank), else: %{blank | status: :missing}
  end

  # A path that exists and is not a directory cannot be listed, and it is damage: `SegmentFiles.list/1` reads
  # it as holding no segment, which is right for a log and wrong for a copy the checker was told is there.
  defp read_present(dir, blank) do
    case File.stat(dir) do
      {:ok, %{type: :directory}} -> list_present(dir, blank)
      {:ok, _not_a_directory} -> %{blank | status: {:damaged, %{reason: :enotdir, file: dir}}}
      {:error, reason} -> %{blank | status: {:damaged, %{reason: reason, file: dir}}}
    end
  end

  defp list_present(dir, blank) do
    case SegmentFiles.list(dir) do
      {:ok, offsets} ->
        offsets
        |> Enum.reduce_while({blank, :crypto.hash_init(:md5), nil}, &read_file(dir, &1, &2))
        |> finish_copy()

      {:error, reason} ->
        %{blank | status: {:damaged, %{reason: reason, file: dir}}}
    end
  end

  defp finish_copy({%{status: :ok, files: []} = copy, _content, _next}), do: %{copy | status: :empty}

  defp finish_copy({copy, content, _next}) do
    %{copy | files: Enum.reverse(copy.files), digest: hex(:crypto.hash_final(content))}
  end

  # One pass per file: the whole-file md5, the valid prefix into the running content digest, and a count
  # of the non-zero bytes past the valid end. `verify/3` runs first because the valid end comes from it.
  # `next` is where this file has to start, given the files before it (`nil` for the first).
  defp read_file(dir, base_offset, {copy, content, next}) do
    path = SegmentFiles.log_path(dir, base_offset)

    with :ok <- chained(base_offset, next, path),
         {:ok, %{records: records, bytes: valid}} <- verified(dir, base_offset, path),
         {:ok, size, md5, trailing} <- hash_file(path, valid),
         {:ok, content} <- hash_records(dir, base_offset, records, content) do
      file = %{base_offset: base_offset, size: size, md5: md5, records: records, valid: valid}

      {:cont,
       {%{
          copy
          | files: [file | copy.files],
            records: copy.records + records,
            bytes: copy.bytes + valid,
            trailing: copy.trailing + trailing
        }, content, base_offset + records}}
    else
      {:error, details} -> {:halt, {damaged(copy, damage_details(details, path)), content, next}}
    end
  end

  defp chained(_base_offset, nil, _path), do: :ok
  defp chained(base_offset, base_offset, _path), do: :ok

  defp chained(base_offset, next, path),
    do: {:error, %{reason: :discontiguous, file: path, expected: next, found: base_offset}}

  # The store checks that a file's first frame starts at the offset its name says (`ElixirStore.verify/3`), and
  # answers a file that does not as damage at byte 0. That is a file named for another offset, and it is
  # reported as one, with where it says it starts, since that tells a renamed file from a rotted one.
  defp verified(dir, base_offset, path) do
    case ElixirStore.verify(dir, segment_id(base_offset), base_offset: base_offset) do
      {:error, %{reason: :bad_offset, position: 0}} -> misplaced(path, base_offset)
      other -> other
    end
  end

  defp misplaced(path, base_offset) do
    case File.open(path, [:read, :raw, :binary], &:file.pread(&1, 0, 32)) do
      {:ok, {:ok, head}} ->
        {:error, %{reason: :misplaced, file: path, expected: base_offset, found: Frames.first_offset(head)}}

      {:ok, :eof} ->
        {:error, %{reason: :misplaced, file: path, expected: base_offset, found: nil}}

      {:ok, {:error, reason}} ->
        {:error, reason}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp damaged(copy, details), do: %{copy | status: {:damaged, details}}

  defp damage_details(details, _path) when is_map(details), do: details
  defp damage_details(reason, path), do: %{reason: reason, file: path}

  defp hash_file(path, valid) do
    case File.open(path, [:read, :raw, :binary], &hash_chunks(&1, 0, valid, :crypto.hash_init(:md5), 0)) do
      {:ok, {:ok, _size, _md5, _trailing} = hashed} -> hashed
      {:ok, {:error, _reason} = error} -> error
      {:error, _reason} = error -> error
    end
  end

  defp hash_chunks(fd, position, valid, whole, trailing) do
    case :file.read(fd, @chunk_bytes) do
      {:ok, chunk} ->
        in_prefix = chunk |> byte_size() |> min(max(valid - position, 0))
        <<_prefix::binary-size(in_prefix), past_valid::binary>> = chunk

        hash_chunks(
          fd,
          position + byte_size(chunk),
          valid,
          :crypto.hash_update(whole, chunk),
          trailing + non_zero_bytes(past_valid)
        )

      :eof ->
        {:ok, position, hex(:crypto.hash_final(whole)), trailing}

      {:error, _reason} = error ->
        error
    end
  end

  # The content digest is over the records, not the bytes that store them: each record's offset and its wire
  # encoding (`Malachi.Wire.encode_record/1`), file after file. Copies of one segment in the batch format can
  # hold the same records in batches cut at different places (a catch-up copies in its own steps), and every
  # copy is compared by what it holds, so the digest is independent of the format, the batches and the files.
  defp hash_records(dir, base_offset, records, content) do
    opts = [base_offset: base_offset, record_count: records]

    with {:ok, handle} <- ElixirStore.open_read(dir, segment_id(base_offset), opts) do
      try do
        hash_from(handle, base_offset, base_offset + records, content)
      after
        ElixirStore.close(handle)
      end
    end
  end

  defp hash_from(_handle, offset, end_offset, content) when offset >= end_offset, do: {:ok, content}

  defp hash_from(handle, offset, end_offset, content) do
    case ElixirStore.read(handle, offset, min(1_000, end_offset - offset)) do
      {:ok, [_ | _] = page} ->
        content =
          Enum.reduce(page, content, fn record, acc ->
            :crypto.hash_update(acc, <<record.offset::64, Malachi.Wire.encode_record(record)::binary>>)
          end)

        hash_from(handle, List.last(page).offset + 1, end_offset, content)

      {:ok, []} ->
        {:error, %{reason: :short_read, expected: end_offset, found: offset}}

      :eof ->
        {:error, %{reason: :short_read, expected: end_offset, found: offset}}

      {:error, _reason} = error ->
        error
    end
  end

  defp non_zero_bytes(binary) do
    for <<byte <- binary>>, byte != 0, reduce: 0 do
      count -> count + 1
    end
  end

  defp segment_id(base_offset), do: SegmentFiles.id(base_offset)

  defp hex(binary), do: Base.encode16(binary, case: :lower)

  @doc """
  The verdict for one segment, from each node's copy and what the control plane says about it, with the
  nodes that disagree.

  Failures are checked in order of how much they explain: a copy that cannot be read, or holds bytes no
  writer leaves, makes every comparison below it meaningless. Among copies that do read, the nodes named
  are the minority: the ones whose value differs from what most nodes hold, or every node on a tie.
  """
  @spec classify(%{String.t() => copy()}, control()) :: {verdict(), [String.t()]}
  def classify(copies, control) do
    cond do
      (nodes = nodes_where(copies, &match?({:damaged, _}, &1.status))) != [] -> {:damaged, nodes}
      (nodes = nodes_where(copies, &(&1.trailing > 0))) != [] -> {:trailing_garbage, nodes}
      (nodes = nodes_where(copies, &(&1.status == :missing))) != [] -> missing_verdict(copies, nodes, control)
      (nodes = partly_empty(copies)) != [] -> {:empty, nodes}
      control == :absent -> {:extra, Enum.sort(Map.keys(copies))}
      (nodes = minority(copies, & &1.records)) != [] -> record_count_verdict(copies, nodes, control)
      (nodes = off_sealed_length(copies, control)) != [] -> {:length_mismatch, nodes}
      (nodes = minority(copies, & &1.digest)) != [] -> {:content, nodes}
      (nodes = minority(copies, &layout/1)) != [] -> {:benign, nodes}
      true -> {:identical, []}
    end
  end

  defp nodes_where(copies, predicate), do: for({node, copy} <- copies, predicate.(copy), do: node) |> Enum.sort()

  # A segment with no record on any node, which the control plane does not say holds any, has nothing a copy
  # could be missing: a replica that never received a push for it never created the directory. Seen on the
  # drill (issue #152) for a segment sealed at length 0 while one of its replicas was restarting. A segment
  # missing everywhere is still missing, since there is nothing to say it was empty.
  defp missing_verdict(copies, missing, control) do
    blank_everywhere? = Enum.all?(copies, fn {_node, copy} -> copy.status in [:missing, :empty] end)

    if length(missing) < map_size(copies) and blank_everywhere? and not claims_records?(control),
      do: {:benign, missing},
      else: {:missing, missing}
  end

  defp claims_records?(%{length: length}), do: length > 0
  defp claims_records?(_control), do: false

  # Every copy empty is a segment nobody has written to yet, which agrees; only some empty is a copy that
  # lost what the others hold.
  defp partly_empty(copies) do
    empty = nodes_where(copies, &(&1.status == :empty))
    if length(empty) == map_size(copies), do: [], else: empty
  end

  # Which DIRECTION the named copies differ in, which the count comparison above deliberately does not
  # compute: `minority/2` groups on equality, so it names a copy that is ahead exactly as it names one
  # that is behind. The two are different defects. A copy behind the others is data this replica lost or
  # has not caught up on yet; a copy ahead of them is holding records its segment's seal excludes, which
  # is the only shape the drill ever caught (issue #175).
  #
  # With a sealed length from the control plane, that length decides BOTH which copies are named and
  # which way they differ. Peer agreement is the wrong reference when the odd copy out is the correct
  # one: two replicas short of the seal and one at it would otherwise report the right copy as ahead.
  # The named list cannot come back empty here, because this is only reached once the counts disagree
  # across nodes, and at most one of several distinct counts can equal the sealed length.
  defp record_count_verdict(copies, minority_nodes, control) do
    case control do
      %{state: "sealed", length: length} -> direction(copies, off_sealed_length(copies, control), length)
      _no_sealed_length -> peer_direction(copies, minority_nodes)
    end
  end

  # Without a sealed length, what the OTHER copies hold is the best reference there is, and only when
  # they agree on it. On a tie every node is named (`minority/2`), so there is nothing left to compare
  # against and no direction to name.
  defp peer_direction(copies, nodes) do
    copies
    |> Map.drop(nodes)
    |> Map.values()
    |> Enum.map(& &1.records)
    |> Enum.uniq()
    |> case do
      [records] -> direction(copies, nodes, records)
      _none_or_several -> {:record_count_split, nodes}
    end
  end

  defp direction(copies, nodes, reference) do
    counts = Enum.map(nodes, &copies[&1].records)

    cond do
      Enum.all?(counts, &(&1 > reference)) -> {:ahead, nodes}
      Enum.all?(counts, &(&1 < reference)) -> {:behind, nodes}
      # Named copies that differ in different directions at once: one direction would be a lie about
      # the other, which is the mistake the old single name made.
      true -> {:record_count_split, nodes}
    end
  end

  defp off_sealed_length(copies, %{state: "sealed", length: length}), do: nodes_where(copies, &(&1.records != length))
  defp off_sealed_length(_copies, _control), do: []

  defp layout(copy), do: Enum.map(copy.files, &{&1.base_offset, &1.size, &1.md5})

  defp minority(copies, key) do
    groups = Enum.group_by(copies, fn {_node, copy} -> key.(copy) end, fn {node, _copy} -> node end)

    case groups |> Map.values() |> Enum.sort_by(&(-length(&1))) do
      [_only] -> []
      [largest, next | _rest] when length(largest) == length(next) -> Enum.sort(Map.keys(copies))
      [largest | _rest] -> (Map.keys(copies) -- largest) |> Enum.sort()
    end
  end

  @doc """
  The control plane's view of each segment directory, keyed by directory name (`<topic>-r<R>-s<S>`), from
  the dashboard's topic drill-down. `ranges` of `nil` means the topology could not be read, and every
  segment is then `:unavailable`.
  """
  @spec controls([map()] | nil, String.t()) :: (String.t() -> control())
  def controls(nil, _topic), do: fn _dir -> :unavailable end

  def controls(ranges, topic) do
    known =
      for range <- ranges, segment <- range["segments"], into: %{} do
        {"#{topic}-r#{range["seq"]}-s#{segment["seq"]}", %{state: segment["state"], length: segment["length"]}}
      end

    &Map.get(known, &1, :absent)
  end

  @doc """
  Surveys every segment directory of `topic` found under any node's root (or only `filter`, when given)
  and classifies each. `nodes` is a list of `{node, log_root}`.
  """
  @spec survey([{String.t(), Path.t()}], String.t(), String.t() | nil, (String.t() -> control())) :: [map()]
  def survey(nodes, topic, filter, control_of) do
    nodes
    |> segment_dirs(topic, filter)
    |> Enum.map(fn dir ->
      copies = Map.new(nodes, fn {node, root} -> {node, read_copy(Path.join(root, dir))} end)
      control = control_of.(dir)
      {verdict, disagreeing} = classify(copies, control)
      %{segment: dir, control: control, copies: copies, verdict: verdict, nodes: disagreeing}
    end)
  end

  # A filter names one directory whether or not any node holds it: a segment deleted everywhere is still
  # an answer (every copy missing), where an empty survey would read as nothing to compare.
  defp segment_dirs(_nodes, _topic, filter) when is_binary(filter), do: [filter]

  defp segment_dirs(nodes, topic, nil) do
    pattern = ~r/\A#{Regex.escape(topic)}-r(\d+)-s(\d+)\z/

    nodes
    |> Enum.flat_map(fn {_node, root} ->
      case File.ls(root) do
        {:ok, names} -> names
        {:error, _reason} -> []
      end
    end)
    |> Enum.uniq()
    |> Enum.flat_map(fn name ->
      case Regex.run(pattern, name) do
        [_, range, seq] -> [{{String.to_integer(range), String.to_integer(seq)}, name}]
        nil -> []
      end
    end)
    |> Enum.sort()
    |> Enum.map(&elem(&1, 1))
  end

  @doc """
  Re-runs `check` until its report passes (`passed?/1`) or `attempts` runs out, sleeping `interval_ms` between tries,
  and returns the last report. A copy still being repaired converges within the window; one that does
  not is reported as it stood on the final try.
  """
  @spec settle((-> [map()]), pos_integer(), non_neg_integer(), (non_neg_integer() -> any())) :: [map()]
  def settle(check, attempts, interval_ms, sleep \\ &Process.sleep/1) do
    report = check.()

    if attempts <= 1 or passed?(report) do
      report
    else
      sleep.(interval_ms)
      settle(check, attempts - 1, interval_ms, sleep)
    end
  end

  @doc """
  The report as printed: one `COPY` line per node per segment, one `COPIES verdict=` line per segment,
  and a closing summary separating whole-file agreement from record agreement, and saying whether the
  control plane was read. A report with no segment says `none` throughout, rather than an agreement nobody
  measured.
  """
  @spec lines([map()]) :: [String.t()]
  def lines(report) do
    per_segment =
      Enum.flat_map(report, fn entry ->
        copy_lines =
          for {node, copy} <- Enum.sort(entry.copies) do
            "COPY segment=#{entry.segment} node=#{node} status=#{status_text(copy.status)} " <>
              "marker=#{if copy.marker?, do: "yes", else: "no"} records=#{copy.records} bytes=#{copy.bytes} " <>
              "digest=#{short(copy.digest)} trailing=#{copy.trailing} files=#{files_text(copy.files)}"
          end

        copy_lines ++
          [
            "COPIES verdict=#{entry.verdict} segment=#{entry.segment} control=#{control_text(entry.control)} " <>
              "nodes=#{nodes_text(entry.nodes)}"
          ]
      end)

    {whole_file, content, control} =
      cond do
        report == [] ->
          {"none", "none", "none"}

        Enum.any?(report, &(&1.control == :unavailable)) ->
          {agreement(report), records_agreement(report), "unavailable"}

        passed?(report) ->
          {agreement(report), "ok", "ok"}

        true ->
          {"differs", "differs", "ok"}
      end

    per_segment ++
      ["COPIES segments=#{length(report)} whole_file=#{whole_file} content=#{content} control=#{control}"]
  end

  defp agreement(report), do: if(Enum.all?(report, &(&1.verdict == :identical)), do: "ok", else: "differs")
  defp records_agreement(report), do: if(Enum.all?(report, &passing?(&1.verdict)), do: "ok", else: "differs")

  defp status_text({:damaged, details}), do: "damaged:#{details[:reason]}"
  defp status_text(status), do: Atom.to_string(status)

  defp control_text(%{state: state, length: length}), do: "#{state}:#{length}"
  defp control_text(control), do: Atom.to_string(control)

  defp nodes_text([]), do: "-"
  defp nodes_text(nodes), do: Enum.join(nodes, ",")

  defp files_text([]), do: "-"
  defp files_text(files), do: Enum.map_join(files, ",", &"#{&1.base_offset}:#{&1.size}:#{short(&1.md5)}")

  defp short(nil), do: "-"
  defp short(md5), do: binary_part(md5, 0, @short_md5)
end

defmodule ChaosChecker.Lost do
  @moduledoc """
  What the only copy of a segment held before its tail rotted, against what it serves once the segment was sealed
  with the rotted stretches declared lost.

  With one copy nothing can bring a lost record back, so what is certified is that only the declared offsets are
  gone: every offset the copy held outside the declared stretches is still there with the value it had, and nothing
  inside a stretch is served. The values the copy held inside the stretches are the acknowledged writes a full read
  of the topic may no longer find (`verify ... allow=<file>`).
  """

  alias Malachi.Log.SegmentFiles
  alias Malachi.Storage.ElixirStore

  @typedoc "A declared stretch: its first offset and how many offsets it covers."
  @type stretch :: {non_neg_integer(), pos_integer()}

  @typedoc "One record a copy serves: its offset and its value."
  @type held :: {non_neg_integer(), binary()}

  @doc """
  Every record the copy in `dir` serves, in offset order, read without writing to it: the drill mounts the node's
  volume read-only, and a recovery would trim or zero what it reads.
  """
  @spec records(Path.t()) :: {:ok, [held()]} | {:error, term()}
  def records(dir) do
    # `SegmentFiles.list/1` reads a path that is not a directory as a log with no files, which is right for a log
    # and wrong for a copy the drill was told is there.
    with {:ok, %{type: :directory}} <- File.stat(dir),
         {:ok, bases} <- SegmentFiles.list(dir) do
      bases
      |> Enum.zip(Enum.drop(bases, 1) ++ [nil])
      |> Enum.reduce_while({:ok, []}, fn {base, next}, {:ok, files} ->
        case file_records(dir, base, next) do
          {:ok, held} -> {:cont, {:ok, [held | files]}}
          {:error, _reason} = error -> {:halt, error}
        end
      end)
      |> case do
        {:ok, files} -> {:ok, files |> Enum.reverse() |> Enum.concat()}
        error -> error
      end
    else
      {:ok, %{type: type}} -> {:error, {:not_a_directory, type}}
      {:error, _reason} = error -> error
    end
  end

  # One file, up to where it ends (`ElixirStore.measure/3`, bounded by the next file's base), stepping over the
  # holes its manifest declares as any read does.
  defp file_records(dir, base, next) do
    id = SegmentFiles.id(base)
    limit = if next, do: [end_limit: next], else: []

    with {:ok, %{end_offset: end_offset}} <- ElixirStore.measure(dir, id, [base_offset: base] ++ limit),
         {:ok, handle} <- ElixirStore.open_read(dir, id, base_offset: base, record_count: end_offset - base) do
      try do
        read_from(handle, base, end_offset, [])
      after
        ElixirStore.close(handle)
      end
    end
  end

  defp read_from(_handle, offset, end_offset, held) when offset >= end_offset, do: {:ok, Enum.reverse(held)}

  defp read_from(handle, offset, end_offset, held) do
    case ElixirStore.read(handle, offset, 1_000) do
      {:ok, [_ | _] = page} ->
        held = Enum.reduce(page, held, &[{&1.offset, &1.value} | &2])
        read_from(handle, List.last(page).offset + 1, end_offset, held)

      {:ok, []} ->
        {:ok, Enum.reverse(held)}

      :eof ->
        {:ok, Enum.reverse(held)}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  `after_records` judged against `before`, given the declared stretches `lost`:

    * `undeclared`: offsets `before` held, outside every stretch, that `after_records` lacks;
    * `changed`: offsets both hold, with different values;
    * `served`: offsets `after_records` serves inside a stretch;
    * `lost_values`: the values `before` held inside the stretches.

        iex> ChaosChecker.Lost.compare([{0, "a"}, {1, "b"}, {2, "c"}], [{0, "a"}, {2, "c"}], [{1, 1}])
        %{undeclared: [], changed: [], served: [], lost_values: ["b"]}
  """
  @spec compare([held()], [held()], [stretch()]) :: %{
          undeclared: [non_neg_integer()],
          changed: [non_neg_integer()],
          served: [non_neg_integer()],
          lost_values: [binary()]
        }
  def compare(before, after_records, lost) do
    after_map = Map.new(after_records)
    lost? = fn offset -> Enum.any?(lost, fn {from, count} -> offset >= from and offset < from + count end) end

    %{
      undeclared: for({offset, _value} <- before, not lost?.(offset), not Map.has_key?(after_map, offset), do: offset),
      changed: for({offset, value} <- before, Map.has_key?(after_map, offset), after_map[offset] != value, do: offset),
      served: for({offset, _value} <- after_records, lost?.(offset), do: offset),
      lost_values: for({offset, value} <- before, lost?.(offset), do: value)
    }
  end

  @doc "Whether a comparison found nothing but the declared loss."
  @spec passed?(map()) :: boolean()
  def passed?(%{undeclared: [], changed: [], served: []}), do: true
  def passed?(_result), do: false

  @doc """
  The stretches of a `lost=` field of a SEGMENT line (`ChaosChecker.segment_lines/1`), `-` for none.

      iex> ChaosChecker.Lost.parse("2:1:exact,9:31:upper_bound")
      [{2, 1}, {9, 31}]
      iex> ChaosChecker.Lost.parse("-")
      []
  """
  @spec parse(String.t()) :: [stretch()]
  def parse("-"), do: []

  def parse(spec) do
    for item <- String.split(spec, ",", trim: true) do
      [from, count | _bound] = String.split(item, ":")
      {String.to_integer(from), String.to_integer(count)}
    end
  end

  @doc "The verdict line of a comparison, naming at most a few offsets of each kind it found."
  @spec lines(map(), [held()], String.t()) :: [String.t()]
  def lines(result, before, spec) do
    kept = length(before) - length(result.lost_values)

    if passed?(result) do
      ["LOST OK kept=#{kept} lost=#{length(result.lost_values)} declared=#{spec}"]
    else
      [
        "LOST FAILED declared=#{spec} undeclared=#{sample(result.undeclared)} changed=#{sample(result.changed)} " <>
          "served=#{sample(result.served)}"
      ]
    end
  end

  defp sample([]), do: "-"
  defp sample(offsets), do: "#{length(offsets)}:" <> Enum.map_join(Enum.take(offsets, 5), ",", &to_string/1)

  @doc "The records a `records` run wrote, one `offset value` line each."
  @spec read_file(Path.t()) :: [held()]
  def read_file(path) do
    for line <- path |> File.read!() |> String.split("\n", trim: true) do
      [offset, value] = String.split(line, " ", parts: 2)
      {String.to_integer(offset), value}
    end
  end
end

defmodule ChaosChecker.ControlPlane do
  @moduledoc """
  Whether every member holds the same control-plane state (issue #196).

  A cluster whose Raft groups diverged still reports three healthy nodes: in the failure #188 closed, a
  command applied by newer members and skipped by older ones leaves every member advancing its applied
  index with a different state, and no health check notices. So this reads, from each node, every `ra`
  group registered there, and compares the members of each group.

  ## What is compared, and when

  For each group, on each member, one `:ra.local_query/3` returns the applied index and the query's
  answer together, so the two describe the same moment. Members are compared only at equal indexes: a
  follower one entry behind holds a different state for a perfectly good reason, and that reading is
  retried rather than reported. At equal indexes a deterministic state machine holds the same state on
  every member, so any difference there is a divergence, reported at once.

  The query is built from stdlib functions only, never from Malachi code, because it runs inside the
  `ra` server of a node that may be on another build (`ra` applies it without a catch, see
  `Malachi.Cluster.RaCluster`). `ra` appends the state as the last argument:

    * `:all` - `{:erlang, :phash2, []}`, a digest of the whole state. Meaningful only between members on
      the same build, where the same state is the same term; the drill compares with it only when every
      node runs one image.
    * `:topics` - `{:maps, :with, [[:topics]]}`, the topic map alone, hashed here. The field both builds
      keep, so it stays comparable while a newer build carries fields the older one does not; a topic
      written by one member and not another is exactly the #188 divergence. Every machine's state is a
      struct, so on a group without topics it answers `%{}` everywhere.

  The effective machine version of each member is compared too, read from the counter
  `Malachi.Cluster.MachineVersion` reads. It is not part of the same atomic read, so a difference is
  retried rather than reported.

  Nothing about the cluster is a pass by default: an unreachable node, an unreadable member, a group
  running on some members only, and no group at all are all pending, and pending after the last attempt
  is a failure.
  """

  @timeout 5_000

  @typedoc "What one member answered for one group."
  @type member :: %{index: non_neg_integer(), digest: non_neg_integer(), version: non_neg_integer() | nil}

  @typedoc "One reading of every group on every node."
  @type reading :: %{
          unreachable: %{node() => term()},
          groups: %{atom() => %{node() => member() | :absent | {:error, term()}}}
        }

  @typedoc "What a reading says."
  @type verdict :: {:ok, pos_integer()} | {:wait, [String.t()]} | {:diverged, [String.t()]}

  @typedoc "An `:rpc.call/5`."
  @type rpc :: (node(), module(), atom(), [term()], timeout() -> term())

  @doc "The `ra` query MFA for a projection."
  @spec query(:all | :topics) :: {module(), atom(), [term()]}
  def query(:all), do: {:erlang, :phash2, []}
  def query(:topics), do: {:maps, :with, [[:topics]]}

  @doc """
  Reads every group registered on any of `nodes`, querying the members of each group concurrently so
  they are read as close together as the network allows.
  """
  @spec read([node()], :all | :topics, rpc()) :: reading()
  def read(nodes, projection, rpc \\ &:rpc.call/5) do
    listed = Map.new(nodes, &{&1, list_groups(&1, rpc)})
    unreachable = for {node, {:error, reason}} <- listed, into: %{}, do: {node, reason}
    reachable = Enum.reject(nodes, &Map.has_key?(unreachable, &1))

    groups =
      listed
      |> Enum.flat_map(fn
        {_node, {:ok, groups}} -> groups
        {_node, {:error, _reason}} -> []
      end)
      |> Enum.uniq()
      |> Enum.sort()

    %{
      unreachable: unreachable,
      groups: Map.new(groups, &{&1, read_group(&1, reachable, projection, rpc)})
    }
  end

  defp list_groups(node, rpc) do
    case rpc.(node, :ra_directory, :list_registered, [:default], @timeout) do
      registered when is_list(registered) -> {:ok, Enum.map(registered, fn {name, _uid} -> name end)}
      other -> {:error, other}
    end
  end

  defp read_group(group, nodes, projection, rpc) do
    nodes
    |> Task.async_stream(&{&1, read_member(group, &1, projection, rpc)}, timeout: :infinity)
    |> Map.new(fn {:ok, answer} -> answer end)
  end

  defp read_member(group, node, projection, rpc) do
    server = {group, node}

    case rpc.(node, :ra, :local_query, [server, query(projection), @timeout], @timeout + 1_000) do
      {:ok, {{index, _term}, answer}, _leader} ->
        %{index: index, digest: digest(projection, answer), version: version(server, rpc)}

      {:error, :noproc} ->
        :absent

      other ->
        {:error, other}
    end
  end

  defp digest(:all, digest), do: digest
  defp digest(:topics, topics), do: :erlang.phash2(topics)

  defp version({_group, node} = server, rpc) do
    case rpc.(node, :ra_counters, :counters, [server, [:effective_machine_version]], @timeout) do
      %{effective_machine_version: version} -> version
      _unknown -> nil
    end
  end

  @doc """
  What `reading` says: `{:ok, groups}` when every group agrees on every member, `{:diverged, reasons}`
  when some group holds different states at the same index (which wins over anything pending), and
  `{:wait, reasons}` for anything a later reading could still settle.
  """
  @spec verdict(reading()) :: verdict()
  def verdict(%{unreachable: unreachable, groups: groups}) do
    unreachable_reasons =
      for {node, reason} <- Enum.sort(unreachable), do: "node #{node} unreachable: #{inspect(reason)}"

    judged =
      for {group, members} <- Enum.sort(groups),
          not Enum.all?(members, fn {_node, member} -> member == :absent end),
          do: {group, judge(group, members)}

    diverged = for {_group, {:diverged, reason}} <- judged, do: reason
    pending = unreachable_reasons ++ for({_group, {:wait, reason}} <- judged, do: reason)

    cond do
      diverged != [] -> {:diverged, diverged}
      pending != [] -> {:wait, pending}
      judged == [] -> {:wait, ["no control-plane group is running on any node"]}
      true -> {:ok, length(judged)}
    end
  end

  defp judge(group, members) do
    members = Enum.sort(members)

    with :ok <- running(group, members),
         :ok <- readable(group, members),
         :ok <- same(group, members, :index, "indexes differ", :wait),
         :ok <- same(group, members, :digest, "index=#{index(members)} state differs", :diverged) do
      same(group, members, :version, "effective versions differ", :wait)
    end
  end

  # Called only once every member answered at one index.
  defp index([{_node, %{index: index}} | _members]), do: index

  defp running(group, members) do
    case for({node, :absent} <- members, do: node) do
      [] -> :ok
      nodes -> {:wait, "group=#{group} not running on #{Enum.join(nodes, ",")}"}
    end
  end

  defp readable(group, members) do
    case for({node, {:error, reason}} <- members, do: {node, reason}) do
      [] -> :ok
      [{node, reason} | _more] -> {:wait, "group=#{group} unreadable on #{node}: #{inspect(reason)}"}
    end
  end

  defp same(group, members, key, what, outcome) do
    if members |> Enum.map(fn {_node, member} -> Map.fetch!(member, key) end) |> Enum.uniq() |> length() == 1 do
      :ok
    else
      values = Enum.map_join(members, " ", fn {node, member} -> "#{node}=#{Map.fetch!(member, key)}" end)
      {outcome, "group=#{group} #{what}: #{values} outliers=#{Enum.join(outliers(members, key), ",")}"}
    end
  end

  # The members that disagree with the majority, so a failure names the replica to look at rather than
  # leaving the reader to compare numbers. With no value held by more than half, every member is named:
  # there is no majority to measure the others against.
  defp outliers(members, key) do
    frequencies = members |> Enum.map(fn {_node, member} -> Map.fetch!(member, key) end) |> Enum.frequencies()
    {common, count} = Enum.max_by(frequencies, fn {_value, count} -> count end)

    if count * 2 > length(members),
      do: for({node, member} <- members, Map.fetch!(member, key) != common, do: node),
      else: Enum.map(members, fn {node, _member} -> node end)
  end

  @doc """
  Re-reads until the verdict is converged or diverged, or `attempts` runs out, sleeping `interval_ms`
  between readings, and returns the last verdict.
  """
  @spec settle((-> verdict()), pos_integer(), non_neg_integer(), (non_neg_integer() -> any())) :: verdict()
  def settle(read, attempts, interval_ms, sleep \\ &Process.sleep/1) do
    case read.() do
      {:wait, _reasons} when attempts > 1 ->
        sleep.(interval_ms)
        settle(read, attempts - 1, interval_ms, sleep)

      verdict ->
        verdict
    end
  end

  @doc "Whether a verdict is a pass."
  @spec passed?(verdict()) :: boolean()
  def passed?({:ok, _groups}), do: true
  def passed?(_verdict), do: false

  @doc "The verdict as printed: one line per reason, then one closing line the drill greps."
  @spec lines(verdict(), :all | :topics) :: [String.t()]
  def lines({:ok, groups}, projection), do: ["CONTROL-PLANE OK groups=#{groups} projection=#{projection}"]

  def lines({:diverged, reasons}, projection),
    do: Enum.map(reasons, &"CONTROL-PLANE MISMATCH #{&1}") ++ ["CONTROL-PLANE DIVERGED projection=#{projection}"]

  def lines({:wait, reasons}, projection),
    do: Enum.map(reasons, &"CONTROL-PLANE PENDING #{&1}") ++ ["CONTROL-PLANE UNSETTLED projection=#{projection}"]

  @doc """
  Parses `<node>,<node>... [--project all|topics] [--attempts N] [--interval-ms N]`. Node names are
  turned into atoms, which is safe here: they come from the drill, not from a client.
  """
  @spec parse_args([String.t()]) :: {:ok, map()} | {:error, String.t()}
  def parse_args([nodes | options]) when nodes != "" do
    with {:ok, parsed} <- parse_options(options, %{projection: :all, attempts: 30, interval_ms: 2_000}) do
      {:ok, Map.put(parsed, :nodes, nodes |> String.split(",", trim: true) |> Enum.map(&String.to_atom/1))}
    end
  end

  def parse_args(_argv), do: {:error, "expected <node>,<node>... as the first argument"}

  defp parse_options([], parsed), do: {:ok, parsed}
  defp parse_options(["--project", "all" | rest], parsed), do: parse_options(rest, %{parsed | projection: :all})
  defp parse_options(["--project", "topics" | rest], parsed), do: parse_options(rest, %{parsed | projection: :topics})

  defp parse_options([flag, value | rest], parsed) when flag in ["--attempts", "--interval-ms"] do
    key = if flag == "--attempts", do: :attempts, else: :interval_ms
    minimum = if key == :attempts, do: 1, else: 0

    case Integer.parse(value) do
      {n, ""} when n >= minimum -> parse_options(rest, Map.put(parsed, key, n))
      _malformed -> {:error, "#{flag} expects an integer of at least #{minimum}, got: #{inspect(value)}"}
    end
  end

  defp parse_options([unknown | _rest], _parsed), do: {:error, "unknown or incomplete option: #{inspect(unknown)}"}
end

defmodule ChaosChecker.Retention do
  @moduledoc """
  What the retention drill (scripts/docker-retention-chaos.sh) asks of a cluster that is deleting data on purpose.

  "Every acknowledged record is readable", which `verify` checks, is false by design once retention runs. What holds
  instead is narrower, and each part has its own check here:

    * **What the policy still owes is readable** (`verify-retention`). A record is owed while it is younger than the
      policy's age, and its age is counted from no later than when it was sent, since a segment is sealed after every
      record in it was sent. The topic is put under a legal hold first, so nothing else expires while the scan runs and
      the verdict does not depend on how long that takes: a record young when the hold was placed is owed for as long
      as the hold stands.
    * **What the control plane lists is readable** (`verify-retention` too): under the same hold, every sealed segment
      listed before the scan is read at its full length, and every node holds its directory. This is what a delete the
      control plane refused must not touch, whatever the age of the records.
    * **No hole** (`history`): a segment that age removed while an older one of its range is still listed. Read from
      what the observer (`watch-retention`) saw listed each second, since a hole may be gone by the end of a phase.
    * **No orphan** (`orphans`): a segment directory on a node's disk whose segment the control plane does not list.
    * **No wedged reader** (`follow-retention`) and **no skipped group** (`slow-group`).

  Everything that needs the inside of a node is asked of scripts/retention_seam.exs, loaded into the node the first
  time it is needed and again after the node restarts.
  """

  alias Malachi.Loadtest.Client
  alias Malachi.Loadtest.Conn
  alias Malachi.Loadtest.Fetcher
  alias Malachi.Retention.Orphans
  alias Malachi.Storage.Layout
  alias Malachi.Wire

  @seam ChaosRetentionSeam
  @rpc_ms 20_000
  # Spelled out: the seam, which is where these atoms come from otherwise, is not loaded in this VM.
  @seam_points %{"before_control_plane" => :before_control_plane, "before_replicas" => :before_replicas}
  @poll_ms 1_000
  # Above the few readings an election can delay, and below the skew the drill gives a node.
  @off_clock_ms 10_000
  @arm_poll_ms 200
  # One reading of the topic, and how many of them a value or a segment gets to show up in.
  @scan_ms 60_000
  @scans 3
  # How long the reader that follows a topic reads before it looks at what was acknowledged meanwhile.
  @follow_ms 2_000
  # Between the two readings that compare a node's clocks with this machine's.
  @clock_gap_ms 2_000

  @typedoc "An `:rpc.call/5`."
  @type rpc :: (node(), module(), atom(), [term()], timeout() -> term())

  @typedoc "What a mode ends in: its exit status and what it prints."
  @type outcome :: {0 | 1 | 2, [String.t()]}

  # --- values and when they were sent ---

  @doc "A line of the acknowledged file with the value and the epoch millisecond it was sent at."
  @spec stamp_line({String.t(), integer()}) :: String.t()
  def stamp_line({value, sent_ms}), do: "#{value} #{sent_ms}"

  @doc "The `{value, sent_ms}` of such a file. A last line cut short by a run that was killed is left out."
  @spec stamps(String.t()) :: [{String.t(), integer()}]
  def stamps(text) do
    for line <- complete_lines(text), [value, sent] <- [String.split(line, " ")], do: {value, String.to_integer(sent)}
  end

  defp complete_lines(text), do: text |> String.split("\n") |> Enum.drop(-1)

  @doc """
  The values the policy still owed at `held_at_ms`, when the hold on their topic was in place: those sent less than
  `max_age_ms` before it, less `margin_ms` for the distance between the clocks involved.

      iex> ChaosChecker.Retention.owed([{"c-1", 1_000}, {"c-2", 9_000}], 12_000, 10_000, 500)
      MapSet.new(["c-2"])
  """
  @spec owed([{String.t(), integer()}], integer(), non_neg_integer(), non_neg_integer()) :: MapSet.t()
  def owed(stamps, held_at_ms, max_age_ms, margin_ms),
    do: for({value, sent_ms} <- stamps, sent_ms + max_age_ms - margin_ms > held_at_ms, into: MapSet.new(), do: value)

  # --- what is listed, against what is read and what is on disk ---

  @doc """
  The ranges a scan read less of than `listing` (one topic as the seam's `snapshot/2` gives it) held in sealed
  segments above the range's logical start: `{range, listed, read}` of each. `pages` is the scan's trace.
  """
  @spec unread([map()], map()) :: [{non_neg_integer(), pos_integer(), non_neg_integer()}]
  def unread(pages, %{segments: segments, starts: starts}) do
    read = Enum.reduce(pages, %{}, fn page, acc -> Map.update(acc, page.range, page.count, &(&1 + page.count)) end)

    listed =
      for %{state: :sealed} = segment <- segments, reduce: %{} do
        acc -> Map.update(acc, segment.range, servable(segment, starts), &(&1 + servable(segment, starts)))
      end

    for {range, count} <- Enum.sort(listed), got = Map.get(read, range, 0), got < count, do: {range, count, got}
  end

  defp servable(segment, starts),
    do: max(0, segment.start + segment.length - max(segment.start, Map.get(starts, segment.range, 0)))

  @doc "The sealed segments of `listing` that hold records and whose directory some node lacks: `{directory, nodes}`."
  @spec missing_copies(map(), %{node() => [String.t()]}) :: [{String.t(), [node()]}]
  def missing_copies(%{topic: topic, segments: segments}, directories) do
    for %{state: :sealed, length: length} = segment <- segments,
        length > 0,
        name = directory(topic, segment),
        lacking = for({node, names} <- Enum.sort(directories), name not in names, do: node),
        lacking != [],
        do: {name, lacking}
  end

  defp directory(topic, %{range: range, seq: seq}), do: directory({{topic, range}, seq})
  defp directory(id), do: "/" |> Layout.segment_directory(id) |> Path.basename()

  @doc """
  The names in `names` that are the directory of a segment of one of `topics` and that `listings` does not list. The
  names have to be read before the listings: a segment is registered before its directory exists, so a directory
  already there and not listed afterwards is one whose segment was deleted.
  """
  @spec orphans([String.t()], [String.t()], [map()]) :: [String.t()]
  def orphans(names, topics, listings) do
    listed =
      for %{topic: topic, segments: segments} <- listings, s <- segments, into: MapSet.new(), do: directory(topic, s)

    for name <- Enum.sort(names),
        Enum.any?(Orphans.candidate_ids(name), &of_topic?(&1, topics)),
        name not in listed,
        do: name
  end

  defp of_topic?({{topic, _range}, _seq}, topics), do: topic in topics
  defp of_topic?(_other, _topics), do: false

  # --- the history of what was listed ---

  @doc """
  What changed in one reading, given the last one of each topic (`seen`, `%{}` at the start): the new `seen` and the
  events, as they are written to the history file. A topic no node answered for is no reading of it, and a topic two
  vnodes answered for (it is moving) lists what either does.
  """
  @spec observe(map(), [map()], integer()) :: {map(), [map()]}
  def observe(seen, listings, at_ms) do
    listings
    |> Enum.group_by(& &1.topic)
    |> Enum.sort()
    |> Enum.reduce({seen, []}, fn {topic, copies}, {seen, events} ->
      before = Map.get(seen, topic, %{vnode: nil, segments: %{}})
      now = merge(copies)
      changed = changes(topic, before, now)
      {Map.put(seen, topic, now), events ++ Enum.map(changed, &Map.put(&1, "at", at_ms))}
    end)
  end

  defp merge(copies) do
    %{
      vnode: copies |> Enum.map(& &1.vnode) |> Enum.sort() |> Enum.map_join("+", &to_string/1),
      starts: copies |> Enum.map(& &1.starts) |> Enum.reduce(&Map.merge(&1, &2, fn _range, a, b -> max(a, b) end)),
      # a copy that has the seal says more than one that does not
      segments:
        for copy <- copies, segment <- copy.segments, reduce: %{} do
          acc -> Map.update(acc, {segment.range, segment.seq}, segment, &if(&1.state == :sealed, do: &1, else: segment))
        end
    }
  end

  defp changes(topic, before, now) do
    vnode = if before.vnode == now.vnode, do: [], else: [%{"topic" => topic, "event" => "vnode", "vnode" => now.vnode}]

    listed =
      for {id, segment} <- Enum.sort(now.segments), Map.get(before.segments, id) != segment do
        segment |> fields() |> Map.merge(%{"topic" => topic, "event" => "listed"})
      end

    gone =
      for {id, segment} <- Enum.sort(before.segments), not is_map_key(now.segments, id) do
        segment
        |> fields()
        |> Map.merge(%{"topic" => topic, "event" => "gone", "purged" => purged?(segment, now.starts)})
      end

    vnode ++ listed ++ gone
  end

  defp fields(segment) do
    for key <- [:range, :seq, :state, :start, :length, :sealed_at], into: %{} do
      value = Map.fetch!(segment, key)
      {to_string(key), if(key == :state, do: to_string(value), else: value)}
    end
  end

  # Wholly below where the topic was purged to: gone for the purge, whatever its age.
  defp purged?(%{length: length} = segment, starts) when is_integer(length),
    do: length > 0 and segment.start + length <= Map.get(starts, segment.range, 0)

  defp purged?(_never_seen_sealed, _starts), do: false

  @doc """
  What `events` (a history, in order) say about `topic` under a policy of `max_age_ms`:

    * `expired` and `purged`, how many segments went for each reason;
    * `max_lag_ms`, the longest a segment stayed listed past its age before it went, and `kept_overdue`, how many
      stayed past it by more than `overdue_ms`, gone or still listed at the last reading;
    * `moves`, how many times another vnode came to hold the topic; `empty_sealed`, the segments sealed with no record;
    * `off_clock`, the segments whose seal is stamped more than #{@off_clock_ms}ms from when it was first seen, which is
      a node with a wrong clock having sealed them;
    * `holes`: each segment that age removed while an older one of its range, already seen sealed and holding
      records, stayed listed, with how long that lasted and whether the two seal times are `inverted`, which is what
      clocks that disagree produce.
  """
  @spec history([map()], String.t(), non_neg_integer(), non_neg_integer()) :: map()
  def history(events, topic, max_age_ms, overdue_ms) do
    last = events |> Enum.map(& &1["at"]) |> Enum.max(fn -> 0 end)

    blank = %{
      listed: %{},
      open: [],
      holes: [],
      lags: [],
      purged: 0,
      vnodes: [],
      empty: MapSet.new(),
      off_clock: MapSet.new()
    }

    ended =
      events
      |> Enum.filter(&(&1["topic"] == topic))
      |> Enum.chunk_by(& &1["at"])
      |> Enum.reduce(blank, &reading/2)

    lags = for {segment, at} <- ended.lags, do: at - segment["sealed_at"] - max_age_ms
    still = for {_id, %{"state" => "sealed"} = s} <- ended.listed, do: last - s["sealed_at"] - max_age_ms

    %{
      expired: length(ended.lags),
      purged: ended.purged,
      max_lag_ms: Enum.max(lags, fn -> 0 end),
      kept_overdue: Enum.count(lags ++ still, &(&1 > overdue_ms)),
      moves: max(0, length(ended.vnodes) - 1),
      empty_sealed: MapSet.size(ended.empty),
      off_clock: MapSet.size(ended.off_clock),
      holes: Enum.sort_by(ended.holes ++ Enum.map(ended.open, &closed(&1, last)), &{&1.range, &1.older, &1.gone})
    }
  end

  # The events of one reading together: what went in it went at once, so two neighbours that did leave no hole.
  defp reading(events, state) do
    listed = for %{"event" => "listed"} = e <- events, into: state.listed, do: {id(e), e}
    gone = for %{"event" => "gone"} = e <- events, do: e
    at = hd(events)["at"]
    left = Map.drop(listed, Enum.map(gone, &id/1))

    {closing, open} = Enum.split_with(state.open, &(not is_map_key(left, {&1.range, &1.older})))
    aged = for %{"purged" => false, "sealed_at" => sealed_at} = e <- gone, is_integer(sealed_at), do: e
    opening = for e <- aged, older <- older_than(left, e), do: hole(e, older, at)

    %{
      state
      | listed: left,
        open: open ++ opening,
        holes: state.holes ++ Enum.map(closing, &closed(&1, at)),
        lags: state.lags ++ Enum.map(aged, &{&1, at}),
        purged: state.purged + Enum.count(gone, & &1["purged"]),
        vnodes: state.vnodes ++ for(%{"event" => "vnode", "vnode" => vnode} <- events, do: vnode),
        empty: for({id, %{"state" => "sealed", "length" => 0}} <- listed, into: state.empty, do: id),
        off_clock: for(%{"event" => "listed"} = e <- events, off_clock?(e, at), into: state.off_clock, do: id(e))
    }
  end

  defp id(event), do: {event["range"], event["seq"]}

  # Seen sealed for the first time within a reading or two of the seal, unless the clock that stamped it is wrong.
  defp off_clock?(%{"state" => "sealed", "sealed_at" => sealed_at}, at), do: abs(at - sealed_at) > @off_clock_ms
  defp off_clock?(_not_sealed, _at), do: false

  defp older_than(listed, gone) do
    for {_id, %{"state" => "sealed", "length" => length} = segment} <- listed,
        length > 0,
        segment["range"] == gone["range"],
        segment["start"] < gone["start"],
        do: segment
  end

  defp hole(gone, older, at) do
    %{
      range: gone["range"],
      gone: gone["seq"],
      older: older["seq"],
      opened_at: at,
      inverted: older["sealed_at"] > gone["sealed_at"],
      sealed_at: {older["sealed_at"], gone["sealed_at"]}
    }
  end

  defp closed(hole, at), do: hole |> Map.put(:lasted_ms, at - hole.opened_at) |> Map.delete(:opened_at)

  @doc """
  The holes of a `history/4` that fail the invariant: one whose seal times are inverted at any length, since the clocks
  caused it, and any other only past `allowed_ms`. A delete that failed is tried again on the next sweep, so a short
  one comes and goes with no clock involved.
  """
  @spec failing_holes(map(), non_neg_integer()) :: [map()]
  def failing_holes(%{holes: holes}, allowed_ms), do: Enum.filter(holes, &(&1.inverted or &1.lasted_ms > allowed_ms))

  @doc "The report of a `history/4` on `topic`, ending in the verdict on its holes."
  @spec history_lines(String.t(), map(), non_neg_integer()) :: [String.t()]
  def history_lines(topic, history, allowed_ms) do
    failing = failing_holes(history, allowed_ms)

    summary =
      "HISTORY topic=#{topic} expired=#{history.expired} purged=#{history.purged} max_lag_ms=#{history.max_lag_ms} " <>
        "kept_overdue=#{history.kept_overdue} moves=#{history.moves} empty_sealed=#{history.empty_sealed} off_clock=#{history.off_clock} " <>
        "holes=#{length(history.holes)}"

    holes =
      for hole <- history.holes do
        {older_at, gone_at} = hole.sealed_at

        "HOLE topic=#{topic} range=#{hole.range} gone=#{hole.gone} older=#{hole.older} lasted_ms=#{hole.lasted_ms} " <>
          "inverted=#{hole.inverted} older_sealed_at=#{older_at} gone_sealed_at=#{gone_at}"
      end

    verdict =
      cond do
        failing == [] -> "HOLES OK topic=#{topic}"
        Enum.all?(failing, & &1.inverted) -> "HOLES FAILED topic=#{topic} inverted=#{length(failing)} other=0"
        true -> holes_failed(topic, failing)
      end

    [summary | holes] ++ [verdict]
  end

  defp holes_failed(topic, failing) do
    inverted = Enum.count(failing, & &1.inverted)
    "HOLES FAILED topic=#{topic} inverted=#{inverted} other=#{length(failing) - inverted}"
  end

  # --- the nodes ---

  @doc """
  Calls `function` of the seam on `node`, loading the module there when the node does not have it: the first time, and
  after the node restarted. `{:error, reason}` when the node does not answer.
  """
  @spec ask(node(), atom(), [term()], rpc()) :: {:ok, term()} | {:error, term()}
  def ask(node, function, args, rpc \\ &:rpc.call/5) do
    case rpc.(node, @seam, function, args, @rpc_ms) do
      {:badrpc, {:EXIT, {:undef, [{@seam, _, _, _} | _]}}} ->
        with {:module, @seam} <- rpc.(node, :code, :load_binary, [@seam, ~c"retention_seam", seam()], @rpc_ms) do
          answer(rpc.(node, @seam, function, args, @rpc_ms))
        else
          refused -> {:error, refused}
        end

      other ->
        answer(other)
    end
  end

  defp answer({:badrpc, reason}), do: {:error, reason}
  defp answer(value), do: {:ok, value}

  # Compiled once in this VM, which needs no copy of its own loaded. Under a lock: the nodes are asked all at once, each
  # from a process of its own, and two compilations of one module at the same time fail.
  defp seam do
    :global.trans({{__MODULE__, :seam}, self()}, fn -> compiled_seam() end, [node()])
  end

  defp compiled_seam do
    with nil <- :persistent_term.get({__MODULE__, :seam}, nil) do
      [{@seam, bytecode}] = Code.compile_file(Path.join(__DIR__, "retention_seam.exs"))
      :persistent_term.put({__MODULE__, :seam}, bytecode)
      bytecode
    end
  end

  # Every node at once, so one that is down costs the others nothing. Only the answers.
  defp ask_all(nodes, function, args, rpc) do
    nodes
    |> Task.async_stream(&{&1, ask(&1, function, args, rpc)}, timeout: :infinity)
    |> Enum.flat_map(fn
      {:ok, {node, {:ok, value}}} -> [{node, value}]
      {:ok, {_node, {:error, _reason}}} -> []
    end)
  end

  @doc "The listings of `topics` over `nodes`, or `:unread` while some topic has none (its vnode has no leader)."
  @spec listings([node()], [String.t()], rpc()) :: {:ok, [map()]} | :unread
  def listings(nodes, topics, rpc \\ &:rpc.call/5) do
    found = for {_node, listed} <- ask_all(nodes, :snapshot, [topics], rpc), listing <- listed, do: listing
    if topics -- Enum.map(found, & &1.topic) == [], do: {:ok, found}, else: :unread
  end

  # --- the modes ---

  @doc "Runs a mode of scripts/chaos_checker.exs (see its head) with its arguments as given on the command line."
  @spec run(String.t(), [String.t()], rpc()) :: outcome()
  def run(mode, args, rpc \\ &:rpc.call/5)

  def run("history", [file, topic, max_age_ms, overdue_ms, allowed_ms], _rpc) do
    history = file |> read_events() |> history(topic, int(max_age_ms), int(overdue_ms))
    status = if failing_holes(history, int(allowed_ms)) == [], do: 0, else: 1
    {status, history_lines(topic, history, int(allowed_ms))}
  end

  def run("verify-retention", [_nodes, _hosts, _topic, _file, _max_age, _margin, _held_at, _min_due] = args, rpc),
    do: verify_retention(args, rpc)

  def run("follow-retention", [hosts, topic, acked_file, stop_file, max_stall_ms], _rpc) do
    state = %{read: MapSet.new(), caught_up_at: mono(), stall_ms: 0, max_stall_ms: int(max_stall_ms)}
    reader = ChaosChecker.reader(ChaosChecker.router(hosts))
    {reader, outcome} = follow(reader, topic, acked_file, stop_file, state)
    Fetcher.close(reader)
    outcome
  end

  def run("slow-group", [hosts, topic, group, acked_file, stop_file, behind_ms], _rpc) do
    {host, port} = ChaosChecker.router(hosts).bootstrap

    {:ok, client} = Client.connect([host: host, port: port] ++ ChaosChecker.conn_opts())
    state = %{client: client, topic: topic, group: group, read: MapSet.new(), commits: 0, behind_ms: int(behind_ms)}
    state = state |> join() |> first_commit() |> trail(stop_file)
    Client.close(client)

    acked = for {value, _sent} <- acked_file |> File.read!() |> stamps(), into: MapSet.new(), do: value
    skipped = MapSet.difference(acked, state.read)
    counts = "acked=#{MapSet.size(acked)} read=#{MapSet.size(state.read)} commits=#{state.commits}"

    cond do
      MapSet.size(acked) == 0 -> {1, ["GROUP VACUOUS topic=#{topic} nothing was acknowledged"]}
      MapSet.size(skipped) == 0 -> {0, ["GROUP OK topic=#{topic} #{counts}"]}
      true -> {1, ["GROUP FAILED topic=#{topic} #{counts} skipped #{ChaosChecker.describe(skipped)}"]}
    end
  end

  def run("watch-retention", [nodes, topics, file, stop_file], rpc) do
    nodes = nodes(nodes)
    topics = split(topics)

    File.open!(file, [:write, :utf8], fn out ->
      readings = watch(nodes, topics, out, stop_file, rpc, %{}, 0)
      {if(readings > 0, do: 0, else: 1), ["WATCH readings=#{readings}"]}
    end)
  end

  def run("orphans", [nodes, topics, want, budget_ms], rpc) when want in ["none", "some"] do
    started = mono()
    poll_orphans(nodes(nodes), split(topics), want, started, started + int(budget_ms), rpc, MapSet.new())
  end

  def run("seam-arm", [nodes, topic, point, budget_ms], rpc) when is_map_key(@seam_points, point) do
    nodes = nodes(nodes)

    case poll_paused(nodes, topic, Map.fetch!(@seam_points, point), mono() + int(budget_ms), rpc) do
      {:ok, line} ->
        {0, [line]}

      :timeout ->
        ask_all(nodes, :release, [0], rpc)
        {1, ["SEAM TIMEOUT topic=#{topic} point=#{point}: no expiry reached it in #{budget_ms}ms"]}
    end
  end

  def run("seam-release", [nodes], rpc) do
    ended = nodes |> nodes() |> ask_all(:release, [], rpc) |> Enum.filter(fn {_node, s} -> s.state == :done end)

    case ended do
      [] ->
        {1, ["RELEASED none"]}

      _ ->
        {0,
         for({node, s} <- ended, do: "RELEASED node=#{node} segment=#{directory(s.segment)} reply=#{inspect(s.reply)}")}
    end
  end

  def run("open-head", [nodes, topic], rpc) do
    answers = ask_all(nodes(nodes), :open_head, [topic], rpc)

    if Enum.any?(answers, fn {_node, answer} -> answer == :ok end),
      do: {0, ["HEAD OK topic=#{topic}"]},
      else: {1, ["HEAD FAILED topic=#{topic} #{inspect(answers)}"]}
  end

  def run("moved-by", [nodes, count, topics], rpc) do
    case ask_all(nodes(nodes), :moved_by, [split(topics), int(count)], rpc) do
      [{_node, [topic | _]} | _] -> {0, ["MOVES #{topic}"]}
      _none_or_unread -> {1, ["MOVES none"]}
    end
  end

  def run("clocks", [nodes], rpc) do
    nodes = nodes(nodes)
    first = Map.new(nodes, &{&1, read_clock(&1, rpc)})
    Process.sleep(@clock_gap_ms)
    lines = for node <- nodes, do: clock_line(node, first[node], read_clock(node, rpc))
    {if(Enum.any?(lines, &(&1 =~ "unread")), do: 1, else: 0), lines}
  end

  def run("counters", [nodes], rpc) do
    nodes = nodes(nodes)
    read = ask_all(nodes, :counters, [], rpc)

    lines =
      for {node, counters} <- read,
          do: "COUNTERS node=#{node} " <> Enum.map_join(Enum.sort(counters), " ", fn {key, n} -> "#{key}=#{n}" end)

    {if(length(read) == length(nodes), do: 0, else: 1), lines}
  end

  def run("create-topics", [hosts, topics], _rpc) do
    {host, port} = ChaosChecker.router(hosts).bootstrap
    {:ok, client} = Client.connect([host: host, port: port] ++ ChaosChecker.conn_opts())
    answers = for topic <- split(topics), do: {topic, Client.create_topic(client, topic, 8)}
    Client.close(client)
    refused = for {topic, answer} <- answers, answer != :ok, do: "TOPIC #{topic} #{inspect(answer)}"
    {if(refused == [], do: 0, else: 1), refused ++ ["TOPICS created=#{length(answers) - length(refused)}"]}
  end

  def run(mode, args, _rpc), do: {2, ["#{mode}: wrong arguments #{inspect(args)} (see the head of chaos_checker.exs)"]}

  # --- verify-retention ---

  @doc """
  The `verify-retention` mode: what the policy still owed when the hold was placed is read, and so is everything the
  control plane lists. `opts` are `drain/3`'s, for the tests.
  """
  @spec verify_retention([String.t()], rpc(), keyword()) :: outcome()
  def verify_retention([nodes, hosts, topic, file, max_age, margin, held_at, min_due], rpc, opts \\ []) do
    owed = file |> File.read!() |> stamps() |> owed(int(held_at), int(max_age), int(margin))

    if MapSet.size(owed) < int(min_due) do
      {1, ["RETENTION VACUOUS topic=#{topic} owed=#{MapSet.size(owed)} needed=#{min_due}"]}
    else
      context = %{
        nodes: nodes(nodes),
        router: ChaosChecker.router(hosts),
        topic: topic,
        owed: owed,
        rpc: rpc,
        opts: opts
      }

      verify(context, owed, @scans)
    end
  end

  # A value read by any scan was readable, so what is missing only shrinks; what is listed is judged by each scan on
  # its own, against what was listed before it. Under the hold nothing leaves, so a second scan can only clear a lag.
  defp verify(%{nodes: nodes, topic: topic, owed: owed, rpc: rpc} = context, missing, scans) do
    case await_listing(nodes, topic, mono() + @scan_ms, rpc) do
      {:ok, [listing | _]} ->
        {missing, scan} = scan(context, missing)
        copies = missing_copies(listing, Map.new(ask_all(nodes, :directories, [], rpc)))

        case problems(missing, scan, listing, copies) do
          [] -> {0, [verify_line("OK", topic, owed, listing, scan)]}
          _again when scans > 1 -> verify(context, missing, scans - 1)
          problems -> {1, problems ++ [verify_line("FAILED", topic, owed, listing, scan)]}
        end

      :unread ->
        {1, ["RETENTION UNREAD topic=#{topic} no node answered for it"]}
    end
  end

  defp scan(%{router: router, topic: topic, opts: opts}, owed) do
    reader = ChaosChecker.reader(router)
    opts = [deadline: mono() + @scan_ms, on_error: &throw({:refused, &1})] ++ opts

    try do
      {values, _reader, scan} = ChaosChecker.read_on(reader, topic, opts)
      {MapSet.difference(owed, values), scan}
    catch
      {:refused, reason} -> {owed, %{status: {:refused, reason}, pages: []}}
    after
      Fetcher.close(reader)
    end
  end

  defp problems(missing, scan, listing, copies) do
    lost = if MapSet.size(missing) == 0, do: [], else: ["OWED unreadable: #{ChaosChecker.describe(missing)}"]
    gone = for {name, nodes} <- copies, do: "LISTED #{name} has no directory on #{Enum.join(nodes, ",")}"
    unread = for {range, n, got} <- unread(scan.pages, listing), do: "LISTED range=#{range} sealed=#{n} read=#{got}"
    cut = if scan.status == :settled, do: [], else: ["SCAN not finished: #{inspect(scan.status)}"]
    lost ++ gone ++ unread ++ cut
  end

  defp verify_line(verdict, topic, owed, listing, scan) do
    sealed = Enum.count(listing.segments, &(&1.state == :sealed))
    read = scan.pages |> Enum.map(& &1.count) |> Enum.sum()
    "RETENTION #{verdict} topic=#{topic} owed=#{MapSet.size(owed)} read=#{read} listed_sealed=#{sealed}"
  end

  defp await_listing(nodes, topic, deadline, rpc) do
    with :unread <- listings(nodes, [topic], rpc) do
      if mono() < deadline do
        Process.sleep(@poll_ms)
        await_listing(nodes, topic, deadline, rpc)
      else
        :unread
      end
    end
  end

  # --- follow-retention ---

  # Reads in stretches, and asks after each whether the last value acknowledged before it was read by its end. Measured
  # against the acknowledgements, so a producer that stopped for a while is not a reader that did.
  defp follow(reader, topic, acked_file, stop_file, state) do
    stop? = File.exists?(stop_file)
    target = last_acked(acked_file)
    opts = [deadline: mono() + @follow_ms, settle_ms: 500, on_error: &throw({:refused, &1})]
    {values, reader, _scan} = ChaosChecker.read_on(reader, topic, opts)
    state = %{state | read: MapSet.union(state.read, values)}
    behind_ms = mono() - state.caught_up_at
    caught_up? = target == nil or MapSet.member?(state.read, target)
    state = if caught_up?, do: caught_up(state, behind_ms), else: state

    cond do
      not caught_up? and behind_ms > state.max_stall_ms ->
        {reader, {1, ["FOLLOW FAILED topic=#{topic} stuck #{behind_ms}ms before #{target}, #{follow_counts(state)}"]}}

      stop? and caught_up? and target != nil ->
        {reader, {0, ["FOLLOW OK topic=#{topic} #{follow_counts(state)}"]}}

      stop? and caught_up? ->
        {reader, {1, ["FOLLOW VACUOUS topic=#{topic} nothing was acknowledged"]}}

      true ->
        follow(reader, topic, acked_file, stop_file, state)
    end
  catch
    {:refused, reason} -> {reader, {1, ["FOLLOW FAILED topic=#{topic} a read was refused: #{inspect(reason)}"]}}
  end

  # A stretch is as long as the reader takes, so only what exceeds one counts as time spent behind.
  defp caught_up(state, behind_ms),
    do: %{state | caught_up_at: mono(), stall_ms: max(state.stall_ms, max(0, behind_ms - @follow_ms))}

  defp follow_counts(state), do: "read=#{MapSet.size(state.read)} largest_stall_ms=#{state.stall_ms}"

  defp last_acked(file) do
    with {:ok, text} <- File.read(file), [_ | _] = lines <- complete_lines(text) do
      lines |> List.last() |> String.split(" ") |> hd()
    else
      _nothing_yet -> nil
    end
  end

  # --- slow-group ---

  defp join(%{client: client} = state) do
    {:ok, assignment} = Client.join(client, state.topic, state.group, "slow")
    Map.put(state, :assignment, assignment)
  end

  # Commits before anything can expire: a group the topic does not know yet pins nothing.
  defp first_commit(state) do
    state = read_and_commit(state)

    if MapSet.size(state.read) == 0 do
      Process.sleep(@poll_ms)
      first_commit(state)
    else
      state
    end
  end

  # Each time as far behind as the drill asked, until a read that began after the producer had stopped.
  defp trail(state, stop_file) do
    state = stay_behind(state, mono() + state.behind_ms)
    stop? = File.exists?(stop_file)
    state = read_and_commit(state)
    if stop?, do: state, else: trail(state, stop_file)
  end

  defp stay_behind(state, until) do
    left = until - mono()

    if left <= 0 do
      state
    else
      Process.sleep(min(left, div(state.assignment.session_ms, 3)))
      state |> heartbeat() |> stay_behind(until)
    end
  end

  defp heartbeat(%{client: client, assignment: assignment} = state) do
    req = %{topic: state.topic, group: state.group, member: "slow", generation: assignment.generation}
    key = Wire.group_heartbeat_key()

    case Conn.request(client.conn, key, key, Wire.encode_group_heartbeat_req(req)) do
      {:ok, 0, _assignment, _conn} -> state
      _superseded_or_forgotten -> join(state)
    end
  end

  defp read_and_commit(%{client: client, assignment: assignment} = state) do
    opts = [start_from: {:committed, state.group}, ranges: assignment.ranges, timeout_ms: @scan_ms]
    {:ok, %{values: values, positions: positions}} = Client.read(client, state.topic, opts)
    state = %{state | read: Enum.into(values, state.read)}

    if values == [] do
      state
    else
      :ok = Client.commit(client, state.topic, state.group, "slow", assignment.generation, positions)
      %{state | commits: state.commits + 1}
    end
  end

  # --- watch-retention ---

  defp watch(nodes, topics, out, stop_file, rpc, seen, readings) do
    if File.exists?(stop_file) do
      readings
    else
      found = for {_node, listed} <- ask_all(nodes, :snapshot, [topics], rpc), listing <- listed, do: listing
      {seen, events} = observe(seen, found, System.os_time(:millisecond))
      Enum.each(events, &IO.puts(out, Jason.encode!(&1)))
      Process.sleep(@poll_ms)
      watch(nodes, topics, out, stop_file, rpc, seen, readings + if(found == [], do: 0, else: 1))
    end
  end

  defp read_events(file), do: file |> File.read!() |> complete_lines() |> Enum.map(&Jason.decode!/1)

  # --- orphans ---

  # Every node has to answer, and every topic has to be listed, for a reading to say there is none.
  defp poll_orphans(nodes, topics, want, started, deadline, rpc, found) do
    names = ask_all(nodes, :directories, [], rpc)

    reading =
      with true <- length(names) == length(nodes), {:ok, listings} <- listings(nodes, topics, rpc) do
        {:ok, for({node, names} <- names, name <- orphans(names, topics, listings), do: {node, name})}
      else
        _unread -> :unread
      end

    now = if match?({:ok, _}, reading), do: elem(reading, 1), else: []
    found = Enum.into(now, found)
    counts = "found=#{MapSet.size(found)} left=#{length(now)} after_ms=#{mono() - started}"
    settled? = reading != :unread and now == [] == (want == "none")

    cond do
      settled? ->
        {0, ["ORPHANS OK want=#{want} #{counts}"]}

      mono() < deadline ->
        Process.sleep(@poll_ms)
        poll_orphans(nodes, topics, want, started, deadline, rpc, found)

      reading == :unread ->
        {1, ["ORPHANS UNREAD want=#{want} #{counts}"]}

      true ->
        {1, for({node, name} <- now, do: "ORPHAN node=#{node} #{name}") ++ ["ORPHANS FAILED want=#{want} #{counts}"]}
    end
  end

  # --- the seam ---

  # Armed again on every turn: a node that gains the topic's vnode starts a coordinator with the function of the build.
  defp poll_paused(nodes, topic, point, deadline, rpc) do
    ask_all(nodes, :arm, [topic, point], rpc)
    paused = for {node, %{state: :paused} = s} <- ask_all(nodes, :status, [], rpc), do: {node, s}

    with [{node, status} | _] <- paused, {:ok, line} <- paused_line(nodes, topic, node, status, rpc) do
      ask_all(List.delete(nodes, node), :release, [0], rpc)
      {:ok, line}
    else
      _not_yet ->
        if mono() < deadline do
          Process.sleep(@arm_poll_ms)
          poll_paused(nodes, topic, point, deadline, rpc)
        else
          :timeout
        end
    end
  end

  # What is true while the expiry is stopped: who stopped, who still holds the segment, and whether it is listed.
  defp paused_line(nodes, topic, node, status, rpc) do
    name = directory(status.segment)
    held_by = for {holder, names} <- ask_all(nodes, :directories, [], rpc), name in names, do: holder

    with {:ok, listings} <- listings(nodes, [topic], rpc) do
      listed? = Enum.any?(for(%{segments: segments} <- listings, s <- segments, do: directory(topic, s)), &(&1 == name))

      {:ok,
       "PAUSED node=#{node} segment=#{name} replicas=#{Enum.join(status.replicas, ",")} " <>
         "held_by=#{Enum.join(held_by, ",")} listed=#{listed?}"}
    end
  end

  # --- clocks ---

  defp read_clock(node, rpc) do
    before = System.os_time(:millisecond)

    with {:ok, clocks} <- ask(node, :clocks, [], rpc) do
      {:ok, Map.put(clocks, :here, div(before + System.os_time(:millisecond), 2))}
    end
  end

  @doc """
  One node's clocks against this machine's: how far its two wall clocks and its file times are, and how much its
  monotonic clock drifted over the time between the two readings.
  """
  @spec clock_line(node(), term(), term()) :: String.t()
  def clock_line(node, {:ok, first}, {:ok, second}) do
    drift = second.monotonic - first.monotonic - (second.here - first.here)

    "CLOCK node=#{node} offset_ms=#{second.system - second.here} os_offset_ms=#{second.os - second.here} " <>
      "file_offset_ms=#{second.file - second.here} monotonic_drift_ms=#{drift}"
  end

  def clock_line(node, _first, _second), do: "CLOCK node=#{node} unread"

  # --- arguments ---

  # Node names are turned into atoms, which is safe here: they come from the drill, not from a client.
  defp nodes(names), do: names |> split() |> Enum.map(&String.to_atom/1)
  defp split(names), do: String.split(names, ",", trim: true)
  defp int(text), do: String.to_integer(text)
  defp mono, do: System.monotonic_time(:millisecond)
end

defmodule ChaosChecker do
  alias Malachi.Keyspace
  alias Malachi.Loadtest.Conn
  alias Malachi.Loadtest.Fetcher
  alias Malachi.Loadtest.Producer
  alias Malachi.Loadtest.Router
  alias Malachi.Log.Record
  alias Malachi.Wire

  @conn_opts [user: "admin", pass: "admin123"]
  @rate_sleep_ms 20
  @retry_sleep_ms 250
  # Appends a producer stream keeps in flight at most: enough that a failover finds some of them on the
  # wire, which is the window the producer streams exist to keep safe.
  @inflight 8
  # How often a produce window reports how it is going.
  @progress_ms 10_000
  # How long the appends still in flight at the end of a produce window get to be answered.
  @final_acks_ms 5_000
  # Records a page carries at most.
  @page_records 500
  # The fetch_range key of releases before 0.30.0, which the upgrade drill reads while it rolls from one. A node that
  # does not know this tree's key is asked on this one. To be removed once no release the drill rolls from needs it.
  @older_fetch_range_key 31
  # Refusals that are routing, not reading: the reader reads the routes again and asks again.
  @routing_errors ["connect_failed", "metadata_unavailable"]

  # How long an empty page has to keep repeating before the topic counts as drained, and how often to
  # ask. Comfortably over the frontend's default one-second metadata refresh, so a scan that arrives
  # inside the visibility window waits it out instead of mistaking it for the end of the log.
  @drain_settle_ms 5_000
  @drain_poll_ms 250

  # After a missing set is computed, how long to keep re-reading before calling it a durability
  # failure. A value that shows up here was never lost, only late to this node, which is a different
  # finding and is reported as one.
  #
  # A floor, not the budget: see `revisit_budget_ms/1` for why the real one is measured.
  @revisit_ms 10_000
  @revisit_poll_ms 500

  # How many complete re-reads of the topic the revisit must be able to afford. One is not enough: the
  # scan that decides the verdict has to both finish AND have waited, so the budget has to cover a pass
  # that reaches the end plus a couple that watch for late arrivals.
  @revisit_scan_passes 3

  # A ceiling on the whole verification scan. The settle budget alone cannot bound it: every page that
  # carries records resets that budget, so a topic still being written to would keep the scan open for
  # as long as it kept producing. Generous next to the drill's few thousand records read 500 at a time.
  @verify_scan_ms 60_000

  @retention_modes ~w(verify-retention follow-retention slow-group watch-retention history orphans seam-arm
                      seam-release open-head moved-by clocks counters create-topics)

  def main(["produce", hosts, topic, duration_s, acked_file]),
    do: produce(hosts, topic, duration_s, acked_file, & &1, [])

  # As above, each value followed by when it was sent.
  def main(["produce", hosts, topic, duration_s, acked_file, "sent"]),
    do: produce(hosts, topic, duration_s, acked_file, &ChaosChecker.Retention.stamp_line/1, stamped: true)

  def main(["verify", hosts, topic, acked_file]), do: verify(hosts, topic, acked_file, MapSet.new())

  # The values a seal declared lost (`lost` below) are left out of what has to be read: with one copy, nothing
  # can bring them back.
  def main(["verify", hosts, topic, acked_file, "allow=" <> allowed_file]),
    do: verify(hosts, topic, acked_file, allowed_file |> File.read!() |> String.split("\n", trim: true) |> MapSet.new())

  def main(["records", dir, out_file]) do
    # A copy with nothing in it would make the comparison after the rot vacuous, so it fails here.
    case ChaosChecker.Lost.records(dir) do
      {:ok, []} ->
        IO.puts("RECORDS FAILED dir=#{dir} the copy holds no record")
        System.halt(1)

      {:ok, held} ->
        File.write!(out_file, Enum.map(held, fn {offset, value} -> "#{offset} #{value}\n" end))
        IO.puts("RECORDS dir=#{dir} count=#{length(held)}")

      {:error, reason} ->
        IO.puts("RECORDS FAILED dir=#{dir} #{inspect(reason)}")
        System.halt(1)
    end
  end

  def main(["lost", before_file, dir, spec, allowed_file]) do
    before = ChaosChecker.Lost.read_file(before_file)

    case ChaosChecker.Lost.records(dir) do
      {:ok, after_records} ->
        result = ChaosChecker.Lost.compare(before, after_records, ChaosChecker.Lost.parse(spec))
        File.write!(allowed_file, Enum.map(result.lost_values, &(&1 <> "\n")))
        Enum.each(ChaosChecker.Lost.lines(result, before, spec), &IO.puts/1)
        System.halt(if ChaosChecker.Lost.passed?(result), do: 0, else: 1)

      {:error, reason} ->
        IO.puts("LOST FAILED declared=#{spec} the copy could not be read: #{inspect(reason)}")
        System.halt(1)
    end
  end

  def main(["topology", hosts, topic]) do
    case topology(parse_hosts(hosts), topic) do
      {:ok, ranges} ->
        Enum.each(segment_lines(ranges), &IO.puts/1)

      {:error, reason} ->
        IO.puts("topology failed: #{inspect(reason)}")
        System.halt(1)
    end
  end

  def main(["copies", hosts, topic, attempts, interval_ms | rest]) do
    {filter, node_args} =
      case rest do
        ["segment=" <> dir | node_args] -> {dir, node_args}
        node_args -> {nil, node_args}
      end

    nodes = Enum.map(node_args, &parse_node_root/1)

    with {:error, reason} <- ChaosChecker.Copies.validate_nodes(nodes) do
      IO.puts(reason)
      System.halt(2)
    end

    # The control plane's view is read afresh on every try, beside the copies it is compared with: a
    # snapshot taken once could describe a segment as active after it sealed, and a dashboard that did not
    # answer on one try may answer on the next. A try without it still compares the copies with each other,
    # for the diagnosis, but cannot pass (a sealed length nobody read cannot be checked).
    hosts = parse_hosts(hosts)

    controls = fn ->
      case topology(hosts, topic) do
        {:ok, ranges} ->
          ChaosChecker.Copies.controls(ranges, topic)

        {:error, reason} ->
          IO.puts("topology unavailable on this try, comparing the copies with each other only: #{inspect(reason)}")
          ChaosChecker.Copies.controls(nil, topic)
      end
    end

    report =
      ChaosChecker.Copies.settle(
        fn -> ChaosChecker.Copies.survey(nodes, topic, filter, controls.()) end,
        String.to_integer(attempts),
        String.to_integer(interval_ms)
      )

    Enum.each(ChaosChecker.Copies.lines(report), &IO.puts/1)
    System.halt(if ChaosChecker.Copies.passed?(report), do: 0, else: 1)
  end

  def main(["control-plane" | args]) do
    alias ChaosChecker.ControlPlane

    case ControlPlane.parse_args(args) do
      {:ok, %{nodes: nodes, projection: projection, attempts: attempts, interval_ms: interval_ms}} ->
        # The drill starts this VM short-named with the cluster's cookie; without distribution there is
        # nothing to read, and saying so beats every node reading as unreachable.
        unless Node.alive?() do
          IO.puts("control-plane needs a distributed VM: run it under elixir --sname ... --cookie ...")
          System.halt(2)
        end

        Enum.each(nodes, &Node.connect/1)
        read = fn -> nodes |> ControlPlane.read(projection) |> ControlPlane.verdict() end
        verdict = ControlPlane.settle(read, attempts, interval_ms)
        Enum.each(ControlPlane.lines(verdict, projection), &IO.puts/1)
        System.halt(if ControlPlane.passed?(verdict), do: 0, else: 1)

      {:error, reason} ->
        IO.puts(reason)
        System.halt(2)
    end
  end

  def main([mode | args]) when mode in @retention_modes do
    case ChaosChecker.Retention.run(mode, args) do
      {status, lines} ->
        Enum.each(lines, &IO.puts/1)
        System.halt(status)
    end
  end

  def main(_argv) do
    IO.puts("usage: chaos_checker.exs produce  <hosts> <topic> <duration_s> <acked_file> [sent]")
    IO.puts("       chaos_checker.exs verify   <hosts> <topic> <acked_file> [allow=<file>]")
    IO.puts("       chaos_checker.exs topology <hosts> <topic>")
    IO.puts("       chaos_checker.exs records  <copy_dir> <out_file>")
    IO.puts("       chaos_checker.exs lost     <records_file> <copy_dir> <from:count:bound,...|-> <lost_values_out>")

    IO.puts(
      "       chaos_checker.exs copies   <hosts> <topic> <attempts> <interval_ms> [segment=<dir>] <node>=<root>..."
    )

    IO.puts(
      "       chaos_checker.exs control-plane <node>,<node>... [--project all|topics] [--attempts N] [--interval-ms N]"
    )

    IO.puts("       chaos_checker.exs #{Enum.join(@retention_modes, "|")} (see the head of this file)")
    System.halt(2)
  end

  defp produce(hosts, topic, duration_s, acked_file, line, opts) do
    hosts = parse_hosts(hosts)
    deadline = System.monotonic_time(:millisecond) + String.to_integer(duration_s) * 1000
    {:ok, out} = File.open(acked_file, [:write])

    {router, conn} = stream_router(hosts, deadline)
    ensure_topic(conn, topic)
    Conn.close(conn)
    produced = produce_window(router, topic, deadline, &IO.write(out, line.(&1) <> "\n"), opts)
    IO.puts("produced #{produced} values; done")
  end

  @doc "A router read from the first of `hosts` (`host1,host2`) that serves, for the modes of other modules here."
  @spec router(String.t(), pos_integer()) :: Router.t()
  def router(hosts, budget_ms \\ 30_000) do
    {router, conn} = stream_router(parse_hosts(hosts), System.monotonic_time(:millisecond) + budget_ms)
    Conn.close(conn)
    router
  end

  @doc "The credentials every mode connects with."
  @spec conn_opts() :: keyword()
  def conn_opts, do: @conn_opts

  defp verify(hosts, topic, acked_file, allowed) do
    hosts = parse_hosts(hosts)
    all_acked = acked_file |> File.read!() |> String.split("\n", trim: true) |> MapSet.new()
    acked = MapSet.difference(all_acked, allowed)

    if MapSet.size(allowed) > 0,
      do:
        IO.puts("declared lost=#{MapSet.size(allowed)} acked among them=#{MapSet.size(all_acked) - MapSet.size(acked)}")

    {router, conn} = stream_router(hosts, System.monotonic_time(:millisecond) + 30_000)
    Conn.close(conn)
    scan_deadline = System.monotonic_time(:millisecond) + @verify_scan_ms
    started = System.monotonic_time(:millisecond)
    {read, router, scan} = read_topic(router, topic, scan_deadline)
    scan_ms = System.monotonic_time(:millisecond) - started
    missing = MapSet.difference(acked, read)

    IO.puts("acked=#{MapSet.size(acked)} read=#{MapSet.size(read)} missing=#{MapSet.size(missing)}")

    case verdict(MapSet.size(missing), scan.status) do
      :ok ->
        IO.puts("VERIFY OK: every acknowledged write survived")
        System.halt(0)

      :inconclusive ->
        report_evidence(scan, missing, hosts, topic)
        report_inconclusive(missing, @verify_scan_ms)

      :missing ->
        # The FIRST scan's trace, not a later one: it is the pass where a skip first happened, and the
        # revisit re-reads from the start, so its own pages describe a topic that has since moved on.
        case skipped_at(scan.pages, missing) do
          nil -> revisit(router, hosts, topic, acked, read, missing, revisit_budget_ms(scan_ms), scan)
          _boundary -> confirm_skip(router, hosts, topic, acked, read, scan, scan_ms)
        end
    end
  end

  defp parse_node_root(arg) do
    case String.split(arg, "=", parts: 2) do
      [node, root] when node != "" and root != "" -> {node, root}
      _malformed -> raise ArgumentError, "expected <node>=<log root>, got: #{inspect(arg)}"
    end
  end

  @doc """
  How long the revisit gets, given how long the first full scan took (`scan_ms`).

  Measured rather than fixed, because the revisit re-reads the WHOLE topic on every iteration and all
  of those iterations share this one budget. A flat ceiling therefore encodes a guess about how fast
  the machine is: on a slow runner a single pass already overruns it, so the revisit can never reach
  the end, every run with any visibility lag reports as inconclusive, and the certification gate stops
  meaning anything. The first scan is a direct measurement of what one pass costs on THIS machine, so
  the budget is stated as what it actually needs to be: room for `#{@revisit_scan_passes}` of them.
  The floor keeps a suspiciously fast first scan (an empty or barely-written topic) from producing a
  budget too small to observe anything.
  """
  @spec revisit_budget_ms(non_neg_integer()) :: pos_integer()
  def revisit_budget_ms(scan_ms), do: max(@revisit_ms, @revisit_scan_passes * scan_ms)

  @doc """
  One `SEGMENT ...` line per segment, in the order the topology reports them.

  Shared by the `topology` command and by the failure paths of `verify`, which is the point: a run
  that ends in an unread or missing block is exactly the run whose segment map is worth having, and
  re-reading it from a rerun is not the same evidence, because the cluster has moved on by then.
  """
  @spec segment_lines([map()]) :: [String.t()]
  def segment_lines(ranges) do
    for range <- ranges, segment <- range["segments"] do
      "SEGMENT range=#{range["seq"]} seq=#{segment["seq"]} state=#{segment["state"]} " <>
        "start=#{segment["start_offset"]} length=#{segment["length"]} bytes=#{segment["byte_size"]} " <>
        "primary=#{segment["primary"]} replicas=#{Enum.join(segment["replica_set"], ",")}" <>
        lost_field(segment["lost"])
    end
  end

  # The stretches a seal declared lost, as `from:count:bound`, on a segment that has any.
  defp lost_field([_ | _] = lost),
    do: " lost=" <> Enum.map_join(lost, ",", &"#{&1["from"]}:#{&1["count"]}:#{&1["bound"]}")

  defp lost_field(_none), do: ""

  # The segment map at the moment a verification failed, so the next look at it starts from evidence
  # rather than from theory. Best effort by design: a topology call that fails must not replace the
  # verdict the caller is about to report with an error about the diagnostics.
  defp report_topology(hosts, topic) do
    case topology(hosts, topic) do
      {:ok, ranges} ->
        IO.puts("segment map at the time of the failure:")
        Enum.each(segment_lines(ranges), &IO.puts/1)

      {:error, reason} ->
        IO.puts("segment map unavailable: #{inspect(reason)}")
    end
  end

  @doc """
  What a scan's outcome means, given how many acknowledged values it could not find and whether it
  finished or hit its ceiling.

  The distinction that matters: a scan cut short by its deadline read only a PREFIX of the topic, so
  values it did not reach are unread, not lost. Calling that a durability failure would be the same
  false alarm this checker was rewritten to stop making, only with a different cause, so it is
  reported as an inconclusive verification instead. A scan that settled did reach the end, so anything
  still absent is worth the alarm.

  `:missing` is where the alarm starts, not what it says. A settled scan with values absent is
  followed by one of these verdict lines, and what separates them is what the page trace shows:

    * `VERIFY OK`: the values turned up on a re-read, so they were late to this node, not lost.
    * `VERIFY FAILED ... unreachable`: the first scan skipped a block at a page boundary and a second
      read that also reached the end skipped the same one (`confirmed_boundary/3`). The values are
      acknowledged and cannot be read through the API, and no amount of waiting changes that.
    * `VERIFY INCONCLUSIVE`: only ever a scan that was cut short, either this one or the revisit's
      last pass. Nothing was established either way.
    * `VERIFY FAILED, missing ...`: a settled re-read within the budget still could not find them and
      no page boundary explains it, so the values are gone.
  """
  @spec verdict(non_neg_integer(), :settled | :timeout) :: :ok | :inconclusive | :missing
  def verdict(0, _status), do: :ok
  def verdict(_missing, :timeout), do: :inconclusive
  def verdict(_missing, :settled), do: :missing

  # Only a scan that hit its ceiling ends here, never one that reached the end: a truncated read
  # leaves a suffix unread and proves nothing about it, which is why the wording refuses to call it
  # loss. A settled scan whose values are still absent is reported by `report_unreachable/2` (the
  # trace shows a skip that persisted) or as lost (it does not), never as inconclusive.
  defp report_inconclusive(missing, budget_ms) do
    IO.puts(
      "VERIFY INCONCLUSIVE: the scan hit its #{budget_ms}ms ceiling with #{MapSet.size(missing)} " <>
        "acknowledged values unread, so it reached only a prefix of the topic. This is not evidence " <>
        "of data loss; re-run with a longer ceiling, or check whether the topic is still being " <>
        "produced to."
    )

    IO.puts("missing #{describe(missing)}")
    System.halt(1)
  end

  # The verdict for a skip that survived a second full read. A failure, not an inconclusive: the
  # values were acknowledged, both scans reached the end, and both handed out a position past them, so
  # the API cannot return them. Wording chosen so the shell harness can tell it from the lost case,
  # which is a different bug with a different owner.
  defp report_unreachable(missing, boundary) do
    IO.puts(unreachable_line(MapSet.size(missing), boundary))
    IO.puts("missing #{describe(missing)}")
    report_missing_sample(missing)
    System.halt(1)
  end

  @doc """
  The `VERIFY FAILED ... unreachable` line for a `missing` set whose skip was confirmed, given the
  `boundary` (the two bracketing pages `skipped_at/2` returned) the two reads agreed on.

  Built around the bracket rather than around the count, because the two are not the same claim. What
  the second read established is that the block between those pages cannot be reached; a value missing
  ABOVE the last page is in the same set for a duller reason (it landed after the scan walked past
  that position), and putting the whole count behind the word "unreachable" would state more than was
  measured, in the one verdict that has to be trusted on its evidence.
  """
  @spec unreachable_line(non_neg_integer(), {map(), map()}) :: String.t()
  def unreachable_line(missing_count, {before, following}) do
    "VERIFY FAILED: #{missing_count} acknowledged values are still missing after two full reads, " <>
      "of which at least the block between c-#{before.high} and c-#{following.low} of range " <>
      "#{before.range} is unreachable (both reads skipped it at the same page boundary)"
  end

  # The pass that makes the verdict. Re-reads the topic with a deadline of its own, so the revisit
  # that may follow still gets its full budget, and asks one question: is the same boundary there
  # again? Yes means the block is unreachable and re-reading further would only delay saying so. No
  # means the first scan's boundary was a moment (or the second read found the values, or this read
  # never reached the end), and the revisit takes over exactly as if the boundary had never been
  # seen. `read` carries both passes forward either way, since a value delivered once is not missing.
  #
  # A budget of its own is what makes the worst case here the first scan plus TWICE
  # `revisit_budget_ms/1`: one full budget confirming, and, when the boundary turns out to have been
  # transient, another one revisiting. Paid rather than shared, because halving the two would leave
  # each too short to reach the end of the topic, which is the one thing either pass must do to
  # conclude anything, and the transient case is rare by construction: a boundary that gets this far
  # has already been observed once.
  defp confirm_skip(router, hosts, topic, acked, read, first_scan, scan_ms) do
    IO.puts("scan trace shows a page boundary over the missing values; re-reading once to confirm it")
    budget_ms = revisit_budget_ms(scan_ms)
    started = System.monotonic_time(:millisecond)
    {fresh, router, second} = read_topic(router, topic, started + budget_ms)
    elapsed_ms = System.monotonic_time(:millisecond) - started
    read = MapSet.union(read, fresh)
    missing = MapSet.difference(acked, read)

    if MapSet.size(missing) == 0 do
      report_ok(acked, elapsed_ms)
    else
      # Decided once and carried into the verdict that prints it. Recomputing the bracket where it
      # gets reported worked only because a confirmed skip guarantees the recomputation finds one, a
      # coupling nothing in the code stated, in the one path that has to be reliable.
      case confirmed_boundary(first_scan.pages, second, missing) do
        {:ok, boundary} ->
          report_evidence(first_scan, missing, hosts, topic)
          report_unreachable(missing, boundary)

        :no ->
          revisit(router, hosts, topic, acked, read, missing, budget_ms, first_scan)
      end
    end
  end

  # Everything the cluster acknowledged is present, so the durability invariant held. The lag is
  # reported rather than swallowed: it is a real property of reading a write acknowledged through
  # another node, and a growing one would be worth investigating on its own.
  defp report_ok(acked, elapsed_ms) do
    IO.puts(
      "VERIFY OK: every acknowledged write survived " <>
        "(#{MapSet.size(acked)} values, the last of them visible on this node after #{elapsed_ms}ms)"
    )

    System.halt(0)
  end

  @doc """
  The scan's pages rendered one per line, with runs of empty pages collapsed.

  Reads as a walk: each line is one page, its range, where it was asked from and where that range goes
  on, and the span of values it carried. A scan that is merely slow shows each range's pages marching
  upward and then stopping; a scan that skipped shows a page of a range ending at a value and that range's
  next page starting well above it, which is the distinction the verdict alone could never make.
  """
  @spec page_lines([map()]) :: [String.t()]
  def page_lines(pages) do
    pages
    |> Enum.chunk_by(&(&1.count == 0))
    |> Enum.flat_map(fn
      [%{count: 0} | _] = empties -> ["PAGE (#{length(empties)} empty, positions held)"]
      carrying -> Enum.map(carrying, &page_line/1)
    end)
  end

  defp page_line(page) do
    "PAGE range=#{page.range} from=#{position_label(page.from)} to=#{position_label(page.to)} " <>
      "count=#{page.count} first=#{page.first} last=#{page.last}"
  end

  # A position is the opaque token the broker handed out (`Malachi.Position`). The checker computes nothing
  # with it; the label shows what it holds, for an operator reading the trace: the range whose read minted
  # it, then the index of a source in that range's history and an offset in it, as `issuer@source:offset`.
  # A token that does not decode is shown as its bytes.
  defp position_label(:earliest), do: "start"
  defp position_label({:position, position}), do: position_label(position)

  defp position_label(token) when is_binary(token) do
    case Malachi.Position.decode(token) do
      {:ok, %{issuer: issuer, at: {source, offset}}} -> "#{issuer}@#{source}:#{offset}"
      {:error, :invalid_position} -> "token:" <> Base.encode16(token, case: :lower)
    end
  end

  @doc """
  Where a scan walked past values it never returned, given its `pages` and the `missing` set: two
  consecutive pages of one range that bracket the lowest missing value of that range, or `nil` when no
  page boundary does.

  This is the finding the page trace exists to produce. A position handed out past records makes the
  values above the gap readable while the ones inside it never come back, which looks exactly like a slow
  scan from the outside and is nothing like it: one is a budget to raise, the other is the server handing
  out a position past data it had not made visible yet. `nil` means the trace does not explain the missing
  set, which is worth knowing too rather than inventing a boundary that fits.

  Asked per range, since a range only holds the values whose key falls in its block (`c-N` is keyed
  `kN`), and each range is read in its own order. A page is bracketed by the lowest and highest sequence
  numbers it carries, not its first and last: a value sent again after a failure lands after higher ones,
  and taking it as the page's edge would draw a boundary over values the page carried.
  """
  @spec skipped_at([map()], MapSet.t()) :: {map(), map()} | nil
  def skipped_at(pages, missing) do
    pages
    |> Enum.filter(&(&1.count > 0))
    |> Enum.group_by(& &1.range)
    |> Enum.sort()
    |> Enum.find_value(fn {_range, [page | _] = carrying} ->
      lowest = missing |> Enum.filter(&in_block?(&1, page)) |> lowest_sequence()
      bracket(carrying, lowest)
    end)
  end

  defp bracket(_carrying, nil), do: nil

  defp bracket(carrying, lowest) do
    carrying
    |> Enum.chunk_every(2, 1, :discard)
    |> Enum.find_value(fn [before, following] ->
      if brackets?(before.high, following.low, lowest), do: {before, following}
    end)
  end

  defp brackets?(high, low, lowest) when is_integer(high) and is_integer(low), do: high < lowest and low > lowest
  defp brackets?(_high, _low, _lowest), do: false

  # Whether `value` (`c-N`, keyed `kN`) belongs to the range a page came from.
  defp in_block?(value, %{block: {key_start, key_end}, size: size}) do
    case sequence_number(value) do
      nil -> false
      n -> (position = Keyspace.position_of("k#{n}", size)) >= key_start and position < key_end
    end
  end

  @doc """
  Whether the skip `skipped_at/2` found in a first scan is still there in a second one: the same page
  boundary, a page of the same range reaching the same sequence number followed by one starting at the
  same sequence number, brackets the lowest value of `missing` in both `first_pages` and `second_pages`.

  Measured twice on purpose. One scan's boundary could in principle be a single transient page (a
  fetch that came back short for a reason of the moment, with the position placed after it), and a
  verdict as strong as "unreachable" must not rest on one observation. A boundary that comes back
  identical from a fresh read started at the beginning of the topic is not a moment: it is how the
  server answers that position, which is what makes the values behind it unreachable rather than
  late. Compared by sequence number and not by page, because a fresh read is a fresh walk: what the two
  scans share, when they walked past the same block, is where the values stop and start again.

  This is the question stated over the two page traces alone, its readable form. The flow itself
  calls `confirmed_boundary/3`, which takes the second SCAN instead: whether that read reached the
  end of the topic is half the evidence, and a page trace cannot carry it.
  """
  @spec skip_confirmed?([map()], [map()], MapSet.t()) :: boolean()
  def skip_confirmed?(first_pages, second_pages, missing) do
    confirmed_boundary(first_pages, %{status: :settled, pages: second_pages}, missing) != :no
  end

  @doc """
  The boundary two full reads agreed on: `{:ok, {before, following}}` when the first scan's
  `first_pages` and the `second` scan (as `drain/3` returned it) both skip the lowest value of
  `missing` at the same pair of sequence numbers, `:no` otherwise.

  The bracket handed back is the FIRST scan's, because that is the pass whose trace the failure
  report prints, and it is returned rather than recomputed at the point of printing so that the
  verdict and the evidence behind it cannot drift apart.

  Takes the whole second scan because a truncated read confirms nothing. It stopped somewhere in the
  middle of the topic, so a boundary it did not reach is not a boundary it disagreed with, and one it
  did reach was never followed to the end: it read a PREFIX, which is exactly what `verdict/2`
  refuses to read as loss. `:no` sends the missing set to the revisit instead, where a read that
  established nothing ends INCONCLUSIVE. The first scan needs no such guard: only a settled one gets
  this far (see `verdict/2`).
  """
  @spec confirmed_boundary([map()], %{status: :settled | :timeout, pages: [map()]}, MapSet.t()) ::
          {:ok, {map(), map()}} | :no
  def confirmed_boundary(first_pages, %{status: :settled, pages: second_pages}, missing) do
    case {skipped_at(first_pages, missing), skipped_at(second_pages, missing)} do
      {{before, following}, {again_before, again_following}} ->
        if boundary(before, following) == boundary(again_before, again_following) do
          {:ok, {before, following}}
        else
          :no
        end

      _absent_in_at_least_one ->
        :no
    end
  end

  def confirmed_boundary(_first_pages, %{status: :timeout}, _missing), do: :no

  defp boundary(before, following), do: {before.range, before.high, following.low}

  defp lowest_sequence(values) do
    values |> Enum.map(&sequence_number/1) |> Enum.reject(&is_nil/1) |> Enum.min(fn -> nil end)
  end

  # The page trace at the point a scan came up short, plus the boundary that explains it when one does.
  defp report_scan(scan, missing) do
    Enum.each(page_lines(scan.pages), &IO.puts/1)

    case skipped_at(scan.pages, missing) do
      {before, following} ->
        IO.puts(
          "SCAN SKIPPED: a page of range #{before.range} reaching c-#{before.high} was followed by one " <>
            "starting at c-#{following.low}, so the position advanced past values the scan never " <>
            "returned. This is not a scan that ran out of time."
        )

      nil ->
        IO.puts("scan trace does not show a page boundary over the missing values")
    end
  end

  # Everything a non-OK verdict leaves behind, in one order: the trace of the scan that came up short,
  # then the segment map as it was at that moment. Emitted from here rather than from each verdict so
  # the two FAILED lines cannot end up describing the same run differently, which is the failure mode
  # of evidence assembled at four call sites.
  defp report_evidence(first_scan, missing, hosts, topic) do
    report_scan(first_scan, missing)
    report_topology(hosts, topic)
  end

  # Names under the count. `describe/1` says how many and how far apart, which is the shape of the
  # finding but nothing anyone can go and grep a log for; the first few names are.
  defp report_missing_sample(missing) do
    IO.puts("first missing: #{missing |> Enum.take(10) |> inspect()}")
  end

  @doc """
  A compact description of a set of `c-N` values: how many, the extremes, and whether they form one
  unbroken run. Which values are absent says more than how many: an unbroken run ending at the last
  value produced is a scan that stopped early, while a scattered set points somewhere else entirely.
  """
  @spec describe(MapSet.t()) :: String.t()
  def describe(values) do
    numbers = values |> Enum.map(&sequence_number/1) |> Enum.reject(&is_nil/1) |> Enum.sort()

    case numbers do
      [] ->
        "#{MapSet.size(values)} values: #{values |> Enum.take(5) |> inspect()}"

      _ ->
        first = List.first(numbers)
        last = List.last(numbers)
        shape = if last - first + 1 == length(numbers), do: "one unbroken run", else: "scattered"

        "#{length(numbers)} values, c-#{first} to c-#{last}, #{shape}"
    end
  end

  defp sequence_number("c-" <> digits) do
    case Integer.parse(digits) do
      {number, ""} -> number
      _ -> nil
    end
  end

  defp sequence_number(_other), do: nil

  # A missing set is not yet a verdict. Re-read the whole topic until either the missing values turn up
  # (they were late to this node, not lost) or the budget runs out (they are gone). Reached only once
  # `confirm_skip/7` has ruled out a persistent page boundary, because re-reading cannot find values
  # the API skips on every pass, and spending the budget on them would end in the wrong verdict.
  defp revisit(router, hosts, topic, acked, read, missing, budget_ms, first_scan) do
    IO.puts("#{MapSet.size(missing)} values not visible yet; re-reading for up to #{budget_ms}ms")
    started = System.monotonic_time(:millisecond)
    {read, elapsed_ms, status} = revisit_loop(router, topic, acked, read, started + budget_ms, started, :settled)
    missing = MapSet.difference(acked, read)

    cond do
      MapSet.size(missing) > 0 and status == :timeout ->
        report_evidence(first_scan, missing, hosts, topic)
        report_inconclusive(missing, budget_ms)

      MapSet.size(missing) > 0 ->
        IO.puts("VERIFY FAILED, missing #{describe(missing)}")
        report_missing_sample(missing)
        report_evidence(first_scan, missing, hosts, topic)
        System.halt(1)

      true ->
        report_ok(acked, elapsed_ms)
    end
  end

  # `status` carries whether the last re-read reached the end of the topic or was cut off by the
  # budget, because a cut-off read leaves values unread rather than proving them gone.
  defp revisit_loop(router, topic, acked, read, deadline, started, status) do
    now = System.monotonic_time(:millisecond)

    if MapSet.subset?(acked, read) or now >= deadline do
      # Everything found means the scan did its job whatever the clock says; only an unfinished search
      # inherits the timeout.
      status = if MapSet.subset?(acked, read), do: :settled, else: status
      {read, now - started, status}
    else
      Process.sleep(min(@revisit_poll_ms, deadline - now))
      # The re-read shares THIS budget rather than taking a fresh settle window of its own: otherwise
      # a retry starting just before the deadline could still run a full scan past it, and a topic
      # that keeps producing would reset that scan's patience forever, leaving the bounded revisit
      # unbounded.
      {fresh, router, scan} = read_topic(router, topic, deadline)
      revisit_loop(router, topic, acked, MapSet.union(read, fresh), deadline, started, scan.status)
    end
  end

  # --- draining (pure over an injected fetch, so its policy is testable without a cluster) ---

  @doc """
  Reads the topic from the start into a set of values, one range at a time in turn, treating an empty page
  as "nothing right now" rather than "nothing left": the scan only ends once pages keep coming back empty
  for `:settle_ms`, and every active range has answered one within that stretch. Any page carrying records
  resets that patience, so a long log still drains in one pass; a range that only ever answered with a
  routing retry keeps the scan open until its deadline, which ends it `:timeout`, never `:settled`.

  Returns `{values, state, scan}`, where `scan` is `%{status: :settled | :timeout, pages: [page]}`.
  `:timeout` means the absolute `:deadline` cut the scan short, so `values` is a PREFIX of the topic and
  the caller must not read a missing value as a lost one. `pages` is one entry per page, in order, each
  `%{range: r, block: block, size: size, from: position, to: position, count: n, first: value, last:
  value, low: seq, high: seq}`: see `page_lines/1` and `skipped_at/2` for what it answers, which is
  whether a scan that came up short ran out of time or walked past records. The status travels inside the
  map rather than beside it so a caller cannot take one and forget the other.

  `fetch` is `(state -> {:ok, page, state} | {:retry, wait_ms, state} | {:error, reason})`, a page being
  `%{range: r, active: [r], block: block, size: size, from: position, to: position, values: [value]}` (as
  `Malachi.Loadtest.Fetcher.fetch_page/3` gives it), injected so this policy can be exercised without a
  cluster; `:sleep` and `:now` are injected for the same reason. `{:retry, wait_ms, state}` is a routing
  answer (a redirect, a dropped connection, routes held back) that is no page: the scan waits that long,
  within its deadline, and asks again. Anything else is fatal: a failed read is not an empty log, and the
  caller must not turn it into one.
  """
  def drain(fetch, state, opts \\ []) do
    settle_ms = Keyword.get(opts, :settle_ms, @drain_settle_ms)
    now = Keyword.get(opts, :now, fn -> System.monotonic_time(:millisecond) end)

    config = %{
      settle_ms: settle_ms,
      poll_ms: Keyword.get(opts, :poll_ms, @drain_poll_ms),
      sleep: Keyword.get(opts, :sleep, &Process.sleep/1),
      now: now,
      on_error: Keyword.get(opts, :on_error, &halt_on_fetch_error/1),
      # An absolute ceiling on the whole scan, separate from the settle budget. The settle deadline is
      # reset by every page that carries records, which is what lets a long log drain in one pass, but
      # it also means a topic that keeps producing could hold the scan open indefinitely. A caller
      # working to its own budget (the revisit loop) passes that budget here so the scan cannot outlive
      # it. `:infinity` for a scan that should run until the log is quiet.
      deadline: Keyword.get(opts, :deadline, :infinity)
    }

    acc = %{values: MapSet.new(), pages: [], quiet: MapSet.new(), answered: MapSet.new()}
    drain_loop(fetch, state, acc, now.() + settle_ms, config)
  end

  defp drain_loop(fetch, state, acc, settle_deadline, config) do
    if expired?(config, config.deadline) do
      finish_scan(acc, state, :timeout)
    else
      drain_page(fetch, state, acc, settle_deadline, config)
    end
  end

  defp drain_page(fetch, state, acc, settle_deadline, config) do
    case fetch.(state) do
      {:ok, %{values: []} = page, state} ->
        acc = record_page(acc, page)
        acc = %{acc | answered: MapSet.put(acc.answered, page.range)}

        if expired?(config, settle_deadline) and MapSet.subset?(MapSet.new(page.active), acc.answered) do
          # Quiet for a whole settle window, every active range having said so: the topic is drained, which
          # is a real end of scan.
          finish_scan(acc, state, :settled)
        else
          # The ranges are asked in turn, so one empty page says nothing about the others: the scan waits
          # only once a range comes back empty again before any page carried records, which is a whole
          # round of nothing. Never past the caller's ceiling: a poll that would overshoot it is cut to
          # whatever is left. The range keeps where it was asked from, so the next look resumes there
          # rather than past values it never read.
          acc =
            if MapSet.member?(acc.quiet, page.range) do
              config.sleep.(capped(config, config.poll_ms))
              %{acc | quiet: MapSet.new([page.range])}
            else
              %{acc | quiet: MapSet.put(acc.quiet, page.range)}
            end

          drain_loop(fetch, state, acc, settle_deadline, config)
        end

      {:ok, page, state} ->
        # Progress resets the patience: only an uninterrupted stretch of nothing ends the scan. The
        # absolute deadline above is what keeps that reset from running forever.
        acc = record_page(acc, page)
        acc = %{acc | values: Enum.into(page.values, acc.values), quiet: MapSet.new(), answered: MapSet.new()}
        drain_loop(fetch, state, acc, config.now.() + config.settle_ms, config)

      {:retry, wait_ms, state} ->
        config.sleep.(capped(config, wait_ms))
        drain_loop(fetch, state, acc, settle_deadline, config)

      other ->
        config.on_error.(other)
    end
  end

  # One entry per page, in the order the scan read them. The whole point is to be able to answer WHERE a
  # scan stopped seeing values it should have seen: a page of a range that ends at one sequence number
  # followed, in that range, by a page that starts well above it is a position handed out past records,
  # which is a different finding from a scan that ran out of time, and the two were indistinguishable from
  # the outside. Kept even on a clean scan, since it costs one small map per page and the run that turns
  # out to need it is never the one you decided to instrument.
  defp record_page(acc, page) do
    sequences = page.values |> Enum.map(&sequence_number/1) |> Enum.reject(&is_nil/1)

    entry = %{
      range: page.range,
      block: page.block,
      size: page.size,
      from: page.from,
      to: page.to,
      count: length(page.values),
      first: List.first(page.values),
      last: List.last(page.values),
      low: Enum.min(sequences, fn -> nil end),
      high: Enum.max(sequences, fn -> nil end)
    }

    %{acc | pages: [entry | acc.pages]}
  end

  defp finish_scan(acc, state, status) do
    {acc.values, state, %{status: status, pages: Enum.reverse(acc.pages)}}
  end

  defp expired?(_config, :infinity), do: false
  defp expired?(config, deadline), do: config.now.() >= deadline

  defp capped(%{deadline: :infinity}, ms), do: ms
  defp capped(config, ms), do: max(0, min(ms, config.deadline - config.now.()))

  defp halt_on_fetch_error(other) do
    IO.puts("fetch failed: #{inspect(other)}")
    System.halt(1)
  end

  @doc """
  One read of the whole of `topic` from the start, within `deadline`, by a reader of its own
  (`fetch_range` on every range in turn, each range kept at the end it reached; see `drain/3`), so a
  re-read never resumes where an earlier one stopped. Returns the values, the router as the reader left it
  (routes it read again on the way included), and the scan.
  """
  @spec read_topic(Router.t(), String.t(), integer()) :: {MapSet.t(), Router.t(), map()}
  def read_topic(router, topic, deadline) do
    {values, reader, scan} = read_on(reader(router), topic, deadline: deadline)
    Fetcher.close(reader)
    {values, reader.router, scan}
  end

  @doc "A reader of a topic from the start, for `read_on/3`. Closed with `Malachi.Loadtest.Fetcher.close/1`."
  @spec reader(Router.t()) :: Fetcher.t()
  def reader(router) do
    older = {@older_fetch_range_key, &page_of_older_release/1}
    Fetcher.new(router, @conn_opts, at_tail: :wait, max: @page_records, older: older)
  end

  @doc "One `drain/3` of `topic` by `reader`, from where it stopped, with that function's options."
  @spec read_on(Fetcher.t(), String.t(), keyword()) :: {MapSet.t(), Fetcher.t(), map()}
  def read_on(reader, topic, opts), do: drain(read_page(topic), reader, opts)

  @doc """
  The payload of a page as releases before 0.30.0 answer a `fetch_range`, as the page this tree's client reads: the same
  fields, then a single batch whose records carry their positions, which is a page of that one batch now.
  """
  @spec page_of_older_release(binary()) :: binary()
  def page_of_older_release(<<len::8, _rest::binary>> = page) do
    # the token and its length, then ack, skip, backlog, expired and expired_exact
    size = 1 + len + 10 + 4 + 8 + 8 + 1
    <<fields::binary-size(size), batch::binary>> = page
    <<fields::binary, 0::16, 1::8, 1::16, batch::binary>>
  end

  # A page over the wire. Routing answers are no page and no failure: the routes moved (a failover sealed
  # the segment a range was read from), a connection dropped or could not be made, or the routes are held
  # back after a failed read; the reader reads them again on its next fetch. A refusal is fatal.
  defp read_page(topic) do
    fn reader -> reader |> Fetcher.fetch_page(topic, System.monotonic_time(:millisecond)) |> page_answer() end
  end

  @doc """
  What `drain/3` makes of a `Malachi.Loadtest.Fetcher.fetch_page/3` answer: a page; a routing answer
  (the routes moved, are held back, or a connection dropped or could not be made, or the routes could not
  be read) as a retry after how long it says, or at once for a redirect; any other refusal as fatal.
  """
  @spec page_answer({Fetcher.t(), Fetcher.result()}) ::
          {:ok, map(), Fetcher.t()} | {:retry, non_neg_integer(), Fetcher.t()} | {:error, term()}
  def page_answer({reader, {:page, page}}), do: {:ok, page, reader}
  def page_answer({reader, :redirected}), do: {:retry, 0, reader}
  def page_answer({reader, {:held, ms}}), do: {:retry, ms, reader}
  def page_answer({reader, :dropped}), do: {:retry, @retry_sleep_ms, reader}
  def page_answer({reader, {:error, reason}}) when reason in @routing_errors, do: {:retry, @retry_sleep_ms, reader}
  def page_answer({_reader, {:error, reason}}), do: {:error, reason}

  # "host" or "host:port", the port 4040 when not given.
  defp parse_hosts(hosts) do
    for host <- String.split(hosts, ",", trim: true) do
      case String.split(String.trim(host), ":") do
        [name, port] -> {name, String.to_integer(port)}
        [name] -> {name, 4040}
      end
    end
  end

  # --- produce ---

  @doc """
  Produces `c-1`, `c-2`, ... (keyed `k1`, `k2`, ...) to `topic` until `deadline`, one new value every
  `#{@rate_sleep_ms}`ms while the producer has room, through a producer stream on each range with up to
  `#{@inflight}` appends in flight, and hands every value the cluster acknowledged to `acked` as its
  acknowledgement comes. A value whose append failed (refused, or in flight on a connection that dropped)
  is sent again before any new one: it was never acknowledged, so it may legitimately be absent or
  present twice, both fine. At the deadline no new value goes out, and the appends still in flight get
  `#{@final_acks_ms}`ms to be answered. Returns how many values it handed out.

  With `stamped: true`, `acked` is handed `{value, sent_ms}` instead: the epoch millisecond its append was sent at,
  which is its acknowledgement less the latency the producer measured. A record's age counts from no later than that,
  since it is stored before it is acknowledged, so an age judged by the acknowledgement would call an expired record
  lost.

  Every `:progress_ms` (#{@progress_ms} unless given), and once at the end, it hands `:report` (`IO.puts/1`
  unless given) a `PRODUCE` line: the values handed out and acknowledged so far, those waiting to be sent
  again, what routing did (`Malachi.Loadtest.Producer.stats/1`, counted from the start), the records
  refused since the last line by reason (`refused=`, the reason the broker or the client named) and in all
  (`refused_total=`), and the wall clock in epoch seconds (`at_epoch=`), so a drill whose acknowledgements
  stopped shows when and how, against the drill's own epoch stamps. The last line also carries when the
  window began (`started_epoch=`) and when it was due to end (`deadline_epoch=`), both in epoch seconds
  and taken once at the start, so a drill can tell whether a wait of its own fell inside the window.
  """
  @spec produce_window(Router.t(), String.t(), integer(), (String.t() -> any()), keyword()) :: non_neg_integer()
  def produce_window(router, topic, deadline, acked, opts \\ []) do
    stamped? = Keyword.get(opts, :stamped, false)
    report = Keyword.get(opts, :report, &IO.puts/1)
    progress_ms = Keyword.get(opts, :progress_ms, @progress_ms)
    producer = Producer.new(router, @conn_opts, max_inflight: @inflight, label: "malachi-chaos-checker")
    # the first value is due at once (monotonic time can be negative, so not at 0)
    now = System.monotonic_time(:millisecond)
    # the window's ends in wall-clock seconds, converted once with a single rounding: the OS clock read
    # first, so the deadline it gives is never later than the monotonic one the loop stops at
    os = System.os_time()
    mono = System.monotonic_time()
    started_epoch = System.convert_time_unit(os, :native, :second)

    deadline_epoch =
      System.convert_time_unit(
        os + (System.convert_time_unit(deadline, :millisecond, :native) - mono),
        :native,
        :second
      )

    state = %{
      producer: producer,
      topic: topic,
      deadline: deadline,
      # what `acked` is given: the value, or with `:stamped` the value and when it was sent
      acked: if(stamped?, do: acked, else: fn {value, _sent_ms} -> acked.(value) end),
      next: 1,
      pending: [],
      due: now,
      acked_count: 0,
      started: now,
      next_report: now + progress_ms,
      progress_ms: progress_ms,
      report: report,
      refused: %{},
      refused_total: 0
    }

    state = produce_loop(state)
    {producer, events, _idle_or_timeout} = Producer.await(state.producer, @final_acks_ms)
    state = take_events(%{state | producer: producer}, events)

    report_progress(
      state,
      System.monotonic_time(:millisecond),
      " started_epoch=#{started_epoch} deadline_epoch=#{deadline_epoch}"
    )

    Producer.close(producer)
    state.next - 1
  end

  defp report_progress(state, now, tail \\ "") do
    state.report.(
      "PRODUCE t=#{div(now - state.started, 1000)}s handed=#{state.next - 1} acked=#{state.acked_count} " <>
        "resend=#{length(state.pending)} routing=#{inspect(Producer.stats(state.producer))} " <>
        "refused=#{inspect(state.refused)} refused_total=#{state.refused_total} " <>
        "at_epoch=#{System.os_time(:second)}" <> tail
    )

    %{state | next_report: now + state.progress_ms, refused: %{}}
  end

  defp produce_loop(state) do
    now = System.monotonic_time(:millisecond)
    # past the deadline only the last report is due, written once the final acknowledgements are in: a loop
    # woken late (a busy host) would otherwise write a progress line right before it
    state = if now < state.deadline and now >= state.next_report, do: report_progress(state, now), else: state

    cond do
      now >= state.deadline ->
        state

      now >= state.due and Producer.room?(state.producer) ->
        {entry, state} = next_entry(state)
        {producer, events} = Producer.produce(state.producer, state.topic, [entry], now)

        %{state | producer: producer, due: now + @rate_sleep_ms}
        |> take_events(events)
        |> produce_loop()

      true ->
        # Waiting for the next value's turn, or for room: the producer's own messages are taken meanwhile,
        # and its backoffs run, so an acknowledgement is written as it comes.
        wait =
          max(
            0,
            min(state.deadline, if(Producer.room?(state.producer), do: state.due, else: now + @rate_sleep_ms)) - now
          )

        {producer, events, _idle_or_timeout} = Producer.await(state.producer, wait, &waited_for(&1, state))

        %{state | producer: producer}
        |> take_events(events)
        |> produce_loop()
    end
  end

  # While the producer has no room, room is what the loop waits for; while it has room, the clock.
  defp waited_for(producer, state), do: not Producer.room?(state.producer) and Producer.room?(producer)

  # A value sent again before a new one, so a failure is retried at once rather than behind the window.
  defp next_entry(%{pending: [entry | rest]} = state), do: {entry, %{state | pending: rest}}

  defp next_entry(state) do
    value = "c-#{state.next}"
    {{value, Record.new(value, key: "k#{state.next}")}, %{state | next: state.next + 1}}
  end

  defp take_events(state, events) do
    Enum.reduce(events, state, fn
      # Confirmed by the cluster: this write must now survive anything the chaos does.
      {:acked, entries, latency_us}, state ->
        sent_ms = System.os_time(:millisecond) - div(latency_us, 1_000)
        Enum.each(entries, fn {value, _record} -> state.acked.({value, sent_ms}) end)
        %{state | acked_count: state.acked_count + length(entries)}

      # Refused, or in flight on a dropped connection: sent again, and counted by the reason it came with.
      {:failed, entries, reason}, state ->
        n = length(entries)

        %{
          state
          | pending: entries ++ state.pending,
            refused: Map.update(state.refused, reason, n, &(&1 + n)),
            refused_total: state.refused_total + n
        }
    end)
  end

  # --- verify ---

  # --- topology (dashboard HTTP) ---

  # Logs into the first reachable node's dashboard and fetches the topic drill-down. Plain :httpc
  # (the dashboard speaks HTTP/1.1 on 4041); the Bearer token comes from POST /token, the same
  # credentials the wire connection uses.
  # Starts :inets here rather than at each call site: the dashboard is now read from the verify
  # failure paths too, and an http client that is only started on one of them is a diagnostic that
  # works everywhere except where it is needed. `ensure_all_started` is idempotent.
  defp topology(hosts, topic) do
    {:ok, _apps} = Application.ensure_all_started(:inets)
    request_topology(hosts, topic)
  end

  defp request_topology([], _topic), do: {:error, :no_reachable_dashboard}

  # The dashboard listens on its own port (4041) on each host, whatever port the wire is on there.
  defp request_topology([{host, _wire_port} | rest], topic) do
    base = "http://#{host}:4041"
    login_body = Jason.encode!(%{username: "admin", password: "admin123"})
    http_opts = [timeout: 5_000]
    opts = [body_format: :binary]

    with {:ok, login} <- dashboard_login(base, login_body, http_opts, opts),
         {:ok, %{"token" => token}} <- Jason.decode(login),
         auth = [{~c"authorization", ~c"Bearer #{token}"}],
         {:ok, {{_http2, 200, _msg2}, _hdrs2, detail}} <-
           :httpc.request(:get, {~c"#{base}/topic?name=#{topic}", auth}, http_opts, opts),
         {:ok, %{"ranges" => ranges}} <- Jason.decode(detail) do
      {:ok, ranges}
    else
      _error when rest != [] -> request_topology(rest, topic)
      error -> {:error, error}
    end
  end

  @doc """
  Logs in to the dashboard at `base` and returns the JSON body that carries the Bearer token. POST /token is
  the scripts' login. A node on a release from before it existed has no such route: it asks for a session
  before it routes, so it answers 401 there, and its /login still returns the token in the body. So any HTTP
  answer from /token but a 200 is tried again on /login, which lets the upgrade drill read a cluster
  mid-upgrade. A node that answers neither leaves the /token answer as the reason: on a current node /login
  refuses a script outright, and its refusal would hide the one that matters (a wrong password, say). A node
  that does not answer at all is not asked twice.
  """
  def dashboard_login(base, body, http_opts, opts) do
    case :httpc.request(:post, {~c"#{base}/token", [], ~c"application/json", body}, http_opts, opts) do
      {:ok, {{_http, 200, _msg}, _hdrs, login}} ->
        {:ok, login}

      {:ok, {{_http, _status, _msg}, _hdrs, _body}} = refused ->
        case :httpc.request(:post, {~c"#{base}/login", [], ~c"application/json", body}, http_opts, opts) do
          {:ok, {{_http, 200, _msg}, _hdrs, login}} -> {:ok, login}
          _also_refused -> {:error, refused}
        end

      unreachable ->
        {:error, unreachable}
    end
  end

  # --- connection plumbing ---

  # A router bootstrapped from the first host that serves the stream keys before `deadline`, and that
  # connection, still open, for what the caller asks over it (creating the topic). A node that does not
  # serve them yet is asked again, the next host first: a cluster flag reaches each node on its own next
  # refresh, so the node asked right after the flag went on can still be behind. Past the deadline, the
  # last answer is the reason the run stops.
  defp stream_router(hosts, deadline, idx \\ 0) do
    {conn, address} = connect_retry(hosts, idx, deadline)

    case Router.bootstrap(Router.new(address), conn) do
      {:ok, router, conn} ->
        if Router.streams_enabled?(router) do
          {router, conn}
        else
          Conn.close(conn)
          why = "#{inspect(address)} does not serve the stream keys: the producer_streams flag is off"
          stream_router_again(hosts, deadline, idx, why)
        end

      {:error, _no_or_malformed, conn} ->
        Conn.close(conn)
        stream_router_again(hosts, deadline, idx, "#{inspect(address)} does not answer cluster_state")

      {:error, reason} ->
        stream_router_again(
          hosts,
          deadline,
          idx,
          "could not read the cluster state from #{inspect(address)}: #{inspect(reason)}"
        )
    end
  end

  defp stream_router_again(hosts, deadline, idx, why) do
    if System.monotonic_time(:millisecond) >= deadline do
      IO.puts(why)
      System.halt(1)
    end

    Process.sleep(@retry_sleep_ms)
    stream_router(hosts, deadline, idx + 1)
  end

  defp connect_retry(hosts, idx, deadline) do
    if System.monotonic_time(:millisecond) >= deadline do
      IO.puts("could not connect before the deadline")
      System.halt(1)
    end

    {host, port} = address = Enum.at(hosts, rem(idx, length(hosts)))

    with {:ok, conn} <- Conn.connect(Keyword.merge(@conn_opts, host: host, port: port)),
         {:ok, conn} <- Conn.authenticate(conn, @conn_opts) do
      {conn, address}
    else
      _err ->
        Process.sleep(@retry_sleep_ms)
        connect_retry(hosts, idx + 1, deadline)
    end
  rescue
    _any ->
      Process.sleep(@retry_sleep_ms)
      connect_retry(hosts, idx + 1, deadline)
  end

  defp ensure_topic(conn, topic) do
    {:ok, _code, _resp, _conn} = Conn.request(conn, Wire.create_topic_key(), 1, Wire.encode_create_topic_req(topic, 8))
    :ok
  end
end

# Running a mode is what this file is for everywhere except a test, which requires it to exercise
# `drain/3` and would otherwise be halted by `main/1` on the way in. The environment already answers
# the question, so no knob is invented for it: the drill runs the checker through `mix run` in the
# loadtest image (MIX_ENV=dev), and only `mix test` is :test.
unless Mix.env() == :test do
  ChaosChecker.main(System.argv())
end
