defmodule Malachi.Broker.Skip do
  @moduledoc """
  One stretch of a range's history that a consume read moved a consumer past because it was no longer
  served: expired by retention, past its messages' TTL, removed by an operator, purged below the range's logical start, or lost with
  damaged frames, declared by a segment's seal or found by the read. `Malachi.Broker.read_consume/5` returns one
  per stretch it stepped over, so the layers above can tell an operator which reader lost data.

  The fields:

    * `range_id` - the range being consumed.
    * `source_range_id` - the range whose data was missing: the consumed range itself, or one of its
      sealed ancestors when the read was still draining the pre-split history.
    * `from` - the source offset the reader was positioned at when the data was found missing.
    * `offsets` - how many offsets were stepped over, or `:unknown` when an ancestor has no segment left
      and its end was not recovered after a restart, so only the fact of the skip is known.
    * `origin` - `:start` when the reader began without a position (a new group, or a child range after
      a split, which starts over its ancestors), `:cursor` when it resumed from one it held. Only the
      second is a reader that fell behind retention.
    * `source` - `:self` or `:ancestor`.
    * `cause` - `:purged` for a stretch below the source's logical start, set by an operator's purge
      (#198); `:expired` for a stretch at or above it: data retention or an operator removed, or a hole
      between segments. A step that crosses the logical start is reported as two skips. The rule is by
      position: below the start the purge is the cause even where retention had already deleted the
      segments, and a purged stretch stays `:purged` after retention reclaims its segments. `:lost` for a
      stretch the segment's seal declared lost (`Malachi.Metadata.lost/1`): the frames that held it rotted on
      the only copy, and the records on both sides of it are served. `:lost` too for the rest of an ancestor's
      segment, from a frame that no copy that answered could read. A replica on a node this one is not connected to is
      not asked, and may hold those records whole: the reader is moved past them all the same.
      `:ttl` for offsets retention removed because every message in them was past its TTL
      (`Malachi.Metadata.ttl_span/1`): the reader would not have been given them, so it lost nothing.
    * `bound` - `:exact`, or `:upper_bound` for a lost stretch whose size the seal only bounded (the damage
      ran to the end of the file, so its size is counted from the bytes it took), or the rest of an ancestor's
      segment, where records past the damage may be intact.

  The count comes from segment boundaries, never from the gaps between record offsets, so a segment
  whose offsets are sparse by design is not reported. It counts OFFSETS, not records lost: reading an
  ancestor delivers only the child's key slice of it, so an ancestor skip is an upper bound on what this
  child missed (`span/1` says `:upper_bound`).
  """

  @enforce_keys [:range_id, :source_range_id, :from, :offsets, :origin, :source, :cause]
  defstruct @enforce_keys ++ [bound: :exact]

  @type t :: %__MODULE__{
          range_id: Malachi.Metadata.range_id(),
          source_range_id: Malachi.Metadata.range_id(),
          from: non_neg_integer(),
          offsets: pos_integer() | :unknown,
          origin: origin(),
          source: source(),
          cause: cause(),
          bound: Malachi.Log.Holes.bound()
        }

  @typedoc "Whether the reader began without a position or resumed from one it held."
  @type origin :: :start | :cursor

  @typedoc "Whether the stretch was the range's own or one of its ancestors'."
  @type source :: :self | :ancestor

  @typedoc "Why the stretch was no longer served."
  @type cause :: :expired | :purged | :lost | :ttl

  @typedoc "How far `offsets` can be trusted as a count of what this reader missed."
  @type span :: :exact | :upper_bound | :unknown

  @doc """
  `:unknown` when the size of the skip is not known, `:upper_bound` for a skip over an ancestor (the
  reader would only have received its own key slice of it) or one whose size is itself a ceiling, `:exact`
  otherwise.
  """
  @spec span(t()) :: span()
  def span(%__MODULE__{offsets: :unknown}), do: :unknown
  def span(%__MODULE__{bound: :upper_bound}), do: :upper_bound
  def span(%__MODULE__{source: :ancestor}), do: :upper_bound
  def span(%__MODULE__{source: :self}), do: :exact
end
