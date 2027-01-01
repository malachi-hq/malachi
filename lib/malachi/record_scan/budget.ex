defmodule Malachi.RecordScan.Budget do
  @moduledoc """
  What record searches are allowed on one node, and when the next read may run: the pure state behind
  `Malachi.RecordScan.Governor`, with time passed in.

  ## Slots

  Every process that searches takes a slot first (`admit/5`), and a refusal costs no read:

    * `:search`, on the node that received the request, at most `searches` of them;
    * `:reader`, on the node that runs the reads, at most `readers`;
    * `:record`, a single record read, at most `record_reads`, apart from the others so that open searches
      never keep a record from opening;
    * `:lag`, a reader of how old the first unread records of a consumer group are
      (`Malachi.Consumer.FirstUnread`), at most `lag_reads`. It is nobody's search, so no user's limit counts it.

  One user holds at most `searches_per_user` searches on a node, counting a search once however many of its
  slots are on that node, and at most `record_reads_per_user` record reads.

  ## Read turns

  A read runs in the process that appends to the range, so a node runs one at a time, handed out in the
  order they were asked for (`request_turn/3`, `grant/2`), but a `:lag` holder waits for as long as anybody else
  does: an operator's search is not held up by a number somebody watches. The read is charged when it ends (`finish_turn/5`):
  the charge comes off a balance refilled at `read_bytes_per_sec`, at most one second's worth, and the next
  read waits while the balance is negative. Each read also buys a pause of four times its duration, at most
  five seconds, so the reads of a node keep the append process busy about a fifth of the time whatever their
  size, and a single slow read cannot make the pause longer than that.

  The charge (`charge/2`) is an estimate of the read's cost, not of what it delivered: the bytes the store
  returned before any filter (at least a window), the window the store reads ahead, and for a sealed
  segment the index the store reads again on each call.
  """

  alias Malachi.RecordScan.Limits

  @window 256 * 1024
  @pause_factor 4
  @max_pause_ms 5_000

  @type kind :: :search | :reader | :record | :lag
  @type holder :: term()
  @type user :: String.t()

  @type t :: %__MODULE__{
          limits: Limits.t(),
          slots: %{holder() => {kind(), user(), term()}},
          waiting: [{holder(), term()}],
          turn: holder() | nil,
          balance: integer(),
          refilled_at: integer(),
          pause_until: integer()
        }

  @enforce_keys [:limits, :refilled_at, :pause_until]
  defstruct limits: nil,
            slots: %{},
            waiting: [],
            turn: nil,
            balance: 0,
            refilled_at: nil,
            pause_until: nil

  @doc """
  A node with no search, a full balance and no pause, at time `now` in milliseconds. Monotonic time can be
  negative, so nothing here takes zero for the past.
  """
  @spec new(Limits.t(), integer()) :: t()
  def new(%Limits{} = limits, now),
    do: %__MODULE__{limits: limits, balance: limits.read_bytes_per_sec, refilled_at: now, pause_until: now}

  @doc "The window the store reads per call, and the least a read is charged for what it returned."
  @spec window() :: pos_integer()
  def window, do: @window

  @doc """
  What a read that returned `bytes` (before any filter) is charged: at least a window for what it returned,
  plus the window the store reads ahead, plus the index for a sealed segment.
  """
  @spec charge(non_neg_integer(), boolean()) :: pos_integer()
  def charge(bytes, sealed?) when is_integer(bytes) and bytes >= 0 do
    max(bytes, @window) + @window + if(sealed?, do: @window, else: 0)
  end

  @doc """
  Gives `holder` a slot of `kind` for `user`'s search `search_id`. `{:error, :busy}` when the node has no
  slot of that kind left, `{:error, :user_busy}` when the user has none left on this node.
  """
  @spec admit(t(), holder(), kind(), user(), term()) :: {:ok, t()} | {:error, :busy | :user_busy | :already_admitted}
  def admit(%__MODULE__{} = budget, holder, kind, user, search_id) when kind in [:search, :reader, :record, :lag] do
    cond do
      Map.has_key?(budget.slots, holder) -> {:error, :already_admitted}
      node_full?(budget, kind) -> {:error, :busy}
      user_full?(budget, kind, user, search_id) -> {:error, :user_busy}
      true -> {:ok, %{budget | slots: Map.put(budget.slots, holder, {kind, user, search_id})}}
    end
  end

  defp node_full?(budget, :search), do: count(budget, &(&1 == :search)) >= budget.limits.searches
  defp node_full?(budget, :record), do: count(budget, &(&1 == :record)) >= budget.limits.record_reads
  defp node_full?(budget, :lag), do: count(budget, &(&1 == :lag)) >= budget.limits.lag_reads
  defp node_full?(budget, :reader), do: count(budget, &(&1 == :reader)) >= budget.limits.readers

  defp count(budget, kind?), do: Enum.count(budget.slots, fn {_holder, {kind, _user, _id}} -> kind?.(kind) end)

  defp user_full?(_budget, :lag, _user, _search_id), do: false

  defp user_full?(budget, :record, user, _search_id) do
    held = Enum.count(budget.slots, fn {_holder, slot} -> match?({:record, ^user, _id}, slot) end)
    held >= budget.limits.record_reads_per_user
  end

  defp user_full?(budget, _search_kind, user, search_id) do
    searches =
      for {_holder, {kind, ^user, id}} <- budget.slots, kind in [:search, :reader], into: MapSet.new(), do: id

    not MapSet.member?(searches, search_id) and MapSet.size(searches) >= budget.limits.searches_per_user
  end

  @doc "The slot `holder` holds, if any."
  @spec slot(t(), holder()) :: {kind(), user(), term()} | nil
  def slot(%__MODULE__{} = budget, holder), do: Map.get(budget.slots, holder)

  @doc "How many slots of each kind are taken."
  @spec in_use(t()) :: %{kind() => non_neg_integer()}
  def in_use(%__MODULE__{} = budget) do
    Enum.reduce(budget.slots, %{search: 0, reader: 0, record: 0, lag: 0}, fn {_holder, {kind, _user, _id}}, acc ->
      Map.update!(acc, kind, &(&1 + 1))
    end)
  end

  @doc """
  Queues `holder` for a read turn, to be told through `ticket` when `grant/2` hands it out. A holder with no
  slot gets `{:error, :not_admitted}`, and one already queued or holding the turn `{:error, :already_queued}`.
  """
  @spec request_turn(t(), holder(), term()) :: {:ok, t()} | {:error, :not_admitted | :already_queued}
  def request_turn(%__MODULE__{} = budget, holder, ticket) do
    cond do
      not Map.has_key?(budget.slots, holder) -> {:error, :not_admitted}
      budget.turn == holder or queued?(budget, holder) -> {:error, :already_queued}
      true -> {:ok, %{budget | waiting: budget.waiting ++ [{holder, ticket}]}}
    end
  end

  defp queued?(budget, holder), do: Enum.any?(budget.waiting, &match?({^holder, _ticket}, &1))

  @doc """
  Hands the turn to the first holder waiting, a `:lag` one only when no other waits, when no read runs, the pause is over and the balance is not
  negative. Answers `{granted, budget, wait}`: `granted` is `{holder, ticket}` or nil, and `wait` how many
  milliseconds from `now` to ask again (nil when nobody waits or a read runs, whose end asks again).
  """
  @spec grant(t(), integer()) :: {{holder(), term()} | nil, t(), non_neg_integer() | nil}
  def grant(%__MODULE__{} = budget, now) do
    budget = refill(budget, now)

    cond do
      budget.turn != nil or budget.waiting == [] ->
        {nil, budget, nil}

      wait(budget, now) > 0 ->
        {nil, budget, wait(budget, now)}

      true ->
        {holder, _ticket} = next = Enum.find(budget.waiting, hd(budget.waiting), &(not lag?(budget, &1)))
        {next, %{budget | waiting: List.delete(budget.waiting, next), turn: holder}, nil}
    end
  end

  defp lag?(budget, {holder, _ticket}), do: match?({:lag, _user, _id}, Map.get(budget.slots, holder))

  defp wait(budget, now) do
    rate = budget.limits.read_bytes_per_sec
    debt = if budget.balance < 0, do: div(-budget.balance * 1000 + rate - 1, rate), else: 0
    max(budget.pause_until - now, debt)
  end

  defp refill(budget, now) do
    rate = budget.limits.read_bytes_per_sec
    earned = div((now - budget.refilled_at) * rate, 1000)
    %{budget | balance: min(rate, budget.balance + earned), refilled_at: now}
  end

  @doc """
  Ends `holder`'s turn: its read took `duration_ms` and is charged `charged` bytes. `{:error, :no_turn}`
  when `holder` does not hold the turn.
  """
  @spec finish_turn(t(), holder(), non_neg_integer(), integer(), non_neg_integer()) :: {:ok, t()} | {:error, :no_turn}
  def finish_turn(%__MODULE__{turn: holder} = budget, holder, charged, now, duration_ms)
      when holder != nil and is_integer(charged) and charged >= 0 and is_integer(duration_ms) and duration_ms >= 0 do
    budget = refill(budget, now)
    pause = min(@pause_factor * duration_ms, @max_pause_ms)
    {:ok, %{budget | turn: nil, balance: budget.balance - charged, pause_until: now + pause}}
  end

  def finish_turn(%__MODULE__{} = _budget, _holder, _charged, _now, _duration_ms), do: {:error, :no_turn}

  @doc """
  Forgets `holder`: its slot, its place in the queue and the turn it held. What a turn ended this way read
  is not charged, since nobody reported it, but the pause still starts, from `now`, at its longest: a holder
  that went away mid read may have left the read running.
  """
  @spec drop(t(), holder(), integer()) :: t()
  def drop(%__MODULE__{} = budget, holder, now) do
    budget = %{budget | slots: Map.delete(budget.slots, holder), waiting: unqueue(budget.waiting, holder)}

    if budget.turn == holder,
      do: %{budget | turn: nil, pause_until: max(budget.pause_until, now + @max_pause_ms)},
      else: budget
  end

  @doc "Takes `holder` out of the queue, leaving its slot and any turn it holds."
  @spec leave_queue(t(), holder()) :: t()
  def leave_queue(%__MODULE__{} = budget, holder), do: %{budget | waiting: unqueue(budget.waiting, holder)}

  defp unqueue(waiting, holder), do: Enum.reject(waiting, &match?({^holder, _ticket}, &1))
end
