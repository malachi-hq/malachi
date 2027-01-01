defmodule Malachi.Console.AuditRead do
  @moduledoc """
  The audit read of `GET /api/v1/audit` and `GET /api/v1/audit/{audit_id}` across the cluster: what a request may
  ask (`request/1`), what each node is asked (`node_query/2`), and how their answers make one page (`page/3`) or
  one request with its outcomes (`detail/1`).

  Every node keeps its own audit log, so a page asks every alive node for its next rows
  (`Malachi.Console.Reads.audit/1`) and merges them newest first, by `{-timestamp, node, audit_id}`. A node walks at
  most 10,000 index entries a page, so a node with few matches answers where it stopped (its frontier) rather than
  a full page. The merge keeps only what no node can still have something newer than, so the page ends at the
  smallest frontier of the nodes not at their end (and at the page's last row when more were found), and the token
  resumes there: a node named before the cut's node, in string order, resumes after every entry of the cut's
  millisecond, one named after resumes at it, and the cut's own node after its entry. A page can therefore be
  empty and carry a token.

  Nothing a client sends reaches another node as it came: the filters are read through fixed tables, a name is
  compared as a string and never made an atom, and a token's fields and an `audit_id` are checked before anyone
  is asked.
  """

  alias Malachi.AdminCall
  alias Malachi.Console.Access
  alias Malachi.Console.AuditView
  alias Malachi.Console.Fanout
  alias Malachi.Console.Page

  # A page holds at most this many rows: each is a few hundred bytes and the view asks for 50.
  @max_page_size 200

  # How many index entries one node walks for one page.
  @scan_cap 10_000

  @kinds %{"dry_run" => :dry_run, "apply" => :apply}
  @outcomes %{"success" => :success, "failure" => :failure}
  @parameters ~w(page_size page_token mutation kind outcome actor)

  # The shape `Malachi.AuditLog` gives an event id.
  @audit_id ~r/\A[A-Za-z0-9_-]{22}\z/
  @max_timestamp_digits 15

  @typedoc "A request for one page: its `Malachi.Console.Page` request and the filter every node applies."
  @type query :: %{page: Page.request(), filter: map()}

  @doc """
  The query `params` (decoded from the request's `query_string`, which is read again only to find a parameter
  given twice, since decoding keeps the last) ask for, or `:error` for an invalid request: a parameter this
  listing does not take, a repeated or bracketed one, a filter value outside its table, an
  `actor` that cannot name a user, or a token that is not one of this listing's.
  """
  @spec request(map(), String.t()) :: {:ok, query()} | :error
  def request(params, query_string \\ "") when is_map(params) and is_binary(query_string) do
    with true <- Enum.all?(Map.keys(params), &(&1 in @parameters)),
         false <- repeated?(query_string),
         {:ok, page} <- Page.request(params, listing()),
         {:ok, filter} <- filter(params) do
      {:ok, %{page: %{page | size: min(page.size, @max_page_size)}, filter: filter}}
    else
      _invalid -> :error
    end
  end

  defp repeated?(query_string) do
    names = for {name, _value} <- URI.query_decoder(query_string), do: name
    length(names) != length(Enum.uniq(names))
  end

  defp filter(params) do
    Enum.reduce_while([:mutation, :kind, :outcome, :actor], {:ok, %{}}, fn name, {:ok, acc} ->
      case Map.fetch(params, Atom.to_string(name)) do
        :error ->
          {:cont, {:ok, acc}}

        {:ok, raw} ->
          case filter_value(name, raw) do
            {:ok, value} -> {:cont, {:ok, Map.put(acc, name, value)}}
            :error -> {:halt, :error}
          end
      end
    end)
  end

  defp filter_value(:kind, raw), do: Map.fetch(@kinds, raw)
  defp filter_value(:outcome, raw), do: Map.fetch(@outcomes, raw)

  defp filter_value(:mutation, raw) do
    if raw in mutation_names(), do: {:ok, raw}, else: :error
  end

  defp filter_value(:actor, raw), do: if(AdminCall.name?(raw), do: {:ok, raw}, else: :error)

  @doc "The name of every mutation, as its request entries record it."
  @spec mutation_names() :: [String.t()]
  def mutation_names, do: for({_path, _level, module} <- Access.mutations(), do: module.name())

  @doc """
  What `node` is asked for `query`: where it resumes, from the token's cut, how many rows at most, how far it
  walks and the filter. `node` is compared with the cut's node as a string.
  """
  @spec node_query(query(), node()) :: map()
  def node_query(%{page: page, filter: filter}, node) do
    %{after: resume(page.after, Atom.to_string(node)), limit: page.size, scan_cap: @scan_cap, filter: filter}
  end

  defp resume(nil, _node), do: :start
  defp resume({timestamp, cut_node, _event_id}, node) when node < cut_node, do: {:after, -timestamp}
  defp resume({timestamp, cut_node, _event_id}, node) when node > cut_node, do: {:inclusive, -timestamp}
  defp resume({timestamp, _cut_node, event_id}, _node), do: {-timestamp, event_id}

  @doc """
  The page `fanout` (of `Malachi.Console.Reads.audit/1`, each node asked as `node_query/2` says) gives for
  `query`, as JSON. `total` is `eq` only for a first page that every node answered to its end with nothing left
  out; any other is `gte`, a count of what this page returned.
  """
  @spec page(Fanout.result(), query(), boolean()) :: map()
  def page(fanout, %{page: page}, partial?) do
    rows = merged_rows(fanout.answers)
    frontier_cut = frontier_cut(fanout.answers)
    settled = if frontier_cut, do: Enum.filter(rows, &(elem(&1, 0) <= frontier_cut)), else: rows
    {items, more} = Enum.split(settled, page.size)
    dropped? = more != [] or length(settled) < length(rows)
    missed? = page.missed? or partial?
    eq? = page.after == nil and frontier_cut == nil and not dropped? and not partial?

    %{
      "entries" => Enum.map(items, fn {_key, row, node} -> AuditView.render(row, node) end),
      "total" => %{"count" => length(items), "relation" => if(eq?, do: "eq", else: "gte")},
      "next_page_token" => token(cut(items, more, frontier_cut), missed?),
      "complete" => not missed?
    }
  end

  # Every node's rows by their merged key, `{-timestamp, node, audit_id}`, newest first.
  defp merged_rows(answers) do
    for {node, %{rows: rows}} <- answers, name = Atom.to_string(node), row <- rows do
      {{-row.timestamp, name, row.audit_id}, row, name}
    end
    |> Enum.sort_by(&elem(&1, 0))
  end

  # The smallest frontier of the nodes not at their end: nothing past it is settled. `nil` when every node is.
  defp frontier_cut(answers) do
    case for({node, %{frontier: {neg_ts, id}}} <- answers, do: {neg_ts, Atom.to_string(node), id}) do
      [] -> nil
      frontiers -> Enum.min(frontiers)
    end
  end

  # Where the next page resumes: after this page's last row when more were settled, else at the frontier.
  defp cut(items, [_more | _rest], _frontier_cut), do: items |> List.last() |> elem(0)
  defp cut(_items, [], frontier_cut), do: frontier_cut

  defp token(nil, _missed?), do: ""
  defp token({neg_ts, node, event_id}, missed?), do: Page.encode_token(listing(), {-neg_ts, node, event_id}, missed?)

  @doc "Whether `audit_id` has the shape of an audit entry's id, checked before any node is asked."
  @spec audit_id?(term()) :: boolean()
  def audit_id?(audit_id), do: is_binary(audit_id) and Regex.match?(@audit_id, audit_id)

  @doc """
  The request `audit_id` names with every outcome linked to it, from `fanout` (of
  `Malachi.Console.Reads.audit_linked/1`), as JSON, or `:not_found` when no node that answered holds it.
  `truncated` is true when some node held more outcomes than it returned.
  """
  @spec detail(Fanout.result()) :: {:ok, map()} | :not_found
  def detail(fanout) do
    held = for {node, %{request: %{} = request}} <- fanout.answers, do: {request, Atom.to_string(node)}

    case held do
      [] ->
        :not_found

      [request | _same_id_elsewhere] ->
        outcomes = for {node, %{outcomes: outcomes}} <- fanout.answers, o <- outcomes, do: {o, Atom.to_string(node)}
        truncated = Enum.any?(fanout.answers, fn {_node, answer} -> answer.truncated end)
        {:ok, AuditView.detail(request, outcomes, truncated)}
    end
  end

  # The token holds the positive timestamp, the node's name and the entry's id, each checked as it is read.
  defp listing do
    %{
      kind: "audit",
      # Only `request/2` and `encode_token/3` read it: the merge orders the rows itself.
      key: &Function.identity/1,
      encode: fn {timestamp, node, event_id} -> [Integer.to_string(timestamp), node, event_id] end,
      decode: &decode/1
    }
  end

  defp decode([timestamp, node, event_id]) do
    with true <- byte_size(timestamp) in 1..@max_timestamp_digits//1,
         {value, ""} when value >= 0 <- Integer.parse(timestamp),
         true <- String.match?(timestamp, ~r/\A[0-9]+\z/),
         true <- AdminCall.name?(node),
         true <- audit_id?(event_id) do
      {:ok, {value, node, event_id}}
    else
      _invalid -> :error
    end
  end

  defp decode(_fields), do: :error
end
