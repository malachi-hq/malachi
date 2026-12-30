defmodule Malachi.Console.AuditView do
  @moduledoc """
  The console's audit trail of mutations (Access > Audit, section 6.10 of `docs/design/operator-interfaces.md`),
  for `GET /api/v1/audit` and `GET /api/v1/audit/{audit_id}`.

  A **row** is one request entry of `Malachi.Console.Mutation`: a dry run or an apply, refused or not. Its
  `outcome` is derived (`summarize/2`): `failure` when the request was refused or any outcome entry linked to it
  failed, `success` otherwise, so a change refused at commit, whose failure is only in its outcome, is listed as
  failed. Its `reason` follows one rule:

    1. the request's own reason, when it was refused;
    2. else the answer the client got, from the `:mutation_failed` entry linked to it;
    3. else (an apply answered `200` whose outcome on some node failed, such as revoking a user's sessions when a
       node went away) the earliest failed outcome's reason, its leading token read through a fixed table.

  `outcome_unknown` is true when that answer said the change may still have been applied, or when such a
  failed outcome is a node that did not say. `outcomes_elsewhere` names the mutations whose outcomes are
  written on another node (the one holding a session, a vnode's leader), which a row read on one node may miss;
  the detail (`detail/3`) gathers them from every node.

  Rows carry the fixed members only. The entry's metadata is rendered only in the detail, as `details`, and
  only through `json_safe/1`: atoms as strings, tuples as lists, no pid, reference or function, a binary that
  is not UTF-8 by its size, a bounded depth, and never a member whose name says it holds a credential.
  """

  alias Malachi.Text

  # Mutations whose outcome entries are written on the node that holds the object, not the one asked.
  @outcomes_elsewhere ["sessions.revoke", "users.revoke_sessions", "ranges.seal"]

  # The leading token of a failed outcome's reason, as the problem type it stands for.
  @outcome_tokens %{
    "session_node_unavailable" => "errors.sessions.node_unavailable",
    "session_changed" => "errors.mutations.state_changed",
    "unavailable" => "errors.http.unavailable"
  }

  # Tokens that say the change may have been applied all the same.
  @unknown_tokens ["session_node_unavailable"]

  @fallback_reason "errors.http.unavailable"

  # Member names that hold, or once held, a credential: never rendered, at any depth.
  @credential_keys ["token", "token_prefix", "password", "secret"]
  @max_depth 6

  @typedoc "A row, as `summarize/2` derives it: plain data, so a node can answer it to another."
  @type row :: %{
          audit_id: String.t(),
          timestamp: integer(),
          kind: :dry_run | :apply,
          mutation: String.t() | nil,
          action: String.t(),
          actor: String.t(),
          ip: String.t() | nil,
          outcome: :success | :failure,
          reason: String.t() | nil,
          outcome_unknown: boolean()
        }

  @doc "The mutations whose outcomes may be on another node than their request."
  @spec outcomes_elsewhere() :: [String.t()]
  def outcomes_elsewhere, do: @outcomes_elsewhere

  @doc """
  The row of `request`, a request entry as `Malachi.AuditLog.get_event/1` formats it, from the outcome entries
  linked to it that are known (`outcomes`, any order). An `outcome` already on the entry, as
  `Malachi.AuditLog.mutation_page/4` derives it, is kept.
  """
  @spec summarize(map(), [map()]) :: row()
  def summarize(request, outcomes) do
    metadata = request.metadata
    failed_outcomes = outcomes |> Enum.filter(&(&1.status == :failure)) |> Enum.sort_by(&{&1.timestamp, &1.event_id})
    answered = Enum.find(failed_outcomes, &(&1.event_type == :mutation_failed))
    domain = Enum.find(failed_outcomes, &(&1.event_type != :mutation_failed))
    {reason, unknown?} = reason(request, answered, domain)

    %{
      audit_id: request.event_id,
      timestamp: request.timestamp,
      kind: kind(request.event_type),
      mutation: text(Map.get(metadata, :mutation)),
      action: request.action,
      actor: request.username,
      ip: request.ip,
      outcome: Map.get_lazy(request, :outcome, fn -> outcome(request, failed_outcomes) end),
      reason: reason,
      outcome_unknown: unknown?
    }
  end

  # The index's own derivation, when the entry came from `Malachi.AuditLog.mutation_page/4`, sees every link,
  # not only the outcomes read.
  defp outcome(%{status: :failure}, _failed_outcomes), do: :failure
  defp outcome(_request, []), do: :success
  defp outcome(_request, _failed_outcomes), do: :failure

  defp reason(%{status: :failure, metadata: metadata}, _answered, _domain),
    do: {text(Map.get(metadata, :reason)), false}

  defp reason(_request, %{metadata: metadata}, _domain),
    do: {text(Map.get(metadata, :reason)), Map.get(metadata, :outcome_unknown) == true}

  defp reason(_request, nil, %{metadata: metadata}) do
    token = metadata |> Map.get(:reason) |> leading_token()
    {Map.get(@outcome_tokens, token, @fallback_reason), token in @unknown_tokens}
  end

  defp reason(_request, nil, nil), do: {nil, false}

  defp leading_token(reason) when is_binary(reason), do: reason |> String.split(":", parts: 2) |> hd()
  defp leading_token(_reason), do: nil

  defp kind(:mutation_dry_run), do: :dry_run
  defp kind(_requested), do: :apply

  @doc "A row as JSON, as `GET /api/v1/audit` lists it, for the node `node` that holds it."
  @spec render(row(), String.t()) :: map()
  def render(row, node) do
    %{
      "audit_id" => row.audit_id,
      "at" => iso8601(row.timestamp),
      "node" => node,
      "kind" => Atom.to_string(row.kind),
      "mutation" => row.mutation,
      "action" => Text.printable(row.action),
      "actor" => Text.printable(row.actor),
      "ip" => row.ip,
      "outcome" => Atom.to_string(row.outcome),
      "reason" => row.reason,
      "outcome_unknown" => row.outcome_unknown,
      "outcomes_elsewhere" => row.mutation in @outcomes_elsewhere
    }
  end

  @doc """
  One request with every outcome linked to it, as `GET /api/v1/audit/{audit_id}` answers it: `request` with the
  node that holds it, `outcomes` each with the node that wrote it, and whether more were linked than returned.
  """
  @spec detail({map(), String.t()}, [{map(), String.t()}], boolean()) :: map()
  def detail({request, node}, outcomes, truncated) do
    row = summarize(request, Enum.map(outcomes, &elem(&1, 0)))

    %{
      "request" => row |> render(node) |> Map.put("details", json_safe(request.metadata)),
      "outcomes" =>
        outcomes
        |> Enum.sort_by(fn {outcome, _node} -> {outcome.timestamp, outcome.event_id} end)
        |> Enum.map(fn {outcome, outcome_node} -> render_outcome(outcome, outcome_node) end),
      "truncated" => truncated
    }
  end

  defp render_outcome(outcome, node) do
    %{
      "event_id" => outcome.event_id,
      "at" => iso8601(outcome.timestamp),
      "node" => node,
      "event_type" => Atom.to_string(outcome.event_type),
      "answered" => outcome.event_type == :mutation_failed,
      "action" => Text.printable(outcome.action),
      "actor" => Text.printable(outcome.username),
      "status" => status(outcome.status),
      "details" => json_safe(outcome.metadata)
    }
  end

  defp status(status) when status in [:success, :failure], do: Atom.to_string(status)
  defp status(_other), do: "other"

  @doc """
  `value` as JSON can carry it, for an entry's metadata: maps with string keys, atoms as strings, tuples as
  lists, a binary that is not UTF-8 as `%{"bytes" => size}`, pids, references, ports and functions dropped,
  nothing deeper than #{@max_depth} levels, and no member named `token`, `token_prefix`, `password`, `secret` or
  starting with `csrf`, at any depth.

      iex> Malachi.Console.AuditView.json_safe(%{reason: :timeout, token_prefix: "abc", node: {:a, 1}})
      %{"node" => ["a", 1], "reason" => "timeout"}

  """
  @spec json_safe(term()) :: term()
  def json_safe(value), do: safe(value, 0)

  defp safe(_value, depth) when depth > @max_depth, do: nil

  defp safe(%_struct{} = struct, depth), do: struct |> Map.from_struct() |> safe(depth)

  defp safe(%{} = map, depth) do
    for {key, value} <- map,
        name = key_name(key),
        not credential?(name),
        kept = safe(value, depth + 1),
        kept != :drop,
        into: %{},
        do: {name, kept}
  end

  defp safe(list, depth) when is_list(list),
    do: for(item <- list, kept = safe(item, depth + 1), kept != :drop, do: kept)

  defp safe(tuple, depth) when is_tuple(tuple), do: tuple |> Tuple.to_list() |> safe(depth)
  defp safe(value, _depth) when is_boolean(value) or is_nil(value), do: value
  defp safe(atom, _depth) when is_atom(atom), do: Atom.to_string(atom)
  defp safe(number, _depth) when is_number(number), do: number

  defp safe(binary, _depth) when is_binary(binary),
    do: if(String.valid?(binary), do: binary, else: %{"bytes" => byte_size(binary)})

  defp safe(_pid_reference_port_or_function, _depth), do: :drop

  defp key_name(key) when is_atom(key), do: Atom.to_string(key)
  defp key_name(key) when is_binary(key), do: if(String.valid?(key), do: key, else: "<#{byte_size(key)} bytes>")
  defp key_name(key), do: inspect(key)

  defp credential?(name), do: name in @credential_keys or String.starts_with?(name, "csrf")

  defp text(value) when is_binary(value), do: value
  defp text(_value), do: nil

  defp iso8601(ms), do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()
end
