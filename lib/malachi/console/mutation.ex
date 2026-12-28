defmodule Malachi.Console.Mutation do
  @moduledoc """
  The contract every state-changing route of `/api/v1` follows: a **dry run** that says exactly what a
  change would do, an **apply** that only goes through against the state the dry run was computed from, and
  an **audit entry** for both, whose id the response carries.

  A mutation is declared once in `Malachi.Console.Access` (`Malachi.Console.Access.mutations/0`), which adds
  its two routes, `POST <path>/dry_run` and `POST <path>`, so no mutation exists without its dry run. The
  module it names implements this behaviour; `run/5` does the rest, the same way for every mutation.

  ## The flow

  1. **Origin.** With authentication disabled, the request must address the node as `localhost` or by an IP
     literal (`host_allowed?/1`); anything else is `403 errors.auth.host_rejected`. A page that reached the
     node through DNS rebinding has a name of its own as its host. This is not access control: whoever can
     reach the port can set the header. The headers then pass the login's own check
     (`Malachi.Dashboard.LoginGuard.check_headers/1`): `application/json` only, which a cross-origin page
     cannot send without a preflight the console never grants, and `Sec-Fetch-Site` `cross-site` or
     `same-site` refused. Both before the body is read.
  2. **Body.** At most #{64 * 1024} bytes, with its length stated: a `content-length` above it is refused
     before anything is read, and so is a chunked body (`411 errors.http.length_required`), whose pieces
     each restart the server's wait for the next and would let a body sent a byte at a time hold the
     connection for hours. The stated length is read in pieces against a deadline for the whole of it
     (`Malachi.HTTP.Limits.recv_timeout_ms/0`), so it cannot hold the connection longer than headers may.
     `413 errors.http.payload_too_large`, `411` and `408 errors.http.request_timeout` close the connection.
     It must be a JSON object; an empty body is `{}`.
  3. **Parse, then plan.** The mutation validates the request and plans it against fresh state, read the
     way the change will be checked (linearizably, never from a cache). A plan the change would be refused
     with is refused here too, so the dry run of a refused change is the refusal.
  4. **Audit.** An entry is written out before anything is acted on: `:mutation_dry_run` for a dry run,
     `:mutation_requested` for an apply, with `:failure` and the reason for a refusal from step 3 on. When it
     cannot be written, the answer is `503 errors.mutations.audit_unavailable` and nothing happens. Its
     `event_id` is the `audit_id` of the response, success or refusal; the outcome entry the change
     writes (such as `:policy_defined`) carries the same id. The id finds the entry on the node that served
     the request (`Malachi.AuditLog.get_event/1`) while that node keeps it in memory (30 days, until a
     restart), and in its audit file, with file output, for as long as that keeps it. Refusals before
     step 3 (origin, body, parse) are recorded too, without the wait: they are answered before any work.
     What an entry records is the server's: names checked as audit text (`Malachi.AdminCall.describe_text/2`),
     the server's own values, and, of what a client sent, only sizes and counts.
  5. **Dry run** answers `200` with the plan.
  6. **Apply** needs the `expected` member the dry run returned, sent back unchanged: without it,
     `428 errors.mutations.expected_required`. The plan is computed again, and when its `expected` differs from
     the one sent, nothing is applied: `409 errors.mutations.state_changed` names each difference as
     `{path, expected, actual}`. It carries no new `expected`, so a client cannot re-apply blindly: it
     previews again. When they match, the change is submitted with the server's own expectation, which
     the state machine that owns the object checks in the same command (machine version 17); a client's
     JSON never becomes a term the cluster applies. A refusal there means the state moved between the check
     and the commit: the plan is computed again to name what moved, and the answer is the same `409`, with
     `reason: "changed_and_restored"` and no changes when it has moved back since.

  The comparison of `expected` is by value: a member missing on either side, a key the server does not
  know, a list in another order or `1.0` for `1` are all differences.

  ## The plan

  Every dry run answers the same members, whatever the mutation, so a client renders any of them alike:

      {
        "mutation": "policies.define",
        "target": {"policy": "short"},
        "expected": {...},
        "plan": {
          "state_machines": ["policies"],
          "changes": [{"object": "policy:short", "field": "retention.max_age_ms", "from": null, "to": 3600000}],
          "segments_sealed": [], "copies_fenced": [], "cursors_moved": [],
          "topics": {"count": 3, "names": ["a", "b", "c"]},
          "records": {"count": 1200, "relation": "eq"},
          ...
        },
        "audit_id": "..."
      }

  `records` is `{count, relation}`: `"gte"` when the count is a floor, such as the records a seal discards
  when replicas that would say how many are out of reach. A mutation may add members to the body (such as
  `sampled_at`, the time of the sample its estimate was computed from).

  ## Cost

  A request is admitted, and spends its rate limit budget, before any of this runs (`Malachi.Console.Access`).
  What a mutation's plan costs is its own module's to say; every plan runs at low process priority, so the
  processes that serve produce and consume are scheduled first while one runs.

  Measured on Linux in Docker over 3 CPUs, on one node holding 5,000 topics bound to the policy, each with 3
  sealed segments, and 10,000 ranges, one run per case, so with no noise floor measured: over 50 policy dry
  runs through HTTP, 58 ms at p50 and 102 ms at p99 (110 to 146 ms at p99 with a full 1 MiB audit file), of
  which reading the bound topics from the vnodes was 3 ms and the retention estimate 29 ms; the planning
  process allocated about 48 MB. Ten concurrent clients, each sending dry runs in a loop, raised the p99 of
  2,000 produces from 0.5 ms to 51 ms (77 ms before plans ran at low priority): the remaining cost is spent
  outside the planning process, in the projection the `ra` server copies, the audit write and garbage
  collection. Nothing bounds how many run at once: a session's request budget is a rate, and with
  authentication disabled, or a budget of `0`, there is none.
  """

  import Plug.Conn

  alias Malachi.AdminCall
  alias Malachi.AuditLog
  alias Malachi.Console.Access
  alias Malachi.Console.Response
  alias Malachi.Dashboard.LoginGuard
  alias Malachi.HTTP.Limits
  alias Malachi.HTTP.Problem
  alias Malachi.IPAddress

  @max_body_bytes 64 * 1024
  @read_length 16 * 1024

  # How many differences a 409 lists.
  @max_changes 100

  @typedoc "What a mutation's `plan/1` answers."
  @type plan :: %{
          required(:target) => map(),
          required(:expected) => map(),
          required(:plan) => map(),
          required(:command) => term(),
          optional(:extra) => map(),
          optional(:audit) => map()
        }

  @doc "The mutation's name, as the response and the audit entry carry it, such as `\"policies.define\"`."
  @callback name() :: String.t()

  @doc """
  Validates a request: the path's parameters in order, and the JSON body without its `expected` member.
  A refusal is a reason `Malachi.HTTP.Problem.from_error/1` classifies.
  """
  @callback parse(params :: [String.t()], body :: map()) :: {:ok, term()} | {:error, term()}

  @doc """
  Plans the request against fresh state. `expected` is the state the change depends on, as JSON; `command`
  is the same expectation as the server's own terms, which `apply/4` submits; `plan` is the plan body;
  `audit` is what the audit entry records (bounded, the server's values only); `extra` is merged into the
  response body.
  """
  @callback plan(request :: term()) :: {:ok, plan()} | {:error, term()}

  @doc """
  Applies the request against `plan`'s `command`, recording `actor` and `audit_id` in the outcome entry.
  Answers the result as JSON, or a refusal.
  """
  @callback apply(request :: term(), plan(), actor :: String.t(), audit_id :: String.t()) ::
              {:ok, map()} | {:error, term()}

  @doc "Whether a refusal from `apply/4` is the state machine's compare and set refusing a moved state."
  @callback stale?(reason :: term()) :: boolean()

  @doc """
  What the audit entry of a refusal records beyond its reason, the server's values only and bounded
  (such as how many topics a refused delete found). Optional: nothing more by default.
  """
  @callback audit_refusal(reason :: term()) :: map()

  @doc """
  What the audit entry of a request refused before it had a plan records of the request itself, bounded and checked as
  audit text (such as the topic a refused delete was for). Optional: nothing by default.
  """
  @callback audit_request(request :: term()) :: map()

  @doc """
  The request `parse/2` answered, told who is asking, for a mutation whose effect on the caller itself is worth
  saying (such as revoking the session the request came with). It decides nothing about access, which
  was settled before. Optional: the request stays as it is by default.
  """
  @callback with_caller(request :: term(), Access.subject()) :: term()

  @optional_callbacks audit_refusal: 1, audit_request: 1, with_caller: 2

  @doc "The largest request body a mutation takes, in bytes."
  @spec max_body_bytes() :: pos_integer()
  def max_body_bytes, do: @max_body_bytes

  @doc """
  Serves the request `conn` for `module`'s mutation, with the path's `params`, as a dry run or an apply, for
  `subject` (already admitted by `Malachi.Console.Access.admit/3`).
  """
  @spec run(Plug.Conn.t(), module(), [String.t()], Access.subject(), :dry_run | :apply) :: Plug.Conn.t()
  def run(conn, module, params, subject, mode) do
    context = %{module: module, mode: mode, actor: Access.actor(subject), ip: IPAddress.format(conn.remote_ip)}

    with :ok <- check_host(conn, subject),
         :ok <- LoginGuard.check_headers(headers(conn)),
         {:ok, body, conn} <- read_json(conn),
         {:ok, expected, body} <- take_expected(body, mode),
         {:ok, request} <- module.parse(params, body) do
      planned(conn, context, with_caller(module, request, subject), expected)
    else
      {:error, reason, %Plug.Conn{} = conn} -> refuse_early(conn, context, reason)
      {:error, reason} -> refuse_early(conn, context, reason)
    end
  end

  @doc """
  Whether `host` (the request's, without its port) may address a mutation while authentication is
  disabled: `localhost`, with or without a trailing dot and in any case, or an IP literal, which DNS
  rebinding cannot produce.

      iex> Malachi.Console.Mutation.host_allowed?("LOCALHOST.")
      true

      iex> Malachi.Console.Mutation.host_allowed?("[::1]")
      true

      iex> Malachi.Console.Mutation.host_allowed?("10.0.0.7")
      true

      iex> Malachi.Console.Mutation.host_allowed?("localhost.attacker.example")
      false

      iex> Malachi.Console.Mutation.host_allowed?("")
      false

  """
  @spec host_allowed?(String.t()) :: boolean()
  def host_allowed?(host) when is_binary(host) do
    name = host |> String.downcase() |> String.trim_trailing(".")
    name == "localhost" or ip_literal?(name)
  end

  @doc """
  The differences between the `expected` a client sent and the one the server computed, as
  `[%{"path" => [...], "expected" => client_value, "actual" => server_value}]`, in path order. A member one
  side lacks reads as `nil` on that side.

      iex> Malachi.Console.Mutation.differences(%{"a" => 1, "b" => %{"c" => 2}}, %{"a" => 1, "b" => %{"c" => 3}})
      [%{"path" => ["b", "c"], "expected" => 2, "actual" => 3}]

      iex> Malachi.Console.Mutation.differences(%{"a" => 1.0}, %{"a" => 1})
      [%{"path" => ["a"], "expected" => 1.0, "actual" => 1}]

  """
  @spec differences(term(), term()) :: [map()]
  def differences(expected, actual), do: diff(expected, actual, [])

  defp diff(expected, actual, path) when is_map(expected) and is_map(actual) do
    keys = expected |> Map.keys() |> Enum.concat(Map.keys(actual)) |> Enum.uniq() |> Enum.sort()

    Enum.flat_map(keys, fn key ->
      case {Map.fetch(expected, key), Map.fetch(actual, key)} do
        {{:ok, left}, {:ok, right}} -> diff(left, right, path ++ [key])
        {{:ok, left}, :error} -> [change(path ++ [key], left, nil)]
        {:error, {:ok, right}} -> [change(path ++ [key], nil, right)]
      end
    end)
  end

  # `===`, so 1.0 and 1 differ: a client that rewrote a number did not send back what it was given.
  defp diff(expected, actual, _path) when expected === actual, do: []
  defp diff(expected, actual, path), do: [change(path, expected, actual)]

  defp change(path, expected, actual), do: %{"path" => path, "expected" => expected, "actual" => actual}

  # ---- origin and body ------------------------------------------------------------------------------------

  defp check_host(_conn, %{authenticated: true}), do: :ok
  defp check_host(conn, _anonymous), do: if(host_allowed?(conn.host), do: :ok, else: {:error, :host_rejected})

  defp ip_literal?(name) do
    literal = name |> String.trim_leading("[") |> String.trim_trailing("]")
    match?({:ok, _address}, :inet.parse_strict_address(String.to_charlist(literal)))
  end

  defp headers(conn), do: Map.new(conn.req_headers)

  defp read_json(conn) do
    with {:ok, conn} <- check_length(conn),
         {:ok, raw, conn} <- read_all(conn, [], 0, System.monotonic_time(:millisecond) + Limits.recv_timeout_ms()) do
      decode(raw, conn)
    end
  end

  defp check_length(conn) do
    case get_req_header(conn, "content-length") do
      [] ->
        if get_req_header(conn, "transfer-encoding") == [], do: {:ok, conn}, else: {:error, :length_required, conn}

      [value | _rest] ->
        case Integer.parse(value) do
          {length, ""} when length > @max_body_bytes -> {:error, :payload_too_large, conn}
          {length, ""} when length >= 0 -> {:ok, conn}
          _malformed -> {:error, :invalid_request, conn}
        end
    end
  end

  defp read_all(conn, acc, size, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, :request_timeout, conn}
    else
      case read_piece(conn, remaining) do
        {:ok, data, conn} -> collect(conn, [acc, data], size + byte_size(data), :done, deadline)
        {:more, data, conn} -> collect(conn, [acc, data], size + byte_size(data), :more, deadline)
        {:error, :timeout} -> {:error, :request_timeout, conn}
        {:error, _reason} -> {:error, :invalid_request, conn}
      end
    end
  end

  # Bandit raises rather than answers when a read times out, which would skip the refusal's audit entry and
  # its problem: the timeout is answered here like any other.
  defp read_piece(conn, remaining) do
    read_body(conn, length: @read_length, read_length: @read_length, read_timeout: remaining)
  rescue
    error in Bandit.HTTPError ->
      if error.plug_status == :request_timeout, do: {:error, :timeout}, else: reraise(error, __STACKTRACE__)
  end

  defp collect(conn, _acc, size, _state, _deadline) when size > @max_body_bytes, do: {:error, :payload_too_large, conn}
  defp collect(conn, acc, _size, :done, _deadline), do: {:ok, IO.iodata_to_binary(acc), conn}
  defp collect(conn, acc, size, :more, deadline), do: read_all(conn, acc, size, deadline)

  defp decode("", conn), do: {:ok, %{}, conn}

  defp decode(raw, conn) do
    case Jason.decode(raw) do
      {:ok, %{} = body} -> {:ok, body, conn}
      _not_an_object -> {:error, :invalid_request, conn}
    end
  end

  # A dry run sends no expectation; an apply must send one, an object, which is not the mutation's to parse.
  defp take_expected(body, :dry_run) do
    if Map.has_key?(body, "expected"), do: {:error, :invalid_request}, else: {:ok, nil, body}
  end

  defp take_expected(body, :apply) do
    case Map.pop(body, "expected") do
      {nil, body} -> {:ok, :missing, body}
      {%{} = expected, body} -> {:ok, expected, body}
      {_not_an_object, _body} -> {:error, :invalid_request}
    end
  end

  # ---- plan, audit, apply ---------------------------------------------------------------------------------

  defp planned(conn, %{mode: :apply} = context, request, :missing),
    do: refuse_audited(conn, context, request, :expected_required)

  defp planned(conn, context, request, expected) do
    case plan_at_low_priority(context.module, request) do
      {:ok, plan} -> with_plan(conn, context, request, expected, plan)
      {:error, reason} -> refuse_audited(conn, context, request, reason)
    end
  end

  defp with_plan(conn, %{mode: :dry_run} = context, _request, nil, plan) do
    case audit(context, :ok, audit_metadata(plan)) do
      {:ok, audit_id} -> json(conn, 200, body(context, plan, audit_id))
      {:error, :audit_unavailable} -> problem(conn, {:mutations, :audit_unavailable}, nil)
    end
  end

  defp with_plan(conn, %{mode: :apply} = context, request, expected, plan) do
    case differences(expected, json_form(plan.expected)) do
      [] -> submit(conn, context, request, plan)
      changes -> state_changed(conn, context, plan, changes, expected, "changed")
    end
  end

  defp submit(conn, context, request, plan) do
    case audit(context, :ok, audit_metadata(plan)) do
      {:ok, audit_id} ->
        case context.module.apply(request, plan, context.actor, audit_id) do
          {:ok, result} ->
            json(conn, 200, %{
              "mutation" => context.module.name(),
              "target" => plan.target,
              "result" => result,
              "audit_id" => audit_id
            })

          {:error, reason} ->
            if context.module.stale?(reason),
              do: moved(conn, context, request, plan, audit_id),
              else: problem(conn, reason, audit_id)
        end

      {:error, :audit_unavailable} ->
        problem(conn, {:mutations, :audit_unavailable}, nil)
    end
  end

  # The compare and set refused: the state moved between the check and the commit. Planned again to name what
  # moved; when nothing differs any more, it moved and came back.
  defp moved(conn, context, request, plan, audit_id) do
    case plan_at_low_priority(context.module, request) do
      {:ok, fresh} ->
        case differences(json_form(plan.expected), json_form(fresh.expected)) do
          [] -> problem(conn, {:state_changed, [], "changed_and_restored"}, audit_id)
          changes -> problem(conn, {:state_changed, Enum.take(changes, @max_changes), "changed"}, audit_id)
        end

      {:error, reason} ->
        problem(conn, reason, audit_id)
    end
  end

  # A plan reads and judges a lot (a policy's estimates go over this node's whole metadata sample), and many can
  # be asked at once, so it runs at low priority: whatever serves produce and consume runs first. Only the
  # planning: the request is back at its own priority to audit and apply.
  defp plan_at_low_priority(module, request) do
    previous = Process.flag(:priority, :low)

    try do
      module.plan(request)
    after
      Process.flag(:priority, previous)
    end
  end

  defp state_changed(conn, context, plan, changes, sent, reason) do
    metadata = Map.merge(audit_metadata(plan), changes_audit(changes, plan.expected, sent))

    # The refusal itself, so the entry's reason is the problem the client got; its changes are the metadata's.
    case audit(context, {:error, {:state_changed, [], reason}}, metadata) do
      {:ok, audit_id} -> problem(conn, {:state_changed, Enum.take(changes, @max_changes), reason}, audit_id)
      {:error, :audit_unavailable} -> problem(conn, {:mutations, :audit_unavailable}, nil)
    end
  end

  # What an entry records of a refused expectation: each path the server knows with the server's value, and of
  # the client's side only its size; a path the server does not know is only counted.
  defp changes_audit(changes, server_expected, sent) do
    server = json_form(server_expected)

    {known, unknown} =
      Enum.split_with(changes, fn %{"path" => path} -> known_path?(server, path) end)

    %{
      changes:
        Enum.map(Enum.take(known, @max_changes), fn change ->
          %{
            path: change["path"],
            actual: change["actual"],
            expected: AdminCall.describe_invalid(Jason.encode!(change["expected"]))
          }
        end),
      unknown_paths: length(unknown),
      sent_bytes: byte_size(Jason.encode!(sent))
    }
  end

  defp known_path?(server, path), do: match?({:ok, _value}, fetch_path(server, path))

  defp fetch_path(value, []), do: {:ok, value}
  defp fetch_path(%{} = map, [key | rest]), do: with({:ok, value} <- Map.fetch(map, key), do: fetch_path(value, rest))
  defp fetch_path(_value, _path), do: :error

  defp refuse_audited(conn, %{module: module} = context, request, reason) do
    case audit(context, {:error, reason}, Map.merge(request_audit(module, request), refusal_audit(module, reason))) do
      {:ok, audit_id} -> problem(conn, reason, audit_id)
      {:error, :audit_unavailable} -> problem(conn, {:mutations, :audit_unavailable}, nil)
    end
  end

  # Refused before any work: recorded without the wait, which a caller with no credential that counts could
  # otherwise make every request pay.
  defp refuse_early(conn, context, reason) do
    AuditLog.log_event(event(context.mode), %{username: context.actor, ip: context.ip}, action(context), :failure, %{
      mutation: context.module.name(),
      reason: problem_type(reason)
    })

    conn =
      if reason in [:payload_too_large, :request_timeout, :length_required],
        do: put_resp_header(conn, "connection", "close"),
        else: conn

    problem(conn, reason, nil)
  end

  defp audit(context, result, metadata) do
    AdminCall.audit_durably(
      event(context.mode),
      context.actor,
      action(context),
      result,
      Map.put(metadata, :mutation, context.module.name()),
      ip: context.ip,
      render: &problem_type/1
    )
  end

  # A refusal as an entry records it: the problem type it is answered with, a fixed string of the server's,
  # never the reason's own terms, which can carry what a client sent (a field name, a value).
  defp problem_type(reason), do: elem(Problem.from_error(reason), 1)

  defp refusal_audit(module, reason),
    do: if(implements?(module, :audit_refusal, 1), do: module.audit_refusal(reason), else: %{})

  defp request_audit(module, request),
    do: if(implements?(module, :audit_request, 1), do: module.audit_request(request), else: %{})

  defp with_caller(module, request, subject),
    do: if(implements?(module, :with_caller, 2), do: module.with_caller(request, subject), else: request)

  defp implements?(module, callback, arity) do
    Code.ensure_loaded(module)
    function_exported?(module, callback, arity)
  end

  defp event(:dry_run), do: :mutation_dry_run
  defp event(:apply), do: :mutation_requested

  defp action(context), do: "#{context.module.name()}.#{context.mode}"

  defp audit_metadata(plan), do: Map.get(plan, :audit, %{})

  defp body(context, plan, audit_id) do
    plan
    |> Map.get(:extra, %{})
    |> Map.merge(%{
      "mutation" => context.module.name(),
      "target" => plan.target,
      "expected" => plan.expected,
      "plan" => plan.plan,
      "audit_id" => audit_id
    })
  end

  # The form a client holds after decoding the response: what its `expected` is compared against.
  defp json_form(value), do: value |> Jason.encode!() |> Jason.decode!()

  # ---- responses ------------------------------------------------------------------------------------------

  defp json(conn, status, body), do: Response.json(conn, status, body)

  defp problem(conn, error, nil), do: Response.problem(conn, error)
  defp problem(conn, error, audit_id), do: Response.problem(conn, error, %{"audit_id" => audit_id})
end
