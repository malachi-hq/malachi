defmodule Malachi.Console.Mutation do
  @moduledoc """
  The contract every state-changing route of `/api/v1` follows: a **dry run** that says exactly what a
  change would do, an **apply** that only goes through against the state the dry run was computed from, and
  an **audit entry** for both, whose id the response carries.

  A mutation is declared once in `Malachi.Console.Access` (`Malachi.Console.Access.mutations/0`), which adds
  its two routes, `POST <path>/dry_run` and `POST <path>`, so no mutation exists without its dry run. The
  module it names implements this behaviour; `run/5` does the rest, the same way for every mutation.

  ## The flow

  1. **Origin.** `Malachi.Console.RequestGuard.check/2`: with authentication disabled the request must address
     the node as `localhost` or by an IP literal, or it is `403 errors.auth.host_rejected`; then the headers
     pass the login's own check, `application/json` only and no `Sec-Fetch-Site` from another site. Both
     before the body is read.
  2. **Body.** `Malachi.Console.RequestBody.read_json/1`: a JSON object of at most #{64 * 1024} bytes, with its
     length stated, read against one deadline. `413 errors.http.payload_too_large`,
     `411 errors.http.length_required` and `408 errors.http.request_timeout` close the connection.
  3. **Parse, authorize, then plan.** The mutation validates the request, asks for whatever it needs beyond its
     route's role (`c:authorize/2`, before anything about the object is read) and plans it against fresh state, read the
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
     `reason: "changed_and_restored"` and no changes when it has moved back since. That refusal may also be
     the request's own command sent again: `ra` sends it to the next member when the one it asked goes down,
     and the first may have committed. So for a change whose command can be sent again (one that implements
     `c:reached?/3`), the answer is `503 errors.cluster.control_plane_unavailable` with
     `reason: "outcome_unknown"` instead when the state found is the one the request asked for, and equally when
     the re-plan cannot say (it fails or crashes). An apply that crashes is answered the same, since it may have
     committed first. For any other change a refusal proves nothing was committed, and a re-plan that crashes
     after it is answered `500 errors.http.internal`. Every crash is logged with its stack trace. An apply refused with an error that may follow a
     commit (a timeout, a node or broker lost mid-call) keeps its own problem type and carries
     `reason: "outcome_unknown"` beside it.
  7. **Its answer, recorded.** Every refusal after the `:mutation_requested` entry is written (steps 6 on) is
     recorded as a `:mutation_failed` entry carrying the same `audit_id`: the problem type the client got, and
     whether the change may still have been applied. The change's own outcome entry, when it wrote one, says
     what the change did; this one says what the client was told.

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

  alias Malachi.AdminCall
  alias Malachi.AuditLog
  alias Malachi.Console.Access
  alias Malachi.Console.LowPriority
  alias Malachi.Console.RequestBody
  alias Malachi.Console.RequestGuard
  alias Malachi.Console.Response
  alias Malachi.HTTP.Problem
  alias Malachi.I18n
  alias Malachi.IPAddress

  require Logger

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

  @doc """
  After `apply/4` was refused as stale, whether what the plan computed again finds (`{:ok, plan}` or the plan's
  refusal) is the state the request asked for, so the refusal may be the request's own command, sent again
  after its first try committed (such as a deleted topic that is gone). Optional: never, by default.
  """
  @callback reached?(request :: term(), plan(), replan :: {:ok, plan()} | {:error, term()}) :: boolean()

  @doc """
  Whether `subject` may ask for this very request, for a mutation that needs more than its route's role (such as a
  topic's produce permission). It runs before anything about the object is read, and before an apply is told it lacks
  its `expected`, so a refusal says nothing of the object. Optional: the role is enough by default.
  """
  @callback authorize(request :: term(), Access.subject()) :: :ok | {:error, term()}

  @optional_callbacks audit_refusal: 1, audit_request: 1, with_caller: 2, reached?: 3, authorize: 2

  @doc """
  Serves the request `conn` for `module`'s mutation, with the path's `params`, as a dry run or an apply, for
  `subject` (already admitted by `Malachi.Console.Access.admit/3`).
  """
  @spec run(Plug.Conn.t(), module(), [String.t()], Access.subject(), :dry_run | :apply) :: Plug.Conn.t()
  def run(conn, module, params, subject, mode) do
    context = %{
      module: module,
      mode: mode,
      actor: Access.actor(subject),
      ip: IPAddress.format(conn.remote_ip),
      credential: Access.credential(subject)
    }

    with :ok <- RequestGuard.check(conn, subject),
         {:ok, body, conn} <- RequestBody.read_json(conn),
         {:ok, expected, body} <- take_expected(body, mode),
         {:ok, request} <- module.parse(params, body) do
      request = with_caller(module, request, subject)

      case authorize(module, request, subject) do
        :ok -> planned(conn, context, request, expected)
        {:error, reason} -> refuse_audited(conn, context, request, reason)
      end
    else
      {:error, reason, %Plug.Conn{} = conn} -> refuse_early(conn, context, reason)
      {:error, reason} -> refuse_early(conn, context, reason)
    end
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

  # ---- expectation ------------------------------------------------------------------------------------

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
        case applied(context, request, plan, audit_id) do
          {:ok, result} ->
            json(conn, 200, %{
              "mutation" => context.module.name(),
              "target" => plan.target,
              "result" => result,
              "audit_id" => audit_id
            })

          # It may have committed before it crashed, so the answer says it is not known.
          :crashed ->
            failed(conn, context, {:control_plane_unavailable, :outcome_unknown}, audit_id, true)

          {:error, reason} ->
            if context.module.stale?(reason),
              do: moved(conn, context, request, plan, audit_id),
              else: failed(conn, context, reason, audit_id, unknown_outcome?(reason))
        end

      {:error, :audit_unavailable} ->
        problem(conn, {:mutations, :audit_unavailable}, nil)
    end
  end

  # The compare and set refused: the state moved between the check and the commit. Planned again to name what
  # moved; when nothing differs any more, it moved and came back. For a change whose command `ra` may send again
  # to another member (one that implements `c:reached?/3`), the refusal may be the request's own command after its
  # first try committed: the outcome is not known when the re-plan finds what the request asked for, or cannot say
  # (it fails or crashes). For any other change the refusal proves nothing of this request was committed.
  defp moved(conn, context, request, plan, audit_id) do
    resent? = implements?(context.module, :reached?, 3)

    case replanned(context, request, audit_id) do
      :crashed when resent? ->
        outcome_unknown(conn, context, audit_id)

      :crashed ->
        failed(conn, context, :internal_error, audit_id, false)

      {:error, _reason} when resent? ->
        outcome_unknown(conn, context, audit_id)

      replan ->
        if resent? and context.module.reached?(request, plan, replan),
          do: outcome_unknown(conn, context, audit_id),
          else: refused_as_moved(conn, context, plan, replan, audit_id)
    end
  end

  defp outcome_unknown(conn, context, audit_id),
    do: failed(conn, context, {:control_plane_unavailable, :outcome_unknown}, audit_id, true)

  defp refused_as_moved(conn, context, plan, replan, audit_id) do
    case replan do
      {:ok, fresh} ->
        case differences(json_form(plan.expected), json_form(fresh.expected)) do
          [] ->
            failed(conn, context, {:state_changed, [], "changed_and_restored"}, audit_id, false)

          changes ->
            failed(conn, context, {:state_changed, Enum.take(changes, @max_changes), "changed"}, audit_id, false)
        end

      {:error, reason} ->
        failed(conn, context, reason, audit_id, false)
    end
  end

  # Only the module's apply is caught here; what runs after it (a re-plan) has its own catch, so one failure is
  # never recorded twice.
  defp applied(context, request, plan, audit_id) do
    context.module.apply(request, plan, context.actor, audit_id)
  catch
    kind, reason -> crashed(context, audit_id, :apply, kind, reason, __STACKTRACE__)
  end

  defp replanned(context, request, audit_id) do
    plan_at_low_priority(context.module, request)
  catch
    kind, reason -> crashed(context, audit_id, :plan, kind, reason, __STACKTRACE__)
  end

  defp crashed(context, audit_id, step, kind, reason, stacktrace) do
    Logger.error(
      I18n.t(:console_mutation_crashed,
        mutation: context.module.name(),
        step: step,
        audit_id: audit_id,
        error: Exception.format(kind, reason, stacktrace)
      )
    )

    :crashed
  end

  # A refusal after the request's entry was written: its answer is recorded as its own outcome, linked by the
  # audit id, so the trail says what the client was told (the request's own entry, written before the apply,
  # says it was asked). `unknown?` is the caller's, which alone knows whether the refusal proves nothing
  # committed; a problem that itself says the outcome is unknown is recorded so whoever asked. The client is told
  # the same: an unknown outcome adds `reason: "outcome_unknown"` to a problem that carries no reason of its own.
  defp failed(conn, context, reason, audit_id, unknown?) do
    {_status, type, members} = Problem.from_error(reason)
    unknown? = unknown? or members["reason"] == "outcome_unknown"

    metadata =
      Map.merge(context.credential, %{
        audit_id: audit_id,
        mutation: context.module.name(),
        reason: type,
        outcome_unknown: unknown?
      })

    who = %{username: context.actor, ip: context.ip}
    AuditLog.log_event(:mutation_failed, who, action(context), :failure, metadata)

    extra = if unknown? and not Map.has_key?(members, "reason"), do: %{"reason" => "outcome_unknown"}, else: %{}
    Response.problem(conn, reason, Map.put(extra, "audit_id", audit_id))
  end

  # A call that timed out, a broker that went away mid-call, or a leader whose node went down or shut down after
  # the command reached it may still have committed (`Malachi.AdminCall`, `Malachi.RaCluster`, and a vnode's
  # `{:raft, reason}`). So may one answered `:noproc` or `:system_not_started`: that is only the last server
  # `Malachi.RaCluster` tried, after earlier members (a leader that took the command and went down among them)
  # were passed over. Every other apply that cannot tell maps it to `outcome_unknown` itself.
  defp unknown_outcome?(reason) when reason in [:timeout, :nodedown, :shutdown, :noproc, :system_not_started],
    do: true

  defp unknown_outcome?({:broker_unavailable, _reason}), do: true
  defp unknown_outcome?({:raft, reason}), do: unknown_outcome?(reason)
  defp unknown_outcome?(_reason), do: false

  # A plan reads and judges a lot (a policy's estimates go over this node's whole metadata sample), and many can
  # be asked at once, so it runs at low priority: whatever serves produce and consume runs first. Only the
  # planning: the request is back at its own priority to audit and apply.
  defp plan_at_low_priority(module, request), do: LowPriority.run(fn -> module.plan(request) end)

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
    metadata = Map.merge(context.credential, %{mutation: context.module.name(), reason: problem_type(reason)})

    AuditLog.log_event(
      event(context.mode),
      %{username: context.actor, ip: context.ip},
      action(context),
      :failure,
      metadata
    )

    problem(conn, reason, nil)
  end

  defp audit(context, result, metadata) do
    AdminCall.audit_durably(
      event(context.mode),
      context.actor,
      action(context),
      result,
      metadata |> Map.merge(context.credential) |> Map.put(:mutation, context.module.name()),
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

  defp authorize(module, request, subject),
    do: if(implements?(module, :authorize, 2), do: module.authorize(request, subject), else: :ok)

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
