defmodule Malachi.HTTP.Problem do
  @moduledoc """
  The one error shape of the HTTP endpoint (`Malachi.Console.Router`): an RFC 9457 `application/problem+json` body whose `type` is a **translation
  key** and whose data travel in extension members, as section 10.3 of
  `docs/design/operator-interfaces.md` sets. The body carries no `title` or `detail`: `Malachi.I18n.locale/0`
  is node global, so a phrase translated here would come out in the node's language rather than the
  operator's, and the client translates the key itself.

  `from_error/1` is the single map from an error a handler meets to its status, key and members, so two
  routes meeting the same error answer it the same way. `build/2` and `for_error/1` are pure and
  return the status, the headers and the encoded body, which `Malachi.Console.Response` sends.

  ## Example

      iex> {status, type, members} = Malachi.HTTP.Problem.from_error({:missing_role, :editor, :viewer})
      iex> {status, type, members}
      {403, "errors.auth.missing_role", %{"required_role" => "editor", "role" => "viewer"}}

  """

  alias Malachi.Auth.ConsoleRole

  @content_type "application/problem+json"

  # How many topics a refused policy delete names (the rest are counted).
  @max_named_topics 100

  # Every key a response can carry, with its status. A client builds its catalog from this list.
  @types %{
    "errors.auth.unauthenticated" => 401,
    "errors.auth.invalid_credentials" => 401,
    "errors.auth.session_expired" => 401,
    "errors.auth.session_rejected" => 401,
    "errors.auth.session_invalid" => 401,
    "errors.auth.token_invalid" => 401,
    "errors.auth.token_expired" => 401,
    "errors.auth.missing_role" => 403,
    "errors.auth.csrf_rejected" => 403,
    "errors.auth.unavailable" => 503,
    # A terminal's login (`Malachi.Console.CliLogin`).
    "errors.auth.cli_code_invalid" => 401,
    "errors.auth.terminal_cannot_approve" => 403,
    "errors.http.invalid_request" => 400,
    "errors.http.not_found" => 404,
    "errors.http.method_not_allowed" => 405,
    "errors.http.unsupported_media_type" => 415,
    "errors.http.header_fields_too_large" => 431,
    "errors.http.rate_limited" => 429,
    "errors.streams.limit_reached" => 429,
    "errors.users.exists" => 409,
    "errors.users.not_found" => 404,
    "errors.users.invalid_permissions" => 400,
    "errors.users.invalid_role" => 400,
    "errors.users.persist_failed" => 503,
    "errors.acls.invalid_operation" => 400,
    "errors.acls.invalid" => 400,
    "errors.cluster.upgrade_pending" => 409,
    "errors.topics.not_found" => 404,
    "errors.groups.not_found" => 404,
    "errors.policies.no_such_policy" => 404,
    "errors.policies.no_such_topic" => 404,
    "errors.policies.policy_in_use" => 409,
    "errors.policies.unsupported_policy_field" => 409,
    "errors.policies.invalid_policy_name" => 400,
    "errors.policies.invalid_topic" => 400,
    "errors.policies.invalid_policy" => 400,
    "errors.policies.unknown_policy_field" => 400,
    "errors.policies.invalid_policy_field" => 400,
    "errors.policies.duplicate_policy_field" => 400,
    "errors.policies.missing_policy_field" => 400,
    "errors.policies.timeout" => 503,
    "errors.records.forbidden" => 403,
    "errors.records.invalid_parameter" => 400,
    "errors.records.invalid_cursor" => 400,
    "errors.records.invalid_next" => 400,
    "errors.records.unknown_range" => 400,
    "errors.records.too_many_ranges" => 400,
    "errors.records.not_found" => 404,
    "errors.records.gone" => 410,
    "errors.records.busy" => 429,
    "errors.records.unsupported_node" => 503,
    "errors.records.node_unavailable" => 503,
    "errors.records.audit_unavailable" => 503,
    "errors.records.unavailable" => 503,
    "errors.records.read_failed" => 503,
    # A record sent from the console (`Malachi.Console.Mutations.SendRecord`).
    "errors.records.produce_forbidden" => 403,
    "errors.records.backlog_full" => 409,
    "errors.records.quota_too_small" => 413,
    "errors.records.publish_rate_limited" => 429,
    "errors.records.not_stored" => 503,
    "errors.records.send_unknown" => 503,
    "errors.http.unavailable" => 503,
    # The console's mutation contract (`Malachi.Console.Mutation`).
    "errors.auth.read_only_token" => 403,
    "errors.auth.host_rejected" => 403,
    "errors.http.payload_too_large" => 413,
    "errors.http.request_timeout" => 408,
    "errors.http.length_required" => 411,
    "errors.mutations.expected_required" => 428,
    "errors.mutations.state_changed" => 409,
    "errors.mutations.audit_unavailable" => 503,
    # A console apply's re-plan raised after the change was refused as stale: nothing applied.
    "errors.http.internal" => 500,
    "errors.policies.bindings_unavailable" => 503,
    "errors.policies.unavailable" => 503,
    # The seal of a blocked range (`Malachi.BlockedRanges`).
    "errors.ranges.not_found" => 404,
    "errors.ranges.not_blocked" => 409,
    "errors.ranges.no_survivor" => 409,
    "errors.ranges.offset_not_accepted" => 409,
    "errors.ranges.loss_not_accepted" => 409,
    "errors.ranges.insufficient_replicas" => 409,
    "errors.ranges.insufficient_domains" => 409,
    "errors.ranges.seal_interrupted" => 409,
    "errors.flags.not_found" => 404,
    "errors.flags.unsupported_nodes" => 409,
    "errors.flags.floor_not_accepted" => 409,
    "errors.flags.not_pausable" => 409,
    "errors.flags.not_enabled" => 409,
    "errors.topics.legal_hold" => 409,
    # The revocation of a session (`Malachi.Sessions`).
    "errors.sessions.node_unavailable" => 503,
    "errors.cluster.control_plane_unavailable" => 503
  }

  @typedoc "A translation key from `types/0`."
  @type type :: String.t()

  @doc "Every translation key a problem response can carry, mapped to its HTTP status."
  @spec types() :: %{type() => pos_integer()}
  def types, do: @types

  @doc """
  The response for `type` with extension `members`, as `{status, headers, body}`. The status comes from
  `types/0`, so a key and its status cannot disagree. Headers are the content type plus what the status
  obliges: `WWW-Authenticate` on a 401 and `Retry-After` (whole seconds, rounded up) on a 429 that carries
  `retry_after_ms`. Raises on a key that is not in `types/0`, which a test meets before a client does.
  """
  @spec build(type(), map()) :: {pos_integer(), [{String.t(), String.t()}], binary()}
  def build(type, members \\ %{}) when is_map(members) do
    status = status(type)
    body = Jason.encode!(Map.merge(members, %{"type" => type, "status" => status}))
    {status, [{"Content-Type", @content_type} | status_headers(status, members)], body}
  end

  @doc "`build/2` for the error `from_error/1` classifies."
  @spec for_error(term()) :: {pos_integer(), [{String.t(), String.t()}], binary()}
  def for_error(error) do
    {_status, type, members} = from_error(error)
    build(type, members)
  end

  defp status_headers(401, _members), do: [{"WWW-Authenticate", ~s(Bearer realm="Malachi")}]

  defp status_headers(429, %{"retry_after_ms" => ms}) when is_integer(ms),
    do: [{"Retry-After", Integer.to_string(div(ms + 999, 1000))}]

  defp status_headers(_status, _members), do: []

  @doc "The status `type` is answered with."
  @spec status(type()) :: pos_integer()
  def status(type), do: Map.fetch!(@types, type)

  @doc """
  The status, translation key and extension members for an error a handler met. Covers the session and
  role refusals of `Malachi.Console.Access`, the user and ACL writes of `Malachi.Auth`, a machine version
  refusal (`Malachi.Cluster.MachineVersion.refusal?/1`) and the policy refusals of `Malachi.Policies`.
  Anything else is a control plane that did not answer usefully, a 503 the same request may pass later.
  """
  @spec from_error(term()) :: {pos_integer(), type(), map()}
  def from_error(error) do
    {type, members} = classify(error)
    {status(type), type, members}
  end

  defp classify(:authentication_required), do: {"errors.auth.unauthenticated", %{}}
  defp classify(:invalid_credentials), do: {"errors.auth.invalid_credentials", %{}}
  defp classify(:session_expired), do: {"errors.auth.session_expired", %{}}
  defp classify(:session_hijack_attempt), do: {"errors.auth.session_rejected", %{}}
  defp classify(:invalid_session), do: {"errors.auth.session_invalid", %{}}
  defp classify(:invalid_api_token), do: {"errors.auth.token_invalid", %{}}
  defp classify(:api_token_expired), do: {"errors.auth.token_expired", %{}}
  defp classify(:principal_unavailable), do: {"errors.auth.unavailable", %{}}
  defp classify(:cli_code_invalid), do: {"errors.auth.cli_code_invalid", %{}}
  defp classify(:terminal_cannot_approve), do: {"errors.auth.terminal_cannot_approve", %{}}

  defp classify({:missing_role, required, actual}),
    do: {"errors.auth.missing_role", %{"required_role" => role_string(required), "role" => role_string(actual)}}

  defp classify(:csrf_rejected), do: {"errors.auth.csrf_rejected", %{}}
  defp classify(:invalid_request), do: {"errors.http.invalid_request", %{}}
  defp classify(:unsupported_media_type), do: {"errors.http.unsupported_media_type", %{}}
  defp classify(:not_found), do: {"errors.http.not_found", %{}}
  defp classify({:topic_not_found, topic}), do: {"errors.topics.not_found", %{"topic" => topic}}

  defp classify({:group_not_found, group, topic}),
    do: {"errors.groups.not_found", %{"group" => group, "topic" => topic}}

  defp classify(:method_not_allowed), do: {"errors.http.method_not_allowed", %{}}
  defp classify(:header_fields_too_large), do: {"errors.http.header_fields_too_large", %{}}

  defp classify({:rate_limited, retry_after_ms}),
    do: {"errors.http.rate_limited", %{"retry_after_ms" => retry_after_ms}}

  defp classify({:stream_limit, scope, limit}),
    do: {"errors.streams.limit_reached", %{"scope" => Atom.to_string(scope), "limit" => limit}}

  defp classify(:user_exists), do: {"errors.users.exists", %{}}
  defp classify(:user_not_found), do: {"errors.users.not_found", %{}}
  defp classify(:invalid_permissions), do: {"errors.users.invalid_permissions", %{}}

  defp classify(:invalid_role),
    do: {"errors.users.invalid_role", %{"roles" => Enum.map(ConsoleRole.all(), &to_string/1)}}

  defp classify(:persist_failed), do: {"errors.users.persist_failed", %{}}
  defp classify(:invalid_operation), do: {"errors.acls.invalid_operation", %{}}
  defp classify(:invalid_acl), do: {"errors.acls.invalid", %{}}

  defp classify({:unsupported_command, _key, introduced, effective}), do: upgrade_pending(introduced, effective)
  defp classify({:unknown_command, _key, effective}), do: upgrade_pending(nil, effective)

  defp classify(reason)
       when reason in [
              :no_such_policy,
              :no_such_topic,
              :invalid_policy_name,
              :invalid_topic,
              :invalid_policy,
              :timeout
            ],
       do: {"errors.policies.#{reason}", %{}}

  # A policy bound to many topics names the first #{@max_named_topics} in order and counts them all, so the body
  # stays bounded whatever the delete found, and names the same topics a dry run of it names.
  defp classify({:policy_in_use, topics}),
    do:
      {"errors.policies.policy_in_use",
       %{"topics" => %{"count" => length(topics), "names" => topics |> Enum.sort() |> Enum.take(@max_named_topics)}}}

  defp classify({:bindings_unavailable, _reason}), do: {"errors.policies.bindings_unavailable", %{}}
  defp classify(:policies_unavailable), do: {"errors.policies.unavailable", %{}}

  # The seal of a blocked range. `offset_not_accepted` carries the offset that would be.
  defp classify({:range_not_found, topic, range}),
    do: {"errors.ranges.not_found", %{"topic" => topic, "range" => range}}

  defp classify(:not_blocked), do: {"errors.ranges.not_blocked", %{}}
  defp classify(:no_survivor), do: {"errors.ranges.no_survivor", %{}}
  defp classify({:offset_not_accepted, accept}), do: {"errors.ranges.offset_not_accepted", %{"accept_offset" => accept}}

  defp classify({:loss_not_accepted, %{unknown: unknown, groups_beyond: count}}),
    do: {"errors.ranges.loss_not_accepted", %{"unknown_loss" => unknown, "groups_beyond" => count}}

  defp classify({:insufficient_replicas, live, needed}),
    do: {"errors.ranges.insufficient_replicas", %{"live" => live, "needed" => needed}}

  defp classify({:insufficient_domains, covered, needed}),
    do: {"errors.ranges.insufficient_domains", %{"covered" => covered, "needed" => needed}}

  # Unlike `state_changed`, which says that nothing was applied: here copies are fenced.
  defp classify({:seal_interrupted, cause}),
    do: {"errors.ranges.seal_interrupted", %{"cause" => Atom.to_string(cause)}}

  # A change of a cluster flag. `floor_not_accepted` carries the release to accept.
  defp classify(:unknown_flag), do: {"errors.flags.not_found", %{}}

  defp classify({:unsupported, nodes}),
    do: {"errors.flags.unsupported_nodes", %{"nodes" => Enum.map(nodes, &Atom.to_string/1)}}

  defp classify({:floor_not_accepted, floor}), do: {"errors.flags.floor_not_accepted", %{"accept_floor" => floor}}
  defp classify(:flag_not_pausable), do: {"errors.flags.not_pausable", %{}}
  defp classify(:flag_not_enabled), do: {"errors.flags.not_enabled", %{}}

  defp classify(:legal_hold), do: {"errors.topics.legal_hold", %{}}

  defp classify({:control_plane_unavailable, reason}),
    do: {"errors.cluster.control_plane_unavailable", %{"reason" => Atom.to_string(reason)}}

  # The node that holds the session went away while it revoked it: it may have, or not.
  defp classify({:session_node_unavailable, node}),
    do: {"errors.sessions.node_unavailable", %{"node" => Atom.to_string(node), "reason" => "outcome_unknown"}}

  # The mutation contract's own refusals.
  defp classify(:read_only_token), do: {"errors.auth.read_only_token", %{}}
  defp classify(:host_rejected), do: {"errors.auth.host_rejected", %{}}
  defp classify(:payload_too_large), do: {"errors.http.payload_too_large", %{}}
  defp classify(:request_timeout), do: {"errors.http.request_timeout", %{}}
  defp classify(:length_required), do: {"errors.http.length_required", %{}}
  defp classify(:expected_required), do: {"errors.mutations.expected_required", %{}}
  defp classify({:mutations, :audit_unavailable}), do: {"errors.mutations.audit_unavailable", %{}}
  defp classify(:internal_error), do: {"errors.http.internal", %{}}

  defp classify({:state_changed, changes, reason}),
    do: {"errors.mutations.state_changed", %{"changes" => changes, "reason" => reason}}

  defp classify({:unsupported_policy_field, field, introduced, effective}) do
    {"errors.policies.unsupported_policy_field",
     %{"field" => field, "introduced" => introduced, "effective" => effective}}
  end

  defp classify({:missing_policy_field, field, required}),
    do: {"errors.policies.missing_policy_field", %{"field" => field, "required" => required}}

  defp classify({field_reason, field})
       when field_reason in [:unknown_policy_field, :invalid_policy_field, :duplicate_policy_field],
       do: {"errors.policies.#{field_reason}", %{"field" => field}}

  # A record search refused before its stream opened (`Malachi.Console.Records`).
  defp classify({:records, {kind, parameter}})
       when kind in [
              :unknown_parameter,
              :repeated_parameter,
              :missing_parameter,
              :invalid_parameter,
              :unsupported_parameter
            ],
       do: {"errors.records.invalid_parameter", %{"parameter" => parameter, "reason" => Atom.to_string(kind)}}

  defp classify({:records, {:conflicting_parameters, first, second}}),
    do:
      {"errors.records.invalid_parameter",
       %{"parameter" => first, "conflicts_with" => second, "reason" => "conflicting_parameters"}}

  defp classify({:records, reason}) when reason in [:too_many_active_ranges, :too_many_ranges],
    do: {"errors.records.too_many_ranges", %{"reason" => Atom.to_string(reason)}}

  # a reader that found the topic gone, or the broker without metadata, after the search was planned
  defp classify({:records, reason}) when reason in [:no_such_topic, :metadata_unavailable],
    do: {"errors.records.unavailable", %{}}

  defp classify({:records, {:gone, cause}}), do: {"errors.records.gone", %{"reason" => Atom.to_string(cause)}}

  defp classify({:records, reason}) when reason in [:busy, :user_busy],
    do: {"errors.records.busy", %{"reason" => Atom.to_string(reason), "retry_after_ms" => 1_000}}

  defp classify({:records, reason})
       when reason in [
              :forbidden,
              :not_found,
              :invalid_cursor,
              :invalid_next,
              :unknown_range,
              :unsupported_node,
              :node_unavailable,
              :audit_unavailable,
              :unavailable,
              :read_failed
            ],
       do: {"errors.records.#{reason}", %{}}

  # A record sent from the console. `not_stored` is certain, and the same request may pass later; `send_unknown` is not.
  defp classify({:send, {:rate_limited, retry_after_ms}}),
    do: {"errors.records.publish_rate_limited", %{"retry_after_ms" => retry_after_ms}}

  defp classify({:send, {:unknown, cause}}),
    do: {"errors.records.send_unknown", %{"reason" => "outcome_unknown", "cause" => Atom.to_string(cause)}}

  defp classify({:send, reason}) when reason in [:produce_forbidden, :backlog_full, :quota_too_small],
    do: {"errors.records.#{reason}", %{}}

  defp classify({:send, reason}), do: {"errors.records.not_stored", %{"reason" => Atom.to_string(reason)}}

  # unavailable for a reason the response can name, such as the nodes that did not answer
  defp classify({:unavailable, members}) when is_map(members), do: {"errors.http.unavailable", members}
  defp classify(_unavailable), do: {"errors.http.unavailable", %{}}

  defp upgrade_pending(introduced, effective),
    do: {"errors.cluster.upgrade_pending", %{"introduced" => introduced, "effective" => effective}}

  defp role_string(nil), do: nil
  defp role_string(role), do: Atom.to_string(role)
end
