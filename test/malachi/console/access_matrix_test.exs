defmodule Malachi.Console.AccessMatrixTest do
  @moduledoc """
  Both HTTP endpoints decide through `Malachi.Console.Access`, and nothing else: for every row of its route
  table and every kind of caller, a real request to the endpoint that serves the row is refused exactly
  when `Access.authorize/2` refuses it, and with the role it names. A row changed in the table changes the
  expected and the observed outcome together, on whichever endpoint serves it; an endpoint that decided on
  its own would drift from the table and fail here.
  """

  use ExUnit.Case, async: false

  alias Malachi.Cluster.PolicyStore
  alias Malachi.Console.Access
  alias Malachi.Console.Api
  alias Malachi.Console.Root
  alias Malachi.Test.AccessHelper

  # The caller kinds: no credentials, a valid session with no role, each role, and a wire superuser.
  @callers [
    none: nil,
    wire_only: {[:produce, :consume], nil},
    viewer: {[], :viewer},
    editor: {[], :editor},
    editor_consume: {[:consume], :editor},
    admin: {[], :admin},
    wire_admin: {[:admin], nil}
  ]

  # A row's pattern made concrete. Parameters name a user, policy and topic that do not exist, so an
  # admitted mutation finds nothing to change.
  defp concrete(:any), do: "/metrics"

  # The search names its topic in the query, which it reads before anything else.
  defp concrete(["api", "v1", "records"]), do: "/api/v1/records?topic=matrix_absent"

  defp concrete(pattern),
    do: "/" <> Enum.map_join(pattern, "/", fn segment -> if segment == :param, do: "matrix_absent", else: segment end)

  # The endpoints that serve a row. The dashboard's own pages are its alone, and what the console adds is not on
  # the dashboard; every other row outside `/api/v1` is on both.
  defp endpoints(_method, ["api", "v1" | _rest]), do: [:console]
  defp endpoints("GET", ["csrf"]), do: [:console]
  defp endpoints("POST", ["logout"]), do: [:console]
  defp endpoints(_method, :any), do: [:dashboard, :console]

  defp endpoints(method, pattern),
    do: if(List.keymember?(served_by_root(method), pattern, 1), do: [:dashboard, :console], else: [:dashboard])

  defp served_by_root(method), do: Enum.filter(Root.routes(), &(elem(&1, 0) == method))

  setup do
    Malachi.RateLimiter.reset_bucket("127.0.0.1", :dashboard_auth)

    subjects =
      for {kind, spec} <- @callers, into: %{} do
        case spec do
          nil ->
            {kind, {nil, nil}}

          {permissions, role} ->
            username = "matrix_#{kind}"
            token = AccessHelper.account!(username, permissions, role)
            {:ok, subject} = Access.resolve(token, "127.0.0.1", "")
            {kind, {token, subject}}
        end
      end

    %{subjects: subjects}
  end

  test "every route on both endpoints answers as the table decides, for every caller", %{subjects: subjects} do
    for {method, pattern, level} <- Access.routes(),
        endpoint <- endpoints(method, pattern),
        {kind, {token, subject}} <- subjects do
      path = concrete(pattern)
      # A public row is the same for every caller, and GET /logout would end the caller's session.
      response = AccessHelper.call(endpoint, method, path, if(level == :public, do: nil, else: token))
      label = "#{endpoint} #{kind} #{method} #{path} (requires #{level})"

      case Access.authorize(subject, level) do
        :ok ->
          if records?(pattern) and not reads_topics?(subject) do
            # the route's own check on top of the role: the topic's consume permission
            assert %{status: 403, json: %{"type" => "errors.records.forbidden"}} = response, label
          else
            refute response.status in [401, 403], "#{label}: refused with #{response.status}"
            if endpoint == :console, do: assert_served(pattern, response, label)
          end

        {:error, :authentication_required} ->
          # The two page routes send a browser without a session to the login form.
          if path in ["/", "/stream"],
            do: assert(response.status == 302, label),
            else: assert(%{status: 401, json: %{"type" => "errors.auth.unauthenticated"}} = response, label)

        {:error, {:missing_role, required, role}} ->
          assert response.status == 403, "#{label}: got #{response.status}"

          assert response.json == %{
                   "type" => "errors.auth.missing_role",
                   "status" => 403,
                   "required_role" => Atom.to_string(required),
                   "role" => role && Atom.to_string(role)
                 },
                 label
      end
    end
  end

  # What an API token may reach, whoever owns it. Written out rather than read from the table or asked of
  # `Access.authorize/2`, so a route that lets a read-only credential in is a decision made here as well.
  @token_routes MapSet.new([
                  {"GET", "/api/v1/me"},
                  {"GET", "/api/v1/producers"},
                  {"GET", "/api/v1/cluster"},
                  {"GET", "/api/v1/flags"},
                  {"GET", "/api/v1/ring/vnodes"},
                  {"GET", "/api/v1/topics"},
                  {"GET", "/api/v1/topics/matrix_absent/ranges"},
                  {"GET", "/api/v1/topics/matrix_absent/segments"},
                  {"GET", "/api/v1/groups"},
                  {"GET", "/api/v1/groups/matrix_absent"},
                  {"GET", "/api/v1/metrics/history"},
                  {"GET", "/api/v1/stream"},
                  {"GET", "/api/v1/signals"},
                  {"GET", "/api/v1/policies"},
                  {"GET", "/api/v1/topics/matrix_absent/policy"},
                  {"GET", "/"},
                  {"GET", "/stream"},
                  {"GET", "/metrics"},
                  {"GET", "/topic"},
                  {"GET", "/rate_limits"},
                  {"GET", "/policies"},
                  {"GET", "/topics/matrix_absent/policy"}
                ])

  test "an API token reaches the reads listed here and nothing else, even when an admin owns it" do
    for kind <- [:viewer, :editor, :editor_consume, :admin, :wire_admin] do
      token = AccessHelper.api_token!("matrix_#{kind}")

      reached =
        for {method, pattern, level} <- Access.routes(),
            level != :public,
            endpoint <- endpoints(method, pattern),
            into: MapSet.new() do
          path = concrete(pattern)
          response = AccessHelper.call(endpoint, method, path, token)
          refute response.status == 401, "#{kind} token #{method} #{path}: not authenticated"

          cond do
            Access.mutation(method, path) != nil ->
              # Every mutation, before the role: the credential is what refuses it.
              assert %{status: 403, json: %{"type" => "errors.auth.read_only_token"}} = response, "#{method} #{path}"
              nil

            response.status == 403 ->
              # Refused for its own ceiling, whatever the owner holds.
              assert %{"type" => "errors.auth.missing_role", "role" => "viewer"} = response.json, "#{method} #{path}"
              nil

            true ->
              if endpoint == :console, do: assert_served(pattern, response, "#{kind} token #{method} #{path}")
              {method, path}
          end
        end

      assert MapSet.delete(reached, nil) == @token_routes, "a token owned by #{kind}"
    end
  end

  # Every mutation, written out, so a new one is a decision made here as well.
  @mutation_routes [
    "/api/v1/flags/matrix_absent/enable",
    "/api/v1/flags/matrix_absent/pause",
    "/api/v1/policies/matrix_absent/define",
    "/api/v1/policies/matrix_absent/delete",
    "/api/v1/topics/matrix_absent/policy/bind",
    "/api/v1/topics/matrix_absent/ranges/matrix_absent/seal",
    "/api/v1/topics/matrix_absent/delete",
    "/api/v1/sessions/matrix_absent/revoke",
    "/api/v1/users/matrix_absent/sessions/revoke",
    "/api/v1/lockouts/matrix_absent/clear"
  ]

  test "every /api/v1 row that is not a GET is a mutation declared with its dry run, and only those listed here" do
    writes =
      for {method, ["api", "v1" | _rest] = pattern, _level} <- Access.routes(),
          method != "GET",
          do: {method, concrete(pattern)}

    expected = for path <- @mutation_routes, route <- [{"POST", path <> "/dry_run"}, {"POST", path}], do: route

    assert Enum.sort(writes) == Enum.sort(expected)
    for {method, path} <- writes, do: assert(Access.mutation(method, path) != nil, path)
  end

  test "the table's mutations each name a module that implements the contract" do
    for {_path, _level, module} <- Access.mutations() do
      assert Code.ensure_loaded?(module)
      behaviours = module.module_info(:attributes) |> Keyword.get_values(:behaviour) |> List.flatten()
      assert Malachi.Console.Mutation in behaviours, inspect(module)
    end
  end

  test "an API token is refused every mutation with read_only_token, recorded as an auth failure" do
    token = AccessHelper.api_token!("matrix_admin")

    for route <- @mutation_routes, path <- [route <> "/dry_run", route] do
      response = AccessHelper.call(:console, "POST", path, token, body: %{})
      assert %{status: 403, json: %{"type" => "errors.auth.read_only_token"}} = response, path
    end

    _ = :sys.get_state(Malachi.AuditLog)

    assert Enum.any?(
             Malachi.AuditLog.get_events_by_user("matrix_admin"),
             &(&1.event_type == :dashboard_auth_failure and to_string(&1.metadata[:reason]) == "read_only_token")
           )
  end

  test "an API token never had a write to reach: the old ones are gone" do
    token = AccessHelper.api_token!("matrix_admin")

    for {method, path} <- [{"PUT", "/policies/x"}, {"DELETE", "/policies/x"}, {"PUT", "/topics/x/policy"}] do
      assert %{status: 403} = AccessHelper.call(:dashboard, method, path, token)
    end
  end

  test "an admin session finds no policy write on the dashboard: they are the console's, with a dry run" do
    admin = AccessHelper.account!("matrix_policy_admin", [], :admin)
    name = "matrix_gone_#{System.unique_integer([:positive])}"
    body = %{"fields" => %{"retention.max_age_ms" => 60_000}}

    for {method, path, body} <- [
          {"PUT", "/policies/#{name}", body},
          {"DELETE", "/policies/#{name}", nil},
          {"PUT", "/topics/#{name}/policy", %{"policy" => name}},
          {"DELETE", "/topics/#{name}/policy", nil}
        ] do
      assert %{status: 404} = AccessHelper.call(:dashboard, method, path, admin, body: body)
    end

    assert {:ok, policies} = PolicyStore.fetch_all()
    refute Map.has_key?(policies, name)
  end

  test "an API token is refused a path no route matches" do
    token = AccessHelper.api_token!("matrix_admin")

    for {endpoint, method, path} <- [{:dashboard, "POST", "/metrics"}, {:dashboard, "GET", "/nowhere"}],
        do: assert(%{status: 403} = AccessHelper.call(endpoint, method, path, token))
  end

  defp records?(["api", "v1", "records" | _rest]), do: true
  defp records?(["api", "v1", "topics", :param, "records" | _rest]), do: true
  defp records?(_pattern), do: false

  defp reads_topics?(%{permissions: permissions}), do: :consume in permissions or :admin in permissions

  # An admitted `/api/v1` row is served: a row the API has no handler for would crash (500) or fall through
  # to the generic not found, which names no resource.
  # `/topic` answers that same not found for a topic that does not exist.
  defp assert_served(pattern, response, label) do
    refute response.status in [405, 500], "#{label}: not served (#{response.status})"

    unless pattern == ["topic"],
      do: refute(match?(%{status: 404, json: %{"type" => "errors.http.not_found"}}, response), "#{label}: not served")
  end

  test "every /api/v1 row is served by the console API, which takes its routes from the table" do
    rows = for {method, ["api", "v1" | pattern], _level} <- Access.routes(), do: {method, pattern}
    assert Api.routes() == rows
  end

  test "the table covers both endpoints" do
    endpoints =
      Enum.flat_map(Access.routes(), fn {method, pattern, _level} -> endpoints(method, pattern) end) |> Enum.uniq()

    assert Enum.sort(endpoints) == [:console, :dashboard]
  end
end
