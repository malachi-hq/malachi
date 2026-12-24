defmodule Malachi.Console.Mutations.ClearLockout do
  @moduledoc """
  `POST /api/v1/lockouts/:username/clear`, and its `dry_run`: lifts the lockouts failed wire logins earned an account
  (`Malachi.Auth.LockoutManager`), under the contract of `Malachi.Console.Mutation`.

  The body is `{}` for every address the account is locked out from, or `{"ip": "10.0.0.7"}` for one, as
  `GET /api/v1/lockouts` names it; plus `expected` on the apply. The account does not have to exist, since a lockout is
  earned by the name tried.

  `expected` is `{count, digest, addresses}`: how many addresses are locked out, a digest of all of them with their
  failed attempts and the time each ends, and the first 100 spelled out, so it fits a request body however
  many an attack used. A lockout that ended, was cleared or grew since the dry run is refused as
  `errors.mutations.state_changed`. An account that is not locked out is `200` and left as it is, with
  `"cleared": false`.

  Clearing also forgets the failed attempts behind the lockouts, so the next one starts again from the
  shortest. Without `ip` that includes the attempts from addresses not locked out yet, which the plan counts in
  `attempts_reset`. That count and `locked_at` come from this node's replica, and are information: `expected`
  does not hold them.

  The lockouts are read linearizably right before they are cleared, and cleared by one command. One that is
  applied between the two is cleared with the others. The limit on login attempts per address
  (`Malachi.RateLimiter`) is another control, and stays.
  """

  @behaviour Malachi.Console.Mutation

  alias Malachi.AdminCall
  alias Malachi.Auth.LockoutManager
  alias Malachi.Console.AccessView
  alias Malachi.Console.Mutations.PolicyEffects
  alias Malachi.IPAddress
  alias Malachi.Text

  @listed 100

  # What `Malachi.IPAddress.format/1` answers for a client whose address could not be read, a key like any other.
  @sentinels ["unknown", "invalid"]

  @impl true
  def name, do: "lockouts.clear"

  @impl true
  def parse([username], body) do
    with true <- AdminCall.name?(username),
         {:ok, ip} <- address(body) do
      {:ok, %{username: username, ip: ip}}
    else
      _invalid -> {:error, :invalid_request}
    end
  end

  defp address(body) when map_size(body) == 0, do: {:ok, :all}
  defp address(%{"ip" => ip} = body) when map_size(body) == 1 and ip in @sentinels, do: {:ok, ip}

  defp address(%{"ip" => ip} = body) when map_size(body) == 1 and is_binary(ip) do
    with {:ok, parsed} <- IPAddress.parse(ip), do: {:ok, IPAddress.format(parsed)}
  end

  defp address(_body), do: :error

  @impl true
  def plan(%{username: username, ip: ip}) do
    with {:ok, %{locked: locked, attempts_reset: attempts}} <- LockoutManager.account_lockouts(username, ip) do
      listed = Enum.take(locked, @listed)

      {:ok,
       %{
         target: %{"username" => username, "ip" => if(ip == :all, do: nil, else: ip)},
         expected: %{
           "count" => length(locked),
           "digest" => digest(locked),
           "addresses" => Map.new(listed, &{Text.printable(&1.ip), expected(&1)})
         },
         plan: body(username, listed, length(locked), attempts),
         command: locked,
         audit: %{target: username, ip: shown(ip), lockouts: length(locked)}
       }}
    end
  end

  defp expected(lockout),
    do: %{"attempts" => lockout.attempt_count, "locked_until" => AccessView.iso8601(lockout.locked_until, :millisecond)}

  defp digest(locked),
    do: locked |> Enum.map(&"#{&1.locked_until} #{&1.attempt_count} #{&1.ip}") |> PolicyEffects.digest()

  defp body(username, listed, count, attempts) do
    %{
      "state_machines" => if(count > 0, do: ["lockouts"], else: []),
      "changes" =>
        for lockout <- listed do
          %{
            "object" => "lockout:#{username}/#{Text.printable(lockout.ip)}",
            "field" => "locked_until",
            "from" => AccessView.iso8601(lockout.locked_until, :millisecond),
            "to" => nil
          }
        end,
      "segments_sealed" => [],
      "copies_fenced" => [],
      "cursors_moved" => [],
      "topics" => %{"count" => 0, "names" => []},
      "records" => %{"count" => 0, "relation" => "eq"},
      "lockouts" => %{"count" => count, "items" => Enum.map(listed, &AccessView.render_lockout/1)},
      "attempts_reset" => if(count > 0, do: attempts, else: 0)
    }
  end

  @impl true
  def apply(_request, %{command: []}, _actor, _audit_id), do: {:ok, %{"cleared" => false, "lockouts_cleared" => 0}}

  def apply(%{username: username, ip: ip}, %{command: locked}, actor, audit_id) do
    case LockoutManager.unlock_account(username, ip, actor: actor, audit_id: audit_id) do
      {:error, _reason} -> {:error, {:control_plane_unavailable, :outcome_unknown}}
      _cleared -> {:ok, %{"cleared" => true, "lockouts_cleared" => length(locked)}}
    end
  end

  defp shown(:all), do: "all"
  defp shown(ip), do: ip

  @impl true
  def stale?(_reason), do: false
end
