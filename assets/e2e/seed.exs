# What the browser suite finds on the node: topics, a split range, groups part of the way through, one account of
# each console role, and what the mutation suite changes: a topic and a policy to delete, an account whose sessions
# are revoked, a lockout to clear and an API token of the admin account. It runs inside the node, which was started with the accounts' password in its environment
# (`docker run -e E2E_PASS`):
#
#   docker exec malachi bin/malachi rpc "$(cat assets/e2e/seed.exs)"
alias Malachi.Auth
alias Malachi.Auth.LockoutManager
alias Malachi.BrokerServer
alias Malachi.Consumer.GroupCoordinator
alias Malachi.Log.Record

log = Malachi.LogBroker
password = System.fetch_env!("E2E_PASS")

for {topic, count} <- [{"orders", 300}, {"payments", 40}, {"audit-trail", 5}, {"idle", 0}] do
  BrokerServer.create_topic(log, topic, 8)

  records =
    for i <- 1..count//1 do
      value = ~s({"id": #{i}, "note": "<b>not markup</b>", "status": "#{if rem(i, 3) == 0, do: "paid", else: "open"}"})
      Record.new(value, key: "#{topic}-#{i}", headers: [{"source", "seed"}])
    end

  for part <- Enum.chunk_every(records, 100), do: {:ok, _placements} = BrokerServer.produce(log, topic, part)
end

BrokerServer.split_range(log, {"payments", 0})

# what a value can be: an integer no double holds, bytes that are no text, one too large to show, and an empty one
BrokerServer.create_topic(log, "mixed", 8)

{:ok, _placements} =
  BrokerServer.produce(log, "mixed", [
    Record.new(~s({"id":9007199254740993,"rate":1.10}), key: "json"),
    Record.new(<<0, 255, 1, 254>>, key: <<255, 1>>),
    Record.new(String.duplicate("large ", 20_000), key: "large"),
    Record.new("no key here", []),
    Record.new("", key: "empty")
  ])

# payments was split, so its group reads the first child, and there from the parent it came from
for {group, topic, range, offset} <- [
      {"billing", "orders", 0, 120},
      {"search", "orders", 0, 299},
      {"ledger", "payments", 1, 10}
    ] do
  {:ok, %{generation: generation}} =
    GroupCoordinator.join_group(Malachi.LogGroupCoordinator, group, topic, "#{group}-1")

  :ok = BrokerServer.commit_offset(log, group, topic, %{{topic, range} => {0, offset}}, generation)
end

:ok = Malachi.Policies.define("short-lived", [{"retention.max_age_ms", 86_400_000}], "seed")
:ok = Malachi.Policies.bind("audit-trail", "short-lived", "seed")

for {user, permissions, role} <- [
      {"e2e-admin", [:admin], :admin},
      {"e2e-editor", [:consume], :editor},
      {"e2e-viewer", [], :viewer},
      {"e2e-nobody", [:produce], nil}
    ] do
  Auth.add_user(user, password, permissions, role)
end

Auth.grant_acl("e2e-editor", :consume, "orders")

# What is sent to, bound and deleted from the topic list and from the terminal, one topic for each so neither waits for
# the other. The editor may produce to the first alone.
for topic <- ["e2e-sent", "e2e-listed", "e2e-typed"], do: BrokerServer.create_topic(log, topic, 8)
Auth.grant_acl("e2e-editor", :produce, "e2e-sent")
Auth.grant_acl("e2e-editor", :consume, "e2e-sent")

# What the mutation suite deletes, revokes and clears, apart from what every other test reads.
BrokerServer.create_topic(log, "e2e-doomed", 8)

{:ok, _placements} =
  BrokerServer.produce(log, "e2e-doomed", for(i <- 1..25, do: Record.new("doomed #{i}", key: "doomed-#{i}")))

:ok = Malachi.Policies.define("e2e-scratch", [{"retention.max_age_ms", 3_600_000}], "seed")
Auth.add_user("e2e-revokee", password, [], :viewer)
Auth.add_user("e2e-locked", password, [], :viewer)

max_attempts = Application.get_env(:malachi, :max_auth_attempts, 5)
for _attempt <- 1..max_attempts, do: LockoutManager.record_failed_attempt("e2e-locked", "192.0.2.77")

# The attempts are written in the background: the suite starts once the lockout is in force.
locked? = fn ->
  match?({:ok, %{locked: [_ | _]}}, LockoutManager.account_lockouts("e2e-locked", "192.0.2.77"))
end

wait = fn wait, tries ->
  cond do
    locked?.() -> :ok
    tries == 0 -> raise "the lockout of e2e-locked never came into force"
    true -> Process.sleep(100) && wait.(wait, tries - 1)
  end
end

:ok = wait.(wait, 100)

# The one flag a node can pause, on, for the pause, undo and enable round trip. Its rollback floor, which it always has,
# is accepted: the container is thrown away after the suite.
{:ok, flag} = Malachi.Flags.plan(:enable, "batch_format", [])
{:ok, _changed} = Malachi.Flags.change(flag, flag.floor, "seed")

# An API token of the admin account, so it is the credential, not the role, that the console offers nothing for.
# It lives an hour, longer than the suite, and is written to a file the job reads: never printed.
{:ok, %{secret: secret}} = Auth.create_api_token("e2e-admin", "e2e-suite", 3_600_000, "seed")
token = Path.join(System.tmp_dir!(), "e2e-token")
File.write!(token, secret)
File.chmod!(token, 0o600)

IO.puts("e2e-seeded")
