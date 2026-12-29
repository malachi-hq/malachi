# What the browser suite finds on the node: topics, a split range, groups part of the way through and one account of
# each console role. It runs inside the node, which was started with the accounts' password in its environment
# (`docker run -e E2E_PASS`):
#
#   docker exec malachi bin/malachi rpc "$(cat assets/e2e/seed.exs)"
alias Malachi.Auth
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
IO.puts("e2e-seeded")
