# Chooses the default of the distribution buffer busy limit from the OUT lines of benchmark/dist-buffer.sh, read whole
# with `jq -rs -f`, and prints the table and the reasoning as markdown. The rule was fixed before the first run:
#
# 1. The arms are A and A2 (1 MB both), 8m, 32m, 128m, and base: a server without this branch's changes, at 1 MB.
# 2. A round counts only when every case ended clean with its record count met, every arm has the same number of runs,
#    two at least, and the ranges of A and A2 overlap in rec/s and in p99. Otherwise it is run again, once.
# 3. The winner is the smallest size whose range clears the ones of A and A2 both, above in rec/s or below in p99,
#    without being clear of either for the worse in the other, unless a larger size beats A and A2 the same way and
#    beats it too.
# 4. Without a winner the default is 1 MB, and the 1 MB arms say whether the load reached the limit at all: a sender
#    the VM suspended, or a push replication refused, on any node.
# 5. A base that beats A and A2 means the server itself got slower, and nothing is chosen until that is fixed.
include "range-stats" {search: "./"};

def mb: if . == null then "n/a" else "\(. / 1048576 * 10 | round / 10) MB" end;
def nodes(f): [.[].dist_buffer.nodes[]? | f | select(. != null)];
def worst: if length == 0 then "n/a" else max end;
def total: if length == 0 then "n/a" else add end;

# Why a case does not count, or null.
def refusal:
  if .outcome != "ok" then .outcome
  elif .loadtest.target_reached != true then "no record count met"
  elif .arm == "base" and ([.dist_buffer.nodes[]? | .limit_gauge_bytes | select(. != null)] | length) > 0
    then "the base server exports this branch's metrics, so it is not the base"
  elif .arm != "base" and ([.dist_buffer.nodes[]? | .limit_gauge_bytes] | unique) != [.dist_buffer.limit_bytes]
    then "the limit a node exports is not the one the case asked for"
  else null end;

def arm($runs):
  {runs: ($runs | length), limit: $runs[0].dist_buffer.limit_bytes,
   rate: ($runs | spread(.loadtest.records_per_s)), p50: ($runs | spread(.loadtest.latency_ms.p50)),
   p99: ($runs | spread(.loadtest.latency_ms.p99))};

# $x beats every one of $refs: clear of all of them for the better in one measure, and of none for the worse in the other.
def beats($x; $refs):
  ((all($refs[]; . as $r | above($x.rate; $r.rate))) and (any($refs[]; . as $r | above($x.p99; $r.p99)) | not))
  or ((all($refs[]; . as $r | above($r.p99; $x.p99))) and (any($refs[]; . as $r | above($r.rate; $x.rate)) | not));

["A", "A2", "8m", "32m", "128m", "base"] as $names
| ["8m", "32m", "128m"] as $sizes
| . as $cases
| (map(. + {refusal: refusal})) as $checked
| ($checked | map(select(.refusal != null))) as $refused
| ($names | map(. as $n | {key: $n, value: ($checked | map(select(.arm == $n and .refusal == null)))}) | from_entries) as $runs
| ($runs | with_entries(.value |= arm(.))) as $arm
| ([$names[] | $arm[.].runs] | unique) as $counts
| ["A", "A2"] as $controls
| ([$controls[] | $arm[.]]) as $refs
| ([$controls[] | $runs[.][]] | nodes(.pushes_skipped, .pushes_held)) as $refusals
| ([$controls[] | $runs[.][]] | nodes(.suspended)) as $suspensions
| (if ($refused | length) > 0 then "invalid: \($refused | length) case(s) did not count"
   elif ($counts | length) != 1 or $counts[0] < 2 then "invalid: every arm needs the same number of runs, two at least"
   elif any("rate", "p99"; . as $m | above($refs[0][$m]; $refs[1][$m]) or above($refs[1][$m]; $refs[0][$m]))
     then "invalid: the two 1 MB arms are clear of each other, so the runner moved more than an arm could"
   elif beats($arm.base; $refs) then "regression: the base server beats this one at the same limit"
   else null end) as $problem
| (if $problem != null then null
   else first(range(0; $sizes | length) as $i
     | select(beats($arm[$sizes[$i]]; $refs))
     | select(any($sizes[$i + 1:][]; . as $larger
         | beats($arm[$larger]; $refs) and beats($arm[$larger]; [$arm[$sizes[$i]]])) | not)
     | $sizes[$i]) // null
   end) as $winner
| (if $problem != null then "**Verdict: \($problem).** Nothing is chosen from this round."
   elif $winner != null then "**Verdict: \($arm[$winner].limit / 1024) KB** (\($winner))."
   else "**Verdict: 1024 KB**, no size beat it. "
     + (if ($suspensions | length) == 0 and ($refusals | length) == 0
          then "These servers counted neither suspended senders nor refused pushes, so whether the load reached the limit is not known."
        elif ($suspensions + $refusals | add) == 0
          then "The 1 MB arms suspended no sender and refused no push: **this load did not reach the limit**, so the round says nothing about a load that does."
        else "The 1 MB arms "
          + ([if ($suspensions | length) > 0 then "suspended \($suspensions | add) sender(s)" else empty end,
              if ($refusals | length) > 0 then "refused \($refusals | add) push(es)" else empty end] | join(" and "))
          + ", so the limit was reached and a larger one made no difference this round could see."
        end)
   end) as $verdict
| [
    "| arm | limit | runs | rec/s, median (min to max) | p50 ms | p99 ms | suspended, worst node | pushes skipped | pushes held | peak memory, worst node |",
    "|---|---|---|---|---|---|---|---|---|---|"
  ]
  + [
      $names[] | . as $n | $arm[$n] as $a | $runs[$n] as $r
      | "| \($n) | \($a.limit | mb) | \($a.runs) | \($a.rate | show) | \($a.p50 | show) | \($a.p99 | show) "
        + "| \($r | nodes(.suspended) | worst) | \($r | nodes(.pushes_skipped) | total) | \($r | nodes(.pushes_held) | total) "
        + "| \($r | nodes(.rss_peak_kb) | if length == 0 then null else max * 1024 end | mb) |"
    ]
  + ["", $verdict]
  + (if $arm.A.rate.median == null then [] else
      ["", "The widest spread of one arm: \([$names[] | $arm[.].rate | select(.median != null and .median > 0) | (.max - .min) / .median * 100] | max | round)% of its median in rec/s. A smaller effect would not show here."]
     end)
  + (if ($refused | length) == 0 then [] else ["", "Cases that did not count:"] + [$refused[] | "- \(.arm): \(.refusal)"] end)
  + ["", "Host: \($cases | map(.host) | unique | join("; "))", "Volumes: \($cases | map(.docker_root_backing) | unique | join("; "))"]
  | .[]
