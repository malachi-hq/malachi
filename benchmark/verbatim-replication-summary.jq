# Summarizes the lines of benchmark/verbatim-replication-ab.sh (read whole, with `jq -rs -L benchmark -f`): the
# cluster cases of benchmark/docker-cluster.sh, one per arm, segment format and repetition, and the message and
# backfill lines of benchmark/verbatim_backfill.exs.
#
# A difference is claimed only when the ranges of the two arms do not overlap AND their medians are further apart
# than the medians of the two arms that run the same code. "No difference" is a result, not a failure to find one.
include "ranges";

def cpu($node): (.mid_window_cpu // "") | [scan("malachi-cluster-" + $node + " ([0-9.]+)%") | .[0] | tonumber + 0] | first;
def cpu_all: [cpu("1", "2", "3") | select(. != null)] | if length == 3 then add | round else null end;

# $again is the second run of $a's own code: the noise the difference from $a to $b has to clear.
def against($name; $an; $a; $again; $bn; $b):
  "\($an) \($a | show), \($bn) \($b | show), median change \(change($a; $b) // "n/a")%, noise \(change($a; $again) // "n/a")%" as $numbers
  | if $a.median == null or $b.median == null or $again.median == null then "\($name): not comparable, an arm has no result (\($numbers))"
    elif $a.runs < 2 or $b.runs < 2 then "\($name): a single run has no noise floor, no difference is claimed (\($numbers))"
    elif ($b.max < $a.min or $a.max < $b.min) and (($b.median - $a.median) | fabs) > (($again.median - $a.median) | fabs)
      then "\($name): DIFFERENT (\($numbers))"
    else "\($name): no difference is claimed (\($numbers))"
    end;

def arm($name): map(select(.arm == $name));

map(select(.kind == "message")) as $messages
| map(select(.kind == "backfill")) as $backfills
| map(select(.kind == null)) as $cases
| ($cases | map(select(.outcome | startswith("ok")))) as $measured
| ($cases | map(select(.outcome | startswith("ok") | not))) as $failed
| [
    "### RF 3 produce",
    "",
    "| segments | arm | runs | rec/s, median (min to max) | p50 ms | p99 ms | CPU % of the three nodes | node 1 | node 2 | node 3 |",
    "|---|---|---|---|---|---|---|---|---|---|"
  ]
  + [
      $measured | group_by([.segment_format, .arm])[]
      | "| \(.[0].segment_format) | \(.[0].arm) | \(length) | \(spread(.loadtest.records_per_s) | show) "
        + "| \(spread(.loadtest.latency_ms.p50) | show) | \(spread(.loadtest.latency_ms.p99) | show) "
        + "| \(spread(cpu_all) | show) | \(spread(cpu("1")) | show) | \(spread(cpu("2")) | show) | \(spread(cpu("3")) | show) |"
    ]
  + ["", "A difference counts only when the ranges are disjoint and the medians are further apart than base and base-again:"]
  + [
      $measured | group_by(.segment_format)[]
      | . as $all
      | ("off", "on") as $name
      | ["rec/s", "p50 ms", "p99 ms", "CPU %"][] as $metric
      | def value: if $metric == "rec/s" then .loadtest.records_per_s
                   elif $metric == "p50 ms" then .loadtest.latency_ms.p50
                   elif $metric == "p99 ms" then .loadtest.latency_ms.p99
                   else cpu_all end;
        "- \($all[0].segment_format), flag \($name): "
        + against($metric; "base"; $all | arm("base") | spread(value); $all | arm("base-again") | spread(value);
            $name; $all | arm($name) | spread(value))
    ]
  + (if ($measured | length) == 0 then ["- no case produced a result"] else [] end)
  + ["", "### One replication push", "", "| segments | records | value bytes | as records | as frames | change |", "|---|---|---|---|---|---|"]
  + [
      $messages[]
      | "| \(.format) | \(.records) | \(.record_size) | \(.records_bytes) | \(.frames_bytes) "
        + "| \((.frames_bytes - .records_bytes) / .records_bytes * 1000 | round / 10)% |"
    ]
  + ["", "### Filling a replica on a real disk", ""]
  + [
      $backfills | group_by([.format, .record_size])[]
      | "- \(.[0].format), \(.[0].record_size) byte values, \(.[0].records) records: "
        + against("ms"; "records"; arm("records") | spread(.ms); arm("records-again") | spread(.ms); "frames"; arm("frames") | spread(.ms))
    ]
  + (if ($backfills | length) == 0 then ["- no copy was timed"] else [] end)
  + ["", "Host: \($cases | map(.host) | unique | join("; "))", "Docker: \($cases | map(.docker) | unique | join("; "))"]
  + (if ($failed | length) == 0 then []
     else ["", "Failed cases:"] + [$failed[] | "- \(.segment_format), \(.arm): \(.outcome)"]
     end)
  | .[]
