# Summarizes the lines of benchmark/batch_format_ab.sh (read whole, with `jq -rs -L benchmark -f`): one per run, with its
# arm, its batch size and what the generator reported.
#
# A difference is claimed under the rule of `against` in ranges.jq. An arm that is not run twice is held to the noise of
# the base arms. Two sets of runs of one build whose
# median rec/s are more than 5% apart measured nothing: every comparison held to their noise is inconclusive.
include "ranges";

def arm($name): map(select(.arm == $name));
def rate: .records_per_s;
def p50: .latency_ms.p50;
def p99: .latency_ms.p99;

# The second set of runs an arm was not given, moved from it as far as base-again is from base.
def as_noisy($arm):
  (arm("base") | spread(rate)) as $a | (arm("base-again") | spread(rate)) as $b | . as $all
  | ($a.median != null and $b.median != null and $a.median != 0) as $known
  | {rate: ($all | arm($arm) | spread(rate)), p50: ($all | arm($arm) | spread(p50)), p99: ($all | arm($arm) | spread(p99))}
  | map_values(.median = (if $known and .median != null then .median * $b.median / $a.median else null end));

# Whether two sets of runs of the same code, $moved percent apart, are too far apart to compare anything against.
def unsettled($moved): $moved != null and ($moved | fabs) > 5;

def noise($name; $an; $again):
  change(arm($an) | spread(rate); arm($again) | spread(rate)) as $moved
  | if $moved == null then "- \($name): INCONCLUSIVE, an arm has no result"
    elif unsettled($moved) then "- \($name): INCONCLUSIVE, two sets of runs of the same code are \($moved)% apart"
    else "- \($name): \($moved)%, so only a difference larger than that is ruled out or claimed"
    end;

def spreads($arm): {rate: (arm($arm) | spread(rate)), p50: (arm($arm) | spread(p50)), p99: (arm($arm) | spread(p99))};

# $again is the `spreads` of $an's own code run twice.
def compared($title; $an; $again; $bn):
  spreads($an) as $a | spreads($bn) as $b | change($a.rate; $again.rate) as $moved
  | [["rec/s", "rate"], ["p50 ms", "p50"], ["p99 ms", "p99"]]
  | map(. as [$metric, $key] | "- \($title): "
      + if unsettled($moved)
        then "\($metric): INCONCLUSIVE, rec/s of the same code moved by \($moved)% (\($an) \($a[$key] | show), \($bn) \($b[$key] | show))"
        else against($metric; $an; $a[$key]; $again[$key]; $bn; $b[$key])
        end);

map(select(.errors == 0 and .records_per_s != null)) as $runs
| [
    "### The batch format, switched on or not",
    "",
    "| arm | records per request | runs | rec/s, median (min to max) | p50 ms | p99 ms | server CPU cores |",
    "|---|---|---|---|---|---|---|"
  ]
  + [
      $runs | group_by([.batch, .arm])[]
      | "| \(.[0].arm) | \(.[0].batch) | \(length) | \(spread(rate) | show) | \(spread(p50) | show) "
        + "| \(spread(p99) | show) | \(spread(.server_cpu_cores) | show) |"
    ]
  + ["", "Noise, the medians of the same code run twice:"]
  + [$runs | noise("10 records per request"; "base"; "base-again"), noise("1 record per request"; "record-1"; "record-1-again")]
  + ["", "What the release changes for a cluster that does nothing, and for one that already wrote batches:"]
  + ($runs | compared("flag off, against the baseline"; "base"; spreads("base-again"); "record")
      + compared("flag on, against the baseline in batches"; "base-batch"; as_noisy("base-batch"); "batch"))
  + ["", "What the format changes, in this build (a report, not a condition):"]
  + ($runs | compared("10 records per request"; "record"; as_noisy("record"); "batch")
      + compared("1 record per request"; "record-1"; spreads("record-1-again"); "batch-1"))
  + (map(select(.errors != 0 or .records_per_s == null)) as $bad
     | if ($bad | length) == 0 then [] else ["", "Left out:"] + [$bad[] | "- \(.arm), repetition \(.rep): \(.errors // "no") errors, no usable result"] end)
  | .[]
