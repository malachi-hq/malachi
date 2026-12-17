# What the benchmark summaries share: medians with their min to max range, and the rule that claims a difference.
# Included by benchmark/docker-cluster-summary.jq and benchmark/verbatim-replication-summary.jq (`jq -L benchmark`).

def median:
  sort | length as $n
  | if $n == 0 then null
    elif $n % 2 == 1 then .[($n - 1) / 2]
    else (.[$n / 2 - 1] + .[$n / 2]) / 2
    end;

def spread(f): [.[] | f | select(. != null)] | {runs: length, median: median, min: min, max: max};

def show: if .median == null then "n/a" else "\(.median) (\(.min) to \(.max))" end;

# The two arms of a comparison, $an and $bn by name: a difference only from disjoint ranges of at least two runs each.
def verdict($name; $an; $a; $bn; $b):
  "(\($an) \($a | show), \($bn) \($b | show))" as $both
  | if $a.median == null or $b.median == null then "\($name): not comparable, one mode has no result"
    elif $a.runs < 2 or $b.runs < 2 then "\($name): a single run of a mode has no noise floor, no difference is claimed \($both)"
    elif $b.max < $a.min or $a.max < $b.min then "\($name): ranges are disjoint \($both)"
    else "\($name): ranges overlap, no difference is claimed \($both)"
    end;

# The change of the median from $a to $b, in percent, or null.
def change($a; $b):
  if $a.median == null or $b.median == null or $a.median == 0 then null
  else (($b.median - $a.median) / $a.median * 1000 | round) / 10
  end;
