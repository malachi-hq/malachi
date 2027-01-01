# What the benchmark summaries share: medians with their min to max range, and the rule that claims a difference.
# Two sets of runs differ only when their ranges do not touch, which is the one claim a handful of runs supports.
# Included by benchmark/docker-cluster-summary.jq, benchmark/verbatim-replication-summary.jq,
# benchmark/batch-format-summary.jq, benchmark/dist-buffer-summary.jq and benchmark/dist-buffer-stalled.jq.

def median:
  sort | length as $n
  | if $n == 0 then null
    elif $n % 2 == 1 then .[($n - 1) / 2]
    else (.[$n / 2 - 1] + .[$n / 2]) / 2
    end;

def spread(f): [.[] | f | select(. != null)] | {runs: length, median: median, min: min, max: max};

# To a hundredth: a median of two decimals is not always one in binary.
def hundredth: . * 100 | round / 100;

def show: if .median == null then "n/a" else "\(.median | hundredth) (\(.min | hundredth) to \(.max | hundredth))" end;

# Whether every run of $a is above every run of $b, both as `spread` gives them.
def above($a; $b): $a.min != null and $b.max != null and $a.min > $b.max;

# The two arms of a comparison, $an and $bn by name: a difference only from disjoint ranges of at least two runs each.
def verdict($name; $an; $a; $bn; $b):
  "(\($an) \($a | show), \($bn) \($b | show))" as $both
  | if $a.median == null or $b.median == null then "\($name): not comparable, one mode has no result"
    elif $a.runs < 2 or $b.runs < 2 then "\($name): a single run of a mode has no noise floor, no difference is claimed \($both)"
    elif above($a; $b) or above($b; $a) then "\($name): ranges are disjoint \($both)"
    else "\($name): ranges overlap, no difference is claimed \($both)"
    end;

# The change of the median from $a to $b, in percent, or null.
def change($a; $b):
  if $a.median == null or $b.median == null or $a.median == 0 then null
  else (($b.median - $a.median) / $a.median * 1000 | round) / 10
  end;

# $again is the second run of $a's own code: the noise the difference from $a to $b has to clear.
def against($name; $an; $a; $again; $bn; $b):
  "\($an) \($a | show), \($bn) \($b | show), median change \(change($a; $b) // "n/a")%, noise \(change($a; $again) // "n/a")%" as $numbers
  | if $a.median == null or $b.median == null or $again.median == null then "\($name): not comparable, an arm has no result (\($numbers))"
    elif $a.runs < 2 or $b.runs < 2 then "\($name): a single run has no noise floor, no difference is claimed (\($numbers))"
    elif ($b.max < $a.min or $a.max < $b.min) and (($b.median - $a.median) | fabs) > (($again.median - $a.median) | fabs)
      then "\($name): DIFFERENT (\($numbers))"
    else "\($name): no difference is claimed (\($numbers))"
    end;
