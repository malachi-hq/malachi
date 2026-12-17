# The statistics the benchmark summaries share: the median and the range of a set of runs. Two sets differ only when
# their ranges do not touch, which is the one claim a handful of runs supports.

def median:
  sort | length as $n
  | if $n == 0 then null
    elif $n % 2 == 1 then .[($n - 1) / 2]
    else (.[$n / 2 - 1] + .[$n / 2]) / 2
    end;

def spread(f): [.[] | f | select(. != null)] | {runs: length, median: median, min: min, max: max};

def show: if .median == null then "n/a" else "\(.median) (\(.min) to \(.max))" end;

# Whether every run of $a is above every run of $b, both as `spread` gives them.
def above($a; $b): $a.min != null and $b.max != null and $a.min > $b.max;
