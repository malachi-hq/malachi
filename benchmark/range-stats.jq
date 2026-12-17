# The statistics the benchmark summaries share: the median and the range of a set of runs. Two sets differ only when
# their ranges do not touch, which is the one claim a handful of runs supports.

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
