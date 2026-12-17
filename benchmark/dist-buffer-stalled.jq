# What a frozen peer costs the others, from the OUT lines of SCENARIO=stalled benchmark/dist-buffer.sh (`jq -rs -f`).
# Nodes 1 and 2 only: node 3 is the one frozen. The growth is the peak of resident memory in the window less what it
# was when the window opened; the healthy runs show how much of it the load causes on its own.
include "range-stats" {search: "./"};

def mb: . / 1024 * 10 | round / 10;
def survivors: [.dist_buffer.nodes | .malachi1, .malachi2];

def row($name; $runs):
  ([$runs[] | survivors[] | (.rss_peak_kb - .rss_open_kb | mb)]) as $growth
  | "| \($name) | \($runs | length) | \($runs | spread(.loadtest.records_per_s) | show) | \($runs | map(.loadtest.errors) | add) "
    + "| \($growth | spread(.) | show) | \([$runs[] | survivors[] | .suspended] | add) "
    + "| \([$runs[] | survivors[] | .pushes_skipped | select(. != null)] | add // "n/a") "
    + "| \([$runs[] | survivors[] | .pushes_held | select(. != null)] | add // "n/a") |";

map(select(.outcome | startswith("ok"))) as $measured
| map(select(.outcome | startswith("ok") | not)) as $failed
| [
    "Busy limit: \([$measured[].dist_buffer.limit_bytes / 1024] | unique | map(tostring) | join(", ")) KB. Node 3 frozen for \([$measured[].stall_seconds | select(. != null)] | unique | map(tostring) | join(", "))s of the window.",
    "",
    "| peer | runs | rec/s, median (min to max) | errors | memory growth per surviving node, MB | suspended | pushes skipped | pushes held |",
    "|---|---|---|---|---|---|---|---|"
  ]
  + [("healthy", "stalled") as $name | ($measured | map(select(.arm == $name))) as $runs | select($runs | length > 0) | row($name; $runs)]
  + (if ($failed | length) == 0 then [] else ["", "Failed cases:"] + [$failed[] | "- \(.arm): \(.outcome)"] end)
  | .[]
