# Summarizes the OUT lines of benchmark/docker-cluster.sh (read whole, with `jq -rs -L benchmark -f`) into the markdown
# the dispatch job publishes. A case counts as measured only when its outcome starts with "ok": a case
# that failed a check (wrong filesystem, preallocation missing) measured the wrong path, and one without a
# result measured nothing. Those are listed as failures instead.
#
# The protocol is the one benchmark/README.md states: repetitions of each mode, interleaved in rotating
# order, and a difference between the modes is claimed only when their min to max ranges do not
# overlap, and never from a single run of either mode, whose range is a point with no spread to measure
# noise by.
#
# The per-flush latency is the servers' own (`.flush.all`, every node's flushes in the measured window
# added up), in microseconds. A measured case without it still counts for throughput, and is listed with
# the reason its flush latency is missing.

include "ranges";

def flush_us(q): if .flush.all[q] == null then null else .flush.all[q] * 1e6 | round end;

def verdict($name; $tmpfs; $disk): verdict($name; "tmpfs"; $tmpfs; "disk"; $disk);

# The distribution a case ran on (#385): TLS or plaintext. A case recorded before the field existed ran plaintext.
def dist: .dist // "plain";

map(select(.outcome | startswith("ok"))) as $measured
| map(select(.outcome | startswith("ok") | not)) as $failed
# An A/B of the distribution (DIST_MODES with both): every label then names it too.
| (($measured + $failed) | map(dist) | unique | length > 1) as $ab
| def mode_label: if $ab then "\(.data_mode), \(dist)" else .data_mode end;
  def dist_label: if $ab then " (\(dist))" else "" end;
  [
    "| RF | data | runs | rec/s, median (min to max) | p50 ms | p99 ms | flush p50 us | flush p99 us | filesystem |",
    "|---|---|---|---|---|---|---|---|---|"
  ]
  + [
      $measured | group_by([.rf, .data_mode, dist])[]
      | "| \(.[0].rf) | \(.[0] | mode_label) | \(length) | \(spread(.loadtest.records_per_s) | show) "
        + "| \(spread(.loadtest.latency_ms.p50) | show) | \(spread(.loadtest.latency_ms.p99) | show) "
        + "| \(spread(flush_us("p50")) | show) | \(spread(flush_us("p99")) | show) "
        + "| \([.[].nodes[].fstype] | unique | join(", ")) |"
    ]
  + ["", "Disk against tmpfs, per RF (a difference counts only when the min to max ranges are disjoint):"]
  + [
      $measured | group_by([dist, .rf])[]
      | map(select(.data_mode == "tmpfs")) as $tmpfs
      | map(select(.data_mode == "disk")) as $disk
      | "- RF \(.[0].rf)\(.[0] | dist_label): "
        + verdict("rec/s"; $tmpfs | spread(.loadtest.records_per_s); $disk | spread(.loadtest.records_per_s))
        + "; "
        + verdict("p99 ms"; $tmpfs | spread(.loadtest.latency_ms.p99); $disk | spread(.loadtest.latency_ms.p99))
        + "; "
        + verdict("flush p50 us"; $tmpfs | spread(flush_us("p50")); $disk | spread(flush_us("p50")))
        + "; "
        + verdict("flush p99 us"; $tmpfs | spread(flush_us("p99")); $disk | spread(flush_us("p99")))
    ]
  + (if ($measured | length) == 0 then ["- no case produced a result"] else [] end)
  + (if $ab | not then []
     else ["", "TLS against plaintext distribution, per RF and data mode (#385; the change is of the median):"]
       + [
           $measured | group_by([.rf, .data_mode])[]
           | (map(select(dist == "plain")) | spread(.loadtest.records_per_s)) as $plain_rate
           | (map(select(dist == "tls")) | spread(.loadtest.records_per_s)) as $tls_rate
           | "- RF \(.[0].rf), \(.[0].data_mode): "
             + verdict("rec/s"; "plain"; $plain_rate; "tls"; $tls_rate)
             + ", median change \(change($plain_rate; $tls_rate) // "n/a")%; "
             + verdict("p99 ms"; "plain"; map(select(dist == "plain")) | spread(.loadtest.latency_ms.p99);
                 "tls"; map(select(dist == "tls")) | spread(.loadtest.latency_ms.p99))
         ]
     end)
  + [
      "",
      "Host: \(map(.host) | unique | join("; "))",
      "Docker: \(map(.docker) | unique | join("; "))",
      "Volumes: \(map(.docker_root_backing) | unique | join("; "))"
    ]
  + ([$measured[] | select(.flush.all == null)] as $unflushed
     | if ($unflushed | length) == 0 then []
       else ["", "Measured cases without flush latency:"]
         + [$unflushed[] | "- RF \(.rf), \(mode_label): \(.flush.error // "not scraped")"]
       end)
  + (if ($failed | length) == 0 then []
     else ["", "Failed cases:"] + [$failed[] | "- RF \(.rf), \(mode_label): \(.outcome)"]
     end)
  | .[]
