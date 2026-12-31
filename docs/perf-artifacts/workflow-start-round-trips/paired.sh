#!/usr/bin/env bash
# Usage: paired.sh <before binary> <after binary> <pairs> <admin database url>
#
# Runs two workflow_start_bench binaries in alternating order. Prints one line
# for each cell. The last columns are the median rate of each build and the
# median of the per-pair ratios.
#   paired.sh before after 6 postgres://postgres:postgres@127.0.0.1:55432/postgres
set -eu
before=$1; after=$2; pairs=$3; url=$4
runs=$(mktemp)
for r in $(seq "$pairs"); do
  if ((r % 2)); then order="before after"; else order="after before"; fi
  for build in $order; do
    HARVEST_START_BENCH_URL="$url" HARVEST_START_BENCH_WRITERS="${WRITERS:-1,8}" \
      HARVEST_START_BENCH_SECS="${SECS:-2}" "${!build}" --bench |
      awk -v r="$r" -v b="$build" -F'|' '/^\| [a-z]+ \| [0-9]/{gsub(/ /,""); print r, b, $2, $3, $4, $5, $6}' |
      tee -a "$runs" >&2
  done
done
echo "# pair build arm writers starts/s p50_ms p99_ms"
cat "$runs"
echo "# arm writers before after median_ratio pairs_faster"
awk '
  function median(a, n,  i, j, t) {
    for (i = 2; i <= n; i++) for (j = i; j > 1 && a[j-1] > a[j]; j--) { t = a[j]; a[j] = a[j-1]; a[j-1] = t }
    return n % 2 ? a[(n+1)/2] : (a[n/2] + a[n/2+1]) / 2
  }
  { rate[$3 " " $4, $1, $2] = $5; cells[$3 " " $4]; if ($1 > pairs) pairs = $1 }
  END {
    for (c in cells) {
      wins = 0
      for (p = 1; p <= pairs; p++) {
        b[p] = rate[c, p, "before"]; a[p] = rate[c, p, "after"]; q[p] = a[p] / b[p]; wins += q[p] > 1
      }
      printf "%s %.1f %.1f %.2f %d/%d\n", c, median(b, pairs), median(a, pairs), median(q, pairs), wins, pairs
    }
  }' "$runs" | sort
rm -f "$runs"
