#!/usr/bin/env bash
# Usage: paired.sh <e2e_bench binary> <outdir> <rounds> <database url> <slots:in flight> [...]
#
# Runs the throughput cell of one binary at 1 shard, with the eager activity
# start off and on. Each round runs one pair per worker size, and the order of
# a pair alternates. The rate is the middle half of the completions over the
# measured window. HARVEST_BENCH_WORKFLOWS sets the runs of a cell.
#   paired.sh bench out 6 postgres://... 8x16:32 20x50:80 64x128:256
set -u
bin=$1; out=$2; rounds=$3; url=$4; shift 4
workflows=${HARVEST_BENCH_WORKFLOWS:-2000}
mkdir -p "$out"
for r in $(seq "$rounds"); do
  for size in "$@"; do
    slots=${size%:*}; inflight=${size#*:}
    if ((r % 2)); then order="off on"; else order="on off"; fi
    for arm in $order; do
      f="$out/${slots}_${inflight}_${arm}_$r"
      env HARVEST_BENCH_SHARD_URLS="$url" HARVEST_BENCH_SCENARIOS=throughput \
        HARVEST_BENCH_SHARDS=1 HARVEST_BENCH_CLAIM_BATCH=default \
        HARVEST_BENCH_INFLIGHT="$inflight" HARVEST_BENCH_WORKFLOWS="$workflows" \
        HARVEST_BENCH_WORKER_SLOTS="$slots" HARVEST_BENCH_EAGER="$arm" \
        "$bin" --bench >"$f.md" 2>"$f.err"
      window=$(awk -F'|' '/window_secs/{print $5}' "$f.md")
      held=$(grep -o 'against a target of [0-9]*: [0-9.]*' "$f.md" | head -1 | grep -o '[0-9.]*$')
      awk -v l="${slots}:${inflight} $arm $r" -v n="$workflows" -v w="$window" -v h="$held" \
        'BEGIN{printf "%s rate=%.1f inflight=%s\n", l, n / 2 / w, h}' | tee -a "$out/paired-runs.txt"
    done
  done
done
