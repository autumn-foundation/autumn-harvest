#!/usr/bin/env bash
# Usage: paired.sh <before binary> <after binary> <outdir> <rounds> <database url> <slots:in flight> [...]
#
# Runs the throughput cell of two e2e_bench binaries at 1 shard. Each round
# runs one pair per worker size, and the order of a pair alternates. The rate
# is the middle half of the completions over the measured window.
#   paired.sh before after out 6 postgres://... 8x16:32 20x50:80 64x128:256
set -u
before=$1; after=$2; out=$3; rounds=$4; url=$5; shift 5
workflows=2000
mkdir -p "$out"
for r in $(seq "$rounds"); do
  for size in "$@"; do
    slots=${size%:*}; inflight=${size#*:}
    if ((r % 2)); then order="before after"; else order="after before"; fi
    for arm in $order; do
      f="$out/${slots}_${arm}_$r"
      env HARVEST_BENCH_SHARD_URLS="$url" HARVEST_BENCH_SCENARIOS=throughput \
        HARVEST_BENCH_SHARDS=1 HARVEST_BENCH_CLAIM_BATCH=default \
        HARVEST_BENCH_INFLIGHT="$inflight" HARVEST_BENCH_WORKFLOWS=$workflows \
        HARVEST_BENCH_WORKER_SLOTS="$slots" "${!arm}" --bench >"$f.md" 2>"$f.err"
      window=$(awk -F'|' '/window_secs/{print $5}' "$f.md")
      held=$(grep -o 'against a target of [0-9]*: [0-9.]*' "$f.md" | head -1 | grep -o '[0-9.]*$')
      awk -v l="${slots}_${arm}_$r" -v n="$workflows" -v w="$window" -v h="$held" \
        'BEGIN{printf "%s rate=%.1f inflight=%s\n", l, n / 2 / w, h}' | tee -a "$out/paired-runs.txt"
    done
  done
done
