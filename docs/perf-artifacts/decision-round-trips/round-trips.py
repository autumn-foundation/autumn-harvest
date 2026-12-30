#!/usr/bin/env python3
"""Count the round trips of each transaction kind in a Postgres statement log.

Usage: round-trips.py <log> <round trip in ms>

Take the log with `log_min_duration_statement = 0` and
`log_line_prefix = '%m|%p|%x|'`, while the bench runs behind delay-proxy.rs.
A session waits one round trip between two statements that do not share a
pipeline. So a gap of three quarters of a round trip or more starts a new one.
The first `BEGIN` counts one. A table row gives the median, over the second
half of the log, because the first half also prepares statements.
"""
import collections
import datetime
import re
import statistics
import sys

path, rtt = sys.argv[1], float(sys.argv[2])
start = re.compile(r"(\d{4}-\S+ [\d:.]+) \w+\|(\d+)\|\d*\|(\w+): +(.*)")
timed = re.compile(r"duration: ([\d.]+) ms +(\w+)[^:]*: (.*)", re.S)
# The first match names the kind, so the more specific text goes first.
KINDS = [
    ("terminal decision", r"WorkflowCompleted"),
    ("activity completion", r"\"type\": ?\"ActivityCompleted"),
    ("activity start", r"\"type\": ?\"ActivityStarted"),
    ("scheduling decision", r"\"type\": ?\"ActivityScheduled"),
    ("claim", r"FOR UPDATE SKIP LOCKED|FOR UPDATE OF .* SKIP LOCKED"),
]
records, current = [], None
for line in open(path, errors="replace"):
    m = start.match(line)
    if not m:
        if current:
            current[2] += " " + line.strip()
        continue
    when, pid, level, text = m.groups()
    if level == "LOG" and text.startswith("duration"):
        current = [datetime.datetime.fromisoformat(when), pid, text, ""]
        records.append(current)
    elif level == "DETAIL" and current:
        current[3] += text
    elif level != "DETAIL":
        current = None

last, open_tx, done = {}, {}, collections.defaultdict(list)
for when, pid, text, detail in records[len(records) // 2 :]:
    m = timed.match(text)
    if not m or m[2] == "bind":
        continue
    took, sql = float(m[1]), m[3]
    # The log time is the end of the statement. Its start ends the gap.
    gap = 1e9
    if pid in last:
        gap = (when - last[pid]).total_seconds() * 1000 - took
    last[pid] = when
    if sql.startswith("BEGIN"):
        open_tx[pid] = [0, ""]
    if pid not in open_tx:
        continue
    tx = open_tx[pid]
    tx[0] += gap > 0.75 * rtt or sql.startswith("BEGIN")
    tx[1] += sql + detail
    if sql.startswith(("COMMIT", "ROLLBACK")):
        kind = next((k for k, r in KINDS if re.search(r, tx[1])), None)
        if kind:
            done[kind].append(tx[0])
        del open_tx[pid]
print("| Transaction | Count | Median round trips | 90% |\n|:--|--:|--:|--:|")
for kind, _ in KINDS:
    if done[kind]:
        v = sorted(done[kind])
        print(f"| {kind} | {len(v)} | {statistics.median(v):g} | {v[len(v) * 9 // 10]} |")
