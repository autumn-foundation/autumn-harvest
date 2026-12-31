#!/usr/bin/env python3
"""Count the round trips of each workflow start in a Postgres statement log.

Usage: start-trips.py <log> [gap ms]

Run the server with log_min_duration_statement = 0 and
log_line_prefix = '%m|%p|%x|'. Put the client behind a proxy that adds 20 ms of
round trip. A gap of more than 15 ms on one connection is then one trip.
A start goes from the read of the build policy, or the BEGIN before it, to
COMMIT. Only the second half of the starts counts, when the connections are
warm.
"""
import collections
import datetime
import re
import statistics
import sys

LINE = re.compile(r"(\d{4}-\S+ [\d:.]+) \w+\|(\d+)\|\d*\|(\w+): +(.*)")
TIMED = re.compile(r"duration: ([\d.]+) ms +(\w+)[^:]*: (.*)", re.S)
POLICY, RUN = "harvest_build_policies", 'INSERT INTO "harvest_workflow_executions"'

gap_ms = float(sys.argv[2]) if len(sys.argv) > 2 else 15.0
records, current = [], None
for text in open(sys.argv[1], errors="replace"):
    match = LINE.match(text)
    if not match:
        if current:
            current[2] += " " + text.strip()
        continue
    when, session, level, body = match.groups()
    if level == "LOG" and body.startswith("duration"):
        current = [datetime.datetime.fromisoformat(when), session, body]
        records.append(current)
    elif level != "DETAIL":
        current = None

sessions = collections.defaultdict(list)
for when, session, body in records:
    match = TIMED.match(body)
    if match:
        sessions[session].append((when, float(match[1]), match[2], match[3]))

starts = []
for events in sessions.values():
    for at, event in enumerate(events):
        if event[2] != "execute" or RUN not in event[3]:
            continue
        first = at
        while first > 0 and POLICY not in events[first][3]:
            first -= 1
        while first > 0 and (POLICY in events[first - 1][3] or events[first - 1][3].startswith("BEGIN")):
            first -= 1
        last = at
        while last < len(events) - 1 and not events[last][3].startswith("COMMIT"):
            last += 1
        rows = []
        for i in range(first, last + 1):
            when, took, phase, sql = events[i]
            idle = (when - events[i - 1][0]).total_seconds() * 1000 - took if i else gap_ms + 1
            rows.append((i == first or idle > gap_ms, phase, sql[:90]))
        starts.append(rows)

starts = starts[len(starts) // 2:]
trips = [sum(row[0] for row in rows) for rows in starts]
middle = statistics.median_low(trips)
print(f"starts {len(starts)} median {middle} min {min(trips)} max {max(trips)}")
for new, phase, sql in next(rows for rows, n in zip(starts, trips) if n == middle):
    print("*" if new else " ", phase, sql)
