# 🏛️ Keystone negative result: split `worker.rs` to cut its fix rate (fix share 27% at 63K lines vs 21–29% for engine files of 6K–35K lines)

**Status:** negative result. No RFC, no code change.
**Date:** 2026-11-30. **Pinned at:** `trunk-dev` `73fbc749`.
**Window:** non-merge commits on `trunk-dev`, 2026-09-01 to 2026-11-30.

## Hypothesis tested

`autumn-harvest/src/worker.rs` grew from 6,469 lines on 2026-06-01 to 63,284
lines today. It is the most-touched engine source file. The hypothesis: its
size concentrates change failures, so a split into modules cuts fix commits.

The 2026-11-16 conflict census already tested size against merge conflicts.
`worker.rs` caused 7.6% of conflicted merges, and the census found no case
for a split. This record tests the other cost a split could claim, the
change-failure rate.

## Evidence (tier 2)

The proxy for a change failure is a squash commit whose subject starts with
`fix`, `Fix` or `Revert`. The repository has no incident record (tier 1), and
it has no team boundaries.

| File | Lines | Commits | Fix commits | Fix share |
|---|---:|---:|---:|---:|
| `autumn-harvest-plugin/src/api.rs` | 64,501 | 119 | 34 | 29% |
| `autumn-harvest/src/retention.rs` | 6,495 | 34 | 10 | 29% |
| `autumn-harvest/src/worker.rs` | 63,284 | 167 | 45 | 27% |
| `autumn-harvest/src/queue.rs` | 20,731 | 87 | 23 | 26% |
| `autumn-harvest/src/context.rs` | 34,909 | 57 | 13 | 23% |
| `autumn-harvest/src/timeout.rs` | 9,002 | 47 | 11 | 23% |
| `autumn-harvest-sqlite/src/runtime.rs` | 8,409 | 51 | 10 | 20% |
| Whole repository | — | 904 | 198 | 22% |

Engine files from 6K to 65K lines sit in one band, 20% to 29%. The smallest
file in the table has the same fix share as the largest. Size does not order
the band.

The trend over time agrees. Each month below adds lines to `worker.rs`, and
its fix share does not rise with them:

| Month | Lines at month start | `worker.rs` fix share | Repository fix share |
|---|---:|---:|---:|
| 2026-09 | 35,407 | 22/52 (42%) | 112/358 (31%) |
| 2026-10 | 43,943 | 23/89 (26%) | 70/336 (21%) |
| 2026-11 | 60,225 | 0/26 (0%) | 16/210 (8%) |

So the asymptotic argument fails at three data points. The excess of
`worker.rs` over the repository moves from 11 points to 5 points to minus 8
points as the file grows.

Limits of the proxy:

- A `fix` commit that touches `worker.rs` can fix code in another file.
- The `fix` prefix became common in September. Before it, the share is near
  zero for every file, so the window starts on 2026-09-01.
- About 18,000 lines of `worker.rs` are `#[cfg(test)]` modules, and about
  17,500 lines are comments. So a split moves less production code than the
  line count suggests.

## Do nothing for 12 months

The file keeps its growth. Its fix share tracks the other engine files. The
conflict census shows a split also does not address conflicts, which come
from shared append points. No dated fact forces a decision.

## Door class

Two-way. A module split inside one crate changes no public API and no
schema. The implementing team may do it in a PR description for another
reason, such as review ergonomics. That reason is not measured here, and
it does not need an RFC.

## Result

Not justified on change failures or on merge conflicts. Record this so
nobody proposes a `worker.rs` split as a fix for either cost.

## Trigger to revisit

Revisit on the first of:

1. `worker.rs` fix share exceeds the highest other engine file by 10 points
   or more, over a full quarter.
2. A measured incremental build cost in `autumn-harvest` that names
   `worker.rs`. This record did not measure build time.
3. Two or more owners in `CODEOWNERS` for parts of `worker.rs`.

## Reproduce

```sh
git fetch --unshallow origin trunk-dev
R=origin/trunk-dev
git log $R --since=2026-09-01 --until=2026-12-01 --no-merges \
  --name-only --format='@@%s' -- '*.rs' |
awk '/^@@/{f=($0 ~ /^@@(fix|Fix|Revert)/);next}
     NF{a[$0]++; if(f)b[$0]++}
     END{for(k in a) if(a[k]>=25)
       printf "%d %d %.0f%% %s\n",a[k],b[k],100*b[k]/a[k],k}' |
sort -rn
```

For the monthly table, run the same filter with `-- autumn-harvest/src/worker.rs`
per calendar month. Get the line count at a month start with
`git show $(git rev-list -1 --before=<date> $R):autumn-harvest/src/worker.rs | wc -l`.
