"""Ledger #20 diagnostic, added after review. NON-PRODUCTION. Not graded.

Applies the logic of `every_release_migration_is_in_the_upgrade_guide` to the
union output of each 0.5.0.md pair. Migration names come from the merge
commit's `autumn-harvest/migrations/` tree.
Run from the repository root: python3 -I guard_check.py results.json
"""
import json, re, subprocess, sys, tempfile, os

GUIDE = "docs/upgrading/0.5.0.md"

def git(*a):
    return subprocess.run(["git", *a], capture_output=True).stdout

def union(p1, base, p2):
    with tempfile.TemporaryDirectory() as d:
        fs = []
        for n, c in (("o", p1), ("b", base), ("t", p2)):
            f = os.path.join(d, n); open(f, "wb").write(git("show", f"{c}:{GUIDE}")); fs.append(f)
        return subprocess.run(["git", "merge-file", "-p", "--union", *fs], capture_output=True).stdout.decode()

def listed(md):
    out = set()
    for l in md.splitlines():
        l = l.strip()
        if not l.startswith("| `"):
            continue
        name = l[3:].split("`", 1)[0]
        pre = name.split("_")[0]
        if len(pre) >= 8 and pre.isdigit():
            out.add(name)
    return out

rows = json.load(open(sys.argv[1]))["rows"]
for r in rows:
    if r["path"] != GUIDE or r["class"] not in ("STALE", "EXTRA"):
        continue
    h = r["merge"]
    p1, p2 = git("rev-list", "--parents", "-n1", h).decode().split()[1:]
    base = git("merge-base", p1, p2).decode().strip()
    names = set(git("ls-tree", "--name-only", f"{h}:autumn-harvest/migrations").decode().split())
    got = listed(union(p1, base, p2))
    first = min(got)
    missing = sorted(n for n in names if n >= first and n not in got)
    print(json.dumps({"pr": r["pr"], "merge": h[:9], "class": r["class"],
                      "guard": "FAIL" if missing else "pass", "missing": missing}))
