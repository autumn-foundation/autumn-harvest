"""Ledger #20 apparatus. NON-PRODUCTION. Read-only on git objects.

Run from the repository root: python3 -I assay.py > results.json
"""
import json, subprocess, sys, tempfile, os
from collections import Counter

PATHS = ["docs/upgrading/0.5.0.md", "docs/testing/formal-methods.md",
         "formal/verus/src/lib.rs"]
LO, HI = "2026-08-27", "2026-11-30"

def git(*a, ok=(0,)):
    r = subprocess.run(["git", *a], capture_output=True)
    if r.returncode not in ok:
        sys.exit(f"git {a}: {r.stderr.decode()}")
    return r

def blob(commit, path):
    r = git("show", f"{commit}:{path}", ok=(0, 128))
    return r.stdout if r.returncode == 0 else b""

def lines(b):
    return [l.rstrip(b"\r") for l in b.split(b"\n")]

def classify(u, ref):
    if u == ref:
        return "EXACT", [], []
    cu, cr = Counter(lines(u)), Counter(lines(ref))
    stale = sorted((cu - cr).elements())
    missing = sorted((cr - cu).elements())
    if not stale and not missing:
        return "REORDER", [], []
    return ("STALE" if stale else "EXTRA"), stale, missing

def addonly(o, b, t):
    with tempfile.TemporaryDirectory() as d:
        fs = []
        for n, data in (("o", o), ("b", b), ("t", t)):
            p = os.path.join(d, n); open(p, "wb").write(data); fs.append(p)
        out = git("merge-file", "-p", "--diff3", *fs, ok=tuple(range(0, 128))).stdout
    hunks, cur, part = [], None, None
    for l in out.split(b"\n"):
        if l.startswith(b"<<<<<<< "):
            cur = {"o": [], "b": [], "t": []}; part = "o"
        elif cur is not None and l.startswith(b"||||||| "):
            part = "b"
        elif cur is not None and l == b"=======":
            part = "t"
        elif cur is not None and l.startswith(b">>>>>>> "):
            hunks.append(cur); cur = None
        elif cur is not None:
            cur[part].append(l)
    ao = [all(x in h["o"] for x in h["b"]) and all(x in h["t"] for x in h["b"]) for h in hunks]
    return len(hunks), sum(ao)

def union(o, b, t):
    with tempfile.TemporaryDirectory() as d:
        fs = []
        for n, data in (("o", o), ("b", b), ("t", t)):
            p = os.path.join(d, n); open(p, "wb").write(data); fs.append(p)
        r = git("merge-file", "-p", "--union", *fs, ok=tuple(range(0, 128)))
        return r.stdout

trunk = set(git("rev-list", "origin/trunk-dev").stdout.decode().split())
refs = git("for-each-ref", "--format=%(refname)", "refs/remotes/pr").stdout.decode().split()
seen, rows, scanned = set(), [], 0
for ref in refs:
    log = git("log", "--merges", "--format=%H %P %ad", "--date=short",
              f"origin/trunk-dev..{ref}").stdout.decode()
    for line in log.splitlines():
        h, *parents, day = line.split()
        if h in seen or h in trunk or len(parents) != 2 or not (LO <= day <= HI):
            continue
        seen.add(h); scanned += 1
        p1, p2 = parents
        mt = git("merge-tree", "--write-tree", "--name-only", "--no-messages", p1, p2, ok=(0, 1))
        conflicts = set(mt.stdout.decode().splitlines()[1:]) if mt.returncode == 1 else set()
        hit = [p for p in PATHS if p in conflicts]
        if not hit:
            continue
        bases = git("merge-base", "--all", p1, p2).stdout.decode().split()
        for p in hit:
            o, b, t, ref_b = blob(p1, p), blob(bases[0], p), blob(p2, p), blob(h, p)
            u = union(o, b, t)
            cls, stale, missing = classify(u, ref_b)
            nh, nao = addonly(o, b, t)
            rows.append({"pr": int(ref.rsplit("/", 1)[1]), "merge": h, "date": day,
                         "path": p, "bases": len(bases), "class": cls,
                         "hunks": nh, "addonly_hunks": nao,
                         "stale": [x.decode(errors="replace") for x in stale],
                         "missing": [x.decode(errors="replace") for x in missing]})
json.dump({"scanned_merges": scanned, "rows": rows}, sys.stdout, indent=1)
