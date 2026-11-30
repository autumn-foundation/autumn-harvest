# Apparatus for ledger #20. Non-production.

This directory holds the apparatus of
[`../../0020-registry-union-merge.md`](../../0020-registry-union-merge.md).
It reads git objects only. It never merges into a branch.

- `assay.py` walks the PR merges and classes each union result.
- `results.json` is the graded output of the recorded run.
- `guard_check.py` is a diagnostic added after review. It applies the
  migration guard logic to the union outputs. It is not graded.
