## Fix: a release tag runs the test suites of CI (issue #3185)

`release.yml` ran `cargo test --workspace`. That put every database test in
one process, in parallel, and it failed on each tag from 0.9.0 to 0.12.0. So
those releases have no CLI archive, no TypeScript client and no worker image.

The release now calls `ci.yml`, and each sign job waits for it. The two test
runs cannot drift apart. A tag always runs the full matrix, also after a
docs-only change. A manual run of the `Release` workflow runs the suites too,
so a maintainer can test a release before the tag.
