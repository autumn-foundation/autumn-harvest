## Fix: the documented production migration step applies the Harvest migrations

Outside the `dev` profile, the docs told an operator to run `autumn migrate`
before a rollout. That command applies the tables of Autumn itself and the
`migrations/` directory of the app. It cannot see the migrations of
`HarvestPlugin`, because they live in the compiled app. It exits 1 for the
tutorial app, and exits 0 with no Harvest table for an app that has a
`migrations/` directory.

The docs and the `harvest migrate` help now give the command that works: one
run of the app binary with `AUTUMN_MIGRATE=1`. No code behavior changes, and no
migration is added.

`cargo xtask dev clean-room-migrate` runs the command of Chapter 10 against an
empty database and looks for one table of each Harvest migration set. The
`quickstart` CI job runs it.
