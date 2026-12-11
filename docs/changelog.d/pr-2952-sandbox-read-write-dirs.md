## Phase — read-write directories in the sandbox pivot (issue #2952)

`FsIsolation::Pivot` takes `read_write`: host directories that the code of
a run can read and write, at the same path, and that outlive the run. A
coding agent keeps its checkout and its tool cache there (littleguy ADR
`coding-in-a-project`). Each one is an absolute directory with no link on
its path, apart from `/`, `/tmp`, the work directory, `/proc`, the device
nodes, each `read_only` entry and each other `read_write` entry. The
parent opens it with `O_NOFOLLOW` and checks the descriptor path. The
child opens it again after `unshare`, checks the inode, and binds that
descriptor `nosuid,nodev`, as it binds the work directory.

Breaking: a struct literal of `FsIsolation::Pivot` needs the new field.
`FsIsolation::pivot()` sets it empty.

No `WorkflowEvent` change and no migration. Tests:
`a_read_write_directory_outlives_the_run`,
`a_read_write_directory_hides_its_siblings` and
`a_read_write_path_must_stand_alone`, run as root and as a non-root user.
