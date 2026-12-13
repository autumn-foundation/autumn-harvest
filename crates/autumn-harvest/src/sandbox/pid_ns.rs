//! A PID namespace for a pivot run.
//!
//! The new root of a pivot gets its own procfs. A procfs shows the PID
//! namespace of the process that mounts it, so the run needs a namespace of
//! its own. See the pivot section of `docs/sandbox-activities.md`.
//!
//! `unshare(CLONE_NEWPID)` moves only the next child of the caller. So the
//! child setup makes three processes:
//!
//! - the relay stays in the namespace of the worker. The executor knows its
//!   pid. It waits for the init and exits with the status of the code.
//! - the init is PID 1 of the new namespace. It makes the mounts, starts the
//!   code and reaps each orphan. When the code exits, it sends the status of
//!   the code to the relay and exits. The kernel then kills each other
//!   process of the namespace.
//! - the code.
//!
//! The code is not PID 1. PID 1 ignores a signal with the default action,
//! such as `SIGXCPU` or `SIGPIPE`, so the code would not stop as it does
//! elsewhere.
//!
//! The relay and the init stay in the process group of the run. A group kill
//! of the executor kills the init, so it kills each process of the run, also
//! a process that called `setsid`.
//!
//! Each function here runs between fork and exec. It makes only
//! async-signal-safe system calls, and it allocates nothing.

use std::io;

/// The errno that the child setup reports when it cannot make the PID
/// namespace. No other setup step returns it, so the parent can name the
/// cause.
pub(super) const PIDNS_FAILED: i32 = libc::ESRCH;

/// The processes that the namespace adds to the uid of the code: the relay
/// and the init.
pub(super) const EXTRA_PROCESSES: u32 = 2;

/// The end of the status pipe that the init writes. The code does not get
/// it, because it is close-on-exec.
#[derive(Debug)]
pub(super) struct Init {
    status: libc::c_int,
}

fn failed() -> io::Error {
    io::Error::from_raw_os_error(PIDNS_FAILED)
}

/// Make a PID namespace, and continue as its first process.
///
/// The calling process becomes the relay and never returns. Only the new
/// first process returns.
///
/// # Errors
///
/// Returns [`PIDNS_FAILED`] when the pipe, the namespace or the fork fails.
///
/// # Safety
///
/// Call it only between fork and exec, with one thread.
pub(super) unsafe fn enter() -> io::Result<Init> {
    let mut fds = [-1; 2];
    // SAFETY: each call is an async-signal-safe system call on plain values.
    unsafe {
        // A handler of the worker must not run in the relay or the init.
        // The code can signal both. An inherited `SIG_IGN` of `SIGCHLD` would
        // also make `waitpid` lose the status. The code gets the defaults.
        for signal in 1..=libc::SIGRTMAX() {
            if signal != libc::SIGKILL && signal != libc::SIGSTOP {
                libc::signal(signal, libc::SIG_DFL);
            }
        }
        if libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) != 0 {
            return Err(failed());
        }
        if libc::unshare(libc::CLONE_NEWPID) != 0 {
            libc::close(fds[0]);
            libc::close(fds[1]);
            return Err(failed());
        }
        let init = libc::fork();
        if init < 0 {
            libc::close(fds[0]);
            libc::close(fds[1]);
            return Err(failed());
        }
        if init == 0 {
            libc::close(fds[0]);
            return Ok(Init { status: fds[1] });
        }
        relay(init, fds[0])
    }
}

impl Init {
    /// Start the code as a child, and continue in it.
    ///
    /// The calling process becomes the init and never returns. Only the
    /// child returns, and the caller then runs the code.
    ///
    /// # Errors
    ///
    /// Returns [`PIDNS_FAILED`] when the fork fails.
    ///
    /// # Safety
    ///
    /// Call it only between fork and exec, with one thread.
    pub(super) unsafe fn start(self) -> io::Result<()> {
        // SAFETY: fork and close are async-signal-safe system calls.
        unsafe {
            let code = libc::fork();
            if code < 0 {
                return Err(failed());
            }
            if code == 0 {
                libc::close(self.status);
                return Ok(());
            }
            reap(code, self.status)
        }
    }
}

/// Close each descriptor but `keep`.
///
/// # Safety
///
/// Only async-signal-safe system calls.
unsafe fn close_all_but(keep: libc::c_int) {
    let Ok(keep) = u32::try_from(keep) else {
        return;
    };
    // SAFETY: close_range and close take plain numbers. A closed number is
    // fine. getrlimit writes only into `limit`.
    unsafe {
        let below = keep == 0 || libc::syscall(libc::SYS_close_range, 0_u32, keep - 1, 0_u32) == 0;
        let above = keep == u32::MAX
            || libc::syscall(libc::SYS_close_range, keep + 1, u32::MAX, 0_u32) == 0;
        if below && above {
            return;
        }
        // Linux before 5.9 has no `close_range`.
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) != 0 {
            return;
        }
        let top = libc::c_int::try_from(limit.rlim_cur).unwrap_or(libc::c_int::MAX);
        let keep = libc::c_int::try_from(keep).unwrap_or(-1);
        for fd in (0..top).filter(|fd| *fd != keep) {
            libc::close(fd);
        }
    }
}

/// Wait for `pid`, a child of this process. Returns its wait status, or
/// `None` when the wait fails.
///
/// # Safety
///
/// Only async-signal-safe system calls.
unsafe fn wait_for(pid: libc::pid_t) -> Option<libc::c_int> {
    let mut status = 0;
    loop {
        // SAFETY: waitpid writes only into `status`.
        let done = unsafe { libc::waitpid(pid, &raw mut status, 0) };
        if done == pid {
            return Some(status);
        }
        if done < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return None;
        }
    }
}

/// The relay: wait for the init, then end as the code ended.
///
/// # Safety
///
/// Call it only between fork and exec, with one thread.
unsafe fn relay(init: libc::pid_t, status: libc::c_int) -> ! {
    // SAFETY: each call is an async-signal-safe system call.
    unsafe {
        // The relay holds a copy of the memory of the worker.
        libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0);
        // The `std` spawn waits for its error pipe to close, and the
        // executor waits for stdout and stderr to close.
        close_all_but(status);
        let Some(own) = wait_for(init) else {
            end_as(KILLED)
        };
        let mut word = [0_u8; 4];
        let mut got = 0;
        while got < word.len() {
            let n = libc::read(status, word[got..].as_mut_ptr().cast(), word.len() - got);
            if n > 0 {
                got += n.unsigned_abs();
            } else if n == 0 || io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
        // The init sends the status of the code. Without it, the init ended
        // first, for example by a group kill.
        if got == word.len() {
            end_as(libc::c_int::from_ne_bytes(word))
        }
        end_as(own)
    }
}

/// The init: reap each child, and end when `code` exits.
///
/// # Safety
///
/// Call it only between fork and exec, with one thread.
unsafe fn reap(code: libc::pid_t, status: libc::c_int) -> ! {
    // SAFETY: each call is an async-signal-safe system call.
    unsafe {
        close_all_but(status);
        // An orphan of the code becomes a child of the init. `-1` reaps it.
        let mut wait = 0;
        loop {
            let done = libc::waitpid(-1, &raw mut wait, 0);
            if done == code {
                break;
            }
            if done < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                // No child is left, so the status of the code is lost.
                libc::_exit(1);
            }
        }
        let word = wait.to_ne_bytes();
        libc::write(status, word.as_ptr().cast(), word.len());
        // The exit of PID 1 kills each other process of the namespace.
        libc::_exit(0)
    }
}

/// The wait status of a process that `SIGKILL` ended.
const KILLED: libc::c_int = libc::SIGKILL;

/// End this process with the wait status `status`: the same exit code, or
/// the same signal.
///
/// # Safety
///
/// Only async-signal-safe system calls.
unsafe fn end_as(status: libc::c_int) -> ! {
    // SAFETY: each call is an async-signal-safe system call on plain values.
    unsafe {
        if libc::WIFEXITED(status) {
            libc::_exit(libc::WEXITSTATUS(status));
        }
        let signal = if libc::WIFSIGNALED(status) {
            libc::WTERMSIG(status)
        } else {
            libc::SIGKILL
        };
        // A signal with a core action must not leave a core of the worker.
        let none = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        libc::setrlimit(libc::RLIMIT_CORE, &raw const none);
        libc::signal(signal, libc::SIG_DFL);
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&raw mut set);
        libc::sigaddset(&raw mut set, signal);
        libc::pthread_sigmask(libc::SIG_UNBLOCK, &raw const set, std::ptr::null_mut());
        libc::kill(libc::getpid(), signal);
        // A signal that does not stop the process ends here.
        libc::kill(libc::getpid(), libc::SIGKILL);
        libc::_exit(128 + signal)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
    use std::process::{Command, Stdio};

    use super::*;

    /// Enter a user namespace under a non-root worker, as a run does. A
    /// signal of a test leaves no core.
    ///
    /// # Safety
    ///
    /// Call it only between fork and exec.
    unsafe fn enter_user_namespace() -> io::Result<()> {
        let none = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: geteuid, setrlimit and unshare are async-signal-safe
        // system calls on plain values.
        unsafe {
            if libc::setrlimit(libc::RLIMIT_CORE, &raw const none) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::geteuid() != 0 && libc::unshare(libc::CLONE_NEWUSER) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    /// Run `sh -c code` as the third process of a new PID namespace.
    fn spawn(code: &str) -> io::Result<std::process::Output> {
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", code])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // SAFETY: the closure makes async-signal-safe system calls only.
        unsafe {
            command.pre_exec(|| {
                enter_user_namespace()?;
                enter()?.start()
            });
        }
        command.output()
    }

    /// Whether this host lets the test make a PID namespace.
    fn has_pid_namespace() -> bool {
        let ok = spawn("true").is_ok_and(|out| out.status.success());
        if !crate::sandbox::isolation_gate::host_has(ok, "PID namespace") {
            eprintln!("skipped: this host has no PID namespace");
        }
        ok
    }

    #[test]
    fn the_relay_keeps_the_exit_code_of_the_code() {
        if !has_pid_namespace() {
            return;
        }
        let out = spawn("echo $$; exit 7").unwrap();
        assert_eq!(out.status.code(), Some(7));
        assert_eq!(out.stdout, b"2\n", "the init is 1, the code is 2");
    }

    #[test]
    fn the_relay_keeps_the_signal_of_the_code() {
        if !has_pid_namespace() {
            return;
        }
        for signal in [libc::SIGTERM, libc::SIGKILL, libc::SIGXCPU] {
            let out = spawn(&format!("kill -{signal} $$")).unwrap();
            assert_eq!(out.status.signal(), Some(signal), "{out:?}");
            assert!(!out.status.core_dumped(), "{signal}: no core");
        }
    }

    #[test]
    fn the_init_reaps_an_orphan_and_ends_with_the_code() {
        if !has_pid_namespace() {
            return;
        }
        let started = std::time::Instant::now();
        // The background child outlives the shell, so the init gets it.
        let out = spawn("(sleep 30 &) ; echo started").unwrap();
        assert_eq!(out.stdout, b"started\n");
        assert!(out.status.success());
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the namespace ends with the code"
        );
    }

    #[test]
    fn a_failed_setup_after_the_fork_reaches_the_spawn() {
        if !has_pid_namespace() {
            return;
        }
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "true"]);
        // SAFETY: the closure makes async-signal-safe system calls only.
        unsafe {
            command.pre_exec(|| {
                enter_user_namespace()?;
                let init = enter()?;
                init.start()?;
                Err(io::Error::from_raw_os_error(libc::EDOM))
            });
        }
        let err = command.spawn().expect_err("the code setup fails");
        assert_eq!(err.raw_os_error(), Some(libc::EDOM));
    }
}
