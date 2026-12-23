//! A test hook on the boot steps of the control file.
//!
//! A test of two processes orders the boot steps of each process with it.
//! So a race between an owner and a standby is a fixed order, not a sleep.
//! Each hook is keyed by the path of the control file, so the tests of one
//! binary do not see each other. With no hook, each step only reads an
//! empty list.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

/// A boot step of the control file that a hook sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum BootStep {
    /// This process took the lock of the control file. The handoff of the
    /// code schedules has not started.
    ControlLocked,
    /// This process committed the handoff of the code schedules.
    ControlHandedOff,
    /// A standby process read the handoff state of the control file.
    StandbyRead,
}

/// A hook on the boot steps.
type Hook = Arc<dyn Fn(BootStep) + Send + Sync>;

/// The hooks, by the path of the control file.
static HOOKS: Mutex<Vec<(PathBuf, Hook)>> = Mutex::new(Vec::new());

/// Call `hook` at each boot step of the control file at `control`, on the
/// thread of the step. A hook that blocks holds the step.
#[doc(hidden)]
pub fn set_boot_hook(control: &Path, hook: impl Fn(BootStep) + Send + Sync + 'static) {
    let mut hooks = HOOKS.lock().unwrap_or_else(PoisonError::into_inner);
    hooks.retain(|(path, _)| path != control);
    hooks.push((control.to_owned(), Arc::new(hook)));
}

/// Run the hook of the control file at `control` for `step`, if a test set
/// one.
pub(crate) fn reach(control: &Path, step: BootStep) {
    let hook = HOOKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(path, _)| path == control)
        .map(|(_, hook)| Arc::clone(hook));
    if let Some(hook) = hook {
        hook(step);
    }
}
