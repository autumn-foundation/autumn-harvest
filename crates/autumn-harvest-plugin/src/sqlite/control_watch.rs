//! The watcher of the control database: the push wake-up across processes.

use std::path::Path;

use tokio::sync::watch;

/// The watcher of one control database.
#[derive(Debug)]
pub struct ControlWatch {
    changes: watch::Receiver<u64>,
}

impl ControlWatch {
    /// Watch the control database at `path`.
    ///
    /// # Errors
    ///
    /// Returns a message when the watcher cannot start.
    pub fn open(path: &Path) -> Result<Self, String> {
        Err(format!("no watcher for {}", path.display()))
    }

    /// A wake that fires at each commit after this call.
    #[must_use]
    pub fn subscribe(&self) -> ControlWake {
        ControlWake {
            changes: self.changes.clone(),
        }
    }
}

/// One subscriber of a [`ControlWatch`].
#[derive(Debug, Clone)]
pub struct ControlWake {
    changes: watch::Receiver<u64>,
}

impl ControlWake {
    /// Wait for the next commit of another connection.
    pub async fn changed(&mut self) {
        if self.changes.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
