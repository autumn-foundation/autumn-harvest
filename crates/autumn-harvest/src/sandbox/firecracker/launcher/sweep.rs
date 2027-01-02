//! The sweep of the VMs and cgroups that dead owners left.

use super::running::kill_cgroup_now;
use super::tenancy::{LEASE_SUFFIX, LockedFile};
use super::{Confinement, FirecrackerLauncher};
use crate::sandbox::firecracker::config::VM_ID_PREFIX;

impl FirecrackerLauncher {
    /// Remove the VMs of each owner whose lease is not locked. Returns the
    /// number of VM directories removed.
    ///
    /// Launchers with other VM roots can share the cgroup parent. So the
    /// sweep kills a cgroup only for a dead owner that this VM root shows: a
    /// dead lease or a VM directory here. A dead lease stays until the VMs
    /// and the cgroups of its owner are gone.
    ///
    /// The sweep also tries again each cgroup that outlived a teardown of
    /// this launcher.
    pub fn sweep_stale(&self) -> usize {
        self.tenancy.retry();
        let root = self.vm_root();
        let Ok(entries) = std::fs::read_dir(&root) else {
            return 0;
        };
        let mut vm_dirs = Vec::new();
        let mut leases = Vec::new();
        // A scan that fails can miss a VM directory, so each dead lease stays.
        let mut complete = true;
        for entry in entries {
            let Ok(entry) = entry else {
                complete = false;
                continue;
            };
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(rest) = name.strip_prefix(VM_ID_PREFIX) else {
                continue;
            };
            if let Some(owner) = rest.strip_suffix(LEASE_SUFFIX) {
                leases.push((owner.to_owned(), entry.path()));
            } else if let Some((owner, _)) = rest.split_once('-') {
                match entry.file_type() {
                    Ok(kind) if kind.is_dir() => {
                        vm_dirs.push((owner.to_owned(), name.clone(), entry.path()));
                    }
                    Ok(_) => {}
                    Err(_) => complete = false,
                }
            }
        }
        // An owner is live when another process holds its lease lock. An
        // owner whose lease cannot be opened also stays live, so a failed
        // check never kills the VMs of a running launcher.
        let mut live = std::collections::BTreeSet::new();
        live.insert(self.owner.clone());
        let mut dead_leases = Vec::new();
        for (owner, path) in leases {
            if owner == self.owner {
                continue;
            }
            match std::fs::OpenOptions::new().read(true).open(&path) {
                Ok(file) => match LockedFile::try_new(file) {
                    Some(lock) => dead_leases.push((owner, path, lock)),
                    None => {
                        live.insert(owner);
                    }
                },
                Err(e) => {
                    tracing::warn!(
                        lease = %path.display(),
                        error = %e,
                        "cannot check a sandbox lease"
                    );
                    live.insert(owner);
                }
            }
        }
        let mut dead: std::collections::BTreeSet<String> = dead_leases
            .iter()
            .map(|(owner, ..)| owner.clone())
            .collect();
        // The owners that still have a VM directory or a cgroup.
        let mut left = std::collections::BTreeSet::new();
        if !complete {
            left.extend(dead.iter().cloned());
        }
        let mut removed = 0;
        for (owner, vm_id, path) in vm_dirs {
            if live.contains(&owner) {
                continue;
            }
            if let Confinement::Jailer(jailer) = &self.config.confinement {
                let cgroup = super::super::jailer::cgroup_dir(jailer, &vm_id);
                kill_cgroup_now(&cgroup);
                if !crate::sandbox::cgroup::is_gone(&cgroup) {
                    left.insert(owner.clone());
                }
            }
            if crate::sandbox::exec::remove_work_dir(&path).is_ok() {
                removed += 1;
            } else {
                left.insert(owner.clone());
            }
            dead.insert(owner);
        }
        self.sweep_cgroups(&dead, &mut left);
        for (owner, path, _locked) in dead_leases {
            if !left.contains(&owner) {
                let _ = std::fs::remove_file(path);
            }
        }
        removed
    }

    /// Kill and remove each cgroup of a `dead` owner. A dropped microVM can
    /// leave its cgroup after its jail is gone. Add each owner with a cgroup
    /// that is still there to `left`.
    ///
    /// A scan that fails can miss a cgroup. Then each dead owner goes to
    /// `left`, so its lease stays for a later sweep. A parent that is surely
    /// absent holds no cgroup.
    fn sweep_cgroups(
        &self,
        dead: &std::collections::BTreeSet<String>,
        left: &mut std::collections::BTreeSet<String>,
    ) {
        let Confinement::Jailer(jailer) = &self.config.confinement else {
            return;
        };
        let parent = jailer.cgroup_root.join(&jailer.cgroup_parent);
        let entries = match std::fs::read_dir(&parent) {
            Ok(entries) => entries,
            Err(_) if crate::sandbox::cgroup::is_gone(&parent) => return,
            Err(_) => {
                left.extend(dead.iter().cloned());
                return;
            }
        };
        for entry in entries {
            let Ok(entry) = entry else {
                left.extend(dead.iter().cloned());
                continue;
            };
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some((owner, _)) = name
                .strip_prefix(VM_ID_PREFIX)
                .and_then(|rest| rest.split_once('-'))
            else {
                continue;
            };
            if dead.contains(owner) {
                kill_cgroup_now(&entry.path());
                if !crate::sandbox::cgroup::is_gone(&entry.path()) {
                    left.insert(owner.to_owned());
                }
            }
        }
    }
}
