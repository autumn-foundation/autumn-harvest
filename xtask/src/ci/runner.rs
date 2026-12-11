//! `cargo xtask ci runner`: preparation of a hosted CI runner.
//!
//! Each step changes the host. Most use `sudo`. So each step refuses to run
//! outside CI, and a developer machine keeps its SDKs and settings.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::prelude::*;

/// Each step of `cargo xtask ci runner`.
#[derive(Debug, Subcommand)]
pub enum Step {
    /// Free the runner disk before a heavy link.
    ///
    /// On Linux it removes the preinstalled SDKs that no job uses and the
    /// cached Docker images. On Windows it removes two large unused trees on
    /// `C:` and moves the Cargo registry and the kache store to the
    /// workspace drive with junctions.
    FreeDisk,
    /// Delete the linked test executables of `target/debug/deps`.
    ///
    /// The rlibs stay, so a later step that needs a binary links it again.
    PruneTestBinaries,
    /// Let an unprivileged process make a user namespace, for the isolation
    /// tests of the sandboxed code activities.
    AllowUserns,
    /// Install Debian packages with apt. A failed `apt-get update` of one
    /// mirror only warns: the install still uses the lists it fetched.
    AptInstall {
        /// The packages to install.
        #[arg(required = true)]
        packages: Vec<String>,
    },
    /// Turn off kache executable caching for the later steps of the job.
    ///
    /// kache broke uplifted binaries on macOS: `target/debug/harvest` failed
    /// with "cannot execute binary file". Run it before the kache action.
    KacheNoExecutables,
}

/// Runs one step of `cargo xtask ci runner`.
pub fn run(step: Step) -> Result<ExitCode> {
    ensure!(
        env::is_ci(),
        "`cargo xtask ci runner` changes the host; it runs only in CI"
    );
    match step {
        Step::FreeDisk => free_disk()?,
        Step::PruneTestBinaries => prune_test_binaries()?,
        Step::AllowUserns => allow_userns()?,
        Step::AptInstall { packages } => apt_install(&packages)?,
        Step::KacheNoExecutables => append_github_env("KACHE_CACHE_EXECUTABLES", "0")?,
    }
    Ok(ExitCode::SUCCESS)
}

/// The preinstalled trees on a hosted Ubuntu runner that no job uses.
pub const LINUX_UNUSED: &[&str] = &[
    "/usr/share/dotnet",
    "/usr/local/lib/android",
    "/opt/ghc",
    "/usr/local/share/boost",
    "/usr/lib/jvm",
];

/// The two largest unused trees on `C:` of a hosted Windows runner.
pub const WINDOWS_UNUSED: &[&str] = &[r"C:\Android", r"C:\hostedtoolcache\windows\CodeQL"];

fn free_disk() -> Result<()> {
    if cfg!(windows) {
        free_disk_windows()
    } else {
        free_disk_linux()
    }
}

/// Removes [`LINUX_UNUSED`], the tool cache and every Docker image.
///
/// A tree that fails to delete only costs space, so each failure only warns.
fn free_disk_linux() -> Result<()> {
    let mut paths: Vec<String> = LINUX_UNUSED.iter().map(ToString::to_string).collect();
    if let Some(tools) = env::var_opt::<String>("AGENT_TOOLSDIRECTORY")? {
        paths.push(tools);
    }
    if !sh::cmd("sudo")
        .args(["rm", "-rf"])
        .args(&paths)
        .echo()
        .success()?
    {
        println!("::warning::some preinstalled trees were not removed");
    }
    let _ = sh::cmd("sudo")
        .args(["docker", "image", "prune", "--all", "--force"])
        .quiet()
        .success();
    sh::cmd("df").args(["-h", "/"]).run()
}

/// Frees `C:` on a hosted Windows runner.
///
/// Windows keeps the Cargo registry and the kache store on `C:`, the small
/// drive. A leg that unpacks the AWS SDK filled it (os error 112, PR #2582).
/// The workspace drive has over 200 GB free. So each directory becomes a
/// junction to that drive. Each tool keeps its own path, and the bytes go to
/// the large drive. Run this step before kache starts, so its store is empty.
fn free_disk_windows() -> Result<()> {
    for path in WINDOWS_UNUSED {
        remove_tree_windows(Path::new(path));
    }
    let workspace: PathBuf = env::var("GITHUB_WORKSPACE")?;
    let drive = workspace_drive(&workspace)
        .with_context(|| format!("no drive letter in {}", workspace.display()))?;
    let cargo_home = match env::var_opt::<PathBuf>("CARGO_HOME")? {
        Some(home) => home,
        None => env::var::<PathBuf>("USERPROFILE")?.join(".cargo"),
    };
    let local = env::var::<PathBuf>("LOCALAPPDATA")?;
    let links = [
        (local.join("kache"), drive.join("kache-store")),
        (cargo_home.join("registry"), drive.join("cargo-registry")),
    ];
    for (link, target) in &links {
        std::fs::create_dir_all(target)
            .with_context(|| format!("creating {}", target.display()))?;
        if link.exists() {
            remove_tree_windows(link);
        }
        if let Some(parent) = link.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        sh::cmd("cmd")
            .args(["/c", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .echo()
            .run()?;
    }
    sh::cmd("fsutil")
        .args(["volume", "diskfree", "C:"])
        .run()
        .or_else(|err| {
            println!("::warning::could not read the free space of C: ({err:#})");
            Ok(())
        })
}

/// Removes a tree with `rmdir /s /q`, which is much faster than a recursive
/// delete from Rust on a large tree. A failure only warns.
fn remove_tree_windows(path: &Path) {
    if !path.exists() {
        return;
    }
    let removed = sh::cmd("cmd")
        .args(["/c", "rmdir", "/s", "/q"])
        .arg(path)
        .echo()
        .success();
    if !matches!(removed, Ok(true)) {
        println!("::warning::could not remove {}", path.display());
    }
}

/// Returns the drive root of `path`, for example `D:\` for `D:\a\repo`.
pub fn workspace_drive(path: &Path) -> Option<PathBuf> {
    let text = path.to_str()?;
    let letter = text.chars().next()?;
    (letter.is_ascii_alphabetic() && text[1..].starts_with(':'))
        .then(|| PathBuf::from(format!("{letter}:\\")))
}

/// Whether `name` in `target/debug/deps` is a linked test executable that
/// a later step can link again.
///
/// On Windows the executables end in `.exe` and their symbols in `.pdb`. On
/// Unix an executable has the owner execute bit and none of the library
/// extensions. The xtask binary itself is running, and Windows refuses to
/// delete a running image, so it stays.
pub fn is_prunable(name: &str, executable: bool, windows: bool) -> bool {
    const KEEP: &[&str] = &["so", "dylib", "rlib", "rmeta", "d"];
    if name.starts_with("xtask-") {
        return false;
    }
    if windows {
        return Path::new(name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("exe") || ext.eq_ignore_ascii_case("pdb"));
    }
    executable
        && !Path::new(name)
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| KEEP.contains(&ext))
}

#[cfg(unix)]
fn is_executable(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o100 != 0
}

#[cfg(not(unix))]
const fn is_executable(_meta: &std::fs::Metadata) -> bool {
    false
}

/// Deletes the linked test executables.
///
/// The manifest suites link one large test binary per suite. No later step
/// runs them, and together they fill the runner disk.
fn prune_test_binaries() -> Result<()> {
    let target = env::var_opt::<PathBuf>("CARGO_TARGET_DIR")?
        .unwrap_or_else(|| crate::util::repo_path("target"));
    let deps = target.join("debug").join("deps");
    if !deps.is_dir() {
        println!("{} does not exist; nothing to prune", deps.display());
        return Ok(());
    }
    let mut removed = 0_u64;
    let mut bytes = 0_u64;
    for entry in std::fs::read_dir(&deps).with_context(|| format!("reading {}", deps.display()))? {
        let entry = entry?;
        let meta = entry.metadata()?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !meta.is_file() || !is_prunable(&name, is_executable(&meta), cfg!(windows)) {
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Ok(()) => {
                removed += 1;
                bytes += meta.len();
            }
            Err(err) => println!("::warning::could not delete {name}: {err}"),
        }
    }
    println!(
        "deleted {removed} test executables ({} MiB) from {}",
        bytes / (1024 * 1024),
        deps.display()
    );
    if cfg!(unix) {
        let _ = sh::cmd("df").args(["-h", "."]).success();
    }
    Ok(())
}

/// The sysctl that restricts unprivileged user namespaces on Ubuntu 24.04.
pub const USERNS_KNOB: &str = "/proc/sys/kernel/apparmor_restrict_unprivileged_userns";

fn allow_userns() -> Result<()> {
    let knob = Path::new(USERNS_KNOB);
    if !knob.exists() {
        println!("{USERNS_KNOB} is absent; user namespaces are not restricted");
        return Ok(());
    }
    let was = std::fs::read_to_string(knob).unwrap_or_default();
    println!("apparmor_restrict_unprivileged_userns was {}", was.trim());
    sh::cmd("sudo")
        .args([
            "sysctl",
            "-w",
            "kernel.apparmor_restrict_unprivileged_userns=0",
        ])
        .echo()
        .run()
}

fn apt_install(packages: &[String]) -> Result<()> {
    if !sh::cmd("sudo")
        .args(["apt-get", "update"])
        .echo()
        .success()?
    {
        println!(
            "::warning::apt-get update failed for a mirror; installing from the lists it fetched"
        );
    }
    sh::cmd("sudo")
        .args(["apt-get", "install", "-y"])
        .args(packages)
        .echo()
        .run()
}

/// Appends `key=value` to the file that `GITHUB_ENV` names, so the later
/// steps of the job see the variable.
pub fn append_github_env(key: &str, value: &str) -> Result<()> {
    let file: PathBuf = env::var("GITHUB_ENV")?;
    append_line(&file, &format!("{key}={value}"))
}

/// Appends `key=value` to the file that `GITHUB_OUTPUT` names.
pub fn append_github_output(key: &str, value: &str) -> Result<()> {
    let file: PathBuf = env::var("GITHUB_OUTPUT")?;
    append_line(&file, &format!("{key}={value}"))
}

fn append_line(file: &Path, line: &str) -> Result<()> {
    use std::io::Write as _;
    let mut handle = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(file)
        .with_context(|| format!("opening {}", file.display()))?;
    writeln!(handle, "{line}").with_context(|| format!("writing {}", file.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unix_test_binary_is_prunable_and_a_library_is_not() {
        assert!(is_prunable("integration-0123abcd", true, false));
        assert!(!is_prunable("integration-0123abcd", false, false));
        for kept in [
            "libx.so",
            "libx.dylib",
            "libx-1.rlib",
            "libx-1.rmeta",
            "x-1.d",
        ] {
            assert!(!is_prunable(kept, true, false), "{kept}");
        }
    }

    #[test]
    fn a_windows_test_binary_and_its_symbols_are_prunable() {
        assert!(is_prunable("integration-0123.exe", false, true));
        assert!(is_prunable("integration-0123.pdb", false, true));
        assert!(!is_prunable("libx-1.rlib", false, true));
    }

    #[test]
    fn the_running_xtask_stays() {
        assert!(!is_prunable("xtask-0123.exe", false, true));
        assert!(!is_prunable("xtask-0123", true, false));
    }

    #[test]
    fn the_workspace_drive_is_its_letter_root() {
        assert_eq!(
            workspace_drive(Path::new(r"D:\a\autumn-harvest")),
            Some(PathBuf::from(r"D:\"))
        );
        assert_eq!(workspace_drive(Path::new("/home/runner/work")), None);
    }

    #[test]
    fn a_line_is_appended_to_the_env_file() -> Result<()> {
        let dir = fs::temp_dir()?;
        let file = dir.path().join("env");
        append_line(&file, "A=1")?;
        append_line(&file, "B=2")?;
        assert_eq!(std::fs::read_to_string(&file)?, "A=1\nB=2\n");
        Ok(())
    }
}
