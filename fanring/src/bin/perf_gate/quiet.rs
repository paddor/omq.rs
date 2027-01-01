//! Waits until no other build or test process works in this repository.

use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

/// Waits up to `FANRING_PERF_WAIT_SECS` (default 30) for other cargo, rustc
/// and test processes in `repo` to exit, then for `FANRING_PERF_QUIESCE_SECS`
/// (default 10) without any.
pub(crate) fn wait(repo: &Path) -> Result<(), String> {
    let wait = env_secs("FANRING_PERF_WAIT_SECS", 30);
    let quiesce = env_secs("FANRING_PERF_QUIESCE_SECS", 10);
    let deadline = Instant::now() + wait;
    let mut announced = false;
    loop {
        let mut busy = busy_processes(repo);
        if busy.is_empty() {
            if quiesce.is_zero() {
                return Ok(());
            }
            println!("perf gate: quiet for {}s", quiesce.as_secs());
            thread::sleep(quiesce);
            busy = busy_processes(repo);
            if busy.is_empty() {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "blocked by active build or test processes:\n{}",
                busy.join("\n")
            ));
        }
        if !announced {
            println!("perf gate: waiting for build or test processes to exit");
            announced = true;
        }
        thread::sleep(Duration::from_secs(1));
    }
}

fn env_secs(name: &str, default: u64) -> Duration {
    let secs = std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default);
    Duration::from_secs(secs)
}

/// Other build and test processes in `repo`, as `pid command` lines. This
/// process and its ancestors, such as the `cargo run` that started it, do
/// not count.
#[cfg(target_os = "linux")]
fn busy_processes(repo: &Path) -> Vec<String> {
    let own = ancestors();
    let repo = repo.to_string_lossy();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let pid: u32 = entry.file_name().to_str()?.parse().ok()?;
            if own.contains(&pid) {
                return None;
            }
            let path = entry.path();
            let command = std::fs::read(path.join("cmdline")).ok()?;
            let command = String::from_utf8_lossy(&command).replace('\0', " ");
            let link = |name| {
                std::fs::read_link(path.join(name))
                    .map(|target| target.to_string_lossy().into_owned())
                    .unwrap_or_default()
            };
            is_build_process(&command, &link("cwd"), &link("exe"), &repo)
                .then(|| format!("{pid} {}", command.trim()))
        })
        .collect()
}

#[cfg(not(target_os = "linux"))]
fn busy_processes(_repo: &Path) -> Vec<String> {
    Vec::new()
}

#[cfg(target_os = "linux")]
fn ancestors() -> std::collections::HashSet<u32> {
    let mut pids = std::collections::HashSet::new();
    let mut pid = std::process::id();
    while pid > 1 && pids.insert(pid) {
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            break;
        };
        let Some(parent) = parent_pid(&stat) else {
            break;
        };
        pid = parent;
    }
    pids
}

/// Whether a process with this command line, working directory and
/// executable builds or tests code in `repo`: a Rust tool working there, or
/// a binary built there. It goes by the executable, so a shell whose script
/// mentions cargo does not count.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn is_build_process(command: &str, cwd: &str, exe: &str, repo: &str) -> bool {
    const TOOLS: [&str; 6] = [
        "cargo",
        "rustc",
        "rustdoc",
        "clippy-driver",
        "cargo-clippy",
        "cargo-miri",
    ];
    let within = |path: &str| {
        path.strip_prefix(repo)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    // A rebuilt binary keeps running under its old, now deleted, path.
    let exe = exe.strip_suffix(" (deleted)").unwrap_or(exe);
    let tool = Path::new(exe)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| TOOLS.contains(&name));
    within(exe) || (tool && (within(cwd) || command.contains(&format!("{repo}/"))))
}

/// Parent pid from a `/proc/<pid>/stat` line. The command name may contain
/// spaces and parentheses, so fields count from its last `)`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn parent_pid(stat: &str) -> Option<u32> {
    let fields = &stat[stat.rfind(')')? + 1..];
    fields.split_whitespace().nth(1)?.parse().ok()
}
