// Copyright 2026 The Jujutsu Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The per-test temporary root, the isolated environment of every child, and
//! the two ways to run a child: [`ManagedChild`] for long-lived processes and
//! [`run_with_timeout`] for commands.
//!
//! Every child runs in its own process group, so a timeout or a teardown
//! kills whatever it started too. On Linux every direct child also gets
//! SIGKILL when the test process dies (`PR_SET_PDEATHSIG`), because a test
//! killed by nextest's timeout runs no `Drop`. Grandchildren do not: what a
//! killed test leaves behind is removed by [`Ctx::new`]'s sweep of stale
//! roots. Output goes to files, never to pipes, so a child can never block
//! on a full pipe.

use std::cell::RefCell;
use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::Read as _;
use std::io::Seek as _;
use std::io::SeekFrom;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::CommandExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::Once;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

/// The jj configuration every child sees through `JJ_CONFIG`.
const JJ_CONFIG: &str = r#"user.name = "Acceptance Test"
user.email = "acceptance@example.com"
ui.color = "never"
ui.paginate = "never"
# The fixture has a 10 MiB file.
snapshot.max-new-file-size = "64MiB"
"#;

/// The file in each root that holds the pid of the test process that owns it.
const OWNER_FILE: &str = "owner.pid";
/// The file in a root that a failed test kept on purpose.
const KEPT_FILE: &str = "kept";

/// The temporary root of one test and the environment of its children.
///
/// The root is `/tmp/jjh-XXXXXX`: short, so that Unix socket paths under it
/// fit in `sun_path`. It is removed on drop unless the test failed, a mount
/// is still there, or the mount table cannot be read; then it is kept and
/// its path printed.
pub struct Ctx {
    /// The canonical path of the root.
    pub root: PathBuf,
    /// `HOME`; also holds the XDG directories and the jj configuration.
    pub home: PathBuf,
    /// Logs of every long-lived child, and outputs of commands.
    pub logs: PathBuf,
    env: Vec<(OsString, OsString)>,
    dir: Option<tempfile::TempDir>,
    counter: AtomicUsize,
}

impl Ctx {
    /// Creates the root. The first call in a process also sweeps the roots of
    /// dead test processes (see [`sweep_stale_roots`]).
    pub fn new() -> Self {
        static SWEEP: Once = Once::new();
        SWEEP.call_once(sweep_stale_roots);
        let dir = tempfile::Builder::new()
            .prefix("jjh-")
            .tempdir_in("/tmp")
            .expect("cannot create a temporary directory under /tmp");
        let root = dir
            .path()
            .canonicalize()
            .expect("cannot canonicalize the temporary root");
        std::fs::write(root.join(OWNER_FILE), std::process::id().to_string()).unwrap();
        let home = root.join("home");
        let logs = root.join("logs");
        for sub in ["state", "config", "cache", "run"] {
            std::fs::create_dir_all(home.join(sub)).unwrap();
        }
        std::fs::set_permissions(home.join("run"), std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::create_dir_all(&logs).unwrap();
        let jj_config = home.join("config.toml");
        std::fs::write(&jj_config, JJ_CONFIG).unwrap();
        let mut env: Vec<(OsString, OsString)> = vec![
            ("HOME".into(), home.clone().into()),
            ("XDG_RUNTIME_DIR".into(), home.join("run").into()),
            ("XDG_STATE_HOME".into(), home.join("state").into()),
            ("XDG_CONFIG_HOME".into(), home.join("config").into()),
            ("XDG_CACHE_HOME".into(), home.join("cache").into()),
            ("JJ_CONFIG".into(), jj_config.into()),
            ("JJ_TZ_OFFSET_MINS".into(), "0".into()),
            ("LC_ALL".into(), "C".into()),
            ("TZ".into(), "UTC".into()),
            ("RUST_BACKTRACE".into(), "1".into()),
        ];
        if let Some(path) = std::env::var_os("PATH") {
            env.push(("PATH".into(), path));
        }
        eprintln!("temporary root: {}", root.display());
        Self {
            root,
            home,
            logs,
            env,
            dir: Some(dir),
            counter: AtomicUsize::new(0),
        }
    }

    /// Clears the environment of `command` and sets the isolated one.
    pub fn isolate(&self, command: &mut Command) {
        command.env_clear();
        for (key, value) in &self.env {
            command.env(key, value);
        }
    }

    /// A fresh file name under `logs/`, for one command's output.
    pub fn scratch_file(&self, stem: &str, extension: &str) -> PathBuf {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        self.logs.join(format!("{n:04}-{stem}.{extension}"))
    }
}

impl Default for Ctx {
    fn default() -> Self {
        Self::new()
    }
}

thread_local! {
    /// Roots kept by this thread's test so far.
    static KEPT_ROOTS: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
}

/// Removes the roots this thread kept because of a panic that turned out to
/// be the expected one of a known red test. Roots with a mount stay.
pub fn discard_kept_roots() {
    for root in KEPT_ROOTS.with(|kept| std::mem::take(&mut *kept.borrow_mut())) {
        if crate::mount::mounts_under(&root).is_ok_and(|mounts| mounts.is_empty()) {
            match std::fs::remove_dir_all(&root) {
                Ok(()) => eprintln!("temporary root removed (known red): {}", root.display()),
                Err(err) => eprintln!("cannot remove {}: {err}", root.display()),
            }
        }
    }
}

/// Cleans up after test processes that died without running `Drop` (SIGKILL
/// from nextest's timeout, a crash). For each `/tmp/jjh-*` root owned by this
/// user whose `owner.pid` names a process that no longer exists: kills the
/// root's processes, lazily unmounts every mount under it (`fusermount3
/// -uz`), and marks it `kept`. Nothing is deleted: the logs are the evidence
/// of what killed the test. Roots without `owner.pid`, or whose owner lives,
/// are left alone. Linux only.
///
/// On a root not yet marked `kept` it kills every process
/// [`kill_root_processes`] matches. On a root already marked `kept` it kills
/// only processes with `HOME=<root>/home`, which only children of the harness
/// carry: a developer's shell, `less` or `tail` reading a kept root's logs
/// survives.
pub fn sweep_stale_roots() {
    if !cfg!(target_os = "linux") {
        return;
    }
    let Ok(entries) = std::fs::read_dir("/tmp") else {
        return;
    };
    // SAFETY: getuid has no preconditions.
    let uid = unsafe { libc::getuid() };
    for entry in entries.flatten() {
        if !entry.file_name().to_string_lossy().starts_with("jjh-") {
            continue;
        }
        let root = entry.path();
        let Ok(metadata) = std::fs::symlink_metadata(&root) else {
            continue;
        };
        if !metadata.is_dir() || metadata.uid() != uid {
            continue;
        }
        let Some(owner) = std::fs::read_to_string(root.join(OWNER_FILE))
            .ok()
            .and_then(|text| text.trim().parse::<libc::pid_t>().ok())
        else {
            continue;
        };
        if process_exists(owner) {
            continue;
        }
        let kept = root.join(KEPT_FILE).exists();
        let report = kill_matching(&root, &[], if kept { Match::Home } else { Match::Any });
        let mounts = match crate::mount::mounts_under(&root) {
            Ok(mounts) => mounts,
            Err(err) => {
                eprintln!("sweeping {}: {err}", root.display());
                continue;
            }
        };
        if kept && report.killed == 0 && report.survivors.is_empty() && mounts.is_empty() {
            // Already swept, or kept by a failed test: nothing to do.
            continue;
        }
        eprintln!(
            "sweeping {} (its test process {owner} is gone; killed {} leftover processes); kept \
             for its logs",
            root.display(),
            report.killed,
        );
        if !report.survivors.is_empty() {
            eprintln!("  still alive after SIGKILL: {:?}", report.survivors);
        }
        // Deepest first.
        for mount in mounts.iter().rev() {
            eprintln!("  {}", crate::mount::unmount_lazy(mount));
        }
        std::fs::write(root.join(KEPT_FILE), "").ok();
    }
}

/// What [`kill_root_processes`] did.
#[derive(Debug, Default)]
pub struct KillReport {
    /// How many distinct processes it sent SIGKILL.
    pub killed: usize,
    /// The matching processes still alive (and not zombies) after its last
    /// pass.
    pub survivors: Vec<libc::pid_t>,
}

/// Which processes [`kill_matching`] treats as the test's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Match {
    /// Working directory under the root, `HOME=<root>/home`, or an argument
    /// naming the root.
    Any,
    /// Only `HOME=<root>/home`.
    Home,
}

/// SIGKILL to every process of this user that belongs to the test whose
/// temporary root is `root`: its working directory is under `root`, or its
/// environment has `HOME=<root>/home` (every child of the harness inherits
/// it), or an argument names `root` as a whole path (`/tmp/jjh-ab` does not
/// match `/tmp/jjh-abc`). Never another user's process, this process or its
/// ancestors. Repeats until a scan finds nothing, so children forked
/// meanwhile go too, at most 10 passes. Reads `/proc`: does nothing off
/// Linux.
///
/// Where the kernel allows pidfds, each process is pinned with `pidfd_open`
/// before its `/proc` entry is checked, and signalled through that pidfd, so
/// a pid reused between the check and the signal is never hit. Otherwise
/// (a kernel before 5.3, a seccomp filter) it checks, then uses `kill(2)`.
pub fn kill_root_processes(root: &Path) -> KillReport {
    kill_matching(root, &[], Match::Any)
}

/// [`kill_root_processes`], sparing the processes `spared` too.
pub fn kill_root_processes_except(root: &Path, spared: &[u32]) -> KillReport {
    kill_matching(root, spared, Match::Any)
}

fn kill_matching(root: &Path, spared: &[u32], how: Match) -> KillReport {
    if !cfg!(target_os = "linux") {
        return KillReport::default();
    }
    let mut spared_pids = self_and_ancestors();
    spared_pids.extend(spared.iter().map(|&pid| pid as libc::pid_t));
    let target = Target::new(root, how);
    let mut signalled = HashSet::new();
    for _ in 0..10 {
        let mut found = false;
        for pid in own_pids(&spared_pids) {
            if signal_if_target(pid, &target) {
                found = true;
                signalled.insert(pid);
            }
        }
        if !found {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // A scan that signalled nothing may still have found processes it could
    // not signal: they are survivors too.
    KillReport {
        killed: signalled.len(),
        survivors: own_pids(&spared_pids)
            .into_iter()
            .filter(|&pid| target.matches(pid))
            .collect(),
    }
}

/// The pids in `/proc` owned by this user, except `spared`.
fn own_pids(spared: &[libc::pid_t]) -> Vec<libc::pid_t> {
    // SAFETY: getuid has no preconditions.
    let uid = unsafe { libc::getuid() };
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return vec![];
    };
    entries
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse::<libc::pid_t>().ok())
        .filter(|pid| !spared.contains(pid))
        // The owner of /proc/<pid> is the process's effective uid.
        .filter(|pid| std::fs::metadata(format!("/proc/{pid}")).is_ok_and(|meta| meta.uid() == uid))
        .collect()
}

/// Opens a pidfd for `pid`, then checks `/proc/<pid>` against `target`, then
/// sends SIGKILL through the pidfd. Where pidfds are not allowed (`ENOSYS`:
/// a kernel before 5.3; `EPERM`: a seccomp filter), checks and then uses
/// `kill(2)`. Returns whether it signalled a live process. A process that is
/// already gone (`ESRCH`) does not count.
#[cfg(target_os = "linux")]
fn signal_if_target(pid: libc::pid_t, target: &Target) -> bool {
    let no_pidfds =
        |err: std::io::Error| matches!(err.raw_os_error(), Some(libc::ENOSYS | libc::EPERM));
    let check_then_kill = || {
        // SAFETY: kill has no memory-safety preconditions.
        target.matches(pid) && unsafe { libc::kill(pid, libc::SIGKILL) } == 0
    };
    // SAFETY: pidfd_open takes a pid and flags and touches no memory of ours.
    let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if pidfd < 0 {
        // ESRCH: gone. Anything else: nothing we can signal safely.
        return no_pidfds(std::io::Error::last_os_error()) && check_then_kill();
    }
    let pidfd = pidfd as libc::c_int;
    // The pidfd pins the process: if `pid` was reused after pidfd_open, the
    // signal below fails with ESRCH instead of reaching the new process.
    let sent = if !target.matches(pid) {
        false
    } else {
        // SAFETY: `pidfd` is open; a null siginfo is allowed.
        let result = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                pidfd,
                libc::SIGKILL,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            )
        };
        result == 0 || (no_pidfds(std::io::Error::last_os_error()) && check_then_kill())
    };
    // SAFETY: `pidfd` is open and owned here.
    unsafe { libc::close(pidfd) };
    sent
}

#[cfg(not(target_os = "linux"))]
fn signal_if_target(_pid: libc::pid_t, _target: &Target) -> bool {
    false
}

/// The processes of one test root, as matched through `/proc/<pid>`.
struct Target<'a> {
    root: &'a Path,
    home: String,
    how: Match,
    uid: libc::uid_t,
}

impl<'a> Target<'a> {
    fn new(root: &'a Path, how: Match) -> Self {
        Self {
            root,
            home: format!("HOME={}", root.join("home").display()),
            how,
            // SAFETY: getuid has no preconditions.
            uid: unsafe { libc::getuid() },
        }
    }

    /// Whether `/proc/<pid>` is a live (not zombie) process of this user that
    /// belongs to the root.
    fn matches(&self, pid: libc::pid_t) -> bool {
        let dir = PathBuf::from(format!("/proc/{pid}"));
        // The owner of /proc/<pid> is the process's effective uid.
        if !std::fs::metadata(&dir).is_ok_and(|meta| meta.uid() == self.uid) {
            return false;
        }
        // A zombie has no cwd and no environment; it needs no signal.
        if std::fs::read_to_string(dir.join("stat"))
            .is_ok_and(|stat| process_state(&stat) == Some('Z'))
        {
            return false;
        }
        let home_inside = std::fs::read(dir.join("environ")).is_ok_and(|environ| {
            environ
                .split(|&byte| byte == 0)
                .any(|var| var == self.home.as_bytes())
        });
        if home_inside || self.how == Match::Home {
            return home_inside;
        }
        let cwd_inside =
            std::fs::read_link(dir.join("cwd")).is_ok_and(|cwd| cwd.starts_with(self.root));
        cwd_inside
            || std::fs::read(dir.join("cmdline")).is_ok_and(|cmdline| {
                cmdline
                    .split(|&byte| byte == 0)
                    .any(|arg| names_path(&String::from_utf8_lossy(arg), self.root))
            })
    }
}

/// Whether `arg` contains `root` as a whole path: not preceded by a path
/// character and followed by its end or `/`.
fn names_path(arg: &str, root: &Path) -> bool {
    let root = root.to_string_lossy();
    let is_path_char = |c: char| c.is_ascii_alphanumeric() || "/._-~".contains(c);
    arg.match_indices(&*root).any(|(at, _)| {
        let before = arg[..at].chars().next_back();
        let after = arg[at + root.len()..].chars().next();
        before.is_none_or(|c| !is_path_char(c)) && after.is_none_or(|c| c == '/')
    })
}

/// The state letter of a `/proc/<pid>/stat` line.
fn process_state(stat: &str) -> Option<char> {
    // `pid (comm) S ppid ...`; comm may contain spaces and parentheses.
    stat.rsplit_once(") ")?.1.chars().next()
}

/// This process and its ancestors, from `/proc/<pid>/stat`.
fn self_and_ancestors() -> Vec<libc::pid_t> {
    let mut pids = vec![std::process::id() as libc::pid_t];
    while let Some(&pid) = pids.last() {
        let parent = std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| {
                stat.rsplit_once(") ")?
                    .1
                    .split(' ')
                    .nth(1)?
                    .parse::<libc::pid_t>()
                    .ok()
            });
        match parent {
            Some(parent) if parent > 0 && !pids.contains(&parent) => pids.push(parent),
            _ => break,
        }
    }
    pids
}

/// Whether a process with this pid exists (as any user).
fn process_exists(pid: libc::pid_t) -> bool {
    // SAFETY: kill with signal 0 only checks the pid.
    let result = unsafe { libc::kill(pid, 0) };
    result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// On Linux, makes the child of `command` get SIGKILL when the test process
/// dies. Elsewhere, does nothing.
fn die_with_parent(command: &mut Command) {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: getpid has no preconditions.
        let parent = unsafe { libc::getpid() };
        // SAFETY: prctl and getppid are async-signal-safe; the closure
        // allocates nothing.
        unsafe {
            command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                // The parent died between fork and prctl: the death signal
                // will never come, so do not start.
                if libc::getppid() != parent {
                    return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                }
                Ok(())
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = command;
}

/// Whether `child` has exited, without reaping it. Until it is reaped its
/// pid, and so its process group id, cannot be reused, so signalling the
/// group stays safe.
fn exited_unreaped(child: &Child) -> bool {
    // SAFETY: an all-zero siginfo_t is valid; waitid writes into it.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: `info` is a valid siginfo_t; WNOWAIT leaves the child waitable.
    let result = unsafe {
        libc::waitid(
            libc::P_PID,
            child.id() as libc::id_t,
            &raw mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    assert_eq!(
        result,
        0,
        "waitid({}): {}",
        child.id(),
        std::io::Error::last_os_error()
    );
    // SAFETY: waitid filled `info` (or left it zeroed: still running).
    unsafe { info.si_pid() != 0 }
}

/// What [`quick_command`] saw.
pub struct QuickOutput {
    pub status: ExitStatus,
    pub stderr: String,
}

/// Why [`quick_command`] has no output.
#[derive(Debug)]
pub enum QuickError {
    /// It could not start (not on `PATH`, ...), or I/O failed.
    Failed(String),
    /// It ran longer than its timeout and was killed.
    TimedOut(Duration),
}

impl std::fmt::Display for QuickError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(what) => f.write_str(what),
            Self::TimedOut(timeout) => write!(f, "killed after its timeout of {timeout:?}"),
        }
    }
}

/// Runs a short command without a [`Ctx`] (probes, unmounts), stdout
/// discarded, killed with its group after `timeout`.
pub fn quick_command(mut command: Command, timeout: Duration) -> Result<QuickOutput, QuickError> {
    let io = |err: std::io::Error| QuickError::Failed(err.to_string());
    let mut stderr = tempfile::tempfile().map_err(io)?;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr.try_clone().map_err(io)?)
        .process_group(0);
    die_with_parent(&mut command);
    let mut child = command
        .spawn()
        .map_err(|err| QuickError::Failed(format!("cannot start: {err}")))?;
    let started = Instant::now();
    let exited = loop {
        if exited_unreaped(&child) {
            break true;
        }
        if started.elapsed() >= timeout {
            break false;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    signal_group(&child, libc::SIGKILL);
    let status = child.wait().map_err(io)?;
    if !exited {
        return Err(QuickError::TimedOut(timeout));
    }
    let mut text = String::new();
    stderr.seek(SeekFrom::Start(0)).ok();
    stderr.read_to_string(&mut text).ok();
    Ok(QuickOutput {
        status,
        stderr: text,
    })
}

impl Drop for Ctx {
    fn drop(&mut self) {
        let Some(dir) = self.dir.take() else {
            return;
        };
        let mounted = crate::mount::mounts_under(&self.root).map(|mounts| !mounts.is_empty());
        if std::thread::panicking() || mounted != Ok(false) || crate::red::keep_requested() {
            if let Err(err) = &mounted {
                eprintln!("{err}");
            }
            std::fs::write(self.root.join(KEPT_FILE), "").ok();
            let path = dir.keep();
            eprintln!("temporary root kept: {}", path.display());
            KEPT_ROOTS.with(|kept| kept.borrow_mut().push(path));
        } else if let Err(err) = dir.close() {
            eprintln!("cannot remove {}: {err}", self.root.display());
        }
    }
}

/// The result of a command run with [`run_with_timeout`].
pub struct CmdOutput {
    /// What ran, for messages.
    pub what: String,
    /// `None` if the command was killed on its timeout.
    pub status: Option<ExitStatus>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub elapsed: Duration,
}

impl CmdOutput {
    pub fn success(&self) -> bool {
        self.status.is_some_and(|status| status.success())
    }

    pub fn timed_out(&self) -> bool {
        self.status.is_none()
    }

    pub fn stdout_str(&self) -> String {
        String::from_utf8_lossy(&self.stdout).into_owned()
    }

    pub fn stderr_str(&self) -> String {
        String::from_utf8_lossy(&self.stderr).into_owned()
    }

    /// The command, its status and the ends of its output.
    pub fn describe(&self) -> String {
        let status = match self.status {
            Some(status) => status.to_string(),
            None => format!("killed after its timeout of {:?}", self.elapsed),
        };
        format!(
            "{}: {status}\nstdout:\n{}\nstderr:\n{}",
            self.what,
            tail_of(&self.stdout_str(), 40),
            tail_of(&self.stderr_str(), 40)
        )
    }

    /// Panics (a harness failure, not a red) if the command timed out.
    #[track_caller]
    pub fn no_timeout(self) -> Self {
        assert!(!self.timed_out(), "{}", self.describe());
        self
    }
}

/// Runs `command` with stdin closed, in its own process group, and kills the
/// whole group if it runs longer than `timeout`. The group is also killed
/// when the command exits, so nothing it started outlives it.
pub fn run_with_timeout(
    ctx: &Ctx,
    what: &str,
    mut command: Command,
    timeout: Duration,
) -> CmdOutput {
    let stem: String = what
        .chars()
        .take(24)
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let out_path = ctx.scratch_file(&stem, "out");
    let err_path = ctx.scratch_file(&stem, "err");
    let stdout = File::create(&out_path).unwrap();
    let stderr = File::create(&err_path).unwrap();
    command
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .process_group(0);
    die_with_parent(&mut command);
    let started = Instant::now();
    let mut child = command
        .spawn()
        .unwrap_or_else(|err| panic!("cannot start {what}: {err}"));
    let exited = loop {
        if exited_unreaped(&child) {
            break true;
        }
        if started.elapsed() >= timeout {
            break false;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let elapsed = started.elapsed();
    // The leader is not reaped yet, so the group id is still its own.
    signal_group(&child, libc::SIGKILL);
    let waited = child.wait().unwrap();
    let status = exited.then_some(waited);
    CmdOutput {
        what: what.to_owned(),
        status,
        stdout: std::fs::read(&out_path).unwrap_or_default(),
        stderr: std::fs::read(&err_path).unwrap_or_default(),
        elapsed,
    }
}

fn signal_group(child: &Child, signal: libc::c_int) {
    // The child leads its own group (`process_group(0)`).
    let pgid = child.id() as libc::pid_t;
    // SAFETY: killpg has no memory-safety preconditions.
    unsafe {
        libc::killpg(pgid, signal);
    }
}

/// A long-lived child: its own process group, stdout and stderr appended to
/// one log file, stopped (SIGTERM to the group, then SIGKILL) and reaped on
/// drop.
pub struct ManagedChild {
    name: String,
    child: Child,
    log: PathBuf,
    status: Option<ExitStatus>,
}

impl ManagedChild {
    /// Starts `command`. On Linux the child also gets SIGKILL when the test
    /// process dies (a test killed by nextest's timeout runs no `Drop`).
    pub fn spawn(name: &str, mut command: Command, log: PathBuf) -> std::io::Result<Self> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)?;
        command
            .stdin(Stdio::null())
            .stdout(file.try_clone()?)
            .stderr(file)
            .process_group(0);
        die_with_parent(&mut command);
        let child = command.spawn()?;
        Ok(Self {
            name: name.to_owned(),
            child,
            log,
            status: None,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn log(&self) -> &Path {
        &self.log
    }

    /// The exit status, if the child has exited. An exited child is reaped,
    /// after SIGKILL to anything left in its group.
    pub fn exited(&mut self) -> Option<ExitStatus> {
        if self.status.is_none() && exited_unreaped(&self.child) {
            self.kill();
        }
        self.status
    }

    /// Sends `signal` to the child's process group, unless the child is
    /// reaped (its group id may then belong to someone else).
    pub fn signal(&self, signal: libc::c_int) {
        if self.status.is_none() {
            signal_group(&self.child, signal);
        }
    }

    /// SIGTERM to the group, at most `grace` to exit, then SIGKILL. Reaps
    /// the child and returns how it ended.
    pub fn stop(&mut self, grace: Duration) -> ExitStatus {
        self.stop_with(libc::SIGTERM, grace)
    }

    /// Like [`ManagedChild::stop`], but asks with `signal` first (SIGINT
    /// for a graceful shutdown on Ctrl-C).
    pub fn stop_with(&mut self, signal: libc::c_int, grace: Duration) -> ExitStatus {
        if let Some(status) = self.exited() {
            return status;
        }
        self.signal(signal);
        let deadline = Instant::now() + grace;
        while Instant::now() < deadline {
            if let Some(status) = self.exited() {
                return status;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        self.kill()
    }

    /// SIGKILL to the group, as a crash would. Reaps the child.
    pub fn kill(&mut self) -> ExitStatus {
        if let Some(status) = self.status {
            return status;
        }
        // Not reaped yet: the group id is still the child's.
        self.signal(libc::SIGKILL);
        let status = self.child.wait().unwrap();
        self.status = Some(status);
        status
    }

    /// The last `lines` lines of the log.
    pub fn tail(&self, lines: usize) -> String {
        tail_file(&self.log, lines)
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        let status = self.stop(Duration::from_secs(5));
        if status.signal() == Some(libc::SIGKILL) && std::thread::panicking() {
            eprintln!("{} needed SIGKILL", self.name);
        }
    }
}

/// The last `lines` lines of a file, reading at most its last 64 KiB.
pub fn tail_file(path: &Path, lines: usize) -> String {
    let Ok(mut file) = File::open(path) else {
        return format!("(no log at {})", path.display());
    };
    let len = file.metadata().map(|m| m.len()).unwrap_or(0);
    file.seek(SeekFrom::Start(len.saturating_sub(64 * 1024)))
        .ok();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).ok();
    tail_of(&String::from_utf8_lossy(&bytes), lines)
}

/// The last `lines` lines of `text`.
pub fn tail_of(text: &str, lines: usize) -> String {
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// Calls `condition` every 50 ms until it returns true or `timeout` passes.
/// Returns whether it became true.
pub fn poll_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if condition() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Like [`poll_until`], but panics with what it waited for.
#[track_caller]
pub fn wait_until(timeout: Duration, what: &str, condition: impl FnMut() -> bool) {
    assert!(
        poll_until(timeout, condition),
        "waited {timeout:?} for {what}"
    );
}
