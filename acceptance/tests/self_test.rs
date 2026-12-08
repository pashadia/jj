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

//! Self-tests of the harness. Green today; none is a known red.
//!
//! * `jj_server`: jj-server comes up on a free port, the fixture is
//!   imported, a workspace record is created and read back with gRPC
//!   `GetWorkspace`, fixture files are read at its commit from the server
//!   (with the server stopped, the same read fails with a connection error:
//!   the read needs the server, so it did not come from a local copy), and
//!   teardown leaves no process. `server import-git
//!   --create` creates no workspace record; `server clone` does (see
//!   `launch::create_server_workspace`). The test notes it if the import
//!   starts creating one.
//! * `fuse`: a trivial `fuser` file system in this process mounts, serves a
//!   file to `cat`, and unmounts (Linux).
//! * `teardown`: the local stack with jjfsd killed by SIGKILL in the middle
//!   of the test, and a detached grandchild whose only tie to the test is
//!   its working directory in the mount; teardown must leave no mount and
//!   kill the grandchild.
//! * `teardown_after_panic`: a panic inside a `Stack`'s scope, under
//!   `catch_unwind`, with a detached grandchild in the mount: the unwind's
//!   teardown must leave no mount and no process of the test (a teardown
//!   problem it records fails the test too, in `run_test`).
//! * `sweep`: the startup sweep kills the processes of a root whose test
//!   process is gone, and keeps the root (marked `kept`) for its logs.
//! * `process_cleanup`: the `/proc` scan kills a grandchild known only by its
//!   working directory and spares an own process that names another root.

use std::time::Duration;

use jj_acceptance::Backend;
use jj_acceptance::Bin;
use jj_acceptance::Need;
use jj_acceptance::Stack;
use jj_acceptance::fixture;
use jj_acceptance::grpc;
use jj_acceptance::launch;
use jj_acceptance::launch::OrRed as _;
use jj_acceptance::mount;
use jj_acceptance::process::Ctx;
use jj_acceptance::process::ManagedChild;
use jj_acceptance::process::kill_root_processes;
use jj_acceptance::process::poll_until;
use jj_acceptance::process::sweep_stale_roots;
use jj_acceptance::run_test;
use jj_acceptance::stack::REPOSITORY_ID;
use jj_acceptance::stack::WORKSPACE_NAME;
use jj_acceptance::stack::create_fixture_repo;

/// How a connection to a stopped jj-server fails (Linux `ECONNREFUSED`).
const CONNECTION_REFUSED: &str = "Connection refused";

#[test]
fn jj_server() {
    run_test(
        "self_test::jj_server",
        "server",
        &[
            Need::Linux,
            Need::Bin(Bin::Jj),
            Need::Bin(Bin::JjServer),
            Need::Bin(Bin::JjServerCli),
        ],
        jj_server_body,
    );
}

fn jj_server_body() {
    let ctx = Ctx::new();
    let mut server = launch::start_jj_server(&ctx).or_red();
    let url = server.url.clone();
    let source = ctx.root.join("fixture-source");
    let fixture_commit = create_fixture_repo(&ctx, &source, true);
    launch::import_git(&ctx, &url, &source, REPOSITORY_ID).or_red();

    match grpc::get_workspace(&url, REPOSITORY_ID, WORKSPACE_NAME) {
        Ok(None) => eprintln!("server import-git created no workspace record (expected)"),
        Ok(Some(state)) => eprintln!(
            "NOTE: server import-git created a workspace record now ({state:?}); revisit \
             launch::create_server_workspace"
        ),
        Err(err) => panic!("GetWorkspace after the import: {err}"),
    }

    let dest = ctx.root.join("server-ws");
    launch::create_server_workspace(
        &ctx,
        &url,
        REPOSITORY_ID,
        WORKSPACE_NAME,
        fixture::BOOKMARK,
        &dest,
    )
    .or_red();
    let state = grpc::get_workspace(&url, REPOSITORY_ID, WORKSPACE_NAME)
        .unwrap_or_else(|err| panic!("GetWorkspace: {err}"))
        .expect("no workspace record after server clone");
    assert_eq!(state.repo_id, REPOSITORY_ID);
    assert_eq!(state.workspace_name, WORKSPACE_NAME);
    assert!(!state.commit_id.is_empty(), "{state:?}");
    assert!(
        state.operation_id.iter().any(|&byte| byte != 0),
        "the record's operation is empty or the root operation: {state:?}"
    );
    let commit = grpc::hex(&state.commit_id);

    // The record's commit is the new working-copy commit on the imported
    // fixture commit, whose Git id the import keeps.
    let parent = launch::server_cli(
        &ctx,
        &dest,
        [
            "--ignore-working-copy",
            "log",
            "--no-graph",
            "-r",
            &format!("{commit}-"),
            "-T",
            "commit_id",
        ],
        launch::COMMAND_TIMEOUT,
    );
    assert!(parent.success(), "{}", parent.describe());
    assert_eq!(
        parent.stdout_str(),
        fixture_commit,
        "the parent of {commit}"
    );

    // Read at the record's commit, from the server: jj-server's CLI without
    // the local working copy and without its caching daemon
    // (`JJ_SERVER_USE_DAEMON=0`) streams the file over gRPC `ReadFile`.
    let manifest = fixture::manifest();
    for path in [
        fixture::paths::README,
        fixture::paths::RUN,
        fixture::paths::BIG,
    ] {
        let output = launch::server_cli(
            &ctx,
            &dest,
            [
                "--ignore-working-copy",
                "file",
                "show",
                "-r",
                &commit,
                &format!("root-file:{path:?}"),
            ],
            launch::COMMAND_TIMEOUT,
        );
        assert!(output.success(), "{}", output.describe());
        assert_eq!(
            fixture::sha256_hex(&output.stdout),
            manifest[path].sha256,
            "{path} at {commit}"
        );
    }

    // Clean teardown: the server exits, its port closes, nothing is left.
    let address = url.trim_start_matches("http://").to_owned();
    server.child.stop(Duration::from_secs(5));
    kill_root_processes(&ctx.root);

    // The same read with the server stopped fails to connect: the read needs
    // the server, so the reads above did not come from a local copy.
    let offline = launch::server_cli(
        &ctx,
        &dest,
        [
            "--ignore-working-copy",
            "file",
            "show",
            "-r",
            &commit,
            &format!("root-file:{:?}", fixture::paths::README),
        ],
        Duration::from_secs(30),
    );
    assert!(
        !offline.success(),
        "file show still works with jj-server stopped, so it reads a local copy: {}",
        offline.describe()
    );
    assert!(
        offline.stderr_str().contains(CONNECTION_REFUSED),
        "file show with jj-server stopped should fail to connect ({CONNECTION_REFUSED:?}): {}",
        offline.describe()
    );
    assert!(
        std::net::TcpStream::connect(&address).is_err(),
        "{address} still accepts connections after teardown"
    );
}

#[test]
fn fuse() {
    run_test("self_test::fuse", "none", &[Need::Fuse], fuse_body);
}

#[cfg(target_os = "linux")]
fn fuse_body() {
    let ctx = Ctx::new();
    let mnt = ctx.root.join("mnt");
    std::fs::create_dir(&mnt).unwrap();
    let mut config = fuser::Config::default();
    config.mount_options = vec![
        fuser::MountOption::RO,
        fuser::MountOption::FSName("jjh-self-test".to_owned()),
    ];
    let session = fuser::spawn_mount(hello::Hello, &mnt, &config)
        .unwrap_or_else(|err| panic!("cannot mount a fuser file system: {err}"));
    assert!(
        mount::is_mounted(&mnt).unwrap(),
        "{} is not in /proc/self/mountinfo",
        mnt.display()
    );
    let output = launch::bash(
        &ctx,
        &ctx.root,
        "cat mnt/hello.txt",
        Duration::from_secs(10),
    );
    assert!(output.success(), "{}", output.describe());
    assert_eq!(output.stdout_str(), hello::CONTENT);
    session.umount_and_join().unwrap();
    assert_eq!(
        mount::mounts_under(&ctx.root).unwrap(),
        Vec::<std::path::PathBuf>::new()
    );
}

#[cfg(not(target_os = "linux"))]
fn fuse_body() {
    unreachable!("FUSE is a prerequisite: the test skips off Linux");
}

#[cfg(target_os = "linux")]
mod hello {
    //! A read-only file system with one file, `hello.txt`.

    use std::ffi::OsStr;
    use std::time::Duration;
    use std::time::UNIX_EPOCH;

    use fuser::Errno;
    use fuser::FileAttr;
    use fuser::FileHandle;
    use fuser::FileType;
    use fuser::Filesystem;
    use fuser::INodeNo;
    use fuser::LockOwner;
    use fuser::OpenFlags;
    use fuser::ReplyAttr;
    use fuser::ReplyData;
    use fuser::ReplyDirectory;
    use fuser::ReplyEntry;
    use fuser::Request;

    pub const CONTENT: &str = "hello from the fuse self-test\n";
    const TTL: Duration = Duration::from_secs(1);
    const FILE: INodeNo = INodeNo(2);

    fn attr(ino: INodeNo, kind: FileType, perm: u16, size: u64) -> FileAttr {
        // SAFETY: getuid and getgid have no preconditions and cannot fail.
        let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
        FileAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            crtime: UNIX_EPOCH,
            kind,
            perm,
            nlink: 1,
            uid,
            gid,
            rdev: 0,
            flags: 0,
            blksize: 512,
        }
    }

    pub struct Hello;

    impl Filesystem for Hello {
        fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
            if parent == INodeNo::ROOT && name == "hello.txt" {
                let attr = attr(FILE, FileType::RegularFile, 0o444, CONTENT.len() as u64);
                reply.entry(&TTL, &attr, fuser::Generation(0));
            } else {
                reply.error(Errno::ENOENT);
            }
        }

        fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
            if ino == INodeNo::ROOT {
                reply.attr(&TTL, &attr(ino, FileType::Directory, 0o555, 0));
            } else if ino == FILE {
                let attr = attr(FILE, FileType::RegularFile, 0o444, CONTENT.len() as u64);
                reply.attr(&TTL, &attr);
            } else {
                reply.error(Errno::ENOENT);
            }
        }

        fn read(
            &self,
            _req: &Request,
            ino: INodeNo,
            _fh: FileHandle,
            offset: u64,
            _size: u32,
            _flags: OpenFlags,
            _lock_owner: Option<LockOwner>,
            reply: ReplyData,
        ) {
            if ino == FILE {
                let start = (offset as usize).min(CONTENT.len());
                reply.data(&CONTENT.as_bytes()[start..]);
            } else {
                reply.error(Errno::ENOENT);
            }
        }

        fn readdir(
            &self,
            _req: &Request,
            ino: INodeNo,
            _fh: FileHandle,
            offset: u64,
            mut reply: ReplyDirectory,
        ) {
            if ino != INodeNo::ROOT {
                reply.error(Errno::ENOENT);
                return;
            }
            let entries = [
                (INodeNo::ROOT, FileType::Directory, "."),
                (INodeNo::ROOT, FileType::Directory, ".."),
                (FILE, FileType::RegularFile, "hello.txt"),
            ];
            for (i, (ino, kind, name)) in entries.into_iter().enumerate().skip(offset as usize) {
                if reply.add(ino, (i + 1) as u64, kind, name) {
                    break;
                }
            }
            reply.ok();
        }
    }
}

#[test]
fn teardown() {
    run_test(
        "self_test::teardown",
        "local",
        Backend::Local.needs(),
        teardown_body,
    );
}

fn teardown_body() {
    let mut stack = Stack::start(Backend::Local);
    stack.sh_ok(&format!("cat -- {} > /dev/null", fixture::paths::README));
    assert!(
        mount::is_mounted(&stack.mount).unwrap(),
        "the stack is not mounted"
    );
    let grandchild = detached_grandchild(&stack.ctx, &stack.mount);
    stack.kill(jj_acceptance::stack::Process::Jjfsd);
    eprintln!(
        "after SIGKILL of jjfsd the kernel {} the mount",
        if mount::is_mounted(&stack.mount).unwrap() {
            "still lists"
        } else {
            "no longer lists"
        }
    );
    let problems = stack.teardown();
    assert!(problems.is_empty(), "teardown: {problems:?}");
    let grandchild_dead = poll_until(Duration::from_secs(5), || process_dead(grandchild));
    if !grandchild_dead {
        // SAFETY: kill has no memory-safety preconditions.
        unsafe { libc::kill(grandchild, libc::SIGKILL) };
    }
    assert!(
        grandchild_dead,
        "teardown left the grandchild {grandchild} whose cwd is in the mount"
    );
    assert_eq!(
        mount::mounts_under(&stack.ctx.root).unwrap(),
        Vec::<std::path::PathBuf>::new()
    );
}

#[test]
fn teardown_after_panic() {
    run_test(
        "self_test::teardown_after_panic",
        "local",
        Backend::Local.needs(),
        teardown_after_panic_body,
    );
}

const PANIC_MESSAGE: &str = "self-test panic inside the stack's scope";

fn teardown_after_panic_body() {
    let mut root = None;
    let mut grandchild = None;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let stack = Stack::start(Backend::Local);
        root = Some(stack.ctx.root.clone());
        grandchild = Some(detached_grandchild(&stack.ctx, &stack.mount));
        panic!("{PANIC_MESSAGE}");
    }));
    let message = jj_acceptance::red::panic_message(&*result.expect_err("the scope must panic"));
    assert_eq!(
        message, PANIC_MESSAGE,
        "the scope panicked for another reason"
    );
    let root = root.expect("the stack started");
    let grandchild = grandchild.expect("the grandchild started");
    // Whatever the unwind left, so that this test cleans up either way.
    let grandchild_dead = poll_until(Duration::from_secs(5), || process_dead(grandchild));
    let left = kill_root_processes(&root);
    let mounts = mount::mounts_under(&root);
    for mount_point in mounts.iter().flatten() {
        mount::unmount(mount_point);
    }
    if mounts.as_ref().is_ok_and(Vec::is_empty) {
        std::fs::remove_dir_all(&root).ok();
    }
    assert!(
        grandchild_dead,
        "the teardown after a panic left the grandchild {grandchild} whose cwd is in the mount"
    );
    assert_eq!(
        left.killed, 0,
        "the teardown after a panic left processes of the test (killed now: {left:?})"
    );
    assert_eq!(
        mounts.unwrap(),
        Vec::<std::path::PathBuf>::new(),
        "the teardown after a panic left mounts"
    );
}

#[test]
fn sweep() {
    run_test("self_test::sweep", "none", &[Need::Linux], sweep_body);
}

/// Makes a root for a SIGKILLed test, `kept` if asked, without `owner.pid`:
/// every sweep skips it until [`publish_dead_owner`] writes one.
fn stale_root(kept: bool) -> std::path::PathBuf {
    let root = tempfile::Builder::new()
        .prefix("jjh-")
        .tempdir_in("/tmp")
        .unwrap()
        .keep()
        .canonicalize()
        .unwrap();
    if kept {
        std::fs::write(root.join("kept"), "").unwrap();
    }
    root
}

/// Writes `owner.pid` naming a process that has exited: from now on, any
/// sweep treats `root` as stale.
fn publish_dead_owner(root: &std::path::Path) {
    let mut exited = std::process::Command::new("true").spawn().unwrap();
    let dead_pid = exited.id();
    exited.wait().unwrap();
    std::fs::write(root.join("owner.pid"), dead_pid.to_string()).unwrap();
}

/// A `bash` loop that runs until killed, its log in `ctx`.
fn spin(ctx: &Ctx, name: &str, setup: impl FnOnce(&mut std::process::Command)) -> ManagedChild {
    let mut command = std::process::Command::new("bash");
    command.arg("-c").arg("while :; do sleep 1; done");
    setup(&mut command);
    ManagedChild::spawn(name, command, ctx.scratch_file(name, "log")).unwrap()
}

fn sweep_body() {
    let ctx = Ctx::new();
    // An unkept stale root: a leftover that only names the root in its
    // command line must die.
    let stale = stale_root(false);
    let mut stale_child = spin(&ctx, "leftover", |command| {
        command.arg(&stale);
    });
    // A kept root: a harness child (`HOME=<root>/home`) must die; a
    // developer's process reading it (cwd inside, no HOME marker) must not.
    let kept = stale_root(true);
    let mut kept_child = spin(&ctx, "kept-leftover", |command| {
        command.env("HOME", kept.join("home"));
    });
    let mut reader = spin(&ctx, "reader", |command| {
        command.env_remove("HOME").current_dir(&kept);
    });
    // `owner.pid` goes last, once every process exists. A concurrent sweep
    // (another test process starting) may then run before or after ours: it
    // runs the same function on the same complete roots and reaches the
    // asserted end state. Written earlier, a concurrent sweep could mark
    // `stale` kept before its leftover exists; ours would then match only
    // HOME, and the leftover, which only names the root, would survive.
    publish_dead_owner(&stale);
    publish_dead_owner(&kept);
    sweep_stale_roots();
    let mut survivors = Vec::new();
    for child in [&mut stale_child, &mut kept_child] {
        if !poll_until(Duration::from_secs(5), || child.exited().is_some()) {
            survivors.push(child.pid());
        }
    }
    let reader_alive = reader.exited().is_none();
    reader.kill();
    let stale_marked = stale.join("kept").exists();
    let kept_left = kept.exists();
    std::fs::remove_dir_all(&kept).ok();
    std::fs::remove_dir_all(&stale).ok();
    assert!(
        survivors.is_empty(),
        "the sweep left processes of stale roots: {survivors:?}"
    );
    assert!(
        reader_alive,
        "the sweep killed a process in the kept root {} without its HOME",
        kept.display()
    );
    assert!(
        stale_marked,
        "the sweep removed {} or did not mark it kept",
        stale.display()
    );
    assert!(
        kept_left,
        "the sweep removed the kept root {}",
        kept.display()
    );
    assert!(ctx.root.exists(), "the sweep touched a live test's root");
}

#[test]
fn process_cleanup() {
    run_test(
        "self_test::process_cleanup",
        "none",
        &[Need::Linux],
        process_cleanup_body,
    );
}

/// Starts, from `dir`, a grandchild that leaves the harness's process group
/// (`setsid -f`), drops the environment (`exec -c`, so no
/// `HOME=<root>/home`) and names no absolute path: only its working
/// directory ties it to the test. Returns its pid.
///
/// The grandchild prints its own pid after the fork, then execs `sleep`,
/// which keeps that pid. `$!` of a background `setsid` is not used: it names
/// `setsid` itself, which forks when it leads its process group, so `sleep`
/// may run under another pid.
///
/// The outer shell reads the pid through a command substitution, which
/// waits until the grandchild closes its end of the pipe, after it has
/// printed its pid and so after `setsid`. Without that wait the outer shell
/// can exit first, and the harness then reads its output and kills its
/// process group before the grandchild has printed its pid or left the
/// group.
fn detached_grandchild(ctx: &Ctx, dir: &std::path::Path) -> libc::pid_t {
    let output = launch::bash(
        ctx,
        dir,
        "pid=$(setsid -f bash -c 'echo $$; exec >&-; exec -c sleep 600' </dev/null 2>/dev/null) \
         && echo \"$pid\"",
        Duration::from_secs(10),
    );
    assert!(output.success(), "{}", output.describe());
    let pid: libc::pid_t = output
        .stdout_str()
        .trim()
        .parse()
        .unwrap_or_else(|err| panic!("no grandchild pid ({err}): {}", output.describe()));
    let cmdline = || {
        std::fs::read(format!("/proc/{pid}/cmdline"))
            .map(|bytes| String::from_utf8_lossy(&bytes).replace('\0', " "))
    };
    assert!(
        poll_until(Duration::from_secs(5), || {
            cmdline().is_ok_and(|cmdline| cmdline.starts_with("sleep"))
        }),
        "the grandchild {pid} did not exec sleep; its command line: {:?}",
        cmdline()
    );
    pid
}

/// Whether `pid` is gone or a zombie waiting for its reaper.
fn process_dead(pid: libc::pid_t) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        Ok(stat) => stat
            .rsplit_once(") ")
            .is_some_and(|(_, rest)| rest.starts_with('Z')),
    }
}

fn process_cleanup_body() {
    let ctx = Ctx::new();
    let work = ctx.root.join("work");
    std::fs::create_dir(&work).unwrap();
    let grandchild = detached_grandchild(&ctx, &work);

    // An own process outside the test (not isolated: the real HOME, cwd
    // `/`) that names roots it does not belong to: this root with a suffix,
    // and another root.
    let other = format!("{}0 /tmp/jjh-unrelated", ctx.root.display());
    let mut command = std::process::Command::new("bash");
    command
        .arg("-c")
        .arg("while :; do sleep 1; done")
        .arg(&other)
        .current_dir("/");
    let mut unrelated =
        ManagedChild::spawn("unrelated", command, ctx.scratch_file("unrelated", "log")).unwrap();

    let report = kill_root_processes(&ctx.root);
    let grandchild_dead = poll_until(Duration::from_secs(5), || process_dead(grandchild));
    let unrelated_alive = unrelated.exited().is_none();
    if !grandchild_dead {
        // SAFETY: kill has no memory-safety preconditions.
        unsafe { libc::kill(grandchild, libc::SIGKILL) };
    }
    unrelated.kill();
    assert!(
        report.survivors.is_empty(),
        "the scan reported processes alive after SIGKILL: {:?}",
        report.survivors
    );
    assert!(
        grandchild_dead,
        "the scan left the grandchild {grandchild} whose cwd is under the root"
    );
    assert!(
        unrelated_alive,
        "the scan killed a process that only names {other:?}"
    );
    eprintln!("the scan signalled {} processes", report.killed);
}
