# Acceptance tests

End-to-end tests of the fork's `jj`, jj-daemon, jjfsd (from jj-vfs) and
jj-server, each run as a separate process, with a real FUSE mount. They are
written before the features: a test of a missing feature is **red** and fails
for a stated reason until the feature lands.

The crate is `jj-acceptance` (`publish = false`). It is a workspace member,
so `cargo test --workspace` builds it, but without the variables below every
test skips at once.

## Running

Mount tests need Linux with FUSE (`/dev/fuse` and `fusermount3`, from the
`fuse3` package). On macOS, use the Docker dev environment:

```sh
acceptance/docker/dev.sh image    # once: the Linux image
acceptance/docker/dev.sh bins     # build the five binaries from the pinned checkouts
acceptance/docker/dev.sh test     # cargo nextest run --profile acceptance -p jj-acceptance
acceptance/docker/dev.sh shell    # a shell in the same environment
```

`dev.sh` expects the pinned checkouts next to this workspace (see the top of
the script); its report lands in `target/acceptance/report.jsonl`.

In CI (`.github/workflows/acceptance.yml`), FUSE on GitHub's
`ubuntu-latest` runner needs `sudo modprobe fuse` and the `fuse3` package,
and the job deletes a `fusermount3` in `/usr/local/bin` that is not setuid
root, as it shadows the setuid one from `fuse3`. `user_allow_other` in
`/etc/fuse.conf` is not needed: jjfsd mounts without `allow_other`. The
build caches are saved only by runs on `main` (pushes; a manual run never
saves one); a pull request's run restores what `main` saved and saves
nothing. Each component's cache is keyed by its commit, so a pull request
that moves a pin, or that runs before a run on `main` has saved the
caches, rebuilds those components from scratch.

On Linux, directly:

```sh
export JJ_SERVER_BIN=... JJ_SERVER_CLI_BIN=... JJ_DAEMON_BIN=... JJFSD_BIN=... JJ_BIN=...
export JJ_VFS_REQUIRE_E2E=1                  # a missing prerequisite fails instead of skipping
export JJ_ACCEPTANCE_SMALL_FS=/mnt/small-fs  # disk_full: local/ and server/, each a small tmpfs
export JJ_ACCEPTANCE_REPORT=$PWD/report.jsonl
cargo nextest run --profile acceptance -p jj-acceptance
cargo run -p jj-acceptance --bin acceptance-report -- report.jsonl
```

Filter by backend with nextest: `-E 'test(/::local$/)'` or
`-E 'test(/::server$/)'`. `JJ_ACCEPTANCE_KEEP=1` keeps every test's temporary
root (`/tmp/jjh-XXXXXX`); a failing test always keeps it and prints its path.
It holds `logs/` (each process's log and every command's output), the backing
repository and the mount point.

## Binaries and pins

Each binary comes from an environment variable only. When one is unset, the
tests that need it skip and print how to build it.

| Variable | Binary | Build |
|---|---|---|
| `JJ_SERVER_BIN` | jj-server | `jj-vcs/jj-server` at `JJ_SERVER_REV`: `cargo build -p jj-server` → `target/debug/jj-server` |
| `JJ_SERVER_CLI_BIN` | jj-server's CLI | same checkout: `cargo build -p cli` → `target/debug/jj`; copy it to `jj-server-cli`. It is **not** the fork's `jj`. |
| `JJ_DAEMON_BIN` | jj-daemon | `pashadia/jj` at `FORK_DAEMON_REV`: `cargo build -p jj-daemon` → `target/debug/jj-daemon`. Put jj-server-daemon next to it (from the jj-server checkout: `cargo build -p jj-server-daemon`): jj-daemon starts it for server-backed workspaces, and connects to jj-server directly when it is missing. |
| `JJ_BIN` | the fork's `jj` | same checkout: `cargo build -p jj-cli --bin jj` → `target/debug/jj` |
| `JJFSD_BIN` | jjfsd | `jj-vcs/jj-vfs` at `JJ_VFS_REV`: `cargo build -p jjfsd` → `target/debug/jjfsd` |

The pins are in one `env:` block at the top of
`.github/workflows/acceptance.yml`:

* `JJ_SERVER_REV`: jj-server `main`.
* `JJ_VFS_REV`: jj-vfs `main`.
* `FORK_DAEMON_REV`: this fork's `main`. It is not necessarily this
  workspace's revision: the harness itself builds from here, the system
  under test from the pin.

To test candidate revisions without a pin bump, run the workflow by hand
(`workflow_dispatch`, for example `gh workflow run acceptance.yml --ref
<branch> -f fork_daemon_rev=<commit>`). Its inputs `fork_daemon_rev`,
`jj_vfs_rev` and `jj_server_rev` (a commit or a branch) override the pins,
and `fork_daemon_repo`, `jj_vfs_repo` and `jj_server_repo` the repositories,
for a candidate in another fork. An empty input keeps the pin. The job
summary starts with the repository and commit of each component built,
marked when it is not the pin.

Every command line the tests use is in `src/launch.rs`, marked provisional.
When jjfsd's or jj-daemon's flags change, only that file changes.

## Skip, fail, red, green

* **Skip.** A missing prerequisite (an unset variable, no `/dev/fuse`, no
  `fusermount3`, not Linux) skips the test: it passes, prints
  `SKIPPED <test>: <what is missing>` on stderr, and is reported as
  `skipped`. With `JJ_VFS_REQUIRE_E2E=1` (as in CI) it fails instead. A
  variable that names no executable file always fails.
* **Fail.** Assertions about the system under test fail with a message that
  starts with `RED:` (`check!`, `check_eq!`, `red()`). Anything else that
  fails (the fixture cannot be written, a command times out) is a harness
  error.
* **Known red.** A test of a missing feature wraps its body in
  `expect_red(reason, expected, || body)`, like git's `test_expect_failure`:
  * the body fails with a `RED:` message containing `expected`: the test
    passes, prints `KNOWN RED <test>: <message>`, and is reported as
    `known_red`;
  * the body passes: the test fails with `FIXED: <test> passes now; remove
    expect_red(...)` and is reported as `fixed`;
  * any other failure, including a `RED:` for another reason, fails the test.
  * nested, the inner `expect_red` passes a `RED:` it does not expect on to
    the outer one.

  A red test fails at the first step that needs the missing piece: the
  launch adapter reports a missing feature as `RED: not implemented: ...`,
  and the stack a mount that does not come up as `RED: mount not available:
  ...`; never a timeout or a failure to start a binary.
* **Green.** No `expect_red`: every check must hold.

To flip a test from red to green, delete its `expect_red(...)` wrapper and
keep the body. A `FIXED` failure in CI tells you which one.

Each test appends JSON lines `{test, backend, outcome, message}` to
`$JJ_ACCEPTANCE_REPORT`: `started`, then `green`, `known_red`, `fixed`,
`skipped` or `failed`. The outcome's line also lists the timings the test
recorded with `red::measure` (`measurements`: `{name, seconds,
bound_seconds}`): the snapshot latency against `saved_file_snapshot`'s 3 s
window, `head_watcher`'s follow time against its bound, the timing
preconditions of `head_watcher` and `diverged_mount::fetch_unsnapshotted`,
and `second_mount_fetch`'s time from the stat before the fetch to the one
after it against the pin's 1 s negative-entry timeout (the test's probe
checks the timeout of the jjfsd under test, so a candidate with a longer
one can pass above 100%), so that a timing creeping towards its bound
shows before it fails. `acceptance-report`
prints the outcomes and the timings (each with the share of its bound) as
Markdown tables (CI appends them to the job summary) and exits 1 on
`fixed`, `failed`, or a test that has no outcome after `started` (killed by
nextest's timeout).

## Backends

Every flow test has one body and two test functions, `<flow>::local` and
`<flow>::server`:

* `local`: jj-daemon on a local backing jj repository (`jj-daemon workspace
  add-vfs --backing`), as jj-vfs's `scripts/e2e-smoke.sh` does.
* `server`: the fixture is imported into jj-server (memory store) with
  `server import-git --create`, which creates no workspace; jj-server's
  `server clone -r main --workspace-name default` creates the workspace
  record and a local workspace whose repository stays in jj-server
  (`server-ws`), and `jj-daemon workspace add-vfs --backing server-ws`
  serves it, as in fork PR #51 (`--backing` is required there; `serve` has
  no server flag). After `add-vfs` the harness deletes everything in
  `server-ws` but `.jj`: the VFS working copy does not use the checked-out
  files, and nothing may serve them. The second mount's backing is a copy of `server-ws`'s
  `.jj`, as `server clone` refuses a workspace name that exists. #51 needs
  jj-server's `PublishOperation` with `workspace` (jj-server PR #170), so
  `JJ_SERVER_REV` moves with `FORK_DAEMON_REV`.

Both backends use repository id `fixture` and workspace name `default`.

An observer reads the backend from outside the stack: on `local`, the fork's
`jj --ignore-working-copy` in a second plain workspace of the backing
repository; on `server`, jj-server's CLI in another workspace of the
repository (`observer`, its own `server clone` at the root commit). Neither
reads the backing workspace: `add-vfs` makes its working copy jj-daemon's
own type, which neither CLI can load. Every observer read is at one
operation (`--at-op @` unless it names one), so observing writes no
operation; with several operation heads, where jj would write their merge,
the read fails as a harness error. The head operation is the operation
head `jj op log` shows, on both backends, so a check that no operation was
made sees every published operation. On `server`, jj-server's workspace
record of `default` (`GetWorkspace`) moves only with an operation that
moves `@`; `saved_file_snapshot` checks that it follows a snapshot.

A test makes jj-server unavailable in one of two ways: it pauses jj-server
with SIGSTOP and resumes it with SIGCONT (`Stack::pause_server`), which keeps
the memory store; or it stops jj-server and starts it again on the same port
(`Stack::kill`, `Stack::restart`). A memory store does not survive a restart,
so a stack started with `Stack::start_restartable` gives jj-server a SQLite
store in the temporary root (`jj-server-state/`).

## Tests

| Test | What it checks |
|---|---|
| `self_test::jj_server` | jj-server on a free port, fixture import, workspace record read back with `GetWorkspace`, files read at its commit from the server (the read fails once it is stopped), clean teardown |
| `self_test::fuse` | a trivial in-process `fuser` file system mounts, serves a file, unmounts |
| `self_test::teardown` | the local stack with jjfsd killed by SIGKILL: teardown leaves no mount |
| `self_test::teardown_after_panic` | a panic inside a local stack's scope, under `catch_unwind`, with a detached grandchild in the mount: the teardown during the unwind leaves no mount and no process of the test |
| `self_test::sweep` | the startup sweep kills the processes of a dead test's root and keeps the root, marked `kept` |
| `self_test::process_cleanup` | the process scan kills a grandchild known only by its working directory, and spares an own process that names another root |
| `rapid_saves` | after 5 s without an operation, five saves of one file within 1 s make one or two operations (jj-daemon snapshots at most every 2 s), counted by walking the op log back to the head before them, started at least 1 s (half the interval) apart, and the newest holds the fifth save's bytes; saving the same bytes again makes no operation within 5 s |
| `read_through_mount` | `ls -l`, `stat`, `cat`, `readlink` of every fixture path; owner; ENOENT, ENOTDIR, never EIO; no copy of the 10 MiB file and no Git object store on local disk outside the mount, the local backend's backing repository, jj-daemon's transaction ledgers (next to its registry), jjfsd's state and jj-server's store (on `server`, the backing and observer workspaces hold only `.jj` and are searched too) |
| `jj_server_unavailable::server` | server backend only (no local variant: the local backend has no jj-server); with the mount up, after a read of `README.md` and a `stat` of the two files below, jj-server (SQLite store) is killed: a save of `src/lib.rs` returns success and the mount serves its bytes, `README.md` still reads, `docs/guide.md` (never read) returns within jjfsd's 10 s deadline and 5 s, with an error other than ENOENT or ENOTDIR or with exactly its fixture bytes (which one is printed); at least two throttle intervals after the save, jj-server starts again on the same port and store, and within 30 s (observer failures retried) the newest working-copy commit has the saved bytes and differs from the one before the stop in that file only; the mount then serves the saved bytes and `docs/guide.md` |
| `crash_after_write_reply::{jjfsd,daemon}` | every read-back of written bytes (mount or commit) compares their SHA-256. After a quiet window, a clean `jj status`, a save of `src/lib.rs` and a SIGKILL of jjfsd (`jjfsd`) or jj-daemon (`daemon`) within 1.5 s of the start of `jj status`, so that no snapshot can see the save (else a harness error; the time to the kill is printed). `daemon`: the mount serves the bytes while jj-daemon is down; after a restart exactly one new operation holds them with only that file changed; no spurious operation after another restart. `jjfsd`: jjfsd starts, is killed again as soon as its mount shows the `.jj` marker (before any jj command there), and starts again; the mount serves the saved bytes, there is exactly one operation since the head before the save, holding them with only that file changed, and none follows; newer bytes, once snapshotted, survive another kill and restart with no new operation. jj-daemon may log no failed snapshot ("cannot snapshot workspace"); the check covers windows in which jjfsd is attached: after the save's snapshot and after the final restart in `jjfsd`, and after each restart in `daemon`. `jjfsd` is known red for the restarted mount serving the fixture's bytes: jjfsd has no write-ahead log (the red first checks that it moved the old staging files to `lost-<secs>/` in its state directory and logged "an earlier jjfsd left writes no snapshot saw", and quotes that line) |
| `crash_after_write_reply::jjfsd_sigterm` | as `jjfsd`, but jjfsd gets SIGTERM (sent within 1.5 s of the start of `jj status`, with the head checked unmoved right before it; jjfsd must log that it waits for writes "that no snapshot has seen", else a harness error): it must exit with status 0 within 20 s; after a restart the mount serves the saved bytes (SHA-256), exactly one operation since the head holds them with only that file changed, none follows in a quiet window, and a further kill and restart of jjfsd changes neither the head nor the bytes |
| `crash_after_write_reply::promoted` | `.gitignore` ignores `build/`; after `build/out.txt` is written and `.gitignore` is snapshotted, and a quiet window, the working-copy commit does not track `build/out.txt`; then, before any snapshot can see it, it is moved to `src/out.txt` and jjfsd is killed and restarted: the mount serves `src/out.txt` with its bytes (SHA-256), exactly one operation since the head adds it as the only change (`build/out.txt` in no commit), none follows, and a further kill and restart changes nothing. Known red only for `src/out.txt` missing from the restarted mount (jjfsd has no write-ahead log); any other failure, such as a snapshot that tracks `build/out.txt`, fails |
| `crash_after_write_reply::untracked` | `notes.txt` is written and snapshotted, `.gitignore` ignores it, and `jj file untrack notes.txt` in the mount succeeds and leaves it out of the working-copy commit; after a kill and restart of jjfsd the mount serves it with its bytes (SHA-256) and no operation follows in a quiet window; a second kill and restart changes neither. |
| `crash_after_write_reply::disk_full` | jjfsd's state directory (its staging files) on a small filesystem of its own, `$JJ_ACCEPTANCE_SMALL_FS/<backend>` (CI mounts a 16 MiB tmpfs at each; without the variable the test skips; one larger than 256 MiB stops the test). Within 1.5 s of the start of a clean `jj status`, before any snapshot can see them (else a harness error, with the head checked unmoved afterwards): a save of `src/lib.rs`, a fill of that filesystem, `dd ... conv=fsync` of a new file, which must fail in the write or the fsync with ENOSPC or EIO (a red check), while a 4 KiB probe shows the filesystem has no room for one more page (only that probe failing is a harness error), and the removal of that file. The mount serves the save (SHA-256); exactly one operation since the head holds it with only `src/lib.rs` changed, none follows, and a kill and restart of jjfsd on the still-full filesystem changes neither the head nor the bytes |
| `large_file_and_directory` | `stat` of the 10 MiB file gives its size; `ls -l` of the 1,000-entry directory lists exactly its entries, cold then warm; `cat` of the 10 MiB file gives its bytes, cold then warm; after jjfsd restarts, `dd` of seeded byte ranges (start, middle, end, last partial block) gives their bytes, cold then warm. Nothing fetches the file before `stat`; from before `stat` until just before the cold `cat` (both listings and 2 s) jj-daemon does not fetch it, and for the cold `cat` it fetches the file once, its size in bytes (not once per read call), as `jj-daemon debug stats` counts its reads of file content by path. The timings of the read and the listing are printed next to the proposed targets, not asserted |
| `saved_file_snapshot` | one save becomes one new operation in the backend within 3 s, changing only that file |
| `editor_saves` | an atomic save (write, fsync, rename over) of the 10 MiB file while a reader holds it open: the reader gets exactly the old bytes, no EIO, and a new open the new bytes at once; Vim's save (swap file, rename to a backup, write, delete both); an in-place save (truncate, rewrite): the backend's working-copy commit changes exactly these files, with their final bytes, and still does after a quiet window (swap and backup files may be in earlier snapshots, not in the newest), and the mount serves them |
| `file_operations_snapshot` | create a file and a nested directory with a file, delete a file and remove its emptied directory, rename a file into another directory, `chmod +x`, create a symlink, in one script within the 2 s throttle interval: at most two operations, counted after a quiet window that follows the first snapshot with every change; the newest snapshot then has the same tree, with every change (diff, types, executable bits, bytes, symlink target), and the mount shows the same; a hard link and a FIFO (standing in for a device node, which needs CAP_MKNOD), at a new and at a tracked path, fail with ENOTSUP or EPERM, never EIO, leave nothing behind, and the next snapshot still lands |
| `status_in_mount` | `jj status` right after edits lists exactly them and matches a plain checkout's output; the backend has them afterwards |
| `jj_commands_in_mount` | `jj log`, `jj describe -m`, `jj new`, `jj log` in the mount print what a plain checkout prints (ids and timestamps normalized); the backend's head is `jj new`'s operation, on top of `jj describe`'s; the mount still serves the fixture (its tree is unchanged); a later edit goes into the new commit. `server_connections` reports the server flow's connection check apart from it: after the same commands in a mount, it is known red, "not implemented: jj-server connection log", while jj-server's log names no request's peer address (jj-server records no peer per connection, so the harness cannot check that only jj-daemon connects), and fails with a harness error once the log names one |
| `second_mount_fetch` | a second jj-daemon and mount of the same workspace serve the fixture; after the first mount's edit and new file land in the backend, the second mount still serves the old bytes, and its first stat of the new file fails with ENOENT; `jj workspace fetch` there, run at once, makes it serve them (the kernel must still hold the negative entry from before the fetch at the stat right after it, else a harness error: a name no mount creates, stat'ed right before the first stat and again right after the second, must reach jjfsd as a lookup only once, by jjfsd's request log; with jjfsd's 1 s negative-entry timeout at the pin, the fetch must take less than that, on the server backend too; the test prints the time) and writes no operation; a second fetch prints "Nothing changed." |
| `conflict_in_mount` | `@` merges two commits made in the mount, with a conflict between files and one where both sides made a directory of a file: the mount shows both as files (markers, and stock jj's description); new files next to them are recorded while both conflicts and the other files stay, in the mount and in the backend; saving a resolution and replacing the described file by a directory resolve them. |
| `fetch_over_unsnapshotted_write` | after the first mount's edit lands and a further head poll interval and 1 s, the second mount, still on its older `@` (else a harness error), writes another file and fetches at once; the fetch must succeed, the second mount must serve its write and the edit, and the backend's working-copy commit must hold both within 10 s |
| `head_watcher` | a second jj-daemon at its default head poll serves the fixture's `src/lib.rs`; after a `jj status` in the first mount, which makes jj-daemon's throttle take both writes in one snapshot (the writes must end within 1 s of its start, half the throttle interval, else a harness error), the first mount edits `src/lib.rs` and creates a file; the second mount, with no jj command run in it, serves both within the poll interval and 2 s (3 s on the local backend) of the test first reading a new head, and its working copy records by then the first mount's snapshot and its `@`; only then is the snapshot checked (both files with their bytes, every operation since the head before the edit changes the working-copy tree, and there is exactly one, else a harness error); after a further snapshot interval, poll interval and 2 s, the operations since the head before the edit are still only that snapshot |
| `diverged_mount::{fetch,fetch_unsnapshotted,status,describe}` | after the first mount's edit of `src/lib.rs` lands and a further head poll interval and 1 s (`fetch_unsnapshotted`: the longer of that and its 5 s quiet window), the second mount, not fetched and still on its older `@` (else a harness error), writes other bytes to it and edits `README.md`, then waits for its snapshot and fetches (`fetch`), fetches at once (`fetch_unsnapshotted`), or runs `jj status` or `jj describe -m` at once. The snapshot and the command must not be refused; afterwards the second mount and the backend's `@` hold `README.md` with its bytes and `src/lib.rs` as a conflict between both sides' bytes (markers in the mount, a conflicted commit in jj). `src/lib.rs` must be the only conflicted path. `fetch_unsnapshotted` fetches within 1.5 s of its first write, before the second write's snapshot is due, and the fetch must return within 2 s of that write; slower, the test fails as a harness error |
| `checkout_in_mount` | the mount's changes to the fixture (a file added and one removed, a file's bytes changed, another's changed at the same size, an executable bit set, a directory removed and one added, a symlink retargeted) land as a snapshot (W1); after the kernel's cache is warmed on every path (stat, listings, bytes, targets, and ENOENT for each path the checkout will add; jjfsd's request log must show that these ENOENT lookups and a probe name stat'ed right before them reached jjfsd, and that the probe, stat'ed again right after the first lookups that follow the jj command, did not, so the kernel still held those negative entries then, else a harness error), `jj new <fixture commit>` and then `jj edit <W1>` in the mount: right after each, every path of the old and the new tree shows exactly the new tree (removed paths ENOENT, never EIO; types, sizes, executable bits, bytes, symlink targets, listings); `jj status` makes no operation and its changes block is exactly the working-copy commit's changes; a file written afterwards lands in the new working-copy commit. A handle opened with `O_APPEND` before `jj edit` and written right after it, while the kernel holds the old size, appends at the end of the new content, in the mount and in the snapshot |
| `build_out_of_snapshots` | `.gitignore` ignores `target/` and is committed; a simulated `cargo build` in the mount creates `target/` as cargo does (a `targetXXXXXX` directory with `CACHEDIR.TAG`, renamed to `target`; a `jj status` runs right before, and the rename must end within 1 s of its start, else a harness error), writes nested directories of small files, an executable and a mode-600 file with a set mtime, then rebuilds (a file deleted and written again, one rewritten in place, one renamed over another). After each step `jj status` is clean and no snapshot since `.gitignore`'s commit holds a path under `target/` (a snapshot holding the temporary directory is a harness error). Every `target/` path's type and mode, and every file's mtime and SHA-256, are unchanged right after `jj new` and after an edit of a tracked file and `jj edit` back, and after a restart of jjfsd, with `jj status` clean after each and no `lost-*` entry after the restart (the recorded state is first checked to have exactly the build's paths and file contents, plus the modes of the executable and the mode-600 file and the latter's mtime, and the edit must be listed); `rm -rf target` leaves it clean (an edit of a tracked file is then listed, and gone once undone), and after a further restart of jjfsd its state directory holds no `lost-*` entry and its `overlay/data` no file, the mount shows no `target`, and `jj status` is clean. |
| `build_out_of_snapshots::keeps_writing` | after the same `.gitignore` commit and creation of `target/`, a build writes under `target/` for at least 10 s, in steps 200 ms apart: each step creates a file, every third step deletes the previous step's file, one file is renamed over `libapp.rmeta` (existing from the second step on) and one into a new directory, and one file stays open the whole time with each line appended in two halves a step apart. `jj status` runs in the mount at the first step and then at least 3 s apart (jj-daemon's 2 s snapshot interval and 1 s, so a background snapshot falls due in each gap), at least 3 times (the build keeps writing until they have run). Right before and after each `jj status`, and 3 s after the build, the head operation is the one from before the build (one before a `jj status` is a background snapshot) and `jj status` lists no change; afterwards no snapshot since `.gitignore`'s commit holds a path under `target/`, and `target/` holds exactly the files the build left, with their bytes (SHA-256). |
| `daemon_unavailable::not_running` | with jj-daemon stopped, `jj status` in a jj-daemon workspace prints the "jj-daemon is not running" error, creates nothing, and does not fall back to stock jj |
| `unsupported_commands_in_mount` | `jj diff`, `show`, `squash`, `split`, `undo`, `abandon`, `restore`, `rebase -d @-`, `bookmark list`, `git fetch` and `git push` in the mount (jj-daemon does not run them at the pin; the test prints the commands it runs) each exit non-zero within 20 s, print nothing on stdout and at most three lines on stderr saying the command is not supported in jj-daemon workspaces yet, with no panic and no gRPC or internal error text; they write no operation and keep the working-copy commit; the mount still serves the fixture and `jj status` still works |
| `file_identity_in_mount` | the inode number (by `lstat` and by the parent's listing), mtime, size and mode of files of each kind, directories and the mount's root, recorded before a save of `src/lib.rs`, its background snapshot, `jj new` and `jj describe -m`, and again after them: inode numbers and modes unchanged everywhere, mtime and size unchanged but for the saved file (new mtime, the saved size); a handle on `docs/guide.md` opened for appending before the save then appends, and the next snapshot, in `jj new`'s change, holds the appended bytes; no system call fails or hangs |
| `workspace_versions` | one jj-daemon serves three workspaces of one repository (`Stack::add_workspace`): A commits V1 (adds `ver/same.txt`, a 1 MiB `ver/big.bin`, `ver/grow.txt` and `ver/only-v1.txt`) and V2 (`same.txt` and `big.bin` with other bytes of the same length, `grow.txt` longer, `only-v1.txt` deleted) and stays at V2; B is moved to V1 with `jj new`, C stays at the fixture commit. Each check reads every path of `ver/` in the three mounts (one thread per mount) and lists `ver/`: each mount shows its own commit's bytes and names (ENOENT where absent); twice before any move. B holds `same.txt` and `big.bin` open, read whole after `POSIX_FADV_DONTNEED` (B's jjfsd log must show the reads, else a harness error), while it moves to V2 and back to V1 with `jj new`; after each move B's `@-` is the commit, new opens in B show the new commit and A and C are unchanged, and again after the handles close. Last, C moves to V1 and shows it. At the current pins jjfsd keeps a whole copy of each held file. A jjfsd with the content-cache work keeps a window, and above 512 KiB reads through a descriptor of jj-daemon's copy only when jj-daemon hands one over (the fork's descriptor handoff, at `FORK_DAEMON_REV`), else through the window; both pins past that work make the descriptor path possible, not certain: if the handoff fails, jjfsd falls back to `ReadFile` and the window and the test still passes |

The fixture (`src/fixture.rs`) has regular files, an executable, symlinks, an
empty file, nested directories, a 10 MiB file of seeded pseudo-random bytes,
and a directory of 1,000 entries; its manifest (path, kind, mode, size,
SHA-256) is computed in code, and the 10 MiB file's SHA-256 is pinned.

Teardown runs on drop, also after a panic: stop jjfsd, `fusermount3 -u`, then
`-uz`, stop jj-daemon and jj-server, kill whatever of the test is left, and
fail the test if `/proc/self/mountinfo` still lists
a mount under it or cannot be read. Every child the harness starts runs in
its own process group, has a hard timeout or is stopped at teardown, and its
group is killed when it ends. On Linux every direct child also gets SIGKILL
when the test process dies (`PR_SET_PDEATHSIG`); its own children do not.
"Whatever of the test is left" is found in `/proc`: processes of this user
whose working directory is under the root, whose environment has
`HOME=<root>/home` (every child inherits it), or whose arguments name the
root as a whole path; never another user's, the test process or its
ancestors.

A test killed by nextest's timeout runs no teardown. Each root records its
test's pid in `owner.pid`; every test process, at its start, sweeps every
`/tmp/jjh-*` root of this user whose owner is gone: it kills what is left of
that test, lazily unmounts (`fusermount3 -uz`) everything under it, and
marks the root `kept`. In a root already marked `kept` it kills only
processes with `HOME=<root>/home`, so a shell or `less` reading its logs
survives. Teardown fails if a process of the test survives SIGKILL. Nothing is deleted, so the logs stay; CI uploads
`/tmp/jjh-*/logs` when the job fails. CI's cleanup step unmounts and kills
after the last test.
