# jj-daemon

jj-daemon runs jj commands for jj-daemon workspaces. In such a workspace, `jj` parses the command line and sends jj-daemon typed requests (`jj.daemon.v1alpha`, in `daemon-api/`) over a Unix socket. jj-daemon runs jj-lib and renders the output with jj-cli's templater, so the output matches stock jj byte for byte. Everywhere else, `jj` behaves as stock jj.

One jj-daemon per user serves all of the user's workspaces. `jj` never starts it; running it is deployment's job.

The interface is `daemon-api/src/protos/jj/daemon/v1alpha/daemon.proto`.

## Try it

The quickest way is `bin/jj-daemon-demo` in [gcs-jj-infra](https://github.com/pashadia/gcs-jj-infra) (a private repository: ask for access). It fetches and builds this repository, then runs the guided Demo 2 (`bin/jj-daemon-demo`) or opens a shell with two clients to try jj in (`bin/jj-daemon-demo playground`). What the demo shows is in its `docs/demo-2-jj-daemon.md`.

By hand:

```sh
cargo build -p jj-cli -p jj-daemon          # target/debug/jj and target/debug/jj-daemon
export PATH="$PWD/target/debug:$PATH"

jj git init --no-colocate backing           # the repository jj-daemon serves
jj-daemon serve &                           # listens on the default socket
jj-daemon workspace add client --backing backing
(cd client && jj log)                       # runs through jj-daemon
```

`jj-daemon workspace add` creates the client's `.jj`:

| Entry | Purpose |
|---|---|
| `working_copy/type` = `jj_daemon` | Marks the directory as a jj-daemon workspace |
| `working_copy/workspace` | The workspace's identity: TOML with `repository_id` and `workspace_name` |
| `daemon.sock` | A link to jj-daemon's socket |
| `repo/store/type` = `jj_daemon` | Makes stock jj stop with "doesn't support this type of repo" |

`workspace add` also records the workspace in jj-daemon's registry.

The backing repository must not be colocated with Git (`--no-colocate`). jj-daemon doesn't export Git HEAD, so a colocated repository would drift from stock jj.

### Two clients of one repository

Each client needs a jj workspace of its own on jj-daemon's side, as each stock jj workspace has its own `@`:

```sh
(cd backing && jj workspace add --name b ../backing-b)
jj-daemon workspace add client-b --backing backing-b --repository-id backing --workspace-name b
```

A change made in `client-b` shows up in `client`'s `jj log`, and the other way round.

## Commands

| Command | What it does |
|---|---|
| `jj-daemon serve [--socket PATH] [--registry PATH]` | Serve requests in the foreground until interrupted |
| `jj-daemon workspace add DEST --backing DIR [--repository-id ID] [--workspace-name NAME] [--socket PATH] [--registry PATH]` | Create a jj-daemon workspace |
| `jj-daemon workspace add-vfs --repository-id ID --workspace-name NAME --mount DIR [--backing DIR] [--registry PATH]` | Register a workspace that jjfsd serves on the mount `DIR` (see "The VFS protocol") |
| `jj-daemon socket-path` | Print the default socket |
| `jj-daemon debug stats [--socket PATH]` | Print a running jj-daemon's counters as JSON (see "Counters") |

Defaults:
- **Socket:** `$XDG_RUNTIME_DIR/jj-daemon/daemon.sock`, or `/tmp/jj-daemon-<uid>/daemon.sock`, in a directory with mode 0700. jj-daemon creates a missing socket directory (also with `--socket`) with mode 0700, and refuses an existing one that group or others can access. Both sides check the peer's UID.
- **Registry:** `$XDG_STATE_HOME/jj-daemon/workspaces.toml`, or `~/.local/state/jj-daemon/workspaces.toml`.
- **Transaction ledger:** `$XDG_STATE_HOME/jj-daemon/transactions`, or `~/.local/state/jj-daemon/transactions`. With `--registry`, next to the registry and named after it: `serve --registry dir/registry.toml` keeps its records in `dir/registry.transactions`. So two jj-daemons of one user, each with its own `--socket` and `--registry`, run side by side; only one jj-daemon may use a ledger. Earlier versions kept the records in the default ledger also with `--registry`; after the upgrade, such a jj-daemon starts with an empty ledger next to its registry and warns once, at its first start, if the default ledger has records. It leaves them there (they may belong to a jj-daemon without `--registry`), so a command re-sent across that restart could run twice: stop clients before upgrading, or move the records by hand while no jj-daemon runs. Records are kept for seven days. A re-sent transaction relies on its record, so the ledger must survive restarts: with a wiped ledger, a command re-sent after a broken connection could run twice.

## What runs through jj-daemon

Supported:
- `jj log` (without paths or `-p`), `jj status`, `jj op log`, `jj file show` (without `-T`);
- `jj new` (without `-A`/`-B`, with `templates.new_description`), `jj edit`, `jj describe -m`, and `jj describe` with the editor;
- `jj commit -m` and `jj commit` with the editor, with `templates.commit_trailers` (also for `jj describe` and `jj new -m`) and `experimental-advance-branches`. Not yet: paths (a partial commit), `-i`/`--interactive`, `--tool`, and `--editor` together with `-m`. In a VFS workspace the new `@` has the committed tree, so jjfsd needs no checkout, and a write made during the command stays in jjfsd for the next snapshot, which puts it in the new `@`;
- `jj version` (jj's version, then jj-daemon's) and `jj --version`, also with jj-daemon down.
- `jj workspace fetch`, in VFS workspaces only (see "The VFS protocol"). Stock jj has no such command. Of the global flags it honours `-R`/`--repository` (which workspace) and `--quiet`, ignores `--color`, `--no-pager` and `--debug`, and refuses the rest. It resolves no configuration, so `ui.quiet = true` in a config file is ignored. Neither `jj help workspace fetch` nor `jj workspace --help` lists it, and it is recognised only as the literal words `workspace fetch`: an alias for `workspace` doesn't reach it.

After upgrading, restart jj-daemon together with the client: the protocol (`v1alpha`) grows without a version bump. For example, `jj new A B` sends its parents as an ordered `Revsets` list, which a jj-daemon older than the client rejects with "revision set required".

Other commands fail with "not supported in jj-daemon workspaces yet". They never fall back to stock jj.

jj-daemon never scans the client's directory, and `jj workspace update-stale` is refused as unnecessary (a jj-daemon workspace is never stale). In a workspace made with `workspace add` (Demo 2), the directory holds only `.jj` and there are no snapshots. In a VFS workspace (Demo 3), jjfsd reports the writes in the mount when jj-daemon asks for a snapshot (see "The VFS protocol").

## The VFS protocol (Demo 3)

jj-daemon also serves `jjfsd.v1alpha` (crate `jjfsd-proto` from [jj-vfs](https://github.com/jj-vcs/jj-vfs), pinned to a revision in the root `Cargo.toml`) on the same socket, for jjfsd, the FUSE daemon that serves a workspace as a mount. jjfsd finds the socket through the mount's `.jj/daemon.sock`, so jj and jjfsd always reach the same jj-daemon.

A VFS workspace is registered with `jj-daemon workspace add-vfs`. Its registry entry has `kind = "vfs"` and `client_root` = the mount; nothing is written into the mount, whose `.jj` jjfsd serves. `--backing` names the local jj workspace jj-daemon runs the commands in; it is required until jj-daemon loads workspaces from jj-server. Only VFS workspaces are listed to and served for jjfsd.

Snapshot entries are validated: before it applies any entry, jj-daemon checks all of them and fails the snapshot with `VFS_INVALID_SNAPSHOT` (naming the path) if one is bad: a path with a `.git` or `.jj` component at any depth (jj never records those), a path or symlink target containing NUL, an entry with no kind, a `file_id` or `tree_id` whose length isn't the store's, an id that doesn't exist in the store, or an id of the wrong kind (a tree where a file is named, or the reverse). Nothing is recorded then, and jjfsd keeps its writes.

- `VfsControl`: jjfsd opens one `Control` stream per workspace and attaches it with `ControlAttach`; a later attach replaces an earlier one. jj-daemon sends one request at a time.
- Snapshots: `add-vfs` turns the backing workspace's working copy into a VFS working copy (type `jj_vfs`, state in `.jj/working_copy/vfs_state.toml`): it records the tree jjfsd serves, and the files on the backing workspace's disk are no longer used. A snapshot sends `SnapshotRequest`, applies the changed entries to the recorded tree (in order: deletes are recursive, an entry replaces whatever is at its path, a `Tree` entry is a moved subtree), writes the "snapshot working copy" commit and operation, sends `CheckoutRequest(new tree, keep_entries_after_gen = snapshot_gen)` so that jjfsd retires what the snapshot saw, and only then publishes. If jjfsd isn't attached or fails, the command fails.
  - Following `@`: every snapshot (a command's or a background one) also brings the working copy and jjfsd's view to `@` at head. The view lagging is not an error. A pending checkout is first settled from the snapshot's `base_root_tree_id`, as on attach. Then, with no changed entries: if jjfsd's base isn't `@`'s tree, jj-daemon records a pending checkout and sends `CheckoutRequest(@'s tree, keep_entries_after_gen = snapshot_gen)`, so writes made after the snapshot survive; the working copy then records `@` (commit, tree and head operation). Nothing else is written.
  - Writes on a moved `@`: changed entries are recorded against the tree they were written on and merged into the current `@`, never refused. The base is the commit C whose flattened tree is the snapshot's `base_root_tree_id`: the working copy's commit, or else `@`'s at head. jj-daemon applies the entries to C's tree. If C's change has exactly one visible commit S at head (C itself, or another mount's rewrite of it), it merges the writes into a target commit T with the three-way merge of T's tree, C's tree as the base, and C's tree with the writes, and rebases descendants. T is `@` if `@` is S or descends from it (another mount ran `jj commit` or `jj new`: S stays as it is); otherwise T is S (another mount moved `@` elsewhere, and as in stock jj the writes stay in their change: the command gets a notice, also logged, naming the commit that got them). An immutable T other than `@` is never rewritten: the writes go into a new commit on top of T. `@` itself is rewritten even if it is immutable, as stock jj's snapshot does. If jj-daemon can't tell whether such a T is immutable (configuration that doesn't load, an `immutable_heads()` that doesn't resolve), it logs that and treats T as immutable; this never applies to `@`. All of this is one "snapshot working copy" operation on top of the head. A file changed on both sides becomes a jj conflict in the target, which every mount serves with markers (in `@` when the target is `@`). If C's change has no single visible commit (C was abandoned, or its change is divergent), the writes are recorded as a rewrite of C in an operation on top of the working copy's operation, which jj-daemon merges with the head (writing the merge, "reconcile divergent operations"); the merge keeps the rewrite as the workspace's `@`, so the mount keeps serving the writes. The fallback never rewrites an immutable C either (a new `@` goes on top of it). It can leave a divergent change, and is meant to become a merge too. Either way, jj-daemon then checks `@`'s tree out with `keep_entries_after_gen = snapshot_gen`, publishes, and records `@` at the published operation. Writes on any other base fail with `VFS_UNKNOWN_BASE`, which names the written paths (at most 20); jjfsd isn't asked to retire them, so the next snapshot reports them again.
  - The working copy records the working-copy commit too (`commit_id` in `vfs_state.toml`). After a command publishes, it records the new `@` without jj-lib's `ConcurrentCheckout` check: the command lock serialises everything that moves it, and jjfsd already serves the new `@`.
  - A changed `File` entry at a conflicted path resolves the conflict: the file jjfsd serves there holds conflict markers, and whatever jjfsd uploads, markers included, becomes the resolved content. Conflicted paths that no entry touches stay conflicted.
  - Lost answers: before it sends a `CheckoutRequest`, jj-daemon records the checkout as pending in `vfs_state.toml` (the operation to publish and the root jjfsd then serves). If the answer is lost (the stream breaks, jjfsd doesn't answer in time, or answers with the wrong message), the command fails, jj-daemon drops the stream, and the operation stays unpublished. When jjfsd attaches again, jj-daemon compares the root it serves: the pending root means the checkout was applied, and the operation is published (if that fails, the record is dropped and logged, and the working copy records the pending tree at its old operation and commit, so that jjfsd never serves a tree the working copy doesn't know. For a snapshot's record, the snapshot then records what that tree adds to the commit as the mount's writes, merged into `@` like any writes on an older base. For a command's record (`command_base = true` in `vfs_state.toml`), the command didn't take effect: the tree is only the base of writes made on it, so the snapshot records just those writes, moved onto the commit's tree (`@` keeps its files), and the mount follows `@`; a working copy that names no commit measures writes from its own tree); the working copy's root means it wasn't, and the record is dropped; an unpublished snapshot's operation is superseded instead of published as it is, since jjfsd may have lost its writes (it restarted) or may still hold them, perhaps changed since: the working copy keeps those writes as unrecorded writes, and the snapshot right after the attach records them with the mount's, except on the paths the mount reports again, whose newer writes win; `@`'s root at head (a restarted jjfsd) resets the working copy to `@` and drops the record. Any other root is accepted (and a pending record dropped): the view is only behind, and a snapshot right after the attach brings it to `@`. A dropped record's operation id is logged: if jjfsd reported writes in that snapshot and then restarted (and served any other root), those writes are only in that unpublished operation, and `jj op show`/`jj op restore` can recover them by hand. jjfsd must not apply a `CheckoutRequest` from its old stream after it attaches again (jjfsd's client voids requests in flight on a broken stream).
  - `jj workspace update-stale` is refused as unnecessary: a jj-daemon workspace is never stale, as every command follows `@`.
- Commands in a VFS workspace run in the order of "Life of a Command" in jj-vfs's design document (jj-vfs PR #83), under a per-workspace command lock held from the snapshot to the publish: snapshot as above (commit, then checkout, then publish), run the command, write its operation, and if the tree of the new `@` differs from the one jjfsd serves, send a strict `CheckoutRequest` (no `keep_entries_after_gen`) before publishing. If jjfsd still holds changes the snapshot didn't see, it refuses. jj-daemon then snapshots the mount again and, if that snapshot leaves the head where the command started (the writes changed nothing: a file saved unchanged, a temporary file created and deleted), sends the strict checkout once more. Writes that the snapshot records are published as a snapshot of their own, and the command's `@` doesn't have them, so it isn't checked out. If the checkout still fails, or isn't retried, the command fails with "files changed during the command; retry" without publishing, with the snapshot's notices and a hint: after a second refusal, that something keeps writing to the mount (an IDE's indexer, `cargo watch`, a build), which can make every command that changes the files fail until it is paused or its output moves out of the mount; after a moved head, that the repository changed (the mount's writes were recorded, or another workspace or machine published) and the command must run again. If the answer to that checkout is lost, the operation stays unpublished, the result is "unresolved" (it may or may not have been applied), and the next attach of jjfsd settles it as for a snapshot. The pending record names its kind (`pending_kind`, `command` or `snapshot`), so that a dropped record is logged as what it was: a command's operation only holds what the command would have done.
  - Publish failures after the checkout: if publishing the command's operation fails after jjfsd checked its `@` out, jj-daemon looks at the operation heads. If the operation is a head or an ancestor of one, the command was applied: the working copy records its `@`, and the result is "succeeded with errors". Otherwise jj-daemon sends a strict `CheckoutRequest` back to the tree the working copy records and forgets the record: the command failed and changed nothing, and its error says so. If jj-daemon can't tell, or jjfsd refuses that checkout (a write came in meanwhile) or its answer is lost, the record stays and the result is "unresolved": the next snapshot or attach settles it from the tree jjfsd then serves, which publishes the operation if that is its tree.
  - When jjfsd refuses a checkout and forgetting the pending record fails too, the command fails with jjfsd's refusal; the failure to forget is logged, and the next snapshot or attach drops the record. `--at-operation` and `--ignore-working-copy` neither snapshot nor check out.
- Snapshots on `WorkspaceDirty`: when jjfsd reports that a workspace has changes, jj-daemon snapshots it at once if the workspace's last snapshot (a command's or another one of these) started at least 2 s ago, and otherwise at the 2 s mark. Reports meanwhile make one snapshot. A failed snapshot is retried 1 s, 2 s, 4 s and so on after the failed one started, at most 30 s apart, until one succeeds. These snapshots take the command lock, so they never run during a command, and they use the configuration of the latest jj command's environment (or jj-daemon's own before the first one).
- The head watcher: while jjfsd is attached to a workspace, jj-daemon polls the repository's operation heads, then the operation the working copy records (from `vfs_state.toml`, which is replaced atomically), without loading the repository or taking any lock, so a slow operation-heads store never holds up a command. It polls every second on a local repository and every 5 s with any other operation-heads store (jj-server's reconciles the heads on each read); `jj-daemon serve --head-poll-interval SECONDS` sets another interval (at least 0.1 s), and `0` turns the watcher off. When the heads are not just the working copy's operation (another machine, another mount of the workspace or another workspace published something) and differ from the heads it last acted on, it wakes the workspace's snapshot task as `WorkspaceDirty` does, but without waiting for the 2 s mark (which only batches the mount's own writes), so an idle mount follows `@` within one poll interval and a read of the heads, also right after a snapshot; a `WorkspaceDirty` waiting for the 2 s mark meanwhile is covered by that snapshot. A follow still waits while a failed snapshot's retry backs off (up to 30 s) and while a command runs. The watcher acts at most once per new set of heads, so follows make at most one snapshot per poll interval; that rate is reached when two mounts of the workspace are both written to, as each follow snapshot publishes writes that wake the other mount's watcher. Writes no snapshot has seen are merged into the moved `@` (see above). The mount's own snapshots and commands move the working copy to the head they publish, so they nearly never wake it (a poll between a snapshot's publish and the working copy recording it costs one snapshot that changes nothing); heads it already acted on don't either, so an idle mount never loops. A poll that fails, or doesn't return within 5 s, is retried after 2 s, 4 s and so on, at most 30 s apart, and no poll starts while one that timed out still runs. The watcher ends when jjfsd detaches or attaches again, or when jj-daemon stops, without waiting for a poll in flight, and the `jj-daemon serve` process waits at most 2 s for blocking work when it exits. A subscription from jj-server should replace the polling.
- Fetch (`jj workspace fetch`, `WorkspaceService.FetchWorkspace`, VFS workspaces only): another machine that mounts the same workspace may move its head; the head watcher follows it within seconds, and fetch does it at once. Fetch takes the command lock (waiting at most 30 s, else `VFS_BUSY`) and:
  - asks a head source for the latest operation (`HeadSource` in `src/vfs/fetch.rs`: the backing repository's operation heads for now, jj-server's `GetWorkspace` later). Several operation heads are merged into one, as any command does, which writes that merge operation;
  - stops if the working copy is at that operation and no checkout is pending ("Nothing changed."), without asking jjfsd for anything;
  - loads the head: the local operation heads, merged with the source's operation unless it is one of them or behind them (a head that doesn't descend from the working copy's operation is merged like any concurrent operation, which writes and publishes the merge);
  - snapshots the mount to that head as a command does: a pending checkout is settled from the snapshot's base, writes no snapshot has seen are merged into the current `@` (see above), and `@`'s tree is checked out with `keep_entries_after_gen`. Fetch never refuses because of writes in the mount;
  - fails with `NO_WORKING_COPY` if the workspace has no `@` there, and warns if `@` is divergent.

  Without an attached jjfsd, fetch only records a head whose `@` has the tree the working copy records; otherwise, or with a pending checkout, it fails with `VFS_NOT_ATTACHED`, and jjfsd's next attach brings the mount to `@`. If jjfsd's answer is lost (`VFS_CHECKOUT_UNCERTAIN`), jjfsd's next attach settles it as for a snapshot.

- Publishing is local for now: every operation becomes an operation head of the backing repository in `publish::publish_operation`, the one place where jj-server's compare-and-swap publish goes.
- `VfsObjects`: `ListWorkspaces` gives each workspace's working-copy commit tree at head; `ReadTree`, `StatFile`, `ReadFile`, `WriteFile`, `ReadSymlink` and `WriteSymlink` read and write the workspace's store. A conflicted tree is flattened first: conflicted files become plain files with conflict markers, so jjfsd never sees a conflict. `ReadTree` gives symlink targets of at most 4096 bytes, and on the Git backend every file's size, read from the object's header without reading the file; `StatFile` gets a size the same way. `ReadTree` stops these lookups after 1.5 s per tree, and leaves them to `StatFile` and `ReadSymlink` for the remaining entries. Other backends store no sizes: there `ReadTree` gives a size only once `StatFile` or `WriteFile` has seen the file, and `StatFile` reads the file once. No call takes the workspace lock, so jjfsd can call them while jj-daemon waits for jjfsd.

## Counters

jj-daemon counts, from its start and never reset, the file content it reads from the backend for jjfsd and the `VfsObjects` requests that reach it. A test reads the counters, does something in the mount (`cat`, `dd` ranges, `stat`, `ls -l`), reads them again and asserts on the difference: for example that reading a 10 MiB file fetched it about once, and that `stat` fetched nothing.

`jj-daemon debug stats [--socket PATH]` asks the jj-daemon on the socket (default as for `serve`; like jj, it refuses a jj-daemon of another user) and prints one line of JSON. After `cat dir/big` of a 10 MiB file, with jj-daemon started just before:

```json
{"capped":false,"fetches":{"dir/big":{"bytes":10485760,"count":1}},"fetches_other":{"bytes":0,"count":0},"vfs_requests":{"hello":1,"list_workspaces":1,"read_file":1,"read_symlink":0,"read_tree":2,"stat_file":0,"write_file":0,"write_symlink":0}}
```

jjfsd sends one whole-file `ReadFile` when a file is opened and serves the reads of the open file from that, so a sequential read of any length is one `read_file` request and one fetch.

- `fetches`: reads of file content from the backend's store (the local backing repository today), by repo path, over all workspaces. `count` is one per read that opened the file in the store:
  - a `ReadFile`, also a ranged one;
  - a `StatFile` on a backend without sizes, which reads the file once to learn its size (never on the Git backend, which takes sizes from object headers);
  - in a snapshot, on a backend without sizes, the check that a file jjfsd uploaded exists, which opens it (`bytes` 0); and a file saved at a conflicted path, which is read again to parse its conflict markers.

  `bytes` is what jj-daemon read from the store's reader: for a ranged `ReadFile`, its offset plus its length (the bytes before the offset are read and skipped). The backend may load more than that: the Git backend loads a whole blob to open it. `ReadTree`, `StatFile` on the Git backend, `ReadSymlink` and `WriteFile` fetch nothing. Not counted: the reads jj-lib makes to materialise a conflict (to serve it flattened, or to parse a saved file against its sides).
- `fetches_other` and `capped`: at most 10,000 paths are counted one by one. Once that many are listed, `capped` is true and reads of paths not listed go to `fetches_other`. **A path missing from `fetches` means it wasn't read only while `capped` is false**: a test must also check that `fetches_other` didn't change (or start a fresh jj-daemon).
- `vfs_requests`: `VfsObjects` requests by method, failed ones included. Every method is listed. jj-vfs has no `Lookup` request: a lookup in the mount becomes `read_tree`, `stat_file` or `read_symlink`, or nothing if jjfsd has the answer cached.

The counters are atomic and always on. The request is `GetStats` of `jj.daemon.debug.v1alpha.DebugService` (`daemon-api/src/protos/jj/daemon/debug/v1alpha/debug.proto`), served on jj-daemon's socket. It is a diagnostic outside the `jj.daemon.v1alpha` contract and may change without notice. In jj-daemon's unit tests, `daemon.stats.snapshot()` gives the same counters.

## Code map

| File | Contents |
|---|---|
| `src/lib.rs` | `serve()`: the gRPC server on the socket |
| `src/main.rs` | The command line |
| `src/service.rs` | The gRPC services: CheckCompatibility, GetDaemonStatus, DrainDaemon, ResolveInvocation, RunQuery, ExecuteTransaction (`execute`), GetTransaction, CancelTransaction |
| `src/invocation.rs` | ResolveInvocation: registry lookup, the user's config from the request's environment, alias expansion, mapping the client's cwd into the backing workspace |
| `src/engine.rs` | Loading the workspace and the repository (`WorkspaceCache`), revset evaluation, working-copy update after a transaction |
| `src/query.rs` | Rendering with jj-cli's templater: log, status, op log, file show, reports |
| `src/publish.rs` | Publishing a transaction's operation; every successful publish is `ACCEPTED` |
| `src/ledger.rs` | Transaction outcomes by `transaction_id`, for exactly-once execution and GetTransaction |
| `src/registry.rs` | `WorkspaceRef` → backing workspace and client root |
| `src/workspace_add.rs` | `jj-daemon workspace add` |
| `src/vfs/` | The `jjfsd.v1alpha` services for jjfsd: `objects.rs` (`VfsObjects`), `control.rs` (`VfsControl`), `working_copy.rs` (the VFS working copy), `flow.rs` (snapshots), `fetch.rs` (`WorkspaceService`: fetch), `throttle.rs` (snapshots on `WorkspaceDirty`), `heads.rs` (the head watcher), `flatten.rs` (conflict-free trees) |
| `src/stats.rs` | The counters and `DebugService` (`jj-daemon debug stats`) |
| `src/error.rs` | Errors as `google.rpc.Status` with `ErrorInfo` |

On the client side, the client library is in `cli-lib/` and jj's path in a jj-daemon workspace is in `cli/src/daemon_client/`.

## Where a Commit Cloud backend plugs in

Today jj-daemon serves a local jj workspace. Replacing that touches these places; the gRPC interface and the CLI stay as they are.

1. **Stores:** `WorkspaceCache::get` in `src/engine.rs` loads the workspace with `default_workspace_loader_factory()` (which reads a local `.jj/repo`), `default_backend_factories()` and `default_working_copy_factories()`. Pass the Commit Cloud store factories there. The cache key (`load_fingerprint`, `repo_identity`) is built from the device and inode of the local `.jj` and `.jj/repo`, and needs another identity.
2. **Publishing:** the body of `publish::publish` (see its TODO). Replace it so that it stores the operation as a new head and reports `ACCEPTED`, even if another client published meanwhile. Publishing merges nothing: the next command merges the heads, as in stock jj. Keep the signature and the `Published` fields. Once the store factories are swapped, the current body (`tx.commit()`) may already do this.
3. **Workspaces:** `src/registry.rs`, if workspaces come from the server instead of a local file.
4. **Transaction outcomes:** `src/ledger.rs`, if outcomes must outlive the machine.
5. **Working copy and repository config:** `update_working_copy` in `src/engine.rs` checks out the new commit on local disk after a transaction, and `src/invocation.rs` reads the repository's config from the backing `.jj/repo`. Both assume a local backing workspace.

## Tests

```sh
cargo test -p jj-daemon -p jj-cli-lib -p jj-daemon-api   # unit tests
cargo test -p jj-cli --test runner test_daemon            # contract and detection tests
```

The contract tests (`cli/tests/test_daemon_contract.rs`) run each command in two identical test environments, through jj-daemon in one and as stock jj in the other. stdout, stderr and the exit code must match byte for byte. jj-daemon runs in the test process.

## Known gaps

- Time zone: jj-daemon renders local times in its own time zone, not the client's. The contract tests show UTC.
- Unix only.
- `RepositoryService` is in the interface but jj-daemon doesn't implement it.
- No `jj-daemon workspace remove`: adding a workspace with the same name again fails with "already registered". To start over, pass a fresh `--registry PATH` to both `serve` and `workspace add`, or delete the entry from `workspaces.toml`.
- Exactly-once execution has no test that drops the connection in the middle of a transaction. That needs jj-daemon in a separate process.
