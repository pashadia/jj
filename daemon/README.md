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

### A repository in jj-server

The backing workspace can keep its repository in [jj-server](https://github.com/jj-vcs/jj-server): its commits, operations and operation heads are then on the server, and its `.jj/repo` holds only the server's address and the repository id. Make it with jj-server's CLI (jj-server's `jj`, built with `cargo build -p cli` in the jj-server repository), then register it as usual:

```sh
jj-server --store-type memory --port 8080 &        # or a real deployment
# jj-server's jj:
jj server init --server http://127.0.0.1:8080 --create --name demo --workspace-name ws1 backing
# This repository's jj-daemon:
jj-daemon workspace add client --backing backing --repository-id "$(sed -n 's/^repo_id = "\(.*\)"/\1/p' backing/.jj/repo/store/config.toml)" --workspace-name ws1
(cd client && jj new && jj describe -m "stored in jj-server")
```

`jj server init` prints the repository id; `jj server clone --server URL REPO_ID DIR` makes a backing workspace of an existing repository, with a new workspace name. jj-daemon recognises such a backing workspace by its stores (type `jj_server`) and loads it with jj-server's store factories (`src/server.rs`). It loads jj-server's working copy type as jj's local working copy, which jj-server's wraps: jj-server's own would write the workspace's record whenever a checkout finishes. `add-vfs` works on such a backing workspace too.

jj-server also keeps a record per workspace: the operation its `@` was last set at, and its tree. Several machines may serve the same workspace; jj-daemon is the only writer of the record. A machine whose working copy is behind isn't refused: its commands load the latest operation from jj-server and build on it.

An operation that moves the workspace's `@` (in the working copy, or only in the view, as with `--ignore-working-copy`) is published together with the record's move, in one jj-server transaction (`PublishOperation` with `workspace`): both happen or neither, so no crash or lost connection leaves the record naming an unpublished operation. The record moves with compare-and-swap from the operation it is at, which must be the new operation's own or one of its ancestors (at most 10,000 operations back). jj-daemon checks that before anything changes (in a VFS workspace, before jjfsd checks the new tree out), and jj-server checks it again in the publishing transaction. Otherwise another client moved the record to an operation this command didn't build on. The operation is then not published, and the command fails with `WORKSPACE_MOVED_ON_SERVER` ("Workspace ws1 moved on jj-server to an operation this command didn't start from; nothing was changed", with the hint to run the command again once the other change is published). Nothing on the server changes: the operation and its commits are stored but unreachable. A command with `--at-operation` that moves `@` builds on an older operation, so it is refused if the record moved since.

Each call to jj-server has a 30 s deadline; after it, the outcome is unknown, and publishing again is safe. If another machine moves the record during a VFS snapshot, at the check (before jjfsd checks anything out) or between the check and the publish (after jjfsd has already checked the new tree out and retired the writes), the snapshot loads the new head, records the same writes again on it as any snapshot does (see "Writes on a moved `@`" below) and publishes that; the writes are never dropped. jjfsd checks the writes' tree out only once, keeping later writes: each redo replaces the pending checkout's operation with its own, as jjfsd serves the same tree for both, and once one is published the mount follows `@` with a strict checkout. A snapshot makes at most 5 attempts in all, counting the first, also with the local stores (`VFS_HEAD_MOVED`, below); after the last one it fails, and if jjfsd had checked the tree out, the pending checkout stays for the next snapshot or attach. A lost checkout answer is settled by jjfsd's next attach, which publishes the operation the same way. If the record moved meanwhile, a snapshot's writes that went into `@` are merged three ways into the commit a snapshot would choose: `@` if it descends from the writes' change, else that change (another machine moved `@` elsewhere, as with `jj edit`), with the notice that says where they went. Other snapshots (writes in another commit, or a merge with the head) are merged with the head as operations; another machine's move of `@` (`jj new`, `jj edit`) stands then, with the same notice, and this merge may leave a divergent change. Either merge names the pending operation in its metadata, so that settling the same record again, after jj-daemon stopped between publishing the merge and recording it in the working copy, merges nothing twice. A command whose publish was refused is never published later: the mount follows `@`. Any other jj-server error leaves the pending checkout for a later attempt, as publishing again is safe.

With the local stores, two jj-daemons whose backing workspaces share a repository (two mounts of one workspace) publish a VFS snapshot only if it builds on every operation head. Otherwise the other mount published first (`VFS_HEAD_MOVED`), and the snapshot records its writes again on the new head, merged three ways into its `@`, as for a moved record in jj-server: both mounts' writes end up in one `@`, not in divergent commits. The same goes for a snapshot whose checkout jjfsd applied but whose operation wasn't published (the checkout's answer was lost, or other mounts kept publishing): when the next snapshot or attach settles it, its writes are merged into the current `@` if another jj process or mount published meanwhile. A command's own operation is still published next to a concurrent one, as in stock jj, and the next command merges the two (which can leave `@` divergent).

jj-server's client library keeps small files, symlinks, trees, commits, views and operations in jj-daemon's memory and sends them to the server only when something needs them there, such as a publish. In a VFS workspace, jjfsd retires a snapshot's writes when it checks out the new tree, which happens before the publish. So before every checkout of an operation that isn't published yet (a snapshot's, its redo's after a moved record, or a command's), jj-daemon first sends the client library's staged writes to jj-server, then reads the new working-copy commit and the operation back from jj-server itself: a flush that reports success may still have lost them, if another flush of the same repository's writes in the process was refused for good. If either step fails, the snapshot or command fails with `WRITES_NOT_ON_SERVER` before jjfsd changes anything: jjfsd keeps the writes, and the next snapshot records them. So a jj-daemon that stops between the checkout and the publish loses nothing: the next attach publishes the operation, whose objects are on the server. A snapshot without writes that only brings the mount to `@` checks out a published operation's tree, and sends nothing first.

jj-server needs `PublishOperation` with `workspace` (jj-server's `docs/decisions/oplog-reconciliation.md`); an older server ignores the field, and jj-daemon then fails the command, as the record didn't move.

Known gap:
- `jj server clone` refuses an existing workspace name, so a second machine serving the same workspace needs a copy of the first one's backing workspace for now.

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
- **Registry:** `$XDG_STATE_HOME/jj-daemon/workspaces.toml`, or `~/.local/state/jj-daemon/workspaces.toml`. A repository id or workspace name must be non-empty and hold no `/` (jjfsd's `--workspace <repository_id>/<workspace_name>` would be ambiguous), be neither `.` nor `..` (jjfsd keeps state in a directory named after them), and hold no control character, line or paragraph separator, or bidirectional control; `kind` is `"local"` (the default) or `"vfs"`. `workspace add` and `add-vfs` refuse what the registry can't hold. An invalid entry, written by hand or by an older jj-daemon, is refused alone, together with any valid entry of the same name, and logged once; the other workspaces are still served, and a new workspace may not take its name or directories.
- **Transaction ledger:** `$XDG_STATE_HOME/jj-daemon/transactions`, or `~/.local/state/jj-daemon/transactions`. With `--registry`, next to the registry and named after it: `serve --registry dir/registry.toml` keeps its records in `dir/registry.toml.transactions` (renaming a registry starts an empty ledger, so move both). jj-daemon refuses a ledger path that is a symlink or another user's directory. So two jj-daemons of one user, each with its own `--socket` and `--registry`, run side by side; only one jj-daemon may use a ledger, and only one may serve on a socket (it holds a lock on `<socket>.lock`, so a second one on the same socket refuses to start whatever its registry). Earlier versions kept the records in the default ledger also with `--registry`; at its first start after the upgrade, such a jj-daemon copies the default ledger's records of the workspaces in its registry into its own ledger, so that a command re-sent across that restart still finds its record. It leaves the others, and the originals, where they are. Records are kept for seven days. A re-sent transaction relies on its record, so the ledger must survive restarts: with a wiped ledger, a command re-sent after a broken connection could run twice.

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

jj-daemon also serves `jjfsd.v1alpha` (crate `jjfsd-proto` from [jj-vfs](https://github.com/jj-vcs/jj-vfs), pinned to a revision in the root `Cargo.toml`) on the same socket, for jjfsd, the FUSE daemon that serves a workspace as a mount. jjfsd is given the socket with `--daemon-socket` and serves it as the mount's `.jj/daemon.sock`, so jj and jjfsd always reach the same jj-daemon.

A VFS workspace is registered with `jj-daemon workspace add-vfs`. Its registry entry has `kind = "vfs"` and `client_root` = the mount; nothing is written into the mount, whose `.jj` jjfsd serves. It refuses a mount that is the backing workspace, is inside it or holds it, one that is inside or holds another registered workspace's backing workspace or directory, and one that isn't empty (one with a `.jj` included); a missing mount is created. It prints the jjfsd command that serves the workspace, with jj-daemon's default socket. `--backing` names the local jj workspace jj-daemon runs the commands in; it is required: the backing workspace may keep its repository in jj-server (see "A repository in jj-server"). Only VFS workspaces are listed to and served for jjfsd.

Snapshot entries are validated: before it applies any entry, jj-daemon checks all of them and fails the snapshot with `VFS_INVALID_SNAPSHOT` (naming the path) if one is bad: a path with a `.git` or `.jj` component at any depth (jj never records those), a path or symlink target containing NUL, an entry with no kind, a `file_id` or `tree_id` whose length isn't the store's, an id that doesn't exist in the store, or an id of the wrong kind (a tree where a file is named, or the reverse). Nothing is recorded then, and jjfsd keeps its writes.

- `VfsControl`: jjfsd opens one `Control` stream per workspace and attaches it with `ControlAttach`; a later attach replaces an earlier one. jj-daemon sends one request at a time.
- Snapshots: `add-vfs` turns the backing workspace's working copy into a VFS working copy (type `jj_vfs`, state in `.jj/working_copy/vfs_state.toml`): it records the tree jjfsd serves, and the files on the backing workspace's disk are no longer used. A snapshot sends `SnapshotRequest`, applies the changed entries to the recorded tree (in order: deletes are recursive, an entry replaces whatever is at its path, a `Tree` entry is a moved subtree), writes the "snapshot working copy" commit and operation, sends `CheckoutRequest(new tree, keep_entries_after_gen = snapshot_gen)` so that jjfsd retires what the snapshot saw, and only then publishes. If jjfsd isn't attached or fails, the command fails.
  - Following `@`: every snapshot (a command's or a background one) also brings the working copy and jjfsd's view to `@` at head. The view lagging is not an error. A pending checkout is first settled from the snapshot's `base_root_tree_id`, as on attach. Then, with no changed entries: if jjfsd's base isn't `@`'s tree, jj-daemon records a pending checkout and sends a strict `CheckoutRequest(@'s tree)`, as fetch does; the working copy then records `@` (commit, tree and head operation). If jjfsd refuses it as `DIRTY` (a write since the snapshot), the follow is skipped and the next snapshot merges the write, made on the tree jjfsd still serves, into `@` (see below): kept on top of `@`'s tree, it would replace `@`'s version of the file with no conflict. Nothing else is written.
  - Writes on a moved `@`: changed entries are recorded against the tree they were written on and merged into the current `@`, never refused. The base is the tree whose flattened form is the snapshot's `base_root_tree_id`, with its commit C: the working copy's tree and commit, or else `@`'s at head. jj-daemon applies the entries to that tree (C's tree, unless earlier writes were merged into a moved `@`: then the tree those writes were made on, with them). If C's change has exactly one visible commit S at head (C itself, or another mount's rewrite of it), it merges the writes into a target commit T with the three-way merge of T's tree, the base tree, and the base tree with the writes, and rebases descendants. T is `@` if `@` is S or descends from it (another mount ran `jj commit` or `jj new`: S stays as it is); otherwise T is S (another mount moved `@` elsewhere, and as in stock jj the writes stay in their change: the command gets a notice, also logged, naming the commit that got them). An immutable T other than `@` is never rewritten: the writes go into a new commit on top of T. `@` itself is rewritten even if it is immutable, as stock jj's snapshot does. If jj-daemon can't tell whether such a T is immutable (configuration that doesn't load, an `immutable_heads()` that doesn't resolve), it logs that and treats T as immutable; this never applies to `@`. All of this is one "snapshot working copy" operation on top of the head. A file changed on both sides becomes a jj conflict in the target, which every mount serves with markers (in `@` when the target is `@`). If C's change has no single visible commit (C was abandoned, or its change is divergent), the writes are recorded as a rewrite of C in an operation on top of the working copy's operation, which jj-daemon merges with the head (writing the merge, "reconcile divergent operations"); if the head's `@` is a rewrite of C or the empty commit jj puts in place of an abandoned `@` (new, on C's parents, without a description, and only if C wasn't empty and undescribed: `jj new` abandons such a C too, and that move stands), the merge keeps the rewrite as the workspace's `@`, so the mount keeps serving the writes. The fallback never rewrites an immutable C either (a new `@` goes on top of it). It can leave a divergent change, and is meant to become a merge too. Otherwise another mount moved `@` on purpose (`jj new` or `jj edit`, which abandon an empty `@`): the merge keeps that `@`, and the writes stay in C's change, with the notice. Either way, jj-daemon then checks out the tree the writes were made on with the writes (W), keeping the writes made after the snapshot (`keep_entries_after_gen = snapshot_gen`): that retires the snapshot's writes and changes no file. It then publishes, and records W with `@` at the published operation. When `@`'s tree isn't W (the writes were merged into a moved `@`, or went elsewhere), the mount then follows `@` with a strict checkout, which jjfsd refuses while it has writes since the snapshot; those writes were made on W, and the next snapshot merges them into `@` three ways, with W as the base. So a write made while a snapshot is recorded (such as `sed -i`'s rename of its temporary file over the file) never lands on top of `@`'s version of its file, where it would silently undo the other side's change. The written paths a notice names are those whose content the writes change: a file created and removed again before the snapshot (`sed -i`'s temporary file) isn't named. The notice that writes went into another commit than `@`, or that merging them made conflicts in `@`, is a warning, which `--quiet` keeps; a background snapshot (or jjfsd's attach) keeps its notices for the workspace's next command, including `jj workspace fetch`, and its warnings say they happened before that command. A notice is kept again if the command fails, and a warning that `@` has new conflicts is dropped once `@` has none. Writes on any other base that is a tree in the store (a tree jj-daemon checked out earlier and lost track of, say) are applied to that tree and merged into `@` three ways, with that tree as the base and `@`'s tree and the tree with the writes as the sides; from there they are recorded as writes on `@`, with a warning that they were on a tree jj-daemon hadn't checked out there (and that `@` now has conflicts, if the merge made any: these are jj conflicts, nothing is lost). Writes on a tree the store doesn't have fail with `VFS_UNKNOWN_BASE`, which names the written paths (at most 20); jjfsd isn't asked to retire them, so the next snapshot reports them again. Only a checkout from jj-daemon retires jjfsd's writes, and a restored file stays a write, so undoing the writes in the mount doesn't help; the hint says what does: copy the files out, stop jjfsd and start it again (it starts on `@`, and moves the old writes' bytes to a `lost-*` folder in its state directory), and copy them back.
  - The working copy records the working-copy commit too (`commit_id` in `vfs_state.toml`). After a command publishes, it records the new `@` without jj-lib's `ConcurrentCheckout` check: the command lock serialises everything that moves it, and jjfsd already serves the new `@`.
  - A changed `File` entry at a conflicted path resolves the conflict: the file jjfsd serves there holds conflict markers, and whatever jjfsd uploads, markers included, becomes the resolved content. Conflicted paths that no entry touches stay conflicted.
  - Lost answers: before it sends a `CheckoutRequest`, jj-daemon records the checkout as pending in `vfs_state.toml` (the operation to publish and the root jjfsd then serves). If the answer is lost (the stream breaks, jjfsd doesn't answer in time, or answers with the wrong message), the command fails, jj-daemon drops the stream, and the operation stays unpublished. When jjfsd attaches again, jj-daemon compares the root it serves: the pending root means the checkout was applied, and the operation is published; the working copy's root means it wasn't, and the record is dropped. With any other root (a restarted jjfsd serves `@`'s at head), a pending snapshot whose operation isn't published is merged into the current `@` as for a moved record in jj-server (jjfsd may have retired its writes before it restarted), and any other pending record is dropped. Then `@`'s root at head resets the working copy to `@` (after such a merge: to that tree, with the new `@`, so that writes made on it are merged into `@` three ways). Any other root is accepted: the view is only behind, and a snapshot right after the attach brings it to `@`. A dropped record's operation id is logged: if jjfsd reported writes in that snapshot and then restarted, those writes are only in that unpublished operation, and `jj op show`/`jj op restore` can recover them by hand. With the local stores, an error publishing the operation of a checkout jjfsd applied leaves the record, and the snapshot or attach fails with it until a later one publishes it: jjfsd has retired those writes, so the operation holds the only record of them. If the operation can't be read any more (`jj op abandon`, `jj util gc`), its writes, which are in the tree jjfsd serves, are recorded again in `@` (merged three ways if `@` moved), with a notice. jjfsd must not apply a `CheckoutRequest` from its old stream after it attaches again (jjfsd's client voids requests in flight on a broken stream).
  - `jj workspace update-stale` is refused as unnecessary: a jj-daemon workspace is never stale, as every command follows `@`.
- Commands in a VFS workspace run in the order of "Life of a Command" in jj-vfs's design document (jj-vfs PR #83), under a per-workspace command lock held from the snapshot to the publish: snapshot as above (commit, then checkout, then publish), run the command, write its operation, and if the tree of the new `@` differs from the one jjfsd serves, send a strict `CheckoutRequest` (no `keep_entries_after_gen`) before publishing. If jjfsd still holds changes the snapshot didn't see, it refuses, and the command fails with "files changed during the command; retry" without publishing. If the answer to that checkout is lost, the operation stays unpublished, the result is "unresolved" (it may or may not have been applied), and the next attach of jjfsd settles it as for a snapshot. `--at-operation` and `--ignore-working-copy` neither snapshot nor check out.
- Snapshots on `WorkspaceDirty`: when jjfsd reports that a workspace has changes, jj-daemon snapshots it at once if the workspace's last snapshot (a command's or another one of these) started at least 2 s ago, and otherwise at the 2 s mark. Reports meanwhile make one snapshot, so continuous writes make about one "snapshot working copy" operation every 2 s. A failed snapshot is retried with a delay that starts at 1 s and doubles up to 30 s, timed from the failed attempt's start; since every attempt counts toward the 2 s interval, the first retry comes 2 s after the failed attempt's start, then 2 s, 4 s, 8 s and so on, until one succeeds. While a retry is pending, a `WorkspaceDirty` waits for the retry, which covers it: jjfsd sends one after each snapshot walk or upload it fails, so letting it cut the backoff short would repeat a failing snapshot every 2 s. A follow (see the head watcher below) snapshots 2 s after the failed attempt's start instead of waiting for the backoff. Two kinds of failure aren't retried, because jjfsd will send `WorkspaceDirty` again: when no jjfsd is attached any more (jjfsd sends it again after it attaches, if it holds changes), and when jjfsd's writes can't be recorded as they are (`VFS_UNKNOWN_BASE`, `VFS_INVALID_SNAPSHOT`: the snapshot walk has started, so jjfsd reports the next write). In both cases the next `WorkspaceDirty` tries again. Every other failure is retried, including those before a `SnapshotRequest` reaches jjfsd (such as `VFS_NOT_SERVED`), since jjfsd sends no `WorkspaceDirty` for new writes until a snapshot walk starts. jj-daemon logs each failure with its reason once, not on every retry, and logs when snapshots work again. A snapshot task that panics is logged and replaced by one that snapshots 2 s later. These snapshots take the command lock, so they never run during a command, and they use the configuration of the latest jj command's environment (or jj-daemon's own before the first one).
- The head watcher: while jjfsd is attached to a workspace, jj-daemon polls the repository's operation heads, then the operation the working copy records (from `vfs_state.toml`, which is replaced atomically), without loading the repository or taking any lock, so a slow operation-heads store never holds up a command. It polls every second on a local repository and every 5 s with any other operation-heads store (jj-server's reconciles the heads on each read); `jj-daemon serve --head-poll-interval SECONDS` sets another interval (at least 0.1 s), and `0` turns the watcher off. When the heads are not just the working copy's operation (another machine, another mount of the workspace or another workspace published something) and differ from the heads it last acted on, it wakes the workspace's snapshot task as `WorkspaceDirty` does, but without waiting for the 2 s mark (which only batches the mount's own writes), so an idle mount follows `@` within one poll interval and a read of the heads, also right after a snapshot; a `WorkspaceDirty` waiting for the 2 s mark meanwhile is covered by that snapshot. While a failed snapshot's retry is pending, a follow waits for the 2 s mark after the failed attempt's start, but not for the backoff (a `WorkspaceDirty` waits for the retry, see above); a follow also waits while a command runs. The watcher acts at most once per new set of heads, so follows make at most one snapshot per poll interval; that rate is reached when two mounts of the workspace are both written to, as each follow snapshot publishes writes that wake the other mount's watcher. Writes no snapshot has seen are merged into the moved `@` (see above). The mount's own snapshots and commands move the working copy to the head they publish, so they nearly never wake it (a poll between a snapshot's publish and the working copy recording it costs one snapshot that changes nothing); heads it already acted on don't either, so an idle mount never loops. A poll that fails, or doesn't return within 5 s, is retried after 2 s, 4 s and so on, at most 30 s apart, and no poll starts while one that timed out still runs. The watcher ends when jjfsd detaches or attaches again, or when jj-daemon stops, without waiting for a poll in flight, and the `jj-daemon serve` process waits at most 2 s for blocking work when it exits. A subscription from jj-server should replace the polling.
- Fetch (`jj workspace fetch`, `WorkspaceService.FetchWorkspace`, VFS workspaces only): another machine that mounts the same workspace may move its head; the head watcher follows it within seconds, and fetch does it at once. Fetch takes the command lock (waiting at most 30 s, else `VFS_BUSY`) and:
  - asks a head source for the latest operation (`HeadSource` in `src/vfs/fetch.rs`: the backing repository's operation heads for now, jj-server's `GetWorkspace` later). Several operation heads are merged into one, as any command does, which writes that merge operation;
  - stops if the working copy is at that operation and no checkout is pending ("Nothing changed."), without asking jjfsd for anything;
  - loads the head: the local operation heads, merged with the source's operation unless it is one of them or behind them (a head that doesn't descend from the working copy's operation is merged like any concurrent operation, which writes and publishes the merge);
  - snapshots the mount to that head as a command does: a pending checkout is settled from the snapshot's base, writes no snapshot has seen are merged into the current `@` (see above), and `@`'s tree is checked out (with `keep_entries_after_gen` after merging writes; otherwise strictly, and a write since the snapshot fails the fetch with `VFS_FILES_CHANGED`, to be merged by the next snapshot). Fetch never refuses because of writes it has seen;
  - fails with `NO_WORKING_COPY` if the workspace has no `@` there, and warns if `@` is divergent.

  Without an attached jjfsd, fetch only records a head whose `@` has the tree the working copy records; otherwise, or with a pending checkout, it fails with `VFS_NOT_ATTACHED`, and jjfsd's next attach brings the mount to `@`. If jjfsd's answer is lost (`VFS_CHECKOUT_UNCERTAIN`), jjfsd's next attach settles it as for a snapshot.

- Publishing: every operation becomes an operation head of the backing repository in `publish::publish_operation`. In a backing workspace in jj-server, a snapshot checks the workspace's record before jjfsd checks the new tree out, and publishes together with the record's move (see "A repository in jj-server").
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
| `src/server.rs` | Backing workspaces in jj-server: store factories, and the compare-and-swap of a workspace's record (`Claim`) |
| `src/ledger.rs` | Transaction outcomes by `transaction_id`, for exactly-once execution and GetTransaction |
| `src/registry.rs` | `WorkspaceRef` → backing workspace and client root |
| `src/workspace_add.rs` | `jj-daemon workspace add` |
| `src/vfs/` | The `jjfsd.v1alpha` services for jjfsd: `objects.rs` (`VfsObjects`), `control.rs` (`VfsControl`), `working_copy.rs` (the VFS working copy), `flow.rs` (snapshots), `fetch.rs` (`WorkspaceService`: fetch), `throttle.rs` (snapshots on `WorkspaceDirty`), `heads.rs` (the head watcher), `flatten.rs` (conflict-free trees) |
| `src/stats.rs` | The counters and `DebugService` (`jj-daemon debug stats`) |
| `src/error.rs` | Errors as `google.rpc.Status` with `ErrorInfo` |

On the client side, the client library is in `cli-lib/` and jj's path in a jj-daemon workspace is in `cli/src/daemon_client/`.

## Where a Commit Cloud backend plugs in

jj-daemon serves a backing jj workspace whose repository is local or in jj-server. Moving further to the server touches these places; the gRPC interface and the CLI stay as they are.

1. **Stores:** `WorkspaceCache::get` in `src/engine.rs` loads the workspace with `default_workspace_loader_factory()` (which reads the backing `.jj`), and jj's and jj-server's store and working-copy factories (`src/server.rs`). The cache is keyed by repository id and workspace name; an entry is reloaded if the backing workspace is re-created (device and inode of a local `.jj/repo`) or points at another jj-server repository.
2. **Publishing:** `publish::publish` and `publish::publish_operation`. jj-lib adds the operation as a new head, also in jj-server, and every successful publish is `ACCEPTED`. A workspace's `@` is guarded by `server::Claim`, the compare-and-swap of its record in jj-server.
3. **Workspaces:** `src/registry.rs`, if workspaces come from the server instead of a local file.
4. **Transaction outcomes:** `src/ledger.rs`, if outcomes must outlive the machine.
5. **Working copy and repository config:** `update_working_copy` in `src/engine.rs` checks out the new commit on local disk after a transaction, and `src/invocation.rs` reads the repository's config from the backing `.jj/repo`. Both assume a local backing workspace.

## Tests

```sh
cargo test -p jj-daemon -p jj-cli-lib -p jj-daemon-api   # unit tests
cargo test -p jj-cli --test runner test_daemon            # contract and detection tests
JJ_SERVER_BIN=.../jj-server JJ_SERVER_JJ=.../jj \
  cargo test -p jj-cli --test runner test_daemon_server -- --ignored   # with jj-server
```

The contract tests (`cli/tests/test_daemon_contract.rs`) run each command in two identical test environments, through jj-daemon in one and as stock jj in the other. stdout, stderr and the exit code must match byte for byte. jj-daemon runs in the test process.

## Known gaps

- Time zone: jj-daemon renders local times in its own time zone, not the client's. The contract tests show UTC.
- Unix only.
- `RepositoryService` is in the interface but jj-daemon doesn't implement it.
- No `jj-daemon workspace remove`: adding a workspace with the same name again fails with "already registered". To start over, pass a fresh `--registry PATH` to both `serve` and `workspace add`, or delete the entry from `workspaces.toml`.
- Exactly-once execution has no test that drops the connection in the middle of a transaction. That needs jj-daemon in a separate process.
