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

//! The transaction ledger: the outcome of every transaction, by the
//! `transaction_id` the client chose. A begin with a `transaction_id` that
//! jj-daemon already knows never runs the transaction again; it answers with
//! what is known instead. A client whose connection dropped asks what
//! happened with `GetTransaction`.
//!
//! Records are files, one per transaction, so they survive a jj-daemon
//! restart. A transaction is recorded as running before it starts and with
//! its result when it ends. A record still marked running after a restart
//! means jj-daemon stopped in the middle: whether the operation was
//! published can't be established, so the transaction is `UNRESOLVED`.
//!
//! The records live in jj-daemon's per-user state directory, in
//! `$XDG_STATE_HOME/jj-daemon/transactions`, or
//! `~/.local/state/jj-daemon/transactions` without `XDG_STATE_HOME`. That
//! directory is on disk, so records survive a logout and a reboot, not only
//! a restart of jj-daemon. They don't live with the socket: the runtime
//! directory that holds it is usually a tmpfs cleared at logout. If outcomes
//! must outlive the machine, this module is where they move to the server.
//!
//! One jj-daemon at a time uses a records directory: it holds an exclusive
//! lock on the file `lock` in it, and a second jj-daemon refuses to start.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::io::Write as _;
use std::os::unix::fs::DirBuilderExt as _;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;
use std::time::SystemTime;

use jj_daemon_api::v1alpha;
use jj_lib::hex_util;
use prost::Message as _;
use toml_edit::DocumentMut;

use crate::error::DaemonError;
use crate::registry;

/// How long records are kept.
const RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The directory records live in by default: `transactions` in jj-daemon's
/// per-user state directory.
pub fn default_dir() -> PathBuf {
    registry::state_dir().join("transactions")
}

/// The directory records live in for a jj-daemon that serves the workspaces
/// of `registry`: `transactions` in jj-daemon's per-user state directory
/// for the default registry, and otherwise next to the registry, named
/// after it (`registry.toml` keeps its records in
/// `registry.toml.transactions`).
/// So jj-daemons with registries of their own keep records of their own,
/// also with their registries in one directory.
pub fn dir_for_registry(registry: &Path) -> PathBuf {
    dir_for_registry_in(
        registry,
        &registry::default_path(),
        &default_dir(),
        "transactions",
    )
}

/// The content cache's directory for a jj-daemon that serves the workspaces
/// of `registry`, as [`dir_for_registry`] places the records: `content-cache`
/// in the state directory for the default registry, else next to the
/// registry (`registry.toml.content-cache`).
pub(crate) fn content_cache_dir_for_registry(registry: &Path) -> PathBuf {
    const NAME: &str = "content-cache";
    dir_for_registry_in(
        registry,
        &registry::default_path(),
        &registry::state_dir().join(NAME),
        NAME,
    )
}

/// The directory `name` for `registry`, with the given default registry and
/// directory: `default` for the default registry, else `<registry>.<name>`.
/// The registries are compared as the files they name (see [`canonical`]).
fn dir_for_registry_in(
    registry: &Path,
    default_registry: &Path,
    default: &Path,
    name: &str,
) -> PathBuf {
    if canonical(registry) == canonical(default_registry) {
        default.to_owned()
    } else {
        // Appended, so that no registry name gives the registry itself.
        let mut file_name = registry.file_name().unwrap_or_default().to_owned();
        file_name.push(".");
        file_name.push(name);
        registry.with_file_name(file_name)
    }
}

/// `path` with links and `..` resolved: of the file, or if it doesn't
/// exist (yet), of its directory. As is if neither exists.
fn canonical(path: &Path) -> PathBuf {
    if let Ok(path) = fs::canonicalize(path) {
        return path;
    }
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return path.to_owned();
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    fs::canonicalize(parent).map_or_else(|_| path.to_owned(), |parent| parent.join(name))
}

/// Marks a records directory whose jj-daemon carried over the default
/// directory's records (or, in an earlier version, warned about them).
const CARRIED_OVER_FILES: [&str; 2] = ["carried-over", "warned-records-left-behind"];

/// At the first start of a jj-daemon that keeps its records in `dir`, not
/// the default directory (see [`dir_for_registry`]): copies there the
/// default directory's records of the workspaces in `registry`. That is
/// the case after `--registry` was added to a jj-daemon that ran without it
/// (where earlier versions also kept the records with `--registry`): a
/// command re-sent across that restart then still finds its record. Records
/// of other workspaces may belong to a jj-daemon that serves the default
/// registry, and are left alone; so are the originals. Transaction ids are
/// random, so a copy never answers for another transaction.
///
/// Returns the default directory and how many records were copied, if
/// any. Once per `dir`: it marks `dir`, and does nothing if `dir` has
/// records of its own.
///
/// # Errors
///
/// `dir` can't be created, written or marked.
pub fn carry_over(dir: &Path, registry: &Path) -> io::Result<Option<(PathBuf, usize)>> {
    carry_over_from(&default_dir(), dir, registry)
}

/// [`carry_over`] from the records directory `default`.
fn carry_over_from(
    default: &Path,
    dir: &Path,
    registry: &Path,
) -> io::Result<Option<(PathBuf, usize)>> {
    if canonical(dir) == canonical(default)
        || CARRIED_OVER_FILES
            .iter()
            .any(|marker| dir.join(marker).exists())
    {
        return Ok(None);
    }
    let records = |dir: &Path| -> Vec<PathBuf> {
        fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .map(|entry| entry.path())
                    .filter(|path| path.extension().is_some_and(|ext| ext == "toml"))
                    .collect()
            })
            .unwrap_or_default()
    };
    create_dir(dir)?;
    // Before anything is read from it or written to it.
    check_own_dir(dir)?;
    let mut copied = 0;
    if records(dir).is_empty() {
        // A registry that can't be read: nothing is known to be its own.
        let entries = registry::load(registry).unwrap_or_default();
        for record in records(default) {
            let ours = match read(&record) {
                Ok(Lookup::Unresolved(workspace) | Lookup::Done(workspace, _)) => {
                    entries.iter().any(|entry| entry.matches(&workspace))
                }
                _ => false,
            };
            let Some(name) = record.file_name() else {
                continue;
            };
            if ours && !dir.join(name).exists() {
                fs::copy(&record, dir.join(name))?;
                copied += 1;
            }
        }
    }
    fs::write(dir.join(CARRIED_OVER_FILES[0]), "")?;
    Ok((copied > 0).then(|| (default.to_owned(), copied)))
}

/// [`default_dir`] for the given `XDG_STATE_HOME` and home directory.
#[cfg(test)]
pub fn default_dir_for(
    xdg_state_home: Option<std::ffi::OsString>,
    home: Option<PathBuf>,
) -> PathBuf {
    registry::state_dir_for(xdg_state_home, home).join("transactions")
}

/// What the ledger knows about a transaction.
#[derive(Debug, PartialEq)]
pub enum Lookup {
    /// No record: jj-daemon never got the transaction, or its record was
    /// removed after the retention period.
    Unknown,
    /// Running now, in this workspace.
    Running(v1alpha::WorkspaceRef),
    /// Started before jj-daemon stopped; its effects are unknown.
    Unresolved(v1alpha::WorkspaceRef),
    /// Finished with this result.
    Done(v1alpha::WorkspaceRef, Box<v1alpha::TransactionResult>),
}

/// The file in the records directory that a jj-daemon holds an exclusive lock
/// on for as long as it uses the directory.
const LOCK_FILE: &str = "lock";

/// The ledger.
pub struct Ledger {
    dir: PathBuf,
    /// The lock file, locked: no other jj-daemon uses `dir` while this
    /// ledger exists. The lock goes with the file when the ledger is
    /// dropped, or when the process ends.
    _lock: fs::File,
    state: Mutex<State>,
    /// Runs once in the middle of the next [`Self::lookup`], between its
    /// steps.
    #[cfg(test)]
    pause_lookup: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs once at the start of the next [`Self::finish`], before the
    /// result is written.
    #[cfg(test)]
    pub(crate) pause_finish: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// What the ledger holds in memory.
#[derive(Default)]
struct State {
    /// Transactions running in this jj-daemon, with their workspaces.
    running: HashMap<String, v1alpha::WorkspaceRef>,
    /// Transactions that finished in this jj-daemon but whose record couldn't
    /// be written: their results, so that this jj-daemon still answers with
    /// them.
    unrecorded: HashMap<String, (v1alpha::WorkspaceRef, v1alpha::TransactionResult)>,
    /// Running transactions whose outcome was settled before they finished
    /// (see [`Ledger::settle`]): the results that replace an unresolved one.
    settled: HashMap<String, v1alpha::TransactionResult>,
}

impl State {
    fn get(&self, id: &str) -> Option<Lookup> {
        if let Some(workspace) = self.running.get(id) {
            return Some(Lookup::Running(workspace.clone()));
        }
        let (workspace, result) = self.unrecorded.get(id)?;
        Some(Lookup::Done(workspace.clone(), Box::new(result.clone())))
    }
}

impl Ledger {
    /// A ledger whose records live in `dir`. Records of finished
    /// transactions older than the retention period are removed. A record
    /// still marked running is kept whatever its age: it is the only trace
    /// that the transaction may have been applied.
    ///
    /// # Errors
    ///
    /// Another jj-daemon uses `dir` (it holds the lock on its lock file), or
    /// the directory or its lock file can't be created.
    pub fn new(dir: PathBuf) -> io::Result<Self> {
        // Two jj-daemons sharing the records would each read the other's
        // running transactions as interrupted: only one may use them.
        let lock = lock(&dir)?;
        if let Ok(entries) = fs::read_dir(&dir) {
            let now = SystemTime::now();
            for entry in entries.flatten() {
                let expired = entry
                    .metadata()
                    .and_then(|metadata| metadata.modified())
                    .is_ok_and(|modified| {
                        now.duration_since(modified).unwrap_or_default() > RETENTION
                    });
                if !expired {
                    continue;
                }
                let path = entry.path();
                let removable = if path.extension().is_some_and(|ext| ext == "toml") {
                    matches!(read(&path), Ok(Lookup::Done(..)))
                } else {
                    // A temporary file left by an interrupted write.
                    path.to_str()
                        .is_some_and(|path| path.ends_with(".toml.tmp"))
                };
                if removable {
                    fs::remove_file(&path).ok();
                }
            }
        }
        Ok(Self {
            dir,
            _lock: lock,
            state: Mutex::new(State::default()),
            #[cfg(test)]
            pause_lookup: Mutex::new(None),
            #[cfg(test)]
            pause_finish: Mutex::new(None),
        })
    }

    /// Starts `id` in `workspace`, unless the ledger knows it already: then
    /// returns what it knows, and the caller must not run it.
    pub fn begin(
        &self,
        id: &str,
        workspace: &v1alpha::WorkspaceRef,
    ) -> Result<Lookup, DaemonError> {
        let path = self.path(id)?;
        let mut state = self.state.lock().expect("ledger lock");
        if let Some(known) = state.get(id) {
            return Ok(known);
        }
        let known = read(&path)?;
        if known != Lookup::Unknown {
            return Ok(known);
        }
        if let Err(err) = write(&path, workspace, None) {
            // The error may come after the rename, from the directory sync:
            // a record left behind would read as UNRESOLVED although the
            // transaction never ran. There was no record before this begin.
            fs::remove_file(&path).ok();
            return Err(err);
        }
        state.running.insert(id.to_owned(), workspace.clone());
        Ok(Lookup::Unknown)
    }

    /// Records the result of `id`, which [`Self::begin`] started, and returns
    /// the result to report, with the error if the record couldn't be
    /// written.
    ///
    /// A record that can't be written doesn't fail the transaction: the
    /// result is kept in memory, so that this jj-daemon still answers with
    /// it, and if the transaction published an operation, it is reported as
    /// `SUCCEEDED_WITH_ERRORS` with a warning that the record is not durable.
    pub fn finish(
        &self,
        id: &str,
        workspace: &v1alpha::WorkspaceRef,
        result: v1alpha::TransactionResult,
    ) -> (v1alpha::TransactionResult, Result<(), DaemonError>) {
        #[cfg(test)]
        {
            let pause = self.pause_finish.lock().unwrap().take();
            if let Some(pause) = pause {
                pause();
            }
        }
        let path = match self.path(id) {
            Ok(path) => path,
            Err(err) => return (result, Err(err)),
        };
        let mut state = self.state.lock().expect("ledger lock");
        let settled = state.settled.remove(id);
        let result = match settled {
            Some(settled) if is_unresolved(&result) => settled,
            _ => result,
        };
        let written = write(&path, workspace, Some(&result));
        state.running.remove(id);
        match written {
            Ok(()) => (result, Ok(())),
            Err(err) => {
                let result = not_durable(result, &err);
                state
                    .unrecorded
                    .insert(id.to_owned(), (workspace.clone(), result.clone()));
                (result, Err(err))
            }
        }
    }

    /// Records the outcome of `id` once jj-daemon established it after the
    /// transaction ended `UNRESOLVED` (a VFS command's checkout settled by a
    /// later snapshot or attach): `result` replaces an unresolved record. A
    /// record with another state is kept, and so is a missing one (removed
    /// after the retention period). If `id` is still running, `result`
    /// replaces its result when it finishes unresolved.
    pub fn settle(&self, id: &str, result: v1alpha::TransactionResult) -> Result<(), DaemonError> {
        let path = self.path(id)?;
        let mut state = self.state.lock().expect("ledger lock");
        if state.running.contains_key(id) {
            state.settled.insert(id.to_owned(), result);
            return Ok(());
        }
        if let Some((workspace, recorded)) = state.unrecorded.get(id).cloned() {
            if is_unresolved(&recorded) {
                state.unrecorded.insert(id.to_owned(), (workspace, result));
            }
            return Ok(());
        }
        let workspace = match read(&path)? {
            Lookup::Unresolved(workspace) => workspace,
            Lookup::Done(workspace, recorded) if is_unresolved(&recorded) => workspace,
            _ => return Ok(()),
        };
        write(&path, &workspace, Some(&result))
    }

    /// Forgets a settlement [`Self::settle`] kept for the running transaction
    /// `id`: the transaction starts publishing, so only its own publish
    /// decides its result.
    pub fn discard_settled(&self, id: &str) {
        self.state.lock().expect("ledger lock").settled.remove(id);
    }

    /// What the ledger knows about `id`.
    pub fn lookup(&self, id: &str) -> Result<Lookup, DaemonError> {
        let path = self.path(id)?;
        // Decide with the lock held throughout: a begin between the check
        // and the read would make a running transaction look unresolved.
        let state = self.state.lock().expect("ledger lock");
        if let Some(known) = state.get(id) {
            return Ok(known);
        }
        #[cfg(test)]
        {
            let pause = self.pause_lookup.lock().unwrap().take();
            if let Some(pause) = pause {
                pause();
            }
        }
        read(&path)
    }

    fn path(&self, id: &str) -> Result<PathBuf, DaemonError> {
        // Client-chosen: never let it name another file. Lowercase only: on
        // a case-insensitive volume, two ids that differ only in case would
        // share a record.
        let valid = !id.is_empty()
            && id.len() <= 64
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !valid {
            return Err(DaemonError::invalid(
                "TRANSACTION_ID",
                format!(
                    "Invalid transaction id {id:?}: use at most 64 lowercase ASCII letters, \
                     digits and '-'"
                ),
            ));
        }
        Ok(self.dir.join(format!("{id}.toml")))
    }
}

/// Checks that the records directory `dir` is a directory (not a symlink)
/// owned by this user. Next to a registry in a shared directory, another
/// user may have made the ledger's path first: never chmod or write
/// through it.
fn check_own_dir(dir: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(dir)?;
    if !metadata.file_type().is_dir() || metadata.uid() != jj_daemon_api::endpoint::euid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "{}: the transaction records directory must be a directory (not a symlink) owned \
                 by this user",
                dir.display()
            ),
        ));
    }
    Ok(())
}

/// Creates the records directory `dir` if needed, and locks its lock file.
fn lock(dir: &Path) -> io::Result<fs::File> {
    create_dir(dir)?;
    check_own_dir(dir)?;
    // A directory made by an earlier version may be more open.
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(dir.join(LOCK_FILE))?;
    match jj_daemon_api::endpoint::try_lock_with_wait(&file) {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            format!(
                "Another jj-daemon is using the transaction records in {}; stop it before \
                 starting this one",
                dir.display()
            ),
        )),
        Err(fs::TryLockError::Error(err)) => Err(err),
    }
}

/// `result`, of a transaction whose record couldn't be written because of
/// `err`. If it published an operation, it succeeded, with errors: its record
/// is not durable.
fn not_durable(
    mut result: v1alpha::TransactionResult,
    err: &DaemonError,
) -> v1alpha::TransactionResult {
    let Some(transaction) = result.transaction.as_mut() else {
        return result;
    };
    if transaction.operation_ids.is_empty() {
        return result;
    }
    let warning = format!(
        "The operation was published, but jj-daemon could not record the transaction durably: {}. \
         If jj-daemon restarts, it can no longer report this transaction's outcome.",
        err.message
    );
    transaction.state = v1alpha::TransactionState::SucceededWithErrors.into();
    match &mut transaction.error {
        Some(status) => status.message = format!("{}\n{warning}", status.message),
        None => {
            transaction.error = Some(
                DaemonError {
                    message: warning,
                    ..err.clone()
                }
                .to_rpc_status(),
            );
        }
    }
    result
}

/// Whether `result` leaves its transaction `UNRESOLVED`.
fn is_unresolved(result: &v1alpha::TransactionResult) -> bool {
    result
        .transaction
        .as_ref()
        .is_some_and(|transaction| transaction.state() == v1alpha::TransactionState::Unresolved)
}

/// The result of transaction `id`, whose operation `operation_id` was
/// published after the transaction ended unresolved. `SUCCEEDED_WITH_ERRORS`:
/// the command was applied, but its client got an error and no output.
pub fn applied_later(id: &str, operation_id: Vec<u8>) -> v1alpha::TransactionResult {
    v1alpha::TransactionResult {
        integration_outcome: v1alpha::IntegrationOutcome::Accepted.into(),
        transaction: Some(v1alpha::Transaction {
            name: format!("transactions/{id}"),
            state: v1alpha::TransactionState::SucceededWithErrors.into(),
            operation_ids: vec![operation_id],
            error: Some(
                DaemonError::new(
                    tonic::Code::Unknown,
                    "TRANSACTION_APPLIED_LATER",
                    "The command failed to publish its operation and was reported as unresolved; \
                     jj-daemon published it later, when it settled the mount's checkout. The \
                     command was applied, but its output was lost",
                )
                .to_rpc_status(),
            ),
        }),
        ..Default::default()
    }
}

/// The result of transaction `id`, whose operation was dropped after the
/// transaction ended unresolved: the command changed nothing.
pub fn dropped_later(id: &str, why: &str) -> v1alpha::TransactionResult {
    v1alpha::TransactionResult {
        transaction: Some(v1alpha::Transaction {
            name: format!("transactions/{id}"),
            state: v1alpha::TransactionState::Failed.into(),
            operation_ids: vec![],
            error: Some(
                DaemonError::new(
                    tonic::Code::Aborted,
                    "TRANSACTION_NOT_APPLIED",
                    format!(
                        "The command was reported as unresolved; jj-daemon later established that \
                         it wasn't applied ({why}). It changed nothing"
                    ),
                )
                .to_rpc_status(),
            ),
        }),
        ..Default::default()
    }
}

fn read(path: &Path) -> Result<Lookup, DaemonError> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Lookup::Unknown),
        Err(err) => return Err(DaemonError::internal(err)),
    };
    let invalid = || DaemonError::internal(format!("Invalid ledger record {}", path.display()));
    let doc: DocumentMut = text.parse().map_err(|_| invalid())?;
    let get = |key: &str| doc.get(key).and_then(|item| item.as_str());
    let workspace = v1alpha::WorkspaceRef {
        repository_id: get("repository_id").ok_or_else(invalid)?.to_owned(),
        workspace_name: get("workspace_name").ok_or_else(invalid)?.to_owned(),
    };
    match get("result") {
        // Recorded as running, but not running in this jj-daemon.
        None => Ok(Lookup::Unresolved(workspace)),
        Some(hex) => {
            let bytes = hex_util::decode_hex(hex).ok_or_else(invalid)?;
            let result =
                v1alpha::TransactionResult::decode(bytes.as_slice()).map_err(|_| invalid())?;
            Ok(Lookup::Done(workspace, Box::new(result)))
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Makes the directory sync of the next [`write`] on this thread fail,
    /// after the rename.
    pub(crate) static FAIL_DIR_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn write(
    path: &Path,
    workspace: &v1alpha::WorkspaceRef,
    result: Option<&v1alpha::TransactionResult>,
) -> Result<(), DaemonError> {
    let mut doc = DocumentMut::new();
    doc["repository_id"] = toml_edit::value(&workspace.repository_id);
    doc["workspace_name"] = toml_edit::value(&workspace.workspace_name);
    if let Some(result) = result {
        doc["result"] = toml_edit::value(hex_util::encode_hex(&result.encode_to_vec()));
    }
    // Records hold the rendered report, so only this user may read them: the
    // directory is 0700 and each record 0600, whatever the umask.
    let dir = path.parent().expect("records live in a directory");
    create_dir(dir).map_err(DaemonError::internal)?;
    // A directory made by an earlier version may be more open.
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(DaemonError::internal)?;
    // Write a sibling and rename it, so that a crash never leaves a partial
    // record.
    let temp = path.with_extension("toml.tmp");
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temp)
        .map_err(DaemonError::internal)?;
    file.write_all(doc.to_string().as_bytes())
        .map_err(DaemonError::internal)?;
    // A record counts as written only once it is on disk: sync its contents
    // before the rename, and the directory entry after it.
    file.sync_all().map_err(DaemonError::internal)?;
    drop(file);
    fs::rename(&temp, path).map_err(DaemonError::internal)?;
    #[cfg(test)]
    if FAIL_DIR_SYNC.take() {
        return Err(DaemonError::internal("test failure syncing the directory"));
    }
    fs::File::open(dir)
        .and_then(|dir| dir.sync_all())
        .map_err(DaemonError::internal)
}

/// Creates `dir` and its missing parents, mode 0700, and syncs the directory
/// that holds each directory it created, so that a record written in it
/// doesn't vanish with its directory in a crash.
pub(crate) fn create_dir(dir: &Path) -> io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|ancestor| !ancestor.as_os_str().is_empty() && !ancestor.exists())
        .collect();
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    // Outermost first: each entry is durable before the one inside it.
    for created in missing.iter().rev() {
        let parent = match created.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workspace() -> v1alpha::WorkspaceRef {
        v1alpha::WorkspaceRef {
            repository_id: "repo-1".to_owned(),
            workspace_name: "default".to_owned(),
        }
    }

    fn result() -> v1alpha::TransactionResult {
        v1alpha::TransactionResult {
            transaction: Some(v1alpha::Transaction {
                name: "transactions/t1".to_owned(),
                state: v1alpha::TransactionState::Succeeded.into(),
                operation_ids: vec![vec![1, 2, 3]],
                error: None,
            }),
            integration_outcome: v1alpha::IntegrationOutcome::Accepted.into(),
            ..Default::default()
        }
    }

    #[test]
    fn test_lifecycle() {
        let temp_dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(temp_dir.path().join("transactions")).unwrap();
        assert_eq!(ledger.lookup("t1").unwrap(), Lookup::Unknown);
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), Lookup::Unknown);
        assert_eq!(ledger.lookup("t1").unwrap(), Lookup::Running(workspace()));
        // A second begin with the same id doesn't run it again.
        assert_eq!(
            ledger.begin("t1", &workspace()).unwrap(),
            Lookup::Running(workspace())
        );
        ledger.finish("t1", &workspace(), result()).1.unwrap();
        let done = Lookup::Done(workspace(), Box::new(result()));
        assert_eq!(ledger.lookup("t1").unwrap(), done);
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), done);
    }

    #[test]
    fn test_survives_restart() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let ledger = Ledger::new(dir.clone()).unwrap();
        ledger.begin("done", &workspace()).unwrap();
        ledger.finish("done", &workspace(), result()).1.unwrap();
        ledger.begin("interrupted", &workspace()).unwrap();
        drop(ledger);

        let ledger = Ledger::new(dir).unwrap();
        assert_eq!(
            ledger.lookup("done").unwrap(),
            Lookup::Done(workspace(), Box::new(result()))
        );
        assert_eq!(
            ledger.lookup("interrupted").unwrap(),
            Lookup::Unresolved(workspace())
        );
        assert_eq!(
            ledger.begin("interrupted", &workspace()).unwrap(),
            Lookup::Unresolved(workspace())
        );
    }

    fn unresolved() -> v1alpha::TransactionResult {
        v1alpha::TransactionResult {
            transaction: Some(v1alpha::Transaction {
                name: "transactions/t1".to_owned(),
                state: v1alpha::TransactionState::Unresolved.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// `settle` replaces an unresolved result, also one recorded before the
    /// transaction finished, and one left running by a restart; it never
    /// replaces a settled one.
    #[test]
    fn test_settle_replaces_only_unresolved_results() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let ledger = Ledger::new(dir.clone()).unwrap();
        let applied = applied_later("t1", vec![7]);
        let dropped = dropped_later("t1", "test");

        // Finished unresolved, then settled.
        ledger.begin("t1", &workspace()).unwrap();
        ledger.finish("t1", &workspace(), unresolved()).1.unwrap();
        ledger.settle("t1", applied.clone()).unwrap();
        let done = Lookup::Done(workspace(), Box::new(applied.clone()));
        assert_eq!(ledger.lookup("t1").unwrap(), done);
        // Settled already: kept.
        ledger.settle("t1", dropped.clone()).unwrap();
        assert_eq!(ledger.lookup("t1").unwrap(), done);

        // Settled while still running: its unresolved finish takes it.
        ledger.begin("t2", &workspace()).unwrap();
        ledger.settle("t2", dropped.clone()).unwrap();
        let (reported, written) = ledger.finish("t2", &workspace(), unresolved());
        written.unwrap();
        assert_eq!(reported, dropped);
        // A finish that isn't unresolved keeps its own result.
        ledger.begin("t3", &workspace()).unwrap();
        ledger.settle("t3", dropped.clone()).unwrap();
        ledger.finish("t3", &workspace(), result()).1.unwrap();
        assert_eq!(
            ledger.lookup("t3").unwrap(),
            Lookup::Done(workspace(), Box::new(result()))
        );

        // Left running by a restart.
        ledger.begin("t4", &workspace()).unwrap();
        drop(ledger);
        let ledger = Ledger::new(dir).unwrap();
        ledger.settle("t4", dropped.clone()).unwrap();
        assert_eq!(
            ledger.lookup("t4").unwrap(),
            Lookup::Done(workspace(), Box::new(dropped))
        );
        // Unknown: nothing is written.
        ledger.settle("t5", applied).unwrap();
        assert_eq!(ledger.lookup("t5").unwrap(), Lookup::Unknown);
    }

    /// A settlement kept for a running transaction is discarded when its
    /// publish starts: a retried snapshot settled an earlier checkout's
    /// record (a double fault), and that outcome mustn't replace what the
    /// publish ends with.
    #[test]
    fn test_discarded_settlement_doesnt_replace_the_unresolved_result() {
        let temp_dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(temp_dir.path().join("transactions")).unwrap();
        let dropped = dropped_later("t1", "test");
        ledger.begin("t1", &workspace()).unwrap();
        ledger.settle("t1", dropped).unwrap();
        ledger.discard_settled("t1");
        let (reported, written) = ledger.finish("t1", &workspace(), unresolved());
        written.unwrap();
        assert_eq!(reported, unresolved());
        assert_eq!(
            ledger.lookup("t1").unwrap(),
            Lookup::Done(workspace(), Box::new(unresolved()))
        );
        // A settlement after the publish started is kept, as before.
        ledger.begin("t2", &workspace()).unwrap();
        ledger.discard_settled("t2");
        let applied = applied_later("t2", vec![7]);
        ledger.settle("t2", applied.clone()).unwrap();
        let (reported, _) = ledger.finish("t2", &workspace(), unresolved());
        assert_eq!(reported, applied);
    }

    #[test]
    fn test_write_then_read() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("transactions").join("t1.toml");
        write(&path, &workspace(), None).unwrap();
        assert_eq!(read(&path).unwrap(), Lookup::Unresolved(workspace()));
        write(&path, &workspace(), Some(&result())).unwrap();
        assert_eq!(
            read(&path).unwrap(),
            Lookup::Done(workspace(), Box::new(result()))
        );
        // No temporary file is left behind.
        assert!(!path.with_extension("toml.tmp").exists());
    }

    #[test]
    fn test_record_found_by_new_instance() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        {
            let ledger = Ledger::new(dir.clone()).unwrap();
            ledger.begin("t1", &workspace()).unwrap();
            ledger.finish("t1", &workspace(), result()).1.unwrap();
        }
        let ledger = Ledger::new(dir).unwrap();
        assert_eq!(
            ledger.lookup("t1").unwrap(),
            Lookup::Done(workspace(), Box::new(result()))
        );
    }

    #[test]
    fn test_records_are_private() {
        use std::os::unix::fs::MetadataExt as _;
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        // As an earlier version left it: open to others.
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        let ledger = Ledger::new(dir.clone()).unwrap();
        ledger.begin("t1", &workspace()).unwrap();
        ledger.finish("t1", &workspace(), result()).1.unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&dir.join("t1.toml")), 0o600);
    }

    #[test]
    fn test_default_dir() {
        let home = Some(PathBuf::from("/home/u"));
        assert_eq!(
            default_dir_for(Some("/state".into()), home.clone()),
            PathBuf::from("/state/jj-daemon/transactions")
        );
        // Without XDG_STATE_HOME, or with an empty one.
        let fallback = PathBuf::from("/home/u/.local/state/jj-daemon/transactions");
        assert_eq!(default_dir_for(None, home.clone()), fallback);
        assert_eq!(default_dir_for(Some("".into()), home), fallback);
    }

    #[test]
    fn test_dir_for_registry() {
        assert_eq!(
            dir_for_registry(Path::new("/demo/a/registry.toml")),
            PathBuf::from("/demo/a/registry.toml.transactions")
        );
        assert_eq!(
            dir_for_registry(Path::new("/demo/registry-b.toml")),
            PathBuf::from("/demo/registry-b.toml.transactions")
        );
        assert_eq!(dir_for_registry(&registry::default_path()), default_dir());
    }

    #[test]
    fn test_dir_for_registry_default_by_another_name() {
        let temp_dir = tempfile::tempdir().unwrap();
        let state = temp_dir.path().join("state/jj-daemon");
        fs::create_dir_all(&state).unwrap();
        let default_registry = state.join("workspaces.toml");
        fs::write(&default_registry, "").unwrap();
        std::os::unix::fs::symlink(&state, temp_dir.path().join("link")).unwrap();
        let default = state.join("transactions");
        let dir = |registry: &Path| {
            dir_for_registry_in(registry, &default_registry, &default, "transactions")
        };
        // The default registry, also through a link or with `..`.
        assert_eq!(dir(&default_registry), default);
        assert_eq!(dir(&temp_dir.path().join("link/workspaces.toml")), default);
        assert_eq!(
            dir(&temp_dir
                .path()
                .join("state/../state/jj-daemon/workspaces.toml")),
            default
        );
        // The default registry before it exists, through a link or `..`.
        fs::remove_file(&default_registry).unwrap();
        assert_eq!(dir(&temp_dir.path().join("link/workspaces.toml")), default);
        assert_eq!(
            dir(&temp_dir
                .path()
                .join("state/../state/jj-daemon/workspaces.toml")),
            default
        );
        // Another registry, even one that doesn't exist yet.
        assert_eq!(
            dir(&temp_dir.path().join("other.toml")),
            temp_dir.path().join("other.toml.transactions")
        );
    }

    /// The carry-over at a new ledger's first start writes into it too: a
    /// symlink planted there is refused before anything is copied or marked.
    #[test]
    fn test_carry_over_refuses_a_symlinked_dir() {
        let temp_dir = tempfile::tempdir().unwrap();
        let default = temp_dir.path().join("default");
        fs::create_dir(&default).unwrap();
        fs::write(
            default.join("t1.toml"),
            "repository_id = \"repo-1\"\nworkspace_name = \"default\"\n",
        )
        .unwrap();
        let registry = temp_dir.path().join("registry.toml");
        registry::add(
            &registry,
            &registry::Entry {
                repository_id: "repo-1".to_owned(),
                workspace_name: "default".to_owned(),
                backing_root: temp_dir.path().join("backing"),
                client_root: temp_dir.path().join("client"),
                kind: registry::Kind::Local,
            },
        )
        .unwrap();
        let target = temp_dir.path().join("elsewhere");
        fs::create_dir(&target).unwrap();
        let dir = temp_dir.path().join("registry.toml.transactions");
        std::os::unix::fs::symlink(&target, &dir).unwrap();
        let err = carry_over_from(&default, &dir, &registry)
            .expect_err("the carry-over wrote through a symlink");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert_eq!(fs::read_dir(&target).unwrap().count(), 0);
    }

    /// A ledger next to a registry in a shared directory: another user may
    /// have put a symlink where the ledger goes. jj-daemon refuses it rather
    /// than write records through it.
    #[test]
    fn test_ledger_refuses_a_symlinked_dir() {
        let temp_dir = tempfile::tempdir().unwrap();
        let target = temp_dir.path().join("elsewhere");
        fs::create_dir(&target).unwrap();
        let dir = temp_dir.path().join("registry.toml.transactions");
        std::os::unix::fs::symlink(&target, &dir).unwrap();
        let err = Ledger::new(dir).err().expect("a symlinked ledger was used");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert!(!target.join(LOCK_FILE).exists());
    }

    /// The ledger's name appends to the registry's file name, so that no
    /// registry name makes the ledger the registry file itself.
    #[test]
    fn test_dir_for_registry_never_is_the_registry() {
        let registry = Path::new("/demo/x.transactions");
        assert_eq!(
            dir_for_registry(registry),
            PathBuf::from("/demo/x.transactions.transactions")
        );
    }

    #[test]
    fn test_records_in_state_dir() {
        use std::os::unix::fs::MetadataExt as _;
        let temp_dir = tempfile::tempdir().unwrap();
        let state_home = temp_dir.path().join("state");
        let runtime_dir = temp_dir.path().join("runtime");
        let socket = jj_daemon_api::endpoint::socket_path(Some(runtime_dir.as_os_str()), 1000);
        fs::create_dir_all(socket.parent().unwrap()).unwrap();
        let dir = default_dir_for(Some(state_home.clone().into()), None);
        let ledger = Ledger::new(dir.clone()).unwrap();
        ledger.begin("t1", &workspace()).unwrap();
        ledger.finish("t1", &workspace(), result()).1.unwrap();
        let record = state_home.join("jj-daemon/transactions/t1.toml");
        assert_eq!(
            read(&record).unwrap(),
            Lookup::Done(workspace(), Box::new(result()))
        );
        // Nothing in the socket's directory.
        assert_eq!(fs::read_dir(socket.parent().unwrap()).unwrap().count(), 0);
        // The state directory and the records directory are created private.
        let mode = |path: &Path| fs::metadata(path).unwrap().mode() & 0o777;
        assert_eq!(mode(&state_home.join("jj-daemon")), 0o700);
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&record), 0o600);
    }

    #[test]
    fn test_unrecorded_result_is_kept_in_memory() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let ledger = Ledger::new(dir.clone()).unwrap();
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), Lookup::Unknown);
        // The final write fails: its temporary file can't be created.
        fs::create_dir(dir.join("t1.toml.tmp")).unwrap();
        let (reported, written) = ledger.finish("t1", &workspace(), result());
        assert!(written.is_err());
        let transaction = reported.transaction.as_ref().unwrap();
        assert_eq!(
            transaction.state(),
            v1alpha::TransactionState::SucceededWithErrors
        );
        assert_eq!(transaction.operation_ids, vec![vec![1, 2, 3]]);
        let message = &transaction.error.as_ref().unwrap().message;
        assert!(message.contains("could not record"), "{message}");
        // This jj-daemon still answers with the result it reported.
        let done = Lookup::Done(workspace(), Box::new(reported));
        assert_eq!(ledger.lookup("t1").unwrap(), done);
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), done);
    }

    #[test]
    fn test_unrecorded_failure_stays_failed() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let ledger = Ledger::new(dir.clone()).unwrap();
        ledger.begin("t1", &workspace()).unwrap();
        fs::create_dir(dir.join("t1.toml.tmp")).unwrap();
        let mut failed = result();
        let transaction = failed.transaction.as_mut().unwrap();
        transaction.state = v1alpha::TransactionState::Failed.into();
        transaction.operation_ids.clear();
        let (reported, written) = ledger.finish("t1", &workspace(), failed.clone());
        assert!(written.is_err());
        // Nothing was published: the result is unchanged.
        assert_eq!(reported, failed);
        assert_eq!(
            ledger.lookup("t1").unwrap(),
            Lookup::Done(workspace(), Box::new(failed))
        );
    }

    #[test]
    fn test_failed_begin_leaves_no_record() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let ledger = Ledger::new(dir.clone()).unwrap();
        // The record is renamed into place, then the directory sync fails.
        FAIL_DIR_SYNC.set(true);
        assert!(ledger.begin("t1", &workspace()).is_err());
        assert!(!dir.join("t1.toml").exists());
        // Nothing ran: the id is unknown, now and after a restart.
        assert_eq!(ledger.lookup("t1").unwrap(), Lookup::Unknown);
        drop(ledger);
        let ledger = Ledger::new(dir).unwrap();
        assert_eq!(ledger.lookup("t1").unwrap(), Lookup::Unknown);
        // A retry runs it.
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), Lookup::Unknown);
    }

    #[test]
    fn test_lookup_during_begin() {
        use std::sync::Arc;
        use std::sync::Barrier;
        use std::sync::mpsc;

        let temp_dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(temp_dir.path().join("transactions")).unwrap();
        // The lookup waits at the barrier twice: once to say it is paused,
        // once to be resumed.
        let barrier = Arc::new(Barrier::new(2));
        let pause = barrier.clone();
        *ledger.pause_lookup.lock().unwrap() = Some(Box::new(move || {
            pause.wait();
            pause.wait();
        }));
        let ledger = &ledger;
        std::thread::scope(|scope| {
            let lookup = scope.spawn(|| ledger.lookup("t1").unwrap());
            barrier.wait();
            // The lookup is paused between its steps: run a begin now. If
            // the lookup doesn't hold the lock, the begin finishes before the
            // lookup resumes.
            let (begun_tx, begun_rx) = mpsc::channel();
            let begin = scope.spawn(move || {
                let begun = ledger.begin("t1", &workspace()).unwrap();
                begun_tx.send(()).ok();
                begun
            });
            begun_rx.recv_timeout(Duration::from_millis(500)).ok();
            barrier.wait();
            let seen = lookup.join().unwrap();
            assert_eq!(begin.join().unwrap(), Lookup::Unknown);
            // Before the begin, or while it runs: never a transaction that
            // a stopped jj-daemon left behind.
            assert!(
                matches!(seen, Lookup::Unknown | Lookup::Running(_)),
                "{seen:?}"
            );
        });
        assert_eq!(ledger.lookup("t1").unwrap(), Lookup::Running(workspace()));
    }

    #[test]
    fn test_cleanup_keeps_running_records() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let ledger = Ledger::new(dir.clone()).unwrap();
        ledger.begin("old-done", &workspace()).unwrap();
        ledger.finish("old-done", &workspace(), result()).1.unwrap();
        ledger.begin("new-done", &workspace()).unwrap();
        ledger.finish("new-done", &workspace(), result()).1.unwrap();
        ledger.begin("old-running", &workspace()).unwrap();
        fs::write(dir.join("old-temp.toml.tmp"), "").unwrap();
        drop(ledger);
        let old = SystemTime::now() - RETENTION - Duration::from_secs(60);
        for name in ["old-done.toml", "old-running.toml", "old-temp.toml.tmp"] {
            let file = fs::OpenOptions::new()
                .write(true)
                .open(dir.join(name))
                .unwrap();
            file.set_modified(old).unwrap();
        }

        let ledger = Ledger::new(dir.clone()).unwrap();
        assert_eq!(ledger.lookup("old-done").unwrap(), Lookup::Unknown);
        assert!(!dir.join("old-temp.toml.tmp").exists());
        assert_eq!(
            ledger.lookup("new-done").unwrap(),
            Lookup::Done(workspace(), Box::new(result()))
        );
        assert_eq!(
            ledger.lookup("old-running").unwrap(),
            Lookup::Unresolved(workspace())
        );
    }

    #[test]
    fn test_one_jj_daemon_per_directory() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let first = Ledger::new(dir.clone()).unwrap();
        let Err(err) = Ledger::new(dir.clone()) else {
            panic!("a second ledger opened the same directory");
        };
        assert_eq!(err.kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(
            err.to_string(),
            format!(
                "Another jj-daemon is using the transaction records in {}; stop it before \
                 starting this one",
                dir.display()
            )
        );
        // Another directory is fine.
        Ledger::new(temp_dir.path().join("other")).unwrap();
        drop(first);
        Ledger::new(dir).unwrap();
    }

    /// Another thread runs `true` with a child that sleeps for 300 ms
    /// between fork and exec. Once the child has forked and until it execs,
    /// it holds every descriptor that was open at the fork, the ledger's lock
    /// included. Other tests' descriptors too, so the sleep is kept short.
    #[test]
    fn test_new_waits_for_a_child_between_fork_and_exec() {
        use std::io::Read as _;
        use std::os::fd::AsRawFd as _;
        use std::os::unix::process::CommandExt as _;
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let first = Ledger::new(dir.clone()).unwrap();
        let (mut forked, forked_writer) = io::pipe().unwrap();
        let child = std::thread::spawn(move || {
            let fd = forked_writer.as_raw_fd();
            let pre_exec = move || {
                let delay = libc::timespec {
                    tv_sec: 0,
                    tv_nsec: 300_000_000,
                };
                // SAFETY: write and nanosleep are async-signal-safe, and
                // `fd` stays open until `status` returns.
                unsafe {
                    libc::write(fd, [0_u8].as_ptr().cast(), 1);
                    libc::nanosleep(&raw const delay, std::ptr::null_mut());
                }
                Ok(())
            };
            let mut command = std::process::Command::new("true");
            // SAFETY: `pre_exec` only makes async-signal-safe calls and
            // allocates nothing.
            unsafe {
                command.pre_exec(pre_exec);
            }
            command.status().unwrap();
            drop(forked_writer);
        });
        // Fails at EOF if the child never got to pre_exec.
        forked.read_exact(&mut [0]).unwrap();
        drop(first);
        Ledger::new(dir).unwrap();
        child.join().unwrap();
    }

    #[test]
    fn test_invalid_ids() {
        let temp_dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(temp_dir.path().to_owned()).unwrap();
        for id in ["", "../escape", "a/b", &"x".repeat(65)] {
            let err = ledger.lookup(id).unwrap_err();
            assert_eq!(err.reason, "TRANSACTION_ID", "{id:?}");
        }
        // A UUID as clients make them is valid.
        let uuid = "0f8fad5b-d9cb-469f-a165-70867728950e";
        assert_eq!(ledger.lookup(uuid).unwrap(), Lookup::Unknown);
    }

    /// Uppercase is refused, so two ids that differ only in case never share
    /// a record on a case-insensitive volume.
    #[test]
    fn test_uppercase_ids_are_refused() {
        let temp_dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(temp_dir.path().join("transactions")).unwrap();
        assert_eq!(
            ledger.begin("abc-1", &workspace()).unwrap(),
            Lookup::Unknown
        );
        for id in ["ABC-1", "Abc-1", "0F8FAD5B-D9CB-469F-A165-70867728950E"] {
            let err = ledger.begin(id, &workspace()).unwrap_err();
            assert_eq!(err.code, tonic::Code::InvalidArgument, "{id:?}");
            assert_eq!(err.reason, "TRANSACTION_ID", "{id:?}");
            let err = ledger.lookup(id).unwrap_err();
            assert_eq!(err.reason, "TRANSACTION_ID", "{id:?}");
        }
    }
}
