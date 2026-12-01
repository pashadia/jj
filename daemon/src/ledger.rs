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
//! `transaction_id` the client chose, so that a transaction never runs twice
//! and a client whose connection dropped can ask what happened (the contract
//! draft, section 8.2).
//!
//! Records are files, one per transaction, so they survive a jj-daemon
//! restart. A transaction is recorded as running before it starts and with
//! its result when it ends. A record still marked running after a restart
//! means jj-daemon stopped in the middle: whether the operation was
//! published can't be established, so the transaction is `UNRESOLVED`.
//!
//! The records live with jj-daemon. If outcomes must outlive the machine,
//! this module is where they move to the server.

use std::collections::HashSet;
use std::fs;
use std::io;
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

/// How long records are kept.
const RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// What the ledger knows about a transaction.
#[derive(Debug, PartialEq)]
pub enum Lookup {
    /// Never seen: it didn't reach jj-daemon, so it wasn't applied.
    Unknown,
    /// Running now.
    Running,
    /// Started before jj-daemon stopped; its effects are unknown.
    Unresolved(v1alpha::WorkspaceRef),
    /// Finished with this result.
    Done(v1alpha::WorkspaceRef, Box<v1alpha::TransactionResult>),
}

/// The ledger.
pub struct Ledger {
    dir: PathBuf,
    /// Transactions running in this jj-daemon.
    running: Mutex<HashSet<String>>,
}

impl Ledger {
    /// A ledger whose records live in `dir`. Records older than the
    /// retention period are removed.
    pub fn new(dir: PathBuf) -> Self {
        if let Ok(entries) = fs::read_dir(&dir) {
            let now = SystemTime::now();
            for entry in entries.flatten() {
                let expired = entry
                    .metadata()
                    .and_then(|metadata| metadata.modified())
                    .is_ok_and(|modified| {
                        now.duration_since(modified).unwrap_or_default() > RETENTION
                    });
                if expired {
                    fs::remove_file(entry.path()).ok();
                }
            }
        }
        Self {
            dir,
            running: Mutex::new(HashSet::new()),
        }
    }

    /// Starts `id` in `workspace`, unless the ledger knows it already: then
    /// returns what it knows, and the caller must not run it.
    pub fn begin(
        &self,
        id: &str,
        workspace: &v1alpha::WorkspaceRef,
    ) -> Result<Lookup, DaemonError> {
        let path = self.path(id)?;
        let mut running = self.running.lock().expect("ledger lock");
        if running.contains(id) {
            return Ok(Lookup::Running);
        }
        let known = read(&path)?;
        if known != Lookup::Unknown {
            return Ok(known);
        }
        write(&path, workspace, None)?;
        running.insert(id.to_owned());
        Ok(Lookup::Unknown)
    }

    /// Records the result of `id`, which [`Self::begin`] started.
    pub fn finish(
        &self,
        id: &str,
        workspace: &v1alpha::WorkspaceRef,
        result: &v1alpha::TransactionResult,
    ) -> Result<(), DaemonError> {
        let path = self.path(id)?;
        let written = write(&path, workspace, Some(result));
        self.running.lock().expect("ledger lock").remove(id);
        written
    }

    /// What the ledger knows about `id`.
    pub fn lookup(&self, id: &str) -> Result<Lookup, DaemonError> {
        let path = self.path(id)?;
        if self.running.lock().expect("ledger lock").contains(id) {
            return Ok(Lookup::Running);
        }
        read(&path)
    }

    fn path(&self, id: &str) -> Result<PathBuf, DaemonError> {
        // Client-chosen: never let it name another file.
        let valid = !id.is_empty()
            && id.len() <= 64
            && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
        if !valid {
            return Err(DaemonError::invalid(
                "TRANSACTION_ID",
                format!("Invalid transaction id {id:?}"),
            ));
        }
        Ok(self.dir.join(format!("{id}.toml")))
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
    let dir = path.parent().expect("records live in a directory");
    fs::create_dir_all(dir).map_err(DaemonError::internal)?;
    // Write a sibling and rename it, so that a crash never leaves a partial
    // record.
    let temp = path.with_extension("toml.tmp");
    fs::write(&temp, doc.to_string()).map_err(DaemonError::internal)?;
    fs::rename(&temp, path).map_err(DaemonError::internal)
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
        let ledger = Ledger::new(temp_dir.path().join("transactions"));
        assert_eq!(ledger.lookup("t1").unwrap(), Lookup::Unknown);
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), Lookup::Unknown);
        assert_eq!(ledger.lookup("t1").unwrap(), Lookup::Running);
        // A second begin with the same id doesn't run it again.
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), Lookup::Running);
        ledger.finish("t1", &workspace(), &result()).unwrap();
        let done = Lookup::Done(workspace(), Box::new(result()));
        assert_eq!(ledger.lookup("t1").unwrap(), done);
        assert_eq!(ledger.begin("t1", &workspace()).unwrap(), done);
    }

    #[test]
    fn test_survives_restart() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("transactions");
        let ledger = Ledger::new(dir.clone());
        ledger.begin("done", &workspace()).unwrap();
        ledger.finish("done", &workspace(), &result()).unwrap();
        ledger.begin("interrupted", &workspace()).unwrap();
        drop(ledger);

        let ledger = Ledger::new(dir);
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

    #[test]
    fn test_invalid_ids() {
        let temp_dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(temp_dir.path().to_owned());
        for id in ["", "../escape", "a/b", &"x".repeat(65)] {
            let err = ledger.lookup(id).unwrap_err();
            assert_eq!(err.reason, "TRANSACTION_ID", "{id:?}");
        }
    }
}
