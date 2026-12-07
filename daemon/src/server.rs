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

//! Backing workspaces whose repository is in jj-server.
//!
//! A backing workspace made with `jj server init` or `jj server clone`
//! (jj-server's CLI) keeps its commits, operations and operation heads in
//! jj-server; its `.jj/repo` holds only the server's address and the
//! repository id. jj-daemon loads it with jj-server's store factories
//! ([`store_factories`], [`working_copy_factories`]).
//!
//! jj-server also keeps a record per workspace: the operation the workspace's
//! `@` was last set at, and its tree (`WorkspaceService`). Several machines
//! may serve the same workspace. An operation that moves the workspace's `@`
//! is published together with the record's move, in one jj-server
//! transaction (`PublishOperation` with `workspace`), from the operation the
//! record is at ([`Claim`]). That operation must be one the new operation
//! builds on: otherwise another client moved the record to an operation this
//! command didn't see, and the command fails with `WORKSPACE_MOVED_ON_SERVER`;
//! nothing on the server changes. As the publish and the record move are one
//! transaction, no crash or lost connection leaves the record pointing at an
//! unpublished operation. jj-daemon is the only writer of the record: the
//! working copy it loads doesn't write it.

#![expect(dead_code, unused_variables, reason = "not implemented yet")]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use jj_lib::default_backend_factories::default_backend_factories;
use jj_lib::default_backend_factories::default_working_copy_factories;
use jj_lib::local_working_copy::LocalWorkingCopyFactory;
use jj_lib::op_store::OperationId;
use jj_lib::operation::Operation;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::RepoLoader;
use jj_lib::settings::UserSettings;
use jj_lib::store::Store;
use jj_lib::store_factories::StoreFactories;
use jj_lib::working_copy::WorkingCopy;
use jj_lib::working_copy::WorkingCopyFactory;
use jj_lib::working_copy::WorkingCopyStateError;
use jj_lib::workspace::WorkingCopyFactories;
use jj_lib::workspace::Workspace;
use jj_server_lib::StoreFactoriesExt as _;
use jj_server_lib::util::JjServerConfig;
use jj_server_lib::working_copy::JjServerWorkingCopy;
use jj_server_lib::working_copy::JjServerWorkingCopyFactory;

use crate::error::DaemonError;

/// The reason of the error when jj-server's record of a workspace is at an
/// operation the command didn't build on.
pub const WORKSPACE_MOVED_ON_SERVER: &str = "WORKSPACE_MOVED_ON_SERVER";

/// The name of jj-server's stores (backend, operation store, operation heads
/// store, index) and working copy.
const JJ_SERVER: &str = "jj_server";

/// jj-lib's default store factories, plus jj-server's.
pub fn store_factories() -> StoreFactories {
    let mut factories = default_backend_factories();
    factories.add_jj_server();
    factories
}

/// jj-lib's default working-copy factories, plus one for jj-server's working
/// copy type.
pub fn working_copy_factories() -> WorkingCopyFactories {
    let mut factories = default_working_copy_factories();
    factories.insert(
        JjServerWorkingCopy::name().to_owned(),
        Box::new(ServerWorkingCopyFactory),
    );
    factories
}

/// Loads jj-server's working copy type as jj's local working copy, which it
/// wraps: jj-server's own would also write the workspace's record whenever a
/// checkout finishes, without compare-and-swap, after jj-daemon's
/// [`Claim`]. Creating one is jj-server's.
struct ServerWorkingCopyFactory;

impl WorkingCopyFactory for ServerWorkingCopyFactory {
    fn init_working_copy(
        &self,
        store: Arc<Store>,
        working_copy_path: PathBuf,
        state_path: PathBuf,
        operation_id: OperationId,
        workspace_name: WorkspaceNameBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        JjServerWorkingCopyFactory::new().init_working_copy(
            store,
            working_copy_path,
            state_path,
            operation_id,
            workspace_name,
            settings,
        )
    }

    fn load_working_copy(
        &self,
        store: Arc<Store>,
        working_copy_path: PathBuf,
        state_path: PathBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        LocalWorkingCopyFactory {}.load_working_copy(store, working_copy_path, state_path, settings)
    }
}

/// The jj-server repository of a backing workspace, or None if its
/// operations are stored locally.
pub fn config_of(workspace: &Workspace) -> Result<Option<JjServerConfig>, DaemonError> {
    if workspace.repo_loader().op_heads_store().name() != JJ_SERVER {
        return Ok(None);
    }
    JjServerConfig::load_from_store(&workspace.repo_path().join("store"))
        .map(Some)
        .map_err(DaemonError::internal)
}

/// The compare-and-swap of a workspace's record on jj-server, for an operation
/// that moves the workspace's `@`: [`Claim::check`] before anything changes
/// (before jjfsd checks the new tree out), then [`Claim::publish`], which
/// publishes the operation and moves the record in one server transaction.
pub struct Claim {
    config: JjServerConfig,
    repo_loader: RepoLoader,
    workspace_name: WorkspaceNameBuf,
    user: String,
    timeout: Duration,
}

/// Where [`Claim::check`] found the record: [`Claim::publish`] moves it from
/// there.
#[derive(Debug)]
pub struct Checked {
    /// The record's operation, if the record exists.
    from: Option<OperationId>,
}

impl Claim {
    /// The claim for an operation that moves `workspace`'s `@`. None if the
    /// workspace's operations are stored locally.
    pub fn of(workspace: &Workspace, settings: &UserSettings) -> Result<Option<Self>, DaemonError> {
        todo!()
    }

    /// Checks that the record is at `operation` or one of its ancestors: that
    /// `operation` builds on whatever moved the workspace's `@` last. Writes
    /// nothing.
    ///
    /// # Errors
    ///
    /// `WORKSPACE_MOVED_ON_SERVER` if the record is at another operation.
    pub fn check(&self, operation: &Operation) -> Result<Checked, DaemonError> {
        todo!()
    }

    /// Publishes `operation`, which must be written, and moves the record to
    /// it from where `checked` found it, in one jj-server call: both happen
    /// or neither.
    ///
    /// # Errors
    ///
    /// `WORKSPACE_MOVED_ON_SERVER` if the record moved since the check:
    /// nothing was published. After any other error it's unknown whether the
    /// operation was published; publishing it again is safe.
    pub fn publish(&self, checked: &Checked, operation: &Operation) -> Result<(), DaemonError> {
        todo!()
    }
}

/// Makes the written `operation` an operation head, without a workspace
/// record.
pub fn publish_alone(repo_loader: &RepoLoader, operation: &Operation) -> Result<(), DaemonError> {
    todo!()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::testutil::TestServer;
    use crate::vfs::testutil::USER_CONFIG;
    use crate::vfs::testutil::settings;

    /// jj-daemon moves a jj-server workspace's record itself, with
    /// compare-and-swap. The working copy it loads for a backing workspace
    /// in jj-server must not write the record too, without one, when a
    /// checkout finishes.
    #[test]
    #[ignore = "needs JJ_SERVER_BIN and JJ_SERVER_JJ (see cli/tests/test_daemon_server.rs)"]
    fn test_server_working_copy_does_not_write_the_record() {
        let server = TestServer::start();
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(temp_dir.path().join("config.toml"), USER_CONFIG).unwrap();
        server.init(temp_dir.path(), "backing", "default");
        let workspace = jj_lib::default_backend_factories::default_workspace_loader_factory()
            .create(&temp_dir.path().join("backing"))
            .unwrap()
            .load(&settings(), &store_factories(), &working_copy_factories())
            .unwrap();
        assert_ne!(workspace.working_copy().name(), JjServerWorkingCopy::name());
    }
}
