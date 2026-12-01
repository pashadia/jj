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

//! Publishing a transaction's operation: the seam between running commands
//! and the store that holds the operation log.
//!
//! A successful publish is always `ACCEPTED`: the operation is in the
//! operation log. That holds even when another client published on the same
//! head meanwhile. jj-daemon doesn't report that case as `MERGED`; the
//! `MERGED` outcome stays in the protocol but no backend reports it.
//!
//! This is the local implementation, for a backing jj workspace: jj-lib
//! publishes as stock jj does, which never fails on a moved head but leaves
//! two heads, and the next command merges them, printing what stock jj
//! prints. So output matches stock jj. A Commit Cloud backend replaces the
//! body of [`publish`]; callers don't change.

use std::sync::Arc;

use jj_daemon_api::v1alpha;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::transaction::Transaction;
use jj_lib::workspace::Workspace;
use pollster::FutureExt as _;

use crate::error::DaemonError;
use crate::invocation::Invocation;

/// A published operation.
pub struct Published {
    /// The repository at the transaction's operation, or at the merge of it
    /// with operations published meanwhile, if the backend merges.
    pub repo: Arc<ReadonlyRepo>,
    /// How the operation entered the operation log.
    pub outcome: v1alpha::IntegrationOutcome,
    /// The operations published: the transaction's, then the merge if the
    /// backend merges.
    pub operation_ids: Vec<Vec<u8>>,
    /// Status lines to print for a merge, if the backend merges.
    pub notices: Vec<String>,
}

/// Publishes `tx` with `description` in the workspace `workspace`. The
/// caller holds the workspace lock.
///
/// # Errors
///
/// The operation couldn't be published.
pub fn publish(
    tx: Transaction,
    description: &str,
    _workspace: &Workspace,
    _invocation: &Invocation,
) -> Result<Published, DaemonError> {
    let repo = tx
        .commit(description)
        .block_on()
        .map_err(DaemonError::internal)?;
    let operation_ids = vec![repo.op_id().as_bytes().to_vec()];
    // Another operation published on the same head meanwhile (another
    // client, or a command run with --at-operation) leaves two heads; the
    // next command merges them, as in stock jj. The operation is published
    // either way, so the outcome is ACCEPTED.
    let outcome = v1alpha::IntegrationOutcome::Accepted;
    Ok(Published {
        repo,
        outcome,
        operation_ids,
        notices: vec![],
    })
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use jj_lib::config::ConfigLayer;
    use jj_lib::config::ConfigSource;
    use jj_lib::config::StackedConfig;
    use jj_lib::ref_name::WorkspaceName;
    use jj_lib::repo::Repo as _;
    use jj_lib::settings::UserSettings;

    use super::*;

    fn settings() -> (StackedConfig, UserSettings) {
        let mut config = StackedConfig::with_defaults();
        config.add_layer(
            ConfigLayer::parse(
                ConfigSource::User,
                r#"
                user.name = "Test User"
                user.email = "test.user@example.com"
                operation.username = "test-username"
                operation.hostname = "host.example.com"
                "#,
            )
            .unwrap(),
        );
        let settings = UserSettings::from_config_and_home_dir(config.clone(), None).unwrap();
        (config, settings)
    }

    fn new_commit(tx: &mut Transaction) {
        let store = tx.repo().store().clone();
        tx.repo_mut()
            .new_commit(
                vec![store.root_commit_id().clone()],
                store.empty_merged_tree(),
            )
            .write()
            .block_on()
            .unwrap();
    }

    /// Two transactions start from the same operation and publish one after
    /// the other, as two clients would. Both are ACCEPTED: the second leaves
    /// two operation heads, which the next command merges, and that is not
    /// reported as MERGED.
    #[test]
    fn test_concurrent_publishes_are_accepted() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (config, settings) = settings();
        let (workspace, repo) =
            Workspace::init_simple(&settings, temp_dir.path(), WorkspaceName::DEFAULT)
                .block_on()
                .unwrap();
        let invocation = Invocation {
            workspace: v1alpha::WorkspaceRef::default(),
            cwd: temp_dir.path().to_path_buf(),
            workspace_root: temp_dir.path().to_path_buf(),
            config,
            settings,
            at_operation: None,
            attributes: vec![],
            created: Instant::now(),
        };

        let mut first = repo.start_transaction();
        new_commit(&mut first);
        let mut second = repo.start_transaction();
        new_commit(&mut second);

        let first = publish(first, "first", &workspace, &invocation).unwrap();
        assert_eq!(first.outcome, v1alpha::IntegrationOutcome::Accepted);
        let second = publish(second, "second", &workspace, &invocation).unwrap();
        assert_eq!(second.outcome, v1alpha::IntegrationOutcome::Accepted);
        assert_eq!(
            second.operation_ids,
            vec![second.repo.op_id().as_bytes().to_vec()]
        );

        // The second publish raced the first: both operations are heads.
        let heads = repo
            .loader()
            .op_heads_store()
            .get_op_heads()
            .block_on()
            .unwrap();
        assert_eq!(heads.len(), 2);
    }
}
