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
use jj_lib::op_store::OperationId;
use jj_lib::operation::Operation;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::RepoLoader;
use jj_lib::transaction::Transaction;
use jj_lib::transaction::UnpublishedOperation;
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

/// Why `before_publish` stopped a publish. Either way the operation is left
/// written but unpublished.
#[derive(Debug)]
pub enum BeforePublishError {
    /// Nothing was applied: the operation is never published.
    NotApplied(DaemonError),
    /// It may have been applied (jjfsd may have checked the new `@` out),
    /// and the operation may be published later.
    Uncertain(DaemonError),
}

/// Publishes `tx` with `description` in the workspace `workspace`. The
/// caller holds the workspace lock.
///
/// `before_publish` is called with the workspace and the written operation
/// before it is published; a VFS workspace checks the new `@` out on jjfsd
/// there. An error from it leaves the operation unpublished and is returned.
/// [`BeforePublishError::Uncertain`] calls `publishing` first: the operation
/// may still be published later. Otherwise `publishing` is called once
/// publishing starts: from then on, the operation may be in the operation log
/// even if this returns an error.
///
/// # Errors
///
/// The operation couldn't be written, or couldn't be published. An error
/// before `publishing` is called means nothing was published; an error after
/// it means the operation may have been published.
pub fn publish(
    tx: Transaction,
    description: &str,
    workspace: &mut Workspace,
    _invocation: &Invocation,
    before_publish: impl FnOnce(&mut Workspace, &Operation) -> Result<(), BeforePublishError>,
    publishing: impl FnOnce(),
) -> Result<Published, DaemonError> {
    let unpublished = tx
        .write(description)
        .block_on()
        .map_err(DaemonError::internal)?;
    if let Err(err) = before_publish(workspace, unpublished.operation()) {
        // Kept in the stores, but not published.
        drop(unpublished.leave_unpublished());
        return Err(match err {
            BeforePublishError::NotApplied(err) => err,
            BeforePublishError::Uncertain(err) => {
                // jjfsd may have applied the checkout: the operation is
                // published when jjfsd attaches again with the new tree. So
                // the outcome is unknown, as when publishing fails half-way.
                publishing();
                err
            }
        });
    }
    publishing();
    let repo = publish_operation(unpublished)?;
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

/// Publishes an operation that is already written: makes it an operation
/// head.
///
/// This is where a remote store (jj-server) publishes with compare-and-swap
/// instead. Every operation jj-daemon publishes, a command's or a VFS
/// snapshot's, goes through here.
pub fn publish_operation(
    unpublished: UnpublishedOperation,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
    // TODO(jj-server): THE PUBLISH HOOK. With jj-server's stores, publish
    // here with `PublishOperation`, then `UpdateWorkspace(expected_operation_id
    // = the head the command loaded)`. On `ABORTED` (someone else moved the
    // head), keep the operation unpublished locally, mark the workspace
    // "behind the server", fail the command and stop background publishing
    // for the workspace. Merging heads is left to the next command, as in
    // stock jj.
    #[cfg(test)]
    injected_head_update_failure(unpublished.operation())?;
    // Updating the operation heads adds the new head before it removes the
    // old ones, so an error here may come after the operation is a head.
    unpublished
        .publish()
        .block_on()
        .map_err(DaemonError::internal)
}

/// Publishes an operation that was written earlier and left unpublished
/// (a VFS snapshot whose checkout jjfsd turned out to have applied).
///
/// Part of the publish hook: with jj-server, this publishes too.
pub fn publish_written_operation(
    repo_loader: &RepoLoader,
    id: &OperationId,
) -> Result<(), DaemonError> {
    async {
        let operation = repo_loader.load_operation(id).await?;
        let op_heads_store = repo_loader.op_heads_store();
        let _lock = op_heads_store.lock().await?;
        #[cfg(test)]
        injected_head_update_failure(&operation)?;
        op_heads_store
            .update_op_heads(operation.parent_ids(), operation.id())
            .await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    }
    .block_on()
    .map_err(DaemonError::internal)
}

/// Operations on top of these operations fail to publish, at the head
/// update and before they become heads, this many more times. For tests;
/// keyed by parent, so that tests running at the same time don't meet.
#[cfg(test)]
static HEAD_UPDATE_FAILURES: std::sync::Mutex<Vec<(OperationId, usize)>> =
    std::sync::Mutex::new(Vec::new());

/// Makes the next `count` publishes of operations whose parents include
/// `parent` fail at the head update, before the operation becomes a head.
#[cfg(test)]
pub(crate) fn fail_head_updates(parent: OperationId, count: usize) {
    HEAD_UPDATE_FAILURES.lock().unwrap().push((parent, count));
}

/// The failure [`fail_head_updates`] asks for, if any, for `operation`.
#[cfg(test)]
fn injected_head_update_failure(operation: &Operation) -> Result<(), DaemonError> {
    let mut failures = HEAD_UPDATE_FAILURES.lock().unwrap();
    let Some((_, count)) = failures
        .iter_mut()
        .find(|(parent, count)| *count > 0 && operation.parent_ids().contains(parent))
    else {
        return Ok(());
    };
    *count -= 1;
    Err(DaemonError::internal(
        "test failure at the operation heads update",
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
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

    /// The outcome the operation log shows for `published`: `ACCEPTED` if
    /// its one operation is in the operation log, `MERGED` if it also names a
    /// merge operation whose parents include it, `UNSPECIFIED` otherwise.
    fn outcome_in_op_log(
        repo: &ReadonlyRepo,
        published: &Published,
    ) -> v1alpha::IntegrationOutcome {
        let op_store = repo.loader().op_store();
        let read = |id: &[u8]| {
            op_store
                .read_operation(&OperationId::new(id.to_vec()))
                .block_on()
                .ok()
        };
        match published.operation_ids.as_slice() {
            [id] if read(id).is_some() => v1alpha::IntegrationOutcome::Accepted,
            [id, merge]
                if read(merge)
                    .is_some_and(|merge| merge.parents.contains(&OperationId::new(id.clone()))) =>
            {
                v1alpha::IntegrationOutcome::Merged
            }
            _ => v1alpha::IntegrationOutcome::Unspecified,
        }
    }

    /// Two transactions start from the same operation and publish one after
    /// the other, as two clients would. Both are ACCEPTED: the second leaves
    /// two operation heads, which the next command merges, and that is not
    /// reported as MERGED.
    #[test]
    fn test_concurrent_publishes_are_accepted() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (config, settings) = settings();
        let (mut workspace, repo) =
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
            vfs: false,
        };

        let mut first = repo.start_transaction();
        new_commit(&mut first);
        let mut second = repo.start_transaction();
        new_commit(&mut second);

        let first = publish(
            first,
            "first",
            &mut workspace,
            &invocation,
            |_, _| Ok(()),
            || {},
        )
        .unwrap();
        let second = publish(
            second,
            "second",
            &mut workspace,
            &invocation,
            |_, _| Ok(()),
            || {},
        )
        .unwrap();
        for published in [&first, &second] {
            // Each publish reports what the operation log shows, and that
            // is ACCEPTED: its one operation, on the starting operation.
            assert_eq!(published.outcome, outcome_in_op_log(&repo, published));
            assert_eq!(published.outcome, v1alpha::IntegrationOutcome::Accepted);
            assert_eq!(
                published.operation_ids,
                vec![published.repo.op_id().as_bytes().to_vec()]
            );
            assert_eq!(
                published.repo.operation().parent_ids(),
                [repo.op_id().clone()]
            );
        }

        // The second publish raced the first: the heads are exactly the two
        // operations, unmerged.
        let heads: HashSet<OperationId> = repo
            .loader()
            .op_heads_store()
            .get_op_heads()
            .block_on()
            .unwrap()
            .into_iter()
            .collect();
        let expected: HashSet<OperationId> = [first.repo.op_id(), second.repo.op_id()]
            .into_iter()
            .cloned()
            .collect();
        assert_eq!(expected.len(), 2);
        assert_eq!(heads, expected);
    }
}
