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
//! The contract (draft, sections 3 and 8) publishes with compare-and-swap:
//! the operation becomes the workspace's head if the head is still the one
//! the command started from (`ACCEPTED`); if another client moved it
//! meanwhile, jj-daemon merges the operation with the new head and publishes
//! the merge (`MERGED`).
//!
//! This is the local implementation, for a backing jj workspace: jj-lib
//! publishes as stock jj does, which never fails on a moved head but leaves
//! two heads. jj-daemon then merges them at once, as stock jj would at its
//! next command, and reports `MERGED`. A Commit Cloud backend replaces the
//! body of [`publish`] with a real compare-and-swap; callers don't change.

use std::sync::Arc;

use jj_daemon_api::v1alpha;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::transaction::Transaction;
use jj_lib::workspace::Workspace;
use pollster::FutureExt as _;

use crate::engine;
use crate::error::DaemonError;
use crate::invocation::Invocation;

/// A published operation.
pub struct Published {
    /// The repository at the workspace's new head: the transaction's
    /// operation, or the merge of it with operations published meanwhile.
    pub repo: Arc<ReadonlyRepo>,
    /// How the operation entered the operation log.
    pub outcome: v1alpha::IntegrationOutcome,
    /// The operations published: the transaction's, then the merge if any.
    pub operation_ids: Vec<Vec<u8>>,
    /// Status lines stock jj prints for the merge.
    pub notices: Vec<String>,
}

/// Publishes `tx` with `description` in the workspace `workspace`. The
/// caller holds the workspace lock.
///
/// # Errors
///
/// The operation couldn't be published, or published operations couldn't be
/// merged. In the latter case the transaction's operation is published.
pub fn publish(
    tx: Transaction,
    description: &str,
    workspace: &Workspace,
    invocation: &Invocation,
) -> Result<Published, DaemonError> {
    // TODO: Replace this body with compare-and-swap against Commit Cloud:
    // publish the operation only if the workspace's head on the server is
    // still the one `tx` started from (ACCEPTED); otherwise merge it with the
    // new head and publish the merge (MERGED). Keep the signature and the
    // `Published` fields: the caller, the ledger and the CLI depend on them,
    // not on how publishing works.
    let repo = tx
        .commit(description)
        .block_on()
        .map_err(DaemonError::internal)?;
    let mut operation_ids = vec![repo.op_id().as_bytes().to_vec()];
    let heads = repo
        .loader()
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .map_err(DaemonError::internal)?;
    if heads.as_slice() == [repo.op_id().clone()] {
        return Ok(Published {
            repo,
            outcome: v1alpha::IntegrationOutcome::Accepted,
            operation_ids,
            notices: vec![],
        });
    }
    // Another operation was published on the same head meanwhile (another
    // client, or a command run with --at-operation).
    let mut notices = Vec::new();
    let merged = engine::load_head_reporting(workspace, invocation, &mut notices)?;
    operation_ids.push(merged.op_id().as_bytes().to_vec());
    Ok(Published {
        repo: merged,
        outcome: v1alpha::IntegrationOutcome::Merged,
        operation_ids,
        notices,
    })
}
