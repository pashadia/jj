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
//! two heads, and the next command merges them, printing what stock jj
//! prints. So output matches stock jj; the outcome is `MERGED` when the head
//! had moved. A Commit Cloud backend replaces the body of [`publish`] with a
//! real compare-and-swap, which merges at once; callers don't change.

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
    let operation_ids = vec![repo.op_id().as_bytes().to_vec()];
    let heads = repo
        .loader()
        .op_heads_store()
        .get_op_heads()
        .block_on()
        .map_err(DaemonError::internal)?;
    // Another operation published on the same head meanwhile (another
    // client, or a command run with --at-operation) leaves two heads; the
    // next command merges them, as in stock jj.
    let outcome = if heads.as_slice() == [repo.op_id().clone()] {
        v1alpha::IntegrationOutcome::Accepted
    } else {
        v1alpha::IntegrationOutcome::Merged
    };
    Ok(Published {
        repo,
        outcome,
        operation_ids,
        notices: vec![],
    })
}
