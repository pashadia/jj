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

//! `jj file untrack` in a VFS workspace.
//!
//! Stock jj removes the paths from the tree, resets the working copy to it,
//! snapshots, and fails with "'x' is not ignored" when a path comes back
//! (`cli/src/commands/file/untrack.rs`). The working copy here is jjfsd's
//! mount, which snapshots by itself and deletes what a checkout takes out of
//! the tree, so this does it in another order:
//!
//! * Every matched path is checked against the ignore rules **before**
//!   anything changes. A path no rule ignores fails the command with stock's
//!   error, and nothing is written or checked out.
//! * The rules are stock's: the excludes of jj-daemon's settings (the same
//!   bytes jjfsd gets, lowest precedence), then the `.gitignore` of every
//!   directory from the root down, read from the tree the command's snapshot
//!   just recorded (the mount's content). As in stock's snapshot, a
//!   directory a rule ignores is not entered, so a `.gitignore` inside it
//!   does not count and everything below it is ignored; and a file is ignored
//!   if the chain at its directory matches it.
//! * A matched path that is in a conflict is refused too: it is no file jjfsd
//!   can keep (it serves the materialized text), and stock leaves its file on
//!   disk.
//! * The new `@` has the paths removed. The checkout of its tree carries the
//!   paths (`keep_paths`), so jjfsd leaves the files on disk as overlay entries
//!   instead of deleting them. No other checkout carries any. It goes only to a
//!   jjfsd that attached with the capability `checkout.keep_paths`; the
//!   command checks that first and refuses otherwise, before anything changes.
//!
//! Known differences from stock, all in the safe direction (this refuses
//! what stock allows, never the reverse): the rules come from the tree the
//! snapshot recorded, not from disk, so a `.gitignore` that ignores itself or
//! is in a conflict, and a workspace with `snapshot.auto-track=none()`
//! (where stock leaves an untracked non-ignored file alone), make the check
//! refuse paths stock would untrack.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use futures::StreamExt as _;
use jj_lib::backend::TreeValue;
use jj_lib::commit::Commit;
use jj_lib::file_util::copy_async_to_sync;
use jj_lib::fileset;
use jj_lib::fileset::FilesetDiagnostics;
use jj_lib::fileset::FilesetExpression;
use jj_lib::gitignore::GitIgnoreFile;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::repo_path::RepoPath;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::repo_path::RepoPathComponent;
use pollster::FutureExt as _;

use super::WorkspaceKey;
use crate::engine::Revsets;
use crate::error::DaemonError;
use crate::service::Daemon;

/// What `jj file untrack` does to `@`.
pub(crate) struct Untracked {
    /// The tree of `@` without the matched paths. `None` when no tracked path
    /// matched: nothing to change.
    pub tree: Option<MergedTree>,
    /// The files and symlinks removed, for the checkout to keep on disk.
    /// A path that is in a conflict is not here: jjfsd serves its
    /// materialized text, which is no entry to keep.
    pub keep_paths: Vec<String>,
    /// Explicit paths of the fileset that match nothing in the tree, for the
    /// "No matching entries" warning.
    pub unmatched: Vec<String>,
}

/// The excludes of the workspace as jj-daemon sends them to jjfsd, chained
/// in order as stock jj's `base_ignores` does.
fn base_ignores(daemon: &Daemon, key: &WorkspaceKey) -> Result<Arc<GitIgnoreFile>, DaemonError> {
    let workspace = jjfsd_proto::v1alpha::WorkspaceRef {
        repository_id: key.0.clone(),
        workspace_name: key.1.clone(),
    };
    let sent = super::settings::read(daemon, &workspace)
        .map_err(|status| DaemonError::precondition("IGNORE_SETTINGS", status.message()))?;
    sent.settings()
        .excludes
        .iter()
        .try_fold(GitIgnoreFile::empty(), |chain, file| {
            chain.chain(RepoPath::root(), Path::new(&file.origin), &file.content)
        })
        .map_err(|err| DaemonError::precondition("IGNORE_SETTINGS", err))
}

/// The ignore rules in force in the directories of `tree`.
struct Ignores<'a> {
    tree: &'a MergedTree,
    base: Arc<GitIgnoreFile>,
    /// The chain at a directory, its own `.gitignore` included.
    chains: HashMap<RepoPathBuf, Arc<GitIgnoreFile>>,
}

impl Ignores<'_> {
    /// The bytes of the `.gitignore` of the directory `dir`, if the tree has
    /// a file there.
    fn gitignore_of(&self, dir: &RepoPath) -> Result<Option<Vec<u8>>, DaemonError> {
        let path = dir.join(RepoPathComponent::new(".gitignore").expect("static name"));
        let value = self
            .tree
            .path_value(&path)
            .block_on()
            .map_err(DaemonError::internal)?;
        let Ok(Some(TreeValue::File { id, .. })) = value.into_resolved() else {
            return Ok(None);
        };
        let reader = self
            .tree
            .store()
            .read_file(&path, &id)
            .block_on()
            .map_err(DaemonError::internal)?;
        let mut bytes = Vec::new();
        copy_async_to_sync(reader, &mut bytes)
            .block_on()
            .map_err(DaemonError::internal)?;
        Ok(Some(bytes))
    }

    /// The rules in the directory `dir`: the base, then the `.gitignore` of
    /// every directory from the root down to `dir`.
    fn chain_in(&mut self, dir: &RepoPath) -> Result<Arc<GitIgnoreFile>, DaemonError> {
        if let Some(chain) = self.chains.get(dir) {
            return Ok(chain.clone());
        }
        let parent = match dir.parent() {
            Some(parent) => self.chain_in(parent)?,
            None => self.base.clone(),
        };
        let chain = match self.gitignore_of(dir)? {
            Some(bytes) => parent
                .chain(dir, Path::new(".gitignore"), &bytes)
                .map_err(DaemonError::internal)?,
            None => parent,
        };
        self.chains.insert(dir.to_owned(), chain.clone());
        Ok(chain)
    }

    /// Whether stock jj's snapshot would leave the untracked file `path`
    /// alone as ignored: a directory above it that the rules in force there
    /// ignore (it is not entered), or a rule that matches the file.
    fn ignores(&mut self, path: &RepoPath) -> Result<bool, DaemonError> {
        let mut dirs: Vec<&RepoPath> = path
            .ancestors()
            .skip(1)
            .filter(|dir| !dir.is_root())
            .collect();
        dirs.reverse();
        for dir in dirs {
            let above = dir.parent().unwrap_or_else(|| RepoPath::root());
            if self.chain_in(above)?.matches_dir(dir) {
                return Ok(true);
            }
        }
        let parent = path.parent().unwrap_or_else(|| RepoPath::root());
        Ok(self.chain_in(parent)?.matches_file(path))
    }
}

/// Works out `jj file untrack FILESET` against `wc_commit`'s tree: which
/// paths go, whether every one is ignored, and the tree without them.
pub(crate) fn untrack(
    daemon: &Daemon,
    key: &WorkspaceKey,
    revsets: &Revsets,
    wc_commit: &Commit,
    fileset_text: &str,
) -> Result<Untracked, DaemonError> {
    let env = revsets.env();
    let expression = {
        let mut diagnostics = FilesetDiagnostics::new();
        fileset::parse_maybe_bare(&mut diagnostics, fileset_text, &env.fileset_parse_context())
            .map_err(|err| {
                DaemonError::invalid("FILESET_PARSE", format!("Failed to parse fileset: {err}"))
            })?
    };
    let matcher = expression.to_matcher();
    let tree = wc_commit.tree();
    let entries: Vec<_> = tree
        .entries_matching(matcher.as_ref())
        .collect::<Vec<_>>()
        .block_on();
    let format_path = |path: &RepoPath| env.path_converter().format_file_path(path);
    let unmatched: Vec<String> = unmatched_paths(&expression, &tree)
        .iter()
        .map(|path| format_path(path))
        .collect();
    if entries.is_empty() {
        return Ok(Untracked {
            tree: None,
            keep_paths: vec![],
            unmatched,
        });
    }
    // A conflicted path is no file jjfsd could keep (it serves the
    // materialized text), and stock's reset leaves such a file on disk: refuse
    // before anything changes rather than delete it.
    if let Some((path, _)) = entries
        .iter()
        .find(|(_, value)| value.as_ref().is_ok_and(|value| !value.is_resolved()))
    {
        return Err(DaemonError {
            hints: vec!["Resolve the conflict, then untrack the path.".to_owned()],
            ..DaemonError::precondition(
                "UNTRACK_CONFLICT",
                format!(
                    "'{}' is in a conflict and cannot be untracked.",
                    format_path(path)
                ),
            )
        });
    }
    let mut ignores = Ignores {
        tree: &tree,
        base: base_ignores(daemon, key)?,
        chains: HashMap::new(),
    };
    let mut not_ignored = vec![];
    let mut builder = MergedTreeBuilder::new(tree.clone());
    let mut keep_paths = vec![];
    for (path, value) in entries {
        let value = value.map_err(DaemonError::internal)?;
        if !ignores.ignores(&path)? {
            not_ignored.push(path);
            continue;
        }
        if matches!(
            value.as_resolved(),
            Some(Some(TreeValue::File { .. } | TreeValue::Symlink(_)))
        ) {
            keep_paths.push(path.as_internal_file_string().to_owned());
        }
        builder.set_or_remove(path, None);
    }
    if let Some(first) = not_ignored.first() {
        let ui_path = format_path(first);
        let message = if not_ignored.len() > 1 {
            format!(
                "'{ui_path}' and {} other files are not ignored.",
                not_ignored.len() - 1
            )
        } else {
            format!("'{ui_path}' is not ignored.")
        };
        // As stock jj's error and hint, word for word.
        return Err(DaemonError {
            hints: vec![
                "Files that are not ignored will be added back by the next command.\nMake sure \
                 they're ignored, then try again."
                    .to_owned(),
            ],
            ..DaemonError::precondition("NOT_IGNORED", message)
        });
    }
    let tree = builder
        .write_tree()
        .block_on()
        .map_err(DaemonError::internal)?;
    Ok(Untracked {
        tree: Some(tree),
        keep_paths,
        unmatched,
    })
}

/// The explicit paths of `expression` that `tree` has nothing at.
fn unmatched_paths(expression: &FilesetExpression, tree: &MergedTree) -> Vec<RepoPathBuf> {
    expression
        .explicit_paths()
        .filter(|path| {
            tree.path_value(path)
                .block_on()
                .is_ok_and(|value| value.is_absent())
        })
        .map(RepoPath::to_owned)
        .collect()
}

#[cfg(test)]
mod tests;
