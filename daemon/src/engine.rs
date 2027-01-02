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

//! The jj engine behind the services: workspace cache, repository load,
//! revset resolution, transaction execution, finish and working-copy update.
//!
//! Everything here runs on a blocking thread (jj-lib futures are `!Send`) and
//! drives jj-lib with `pollster`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use futures::StreamExt as _;
use jj_cli::cli_util::load_fileset_aliases;
use jj_cli::cli_util::load_revset_aliases;
use jj_cli::command_error::CommandError;
use jj_cli::revset_util::RevsetExpressionEvaluator;
use jj_cli::revset_util::UserRevsetEvaluationError;
use jj_cli::ui::Ui;
use jj_frontend::workspace_env::WorkspaceEnvironment;
use jj_frontend::workspace_env::WorkspaceEnvironmentDiagnostics;
use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::default_backend_factories::default_workspace_loader_factory;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::op_store::RefTarget;
use jj_lib::operation::Operation;
use jj_lib::ref_name::RefNameBuf;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::MutableRepo;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
use jj_lib::repo::RepoLoader;
use jj_lib::revset;
use jj_lib::revset::RevsetDiagnostics;
use jj_lib::revset::RevsetExpression;
use jj_lib::revset::RevsetExtensions;
use jj_lib::revset::UserRevsetExpression;
use jj_lib::rewrite;
use jj_lib::settings::UserSettings;
use jj_lib::transaction::Transaction;
use jj_lib::workspace::Workspace;
use pollster::FutureExt as _;

use crate::error::DaemonError;
use crate::invocation::Invocation;

/// Description prefix that `jj undo` parses (cli/src/commands/undo.rs).
pub const UNDO_OP_DESC_PREFIX: &str = "undo: restore to operation ";

/// Description prefixes clients may not use for custom commands.
pub const RESERVED_PREFIXES: &[&str] = &[
    "undo: ",
    "redo: ",
    "push ",
    "snapshot working copy",
    "import git",
    "export git",
    "reconcile divergent operations",
];

/// One cached workspace. The mutex is the in-process per-workspace lock that
/// serialises the snapshot and finish phases of requests on the same
/// workspace (jj's own `flock` still protects against other processes).
pub struct WorkspaceEntry {
    /// The loaded workspace (gix handle, stores, working-copy state).
    pub workspace: Mutex<Workspace>,
    /// The workspace's repository loader, for readers that must not take the
    /// workspace lock (the VFS object service).
    pub repo_loader: RepoLoader,
    /// The workspace's name, readable without the workspace lock.
    pub workspace_name: WorkspaceNameBuf,
    /// Settings the `Store` and working copy froze at load time.
    fingerprint: String,
    /// What the entry was loaded from: a backing workspace re-created at the
    /// same path, or registered at another path, gets a fresh entry.
    identity: Option<RepoIdentity>,
}

impl WorkspaceEntry {
    /// What the entry was loaded from, to compare with another entry's.
    pub(crate) fn repository(&self) -> Repository {
        Repository(self.identity.clone())
    }
}

/// What a [`WorkspaceEntry`] was loaded from: entries with equal values are
/// of the same backing workspace and repository, as far as [`RepoIdentity`]
/// tells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Repository(Option<RepoIdentity>);

/// Where a backing workspace's repository is.
#[derive(Clone, Debug, PartialEq, Eq)]
enum RepoIdentity {
    /// A local repository: the device and inode of the backing workspace's
    /// `.jj` and `.jj/repo`.
    Local {
        root: std::path::PathBuf,
        inodes: [u64; 4],
    },
    /// A repository in jj-server: the server and the repository id, and
    /// the device and inode of the backing workspace's `.jj` and
    /// `.jj/repo`, which hold these and the working copy: a re-created one
    /// has another working copy.
    Server {
        root: std::path::PathBuf,
        inodes: [u64; 4],
        server_url: String,
        repo_id: String,
    },
}

/// Config tables that jj-lib reads once, when the `Store` / working copy are
/// built (signer, merge options, Git backend, EOL and exec-bit handling,
/// fsmonitor). A request whose effective values differ gets a freshly loaded
/// workspace instead of silently inheriting the first request's.
const LOAD_TIME_CONFIG: &[&str] = &["signing", "merge", "git", "working-copy", "fsmonitor"];

fn load_fingerprint(invocation: &Invocation) -> String {
    use std::fmt::Write as _;
    LOAD_TIME_CONFIG
        .iter()
        .fold(String::new(), |mut fingerprint, key| {
            let value = invocation.settings.config().get_value(*key).ok();
            write!(fingerprint, "{key}={value:?};").expect("writing to a String never fails");
            fingerprint
        })
}

/// The identity of the backing workspace at `root`, whose loader loads the
/// repository at `repo_path` (in a secondary workspace, the one its
/// `.jj/repo` file names).
fn repo_identity(root: &std::path::Path, repo_path: &std::path::Path) -> Option<RepoIdentity> {
    use std::os::unix::fs::MetadataExt as _;
    // Canonical, so that another spelling of the same path (through a
    // symlink) is the same workspace.
    let root = std::fs::canonicalize(root).ok()?;
    let jj = std::fs::metadata(root.join(".jj")).ok()?;
    let repo = std::fs::metadata(repo_path).ok()?;
    let inodes = [jj.dev(), jj.ino(), repo.dev(), repo.ino()];
    let store = repo_path.join("store");
    let is_server = std::fs::read_to_string(store.join("type")).is_ok_and(|store_type| {
        store_type.trim() == jj_server_lib::backend::JjServerBackend::name()
    });
    if is_server && let Ok(config) = jj_server_lib::util::JjServerConfig::load_from_store(&store) {
        return Some(RepoIdentity::Server {
            root: root.clone(),
            inodes,
            server_url: config.server_url,
            repo_id: config.repo_id,
        });
    }
    Some(RepoIdentity::Local { root, inodes })
}

/// The cache key of a workspace: its repository id and workspace name, as
/// the registry names them.
type CacheKey = (String, String);

fn cache_key(invocation: &Invocation) -> CacheKey {
    (
        invocation.workspace.repository_id.clone(),
        invocation.workspace.workspace_name.clone(),
    )
}

/// Daemon-wide cache of loaded workspaces, keyed by repository id and
/// workspace name.
#[derive(Default)]
pub struct WorkspaceCache {
    entries: Mutex<HashMap<CacheKey, Arc<WorkspaceEntry>>>,
}

impl WorkspaceCache {
    /// Returns the cached workspace for `invocation`, loading it on first
    /// use. The lock guards only the map, never I/O.
    pub fn get(&self, invocation: &Invocation) -> Result<Arc<WorkspaceEntry>, DaemonError> {
        let existing = self
            .entries
            .lock()
            .expect("cache lock guards only a map lookup")
            .get(&cache_key(invocation))
            .cloned();
        let fingerprint = load_fingerprint(invocation);
        let loader = default_workspace_loader_factory()
            .create(&invocation.workspace_root)
            .map_err(DaemonError::internal)?;
        let identity = repo_identity(&invocation.workspace_root, loader.repo_path());
        if let Some(entry) = existing
            && entry.fingerprint == fingerprint
            && entry.identity == identity
        {
            return Ok(entry);
        }
        let workspace = loader
            .load(
                &invocation.settings,
                &crate::server::store_factories(),
                &crate::vfs::working_copy_factories(),
            )
            .map_err(DaemonError::internal)?;
        let entry = Arc::new(WorkspaceEntry {
            repo_loader: workspace.repo_loader().clone(),
            workspace_name: workspace.workspace_name().to_owned(),
            workspace: Mutex::new(workspace),
            fingerprint,
            identity,
        });
        let mut entries = self
            .entries
            .lock()
            .expect("cache lock guards only a map insert");
        let slot = entries
            .entry(cache_key(invocation))
            .or_insert_with(|| entry.clone());
        if slot.fingerprint != entry.fingerprint || slot.identity != entry.identity {
            // Settings or repo identity changed: the new entry replaces the
            // old one; requests still holding the old entry finish with it.
            *slot = entry;
        }
        Ok(slot.clone())
    }

    /// Drops a workspace (e.g. after a panic in a request that used it).
    /// Evicts `entry` if it is still the cached one (a newer healthy entry
    /// for the same root is left alone).
    pub fn evict_entry(&self, entry: &Arc<WorkspaceEntry>) {
        let mut entries = self
            .entries
            .lock()
            .expect("cache lock guards only a map remove");
        entries.retain(|_, cached| !Arc::ptr_eq(cached, entry));
    }

    /// Locks a workspace. A poisoned mutex (a request panicked while holding
    /// it) is never read: the entry is evicted and the caller asked to retry,
    /// which reloads the workspace from disk.
    pub fn lock<'a>(
        &self,
        entry: &'a Arc<WorkspaceEntry>,
    ) -> Result<std::sync::MutexGuard<'a, Workspace>, DaemonError> {
        entry.workspace.lock().map_err(|_| {
            self.evict_entry(entry);
            DaemonError::new(
                tonic::Code::Unavailable,
                "WORKSPACE_RESET",
                "The daemon reset this workspace after an internal error; retry the command",
            )
        })
    }

    /// Number of cached workspaces.
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .expect("cache lock guards only a map read")
            .len()
    }
}

/// Loads the repository at head or at `--at-operation`, bound to the
/// request's settings, recording the status lines stock jj prints when it
/// reconciles divergent operation heads (`resolve_operation` in cli_util.rs).
/// The reconcile operation carries the request's attributes, as in jj.
pub fn load_repo_reporting(
    workspace: &Workspace,
    invocation: &Invocation,
    notices: &mut Vec<String>,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
    let loader = request_loader(workspace, invocation);
    load_with(&loader, workspace, invocation, notices)
}

/// A repo loader over the workspace's stores, bound to the request's settings.
fn request_loader(workspace: &Workspace, invocation: &Invocation) -> RepoLoader {
    rebound_loader(workspace.repo_loader(), &invocation.settings)
}

/// A repo loader over `loader`'s stores, bound to `settings`: a transaction
/// on it signs by those (`signing.behavior`, `user.email`), with the signer
/// of the `Store`.
pub(crate) fn rebound_loader(loader: &RepoLoader, settings: &UserSettings) -> RepoLoader {
    RepoLoader::new(
        settings.clone(),
        loader.store().clone(),
        loader.workspace_store().clone(),
        loader.op_store().clone(),
        loader.op_heads_store().clone(),
        loader.index_store().clone(),
        loader.submodule_store().clone(),
    )
}

/// Loads the repository at the operation heads, merging divergent heads in
/// an operation attributed to `name`, and counts the load and the merge.
///
/// This is jj-lib's `RepoLoader::load_at_head` with the counts added: a
/// change to that function upstream is not followed here.
pub(crate) fn load_at_head(
    loader: &RepoLoader,
    name: &WorkspaceName,
) -> Result<Arc<ReadonlyRepo>, jj_lib::repo::RepoLoaderError> {
    crate::stats::PROCESS.head_load();
    let op = jj_lib::op_heads_store::resolve_op_heads(
        loader.op_heads_store().as_ref(),
        loader.op_store(),
        async |op_heads| -> Result<Operation, jj_lib::repo::RepoLoaderError> {
            crate::stats::PROCESS.head_merge();
            let (merged, _rebased) = loader
                .merge_operations(
                    op_heads,
                    Some(name),
                    Some("reconcile divergent operations"),
                    [],
                )
                .await?;
            Ok(merged.operation().clone())
        },
    )
    .block_on()?;
    loader.load_at(&op).block_on()
}

fn load_with(
    loader: &RepoLoader,
    workspace: &Workspace,
    invocation: &Invocation,
    notices: &mut Vec<String>,
) -> Result<Arc<ReadonlyRepo>, DaemonError> {
    let loader = loader.clone();
    match &invocation.at_operation {
        Some(op_str) => {
            let op = jj_lib::op_walk::resolve_op_for_load(&loader, op_str)
                .block_on()
                .map_err(|err| {
                    DaemonError::auth_refused(&err).unwrap_or_else(|| match err {
                        // With stock jj's hints, e.g. the operations that
                        // `@-` resolved to after a merge.
                        jj_lib::op_walk::OpsetEvaluationError::OpsetResolution(_) => {
                            DaemonError::from_command_error(
                                "OPERATION_RESOLUTION",
                                &CommandError::from(err),
                            )
                        }
                        _ => DaemonError::invalid("OPERATION_RESOLUTION", err),
                    })
                })?;
            loader
                .load_at(&op)
                .block_on()
                .map_err(|err| DaemonError::from_store_error(&err))
        }
        None => {
            let name = workspace.workspace_name();
            crate::stats::PROCESS.head_load();
            let op = jj_lib::op_heads_store::resolve_op_heads(
                loader.op_heads_store().as_ref(),
                loader.op_store(),
                async |op_heads| -> Result<Operation, jj_lib::repo::RepoLoaderError> {
                    crate::stats::PROCESS.head_merge();
                    notices.push(
                        "Concurrent modification detected, resolving automatically.".to_owned(),
                    );
                    let (merged, rebased) = loader
                        .merge_operations(
                            op_heads,
                            Some(name),
                            Some("reconcile divergent operations"),
                            invocation
                                .attributes
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone())),
                        )
                        .await?;
                    if rebased > 0 {
                        notices.push(format!(
                            "Rebased {rebased} descendant commits onto commits rewritten by other \
                             operation."
                        ));
                    }
                    Ok(merged.operation().clone())
                },
            )
            .block_on()
            .map_err(|err| DaemonError::from_store_error(&err))?;
            loader
                .load_at(&op)
                .block_on()
                .map_err(|err| DaemonError::from_store_error(&err))
        }
    }
}

/// Snapshot statistics returned to the client.
#[derive(Debug, Default)]
pub struct SnapshotInfo {
    /// Status lines standalone jj prints before a command (e.g. when it
    /// reconciles divergent operations).
    pub notices: Vec<String>,
}

/// Snapshots the working copy and loads the repository a request runs
/// against.
///
/// jj-daemon owns the working copy of a jj-daemon workspace and never scans
/// a directory for changes. In a workspace that jj-daemon created with
/// `workspace add` (Demo 2), the client's directory holds only `.jj`: there
/// is no snapshot, only the load at head (or at `--at-operation`). In a VFS
/// workspace (Demo 3), jjfsd reports the changes (see `vfs::flow`). Caller
/// holds the workspace mutex.
///
/// The notices the snapshot hands the command go into `held`, which the
/// command gives back when it ends (see `VfsState::command_ended`).
pub(crate) fn snapshot(
    daemon: &crate::service::Daemon,
    workspace: &mut Workspace,
    invocation: &Invocation,
    _revsets: &Revsets,
    held: &mut crate::vfs::HeldNotices,
) -> Result<(Arc<ReadonlyRepo>, SnapshotInfo), DaemonError> {
    let mut notices = Vec::new();
    // As stock jj: no snapshot at another operation than head.
    if crate::vfs::flow::is_vfs(workspace)
        && matches!(invocation.at_operation.as_deref(), None | Some("@"))
    {
        let repo = crate::vfs::flow::snapshot(daemon, workspace, invocation, &mut notices, held)?;
        return Ok((repo, SnapshotInfo { notices }));
    }
    let repo = load_repo_reporting(workspace, invocation, &mut notices)?;
    Ok((repo, SnapshotInfo { notices }))
}

/// Revset helpers bound to a workspace environment.
pub struct Revsets {
    env: WorkspaceEnvironment,
    extensions: Arc<RevsetExtensions>,
    /// The invocation's settings, for the commit summaries in errors.
    settings: UserSettings,
}

impl Revsets {
    /// Builds the environment (aliases, immutable heads) for an invocation.
    pub fn new(workspace: &Workspace, invocation: &Invocation) -> Result<Self, DaemonError> {
        let ui = Ui::null();
        let revset_aliases =
            load_revset_aliases(&ui, &invocation.config).map_err(DaemonError::config_load)?;
        let fileset_aliases =
            load_fileset_aliases(&ui, &invocation.config).map_err(DaemonError::config_load)?;
        let extensions = Arc::new(RevsetExtensions::new());
        let mut diagnostics = WorkspaceEnvironmentDiagnostics::new();
        let env = WorkspaceEnvironment::new(
            &mut diagnostics,
            workspace,
            &invocation.cwd,
            extensions.clone(),
            fileset_aliases,
            revset_aliases,
        )
        .map_err(DaemonError::config_load)?;
        Ok(Self {
            env,
            extensions,
            settings: invocation.settings.clone(),
        })
    }

    /// The workspace environment.
    pub fn env(&self) -> &WorkspaceEnvironment {
        &self.env
    }

    /// Parses `text`, failing like stock jj (`CommandError::from`).
    pub fn parse(&self, text: &str) -> Result<Arc<UserRevsetExpression>, DaemonError> {
        self.parse_union(&[text])
    }

    /// Parses each of `texts` on its own and unions them, as stock jj does
    /// for repeated `-r` arguments (`parse_union_revsets`).
    pub fn parse_union(
        &self,
        texts: &[impl AsRef<str>],
    ) -> Result<Arc<UserRevsetExpression>, DaemonError> {
        let mut diagnostics = RevsetDiagnostics::new();
        let context = self.env.revset_parse_context();
        let expressions: Vec<_> = texts
            .iter()
            .map(|text| revset::parse(&mut diagnostics, text.as_ref(), &context))
            .collect::<Result<_, _>>()?;
        Ok(RevsetExpression::union_all(&expressions))
    }

    /// Evaluates `text` to commit IDs (reverse topological order).
    pub fn evaluate(
        &self,
        repo: &dyn jj_lib::repo::Repo,
        text: &str,
    ) -> Result<Vec<CommitId>, DaemonError> {
        self.evaluate_expression(repo, self.parse(text)?)
    }

    /// Evaluates `expression` to commit IDs (reverse topological order).
    pub fn evaluate_expression(
        &self,
        repo: &dyn jj_lib::repo::Repo,
        expression: Arc<UserRevsetExpression>,
    ) -> Result<Vec<CommitId>, DaemonError> {
        let id_prefix_context = self.env.new_id_prefix_context();
        let evaluator = RevsetExpressionEvaluator::new(
            repo,
            self.extensions.clone(),
            &id_prefix_context,
            expression,
        );
        let stream = evaluator
            .evaluate_to_commit_ids()
            .block_on()
            // Fail like stock jj (`CommandError::from`), with its cause chain
            // and hints.
            .map_err(|err: UserRevsetEvaluationError| {
                DaemonError::from_command_error("REVSET_RESOLUTION", &CommandError::from(err))
            })?;
        let ids: Vec<Result<CommitId, _>> = stream.collect::<Vec<_>>().block_on();
        ids.into_iter()
            .map(|id| {
                id.map_err(|err| {
                    DaemonError::from_command_error("REVSET_EVALUATION", &CommandError::from(err))
                })
            })
            .collect()
    }

    /// Evaluates `text` to exactly one commit.
    pub fn single(&self, repo: &dyn jj_lib::repo::Repo, text: &str) -> Result<Commit, DaemonError> {
        let ids = self.evaluate(repo, text)?;
        match ids.as_slice() {
            [id] => repo.store().get_commit(id).map_err(DaemonError::internal),
            [] => Err(DaemonError::invalid(
                "REVSET_RESOLUTION",
                format!("Revset `{text}` didn't resolve to any revisions"),
            )),
            _ => Err(DaemonError::invalid(
                "REVSET_RESOLUTION",
                format!("Revset `{text}` resolved to more than one revision"),
            )),
        }
    }

    /// Checks that none of `ids` is immutable (`immutable_heads()`).
    /// Whether `id` is in `immutable_heads()::` (or is the root).
    /// Whether `id` is in the immutable set, for WorkingCopyBecameImmutable
    /// after a transaction. As in stock jj: with `ignore_immutable`, only
    /// `root()` is immutable; if the set's symbols don't resolve, the check
    /// is skipped, since it isn't needed for correctness. An evaluation error
    /// fails.
    pub fn became_immutable(
        &self,
        repo: &dyn jj_lib::repo::Repo,
        id: &CommitId,
        ignore_immutable: bool,
    ) -> Result<bool, DaemonError> {
        let Ok(immutable) = self
            .env
            .resolve_immutable_expression(repo, ignore_immutable)
            .block_on()
        else {
            return Ok(false);
        };
        let empty = immutable
            .intersection(&RevsetExpression::commit(id.clone()))
            .evaluate(repo)
            .map_err(evaluation_error)?
            .is_empty()
            .block_on()
            .map_err(evaluation_error)?;
        Ok(!empty)
    }

    /// Whether `id` is in the immutable set (`immutable_heads()::`, or the
    /// root). Unlike [`Self::became_immutable`], a set whose symbols don't
    /// resolve is an error, for callers that must not rewrite a commit they
    /// can't tell is mutable.
    pub fn is_immutable(
        &self,
        repo: &dyn jj_lib::repo::Repo,
        id: &CommitId,
    ) -> Result<bool, DaemonError> {
        let immutable = self
            .env
            .resolve_immutable_expression(repo, false)
            .block_on()
            .map_err(invalid_immutable_heads)?;
        let empty = immutable
            .intersection(&RevsetExpression::commit(id.clone()))
            .evaluate(repo)
            .map_err(evaluation_error)?
            .is_empty()
            .block_on()
            .map_err(evaluation_error)?;
        Ok(!empty)
    }

    /// Fails with stock jj's config error if a symbol in the immutable set
    /// doesn't resolve. Stock jj resolves the set at the end of every
    /// transaction, when it rebases descendants; with `ignore_immutable`, the
    /// set is only `root()`.
    pub fn check_immutable_heads(
        &self,
        repo: &dyn jj_lib::repo::Repo,
        ignore_immutable: bool,
    ) -> Result<(), DaemonError> {
        self.env
            .resolve_immutable_expression(repo, ignore_immutable)
            .block_on()
            .map(drop)
            .map_err(invalid_immutable_heads)
    }

    /// Refuses to rewrite `ids` if one of them is immutable, as stock jj's
    /// `check_rewritable` does, with its hints. The caller skips this with
    /// `--ignore-immutable`.
    pub fn check_rewritable(
        &self,
        repo: &ReadonlyRepo,
        ids: &[CommitId],
    ) -> Result<(), DaemonError> {
        if ids.is_empty() {
            return Ok(());
        }
        let root = repo.store().root_commit_id();
        for id in ids {
            if id == root {
                return Err(DaemonError::precondition(
                    "IMMUTABLE_COMMIT",
                    "The root commit 000000000000 is immutable",
                ));
            }
        }
        // A symbol in `immutable_heads()` that doesn't resolve is a config
        // error in stock jj: "Invalid `revset-aliases.immutable_heads()`".
        let immutable = self
            .env
            .resolve_immutable_expression(repo, false)
            .block_on()
            .map_err(invalid_immutable_heads)?;
        // Like stock jj, look only at the first hit, and refuse the rewrite
        // if the immutable set can't be evaluated.
        let to_rewrite = RevsetExpression::commits(ids.to_vec());
        let first_hit = immutable
            .intersection(&to_rewrite)
            .evaluate(repo)
            .map_err(evaluation_error)?
            .stream()
            .next()
            .block_on();
        let hit_id = first_hit
            .as_ref()
            .and_then(|hit| hit.as_ref().ok())
            .cloned();
        let Err(mut err) = check_first_immutable_hit(first_hit) else {
            return Ok(());
        };
        // As in stock jj, an error building the hints (e.g. a broken
        // `templates.commit_summary`) is the command's error.
        if let Some(id) = hit_id {
            let hints = self.immutable_commit_hints(repo, &immutable, &to_rewrite, &id)?;
            err.set_hints(&hints);
        }
        Err(err)
    }

    /// Stock jj's hints for an error that refuses to rewrite the immutable
    /// commit `id`: its summary, and how many immutable commits rewriting
    /// `to_rewrite` would rewrite.
    fn immutable_commit_hints(
        &self,
        repo: &ReadonlyRepo,
        immutable: &Arc<revset::ResolvedRevsetExpression>,
        to_rewrite: &Arc<revset::ResolvedRevsetExpression>,
        id: &CommitId,
    ) -> Result<Vec<jj_cli::command_error::ErrorHint>, DaemonError> {
        let commit = repo.store().get_commit(id).map_err(DaemonError::internal)?;
        let rewrite_count = immutable
            .intersection(&to_rewrite.descendants())
            .evaluate(repo)
            .map_err(evaluation_error)?
            .count_estimate()
            .block_on()
            .map_err(evaluation_error)?;
        let templates = crate::query::Templates::new(repo, self, self.settings.config())?;
        let text = self
            .settings
            .get_string("templates.commit_summary")
            .map_err(DaemonError::config)?;
        let template = templates.commit_template(&text, &["commit"])?;
        Ok(jj_cli::cli_util::immutable_commit_hints(
            &commit,
            &template,
            rewrite_count,
        ))
    }
}

fn check_first_immutable_hit(
    hit: Option<Result<CommitId, revset::RevsetEvaluationError>>,
) -> Result<(), DaemonError> {
    match hit {
        None => Ok(()),
        Some(Ok(id)) => Err(DaemonError::precondition(
            "IMMUTABLE_COMMIT",
            format!("Commit {} is immutable", &id.hex()[..12]),
        )),
        Some(Err(err)) => Err(evaluation_error(err)),
    }
}

/// A symbol in the immutable set that doesn't resolve: a config error in
/// stock jj.
fn invalid_immutable_heads(err: jj_frontend::runner::RunnerError) -> DaemonError {
    DaemonError::from_command_error("INVALID_IMMUTABLE_HEADS", &CommandError::from(err))
}

/// An error evaluating the immutable set.
fn evaluation_error(err: revset::RevsetEvaluationError) -> DaemonError {
    DaemonError::from_command_error("REVSET_EVALUATION", &CommandError::from(err))
}

/// Restores the portions of a view that `jj undo` restores (relocated from
/// `cli/src/commands/operation/mod.rs`, DEFAULT_REVERT_WHAT = repo + remote
/// tracking).
pub fn view_restored_for_undo(
    being_restored: &jj_lib::op_store::View,
    current: &jj_lib::op_store::View,
) -> jj_lib::op_store::View {
    jj_lib::op_store::View {
        head_ids: being_restored.head_ids.clone(),
        local_bookmarks: being_restored.local_bookmarks.clone(),
        local_tags: being_restored.local_tags.clone(),
        remote_views: being_restored.remote_views.clone(),
        git_refs: current.git_refs.clone(),
        git_heads: current.git_heads.clone(),
        wc_commit_ids: being_restored.wc_commit_ids.clone(),
    }
}

/// Resolves `jj undo`'s target: (operation being undone, operation restored
/// to), walking the undo stack like `cmd_undo`.
pub fn undo_targets(repo: &ReadonlyRepo) -> Result<(Operation, Operation), DaemonError> {
    let loader = repo.loader();
    let load = |hex: &str| -> Result<Operation, DaemonError> {
        let id = OperationId::try_from_hex(hex).ok_or_else(|| {
            DaemonError::internal("Failed to parse ID of target operation in undo-stack")
        })?;
        loader
            .load_operation(&id)
            .block_on()
            .map_err(DaemonError::internal)
    };
    let mut target = repo.operation().clone();
    if let Some(hex) = target
        .metadata()
        .description
        .strip_prefix(UNDO_OP_DESC_PREFIX)
    {
        target = load(hex)?;
    }
    let parents = target.parents().block_on().map_err(DaemonError::internal)?;
    let mut parent = match parents.as_slice() {
        [parent] => parent.clone(),
        [] => {
            return Err(DaemonError::precondition(
                "UNDO_ROOT",
                "Cannot undo root operation",
            ));
        }
        _ => {
            return Err(DaemonError::precondition(
                "UNDO_MERGE",
                "Cannot undo a merge operation",
            ));
        }
    };
    if let Some(hex) = parent
        .metadata()
        .description
        .strip_prefix(UNDO_OP_DESC_PREFIX)
    {
        parent = load(hex)?;
    }
    Ok((target, parent))
}

/// Applies the transaction attributes recorded on every operation.
pub fn start_transaction(
    repo: &Arc<ReadonlyRepo>,
    invocation: &Invocation,
    workspace: &WorkspaceNameBuf,
) -> Transaction {
    let mut tx = repo.start_transaction();
    tx.set_workspace_name(workspace);
    for (key, value) in &invocation.attributes {
        tx.set_attribute(key.clone(), value.clone());
    }
    tx
}

/// Edits `target` in `workspace`; no-op when already editing it (jj `edit`).
pub fn edit_workspace(
    mut_repo: &mut MutableRepo,
    workspace: WorkspaceNameBuf,
    target: &Commit,
) -> Result<(), DaemonError> {
    if mut_repo.view().get_wc_commit_id(&workspace) == Some(target.id()) {
        return Ok(());
    }
    mut_repo
        .edit(workspace, target)
        .block_on()
        .map_err(DaemonError::internal)
}

/// Sets a local bookmark to a commit.
pub fn set_bookmark(mut_repo: &mut MutableRepo, name: &str, target: Option<&CommitId>) {
    let name: RefNameBuf = name.into();
    let target = target.map_or_else(RefTarget::absent, |id| RefTarget::normal(id.clone()));
    mut_repo.set_local_bookmark_target(&name, target);
}

/// Merges parent trees for a new commit.
pub fn merged_parent_tree(
    mut_repo: &MutableRepo,
    parents: &[Commit],
) -> Result<jj_lib::merged_tree::MergedTree, DaemonError> {
    rewrite::merge_commit_trees(mut_repo, parents)
        .block_on()
        .map_err(DaemonError::internal)
}

/// Checks out the workspace's working-copy commit of `new_repo` on disk, as
/// jj-cli's `update_working_copy` does after publishing.
pub fn update_working_copy(
    workspace: &mut Workspace,
    old_repo: &ReadonlyRepo,
    new_repo: &ReadonlyRepo,
) -> Result<Option<jj_lib::working_copy::CheckoutStats>, DaemonError> {
    let name = workspace.workspace_name().to_owned();
    let Some(new_id) = new_repo.view().get_wc_commit_id(&name).cloned() else {
        return Ok(None);
    };
    let new_commit = new_repo
        .store()
        .get_commit(&new_id)
        .map_err(DaemonError::internal)?;
    // jj-lib refuses the checkout if the working copy doesn't record
    // `old_repo`'s `@` (`ConcurrentCheckout`). A VFS workspace skips that
    // check: its command lock serialises everything that moves its working
    // copy, its snapshot has just brought the working copy to `@`, and jjfsd
    // already serves the new `@` (`check_out_before_publish`), which the
    // working copy must record whatever it recorded before.
    let old_tree = match old_repo
        .view()
        .get_wc_commit_id(&name)
        .filter(|_| !crate::vfs::flow::is_vfs(workspace))
    {
        Some(id) => Some(
            old_repo
                .store()
                .get_commit(id)
                .map_err(DaemonError::internal)?
                .tree(),
        ),
        None => None,
    };
    let stats = workspace
        .check_out(new_repo.op_id().clone(), old_tree.as_ref(), &new_commit)
        .block_on()
        .map_err(|err| DaemonError::precondition("CHECKOUT_FAILED", err))?;
    Ok(Some(stats))
}

/// The bookmarks `experimental-advance-branches` lets `jj commit` move, as
/// jj-cli's `load_advance_bookmarks_matcher`: None if no bookmark is
/// enabled. The warnings stock jj prints while it parses the patterns go to
/// `warnings`.
pub fn advance_bookmarks_matcher(
    settings: &jj_lib::settings::UserSettings,
    warnings: &mut Vec<crate::query::ReportLine>,
) -> Result<Option<jj_lib::str_util::StringMatcher>, DaemonError> {
    let get = |key: &str| -> Result<Vec<String>, DaemonError> {
        settings
            .get(jj_lib::config::ConfigNamePathBuf::from_iter([
                "experimental-advance-branches",
                key,
            ]))
            .map_err(DaemonError::config)
    };
    let enabled = get("enabled-branches")?;
    let disabled = get("disabled-branches")?;
    // Both are parsed first, so that an invalid pattern fails even when no
    // bookmark is enabled.
    let mut parse = |names: &[String]| {
        // jj-cli's parse_union_name_patterns gives the error stock jj
        // reports, but prints its warnings to the Ui; parse again for them.
        let expression =
            jj_cli::revset_util::parse_union_name_patterns(&jj_cli::ui::Ui::null(), names)
                .map_err(|err| DaemonError::from_command_error("NAME_PATTERN", &err))?;
        let mut diagnostics = RevsetDiagnostics::new();
        for name in names {
            // It parsed above, so only the diagnostics are new.
            revset::parse_string_expression(&mut diagnostics, name).ok();
        }
        warnings.extend(crate::query::parse_diagnostic_lines(
            "In name pattern",
            &diagnostics,
        ));
        Ok::<_, DaemonError>(expression)
    };
    let enabled_expression = parse(&enabled)?;
    let disabled_expression = parse(&disabled)?;
    if enabled.is_empty() {
        return Ok(None);
    }
    let expression = enabled_expression.intersection(disabled_expression.negated());
    Ok(Some(expression.to_matcher()))
}

#[cfg(test)]
mod tests {
    use jj_lib::revset::RevsetEvaluationError;

    use super::*;

    /// An operation-heads store that jj-server refuses: every call fails as
    /// jj-server-lib's store fails on a status `UNAUTHENTICATED`.
    #[derive(Debug)]
    struct RefusedOpHeads;

    fn refused() -> jj_lib::op_heads_store::OpHeadsStoreError {
        jj_lib::op_heads_store::OpHeadsStoreError::Read(Box::new(
            tonic_jj_server::Status::unauthenticated("missing bearer token"),
        ))
    }

    #[async_trait::async_trait]
    impl jj_lib::op_heads_store::OpHeadsStore for RefusedOpHeads {
        fn name(&self) -> &'static str {
            "refused"
        }

        async fn update_op_heads(
            &self,
            _old_ids: &[OperationId],
            _new_id: &OperationId,
        ) -> Result<(), jj_lib::op_heads_store::OpHeadsStoreError> {
            Err(refused())
        }

        async fn get_op_heads(
            &self,
        ) -> Result<Vec<OperationId>, jj_lib::op_heads_store::OpHeadsStoreError> {
            Err(refused())
        }

        async fn lock(
            &self,
        ) -> Result<
            Box<dyn jj_lib::op_heads_store::OpHeadsStoreLock + '_>,
            jj_lib::op_heads_store::OpHeadsStoreError,
        > {
            Err(refused())
        }
    }

    /// A repository whose operation heads jj-server refuses to read fails to
    /// load with `SERVER_AUTH_FAILED`, which says what to fix, not with an
    /// internal "Failed to read operation heads"; jj-server's message stays
    /// in the cause chain.
    #[test]
    fn test_a_refused_token_fails_the_load_as_such() {
        let temp_dir = tempfile::tempdir().unwrap();
        let settings = crate::vfs::testutil::settings();
        let (workspace, _) = Workspace::init_simple(
            &settings,
            temp_dir.path(),
            jj_lib::ref_name::WorkspaceName::DEFAULT,
        )
        .block_on()
        .unwrap();
        let repo_loader = workspace.repo_loader();
        let loader = RepoLoader::new(
            settings.clone(),
            repo_loader.store().clone(),
            repo_loader.workspace_store().clone(),
            repo_loader.op_store().clone(),
            Arc::new(RefusedOpHeads),
            repo_loader.index_store().clone(),
            repo_loader.submodule_store().clone(),
        );
        let invocation = Invocation {
            workspace: jj_daemon_api::v1alpha::WorkspaceRef::default(),
            cwd: temp_dir.path().to_owned(),
            workspace_root: temp_dir.path().to_owned(),
            config: settings.config().clone(),
            settings,
            at_operation: None,
            attributes: vec![],
            environment: vec![],
            created: std::time::Instant::now(),
            vfs: false,
        };
        let err = load_with(&loader, &workspace, &invocation, &mut vec![]).unwrap_err();
        assert_eq!(err.code, tonic::Code::Unauthenticated, "{err:?}");
        assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
        assert_eq!(
            err.message,
            "jj-server refused the request: missing or invalid token"
        );
        assert_eq!(err.sources[0], "Failed to read operation heads", "{err:?}");
        assert!(
            err.sources
                .iter()
                .any(|source| source.contains("missing bearer token")),
            "{err:?}"
        );
        assert!(
            err.hints[0].contains("JJ_SERVER_CLIENT_AUTH_TOKEN"),
            "{err:?}"
        );
    }

    /// Makes `root` look like a backing workspace in jj-server: its stores
    /// and the server's address.
    fn fake_server_backing(root: &std::path::Path) {
        let store = root.join(".jj").join("repo").join("store");
        std::fs::create_dir_all(&store).unwrap();
        std::fs::write(store.join("type"), "jj_server").unwrap();
        std::fs::write(
            store.join("config.toml"),
            "server_url = \"http://127.0.0.1:1\"\nrepo_id = \"repo\"\n",
        )
        .unwrap();
    }

    /// A backing workspace in jj-server re-created at the same path (a fresh
    /// copy of another machine's) gets another identity, so that its cache
    /// entry is reloaded.
    #[test]
    fn test_recreated_server_backing_gets_another_identity() {
        let temp_dir = tempfile::tempdir().unwrap();
        let root = temp_dir.path().join("backing");
        fake_server_backing(&root);
        let first = identity_of(&root);
        assert!(matches!(first, RepoIdentity::Server { .. }), "{first:?}");
        // Moved away first, so that the new directories can't reuse its
        // inodes.
        std::fs::rename(&root, temp_dir.path().join("old")).unwrap();
        fake_server_backing(&root);
        assert_ne!(identity_of(&root), first);
    }

    /// The identity of the backing workspace at `root`, as the workspace
    /// cache computes it.
    fn identity_of(root: &std::path::Path) -> RepoIdentity {
        let loader = default_workspace_loader_factory().create(root).unwrap();
        repo_identity(root, loader.repo_path()).unwrap()
    }

    /// A secondary workspace whose `.jj/repo` names the repository of one
    /// workspace. Returns its root and another workspace's repository.
    fn secondary_backing(temp_dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let [first, other] = ["first", "other"].map(|name| {
            let repo = temp_dir.join(name).join(".jj").join("repo");
            std::fs::create_dir_all(repo.join("store")).unwrap();
            repo
        });
        let root = temp_dir.join("secondary");
        std::fs::create_dir_all(root.join(".jj")).unwrap();
        std::fs::write(root.join(".jj").join("repo"), first.to_str().unwrap()).unwrap();
        (root, other)
    }

    /// A secondary workspace's identity is its repository's: rewriting its
    /// `.jj/repo` in place, keeping the inode, to name another repository
    /// changes it.
    #[test]
    fn test_secondary_backing_rewritten_in_place_gets_another_identity() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (root, other_repo) = secondary_backing(temp_dir.path());
        let first = identity_of(&root);
        std::fs::write(root.join(".jj").join("repo"), other_repo.to_str().unwrap()).unwrap();
        assert_ne!(identity_of(&root), first);
    }

    /// Replacing a secondary workspace's `.jj/repo` with an identical file
    /// (another inode) keeps its identity.
    #[test]
    fn test_secondary_backing_with_an_identical_repo_file_keeps_its_identity() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (root, _) = secondary_backing(temp_dir.path());
        let first = identity_of(&root);
        let repo_file = root.join(".jj").join("repo");
        let copy = temp_dir.path().join("repo-file");
        std::fs::copy(&repo_file, &copy).unwrap();
        std::fs::rename(&copy, &repo_file).unwrap();
        assert_eq!(identity_of(&root), first);
    }

    #[test]
    fn test_check_first_immutable_hit() {
        assert!(check_first_immutable_hit(None).is_ok());

        let id = CommitId::from_hex("0123456789abcdef0123456789abcdef01234567");
        let err = check_first_immutable_hit(Some(Ok(id))).unwrap_err();
        assert_eq!(err.reason, "IMMUTABLE_COMMIT");
        assert_eq!(err.message, "Commit 0123456789ab is immutable");

        // An evaluation error must not let the rewrite through.
        let err = check_first_immutable_hit(Some(Err(RevsetEvaluationError::Other(
            "index is unreadable".into(),
        ))))
        .unwrap_err();
        assert_eq!(err.code, tonic::Code::InvalidArgument);
        assert_eq!(err.reason, "REVSET_EVALUATION");
        assert_eq!(err.message, "index is unreadable");
    }
}
