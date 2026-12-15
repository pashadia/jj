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

//! Typed command recipes: one jj command becomes one transaction (or one
//! query). Clap-free so IDEs and scripts get jj's semantics; the thin CLI
//! maps `ArgMatches` to these parameters. Operation descriptions are not
//! produced here: the daemon derives them from `CommandKind` (ADR-02).

use jj_daemon_api::v1alpha;
use jj_daemon_api::v1alpha::action::Action as A;

#[cfg(test)]
mod revset_tests;

/// Per-invocation fields every request carries.
#[derive(Clone, Debug)]
pub struct Context {
    /// "invocations/{id}".
    pub invocation: String,
    /// The workspace, sent in every request.
    pub workspace: v1alpha::WorkspaceRef,
    /// Snapshot policy chosen for this command.
    pub snapshot_policy: v1alpha::SnapshotPolicy,
    /// `--ignore-immutable`.
    pub ignore_immutable: bool,
    /// Rendering of the change report.
    pub render: v1alpha::RenderOptions,
}

fn revset(text: &str) -> v1alpha::RevisionSet {
    v1alpha::RevisionSet {
        selector: Some(v1alpha::revision_set::Selector::Revset(text.to_owned())),
    }
}

fn commit_revset(text: &str) -> v1alpha::CommitSelector {
    v1alpha::CommitSelector {
        selector: Some(v1alpha::commit_selector::Selector::Revset(text.to_owned())),
    }
}

fn step_output(index: i32) -> v1alpha::CommitSelector {
    v1alpha::CommitSelector {
        selector: Some(v1alpha::commit_selector::Selector::StepOutput(
            v1alpha::StepOutputRef {
                step_index: index,
                field: v1alpha::StepOutputField::Commit.into(),
            },
        )),
    }
}

/// The union of `revisions` as one revset. A single revision goes as is, so
/// that jj-daemon's parse errors point at the text the user typed, as stock
/// jj's do.
fn union(revisions: &[String]) -> String {
    match revisions {
        [revision] => revision.clone(),
        _ => revisions
            .iter()
            .map(|r| format!("({r})"))
            .collect::<Vec<_>>()
            .join("|"),
    }
}

/// The union of path arguments as one fileset. Stock jj parses each argument
/// on its own, as a fileset expression and, when that fails and it has no
/// operator-like character, as a bare path. A single argument goes as is, and
/// jj-daemon does the same with it. Several are joined, so one that only a
/// bare path can be (it has a space, which no expression has between two
/// words) is quoted: `(a b)|(c)` would not parse.
fn fileset_union(paths: &[String]) -> String {
    // The characters of the grammar's `bare_string`: a name that has only
    // these and a space is no expression, and a name that has only these and
    // no space is one with the same meaning as the quoted path.
    let bare = |path: &str| {
        path.contains(' ')
            && path
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || !c.is_ascii() || " +-.@_*?[]/\\".contains(c))
    };
    match paths {
        [path] => path.clone(),
        paths => paths
            .iter()
            .map(|path| {
                if bare(path) {
                    format!("'{path}'")
                } else {
                    format!("({path})")
                }
            })
            .collect::<Vec<_>>()
            .join("|"),
    }
}

/// Revisions given as arguments, evaluated one by one in their order, as
/// jj-cli's `resolve_revsets_ordered` does: for new parents, whose order
/// matters. A single revision goes as a plain revset, which jj-daemon
/// evaluates the same way, so that a jj-daemon without the capability
/// `revision_set.revsets` takes it too; only several need `Revsets`.
fn ordered(revisions: &[String]) -> v1alpha::RevisionSet {
    match revisions {
        [revision] => revset(revision),
        _ => v1alpha::RevisionSet {
            selector: Some(v1alpha::revision_set::Selector::Revsets(v1alpha::Revsets {
                revsets: revisions.to_vec(),
            })),
        },
    }
}

/// `-m` paragraphs, or the editor when none were given.
fn description(paragraphs: Option<&[String]>) -> v1alpha::DescriptionSpec {
    let source = match paragraphs {
        Some(paragraphs) => {
            v1alpha::description_spec::Source::MessageParagraphs(v1alpha::MessageParagraphs {
                paragraphs: paragraphs.to_vec(),
            })
        }
        None => v1alpha::description_spec::Source::Editor(v1alpha::EditorDescription {
            intro: String::new(),
        }),
    };
    v1alpha::DescriptionSpec {
        source: Some(source),
        // As stock jj commit, describe and new.
        add_trailers: true,
    }
}

fn step(label: &str, action: A) -> v1alpha::Step {
    v1alpha::Step {
        label: label.to_owned(),
        action: Some(v1alpha::Action {
            action: Some(action),
        }),
    }
}

fn spec(
    context: &Context,
    command: v1alpha::CommandKind,
    steps: Vec<v1alpha::Step>,
) -> v1alpha::TransactionSpec {
    v1alpha::TransactionSpec {
        invocation: context.invocation.clone(),
        workspace: Some(context.workspace.clone()),
        transaction_id: new_transaction_id(),
        command: command.into(),
        custom_description: String::new(),
        snapshot_policy: context.snapshot_policy.into(),
        expected_operation_id: Vec::new(),
        ignore_immutable: context.ignore_immutable,
        integration: v1alpha::IntegrationPolicy::Publish.into(),
        steps,
        end: v1alpha::TransactionEnd::Finish.into(),
        report_render: Some(context.render.clone()),
        interaction_timeout_seconds: 0,
        // Every recipe sends an explicit description where it wants none.
        uniform_default_description: true,
    }
}

/// A fresh UUID4 transaction id (idempotency key).
#[must_use]
pub fn new_transaction_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// `jj commit [-m ...]`: describe @, new on top keeping @'s tree, advance
/// bookmarks, move every workspace editing @. One transaction, one op.
#[must_use]
pub fn commit(context: &Context, paragraphs: Option<&[String]>) -> v1alpha::TransactionSpec {
    let steps = vec![
        step(
            "describe",
            A::Rewrite(v1alpha::RewriteAction {
                commits: Some(revset("@")),
                description: Some(description(paragraphs)),
                // As stock jj: @ is rewritten even if nothing changes.
                force_rewrite: true,
                ..Default::default()
            }),
        ),
        step(
            "new",
            A::NewCommit(v1alpha::NewCommitAction {
                location: Some(v1alpha::Location {
                    onto: Some(v1alpha::RevisionSet {
                        selector: Some(v1alpha::revision_set::Selector::StepOutput(
                            v1alpha::StepOutputRef {
                                step_index: 0,
                                field: v1alpha::StepOutputField::Commit.into(),
                            },
                        )),
                    }),
                    ..Default::default()
                }),
                tree: Some(v1alpha::TreeRef {
                    source: Some(v1alpha::tree_ref::Source::CommitTree(commit_revset("@"))),
                }),
                // As stock jj commit: the new `@` is undescribed, without
                // `templates.new_description`, the default when no
                // description is sent.
                description: Some(v1alpha::DescriptionSpec {
                    source: Some(v1alpha::description_spec::Source::Exact(String::new())),
                    add_trailers: false,
                }),
            }),
        ),
        step(
            "advance bookmarks",
            A::AdvanceBookmarks(v1alpha::AdvanceBookmarksAction {
                from: Some(revset("@-")),
                to: Some(step_output(0)),
            }),
        ),
        step(
            "move workspaces",
            A::SetWorkingCopy(v1alpha::SetWorkingCopyAction {
                commit: Some(step_output(1)),
                mode: v1alpha::WorkingCopyMode::Edit.into(),
                workspaces: Some(v1alpha::set_working_copy_action::Workspaces::AllEditing(
                    commit_revset("@"),
                )),
            }),
        ),
    ];
    spec(context, v1alpha::CommandKind::Commit, steps)
}

/// `jj file untrack PATHS`: one `SetTracking` step with `track = false`.
/// jj parses each path as a fileset and takes their union.
#[must_use]
pub fn file_untrack(context: &Context, paths: &[String]) -> v1alpha::TransactionSpec {
    let steps = vec![step(
        "untrack",
        A::SetTracking(v1alpha::SetTrackingAction {
            fileset: fileset_union(paths),
            track: false,
            include_ignored: false,
        }),
    )];
    spec(context, v1alpha::CommandKind::File, steps)
}

/// `jj describe [REVS] [-m ...]`.
#[must_use]
pub fn describe(
    context: &Context,
    revisions: &[String],
    paragraphs: Option<&[String]>,
) -> v1alpha::TransactionSpec {
    let target = if revisions.is_empty() {
        "@".to_owned()
    } else {
        union(revisions)
    };
    let steps = vec![step(
        "describe",
        A::Rewrite(v1alpha::RewriteAction {
            commits: Some(revset(&target)),
            description: Some(description(paragraphs)),
            descendants: v1alpha::DescendantMode::Rebase.into(),
            ..Default::default()
        }),
    )];
    spec(context, v1alpha::CommandKind::Describe, steps)
}

/// `jj new [REVS] [-m ...] [--no-edit]`.
#[must_use]
pub fn new_commit(
    context: &Context,
    revisions: &[String],
    paragraphs: &[String],
    no_edit: bool,
) -> v1alpha::TransactionSpec {
    let parents = if revisions.is_empty() {
        revset("@")
    } else {
        ordered(revisions)
    };
    let mut steps = vec![step(
        "new",
        A::NewCommit(v1alpha::NewCommitAction {
            location: Some(v1alpha::Location {
                onto: Some(parents),
                ..Default::default()
            }),
            tree: None,
            description: (!paragraphs.is_empty()).then(|| description(Some(paragraphs))),
        }),
    )];
    if !no_edit {
        steps.push(step(
            "edit",
            A::SetWorkingCopy(v1alpha::SetWorkingCopyAction {
                commit: Some(step_output(0)),
                mode: v1alpha::WorkingCopyMode::Edit.into(),
                workspaces: Some(v1alpha::set_working_copy_action::Workspaces::Current(
                    v1alpha::Selected {},
                )),
            }),
        ));
    }
    spec(context, v1alpha::CommandKind::New, steps)
}

/// `jj edit REV`.
#[must_use]
pub fn edit(context: &Context, revision: &str) -> v1alpha::TransactionSpec {
    let steps = vec![step(
        "edit",
        A::SetWorkingCopy(v1alpha::SetWorkingCopyAction {
            commit: Some(commit_revset(revision)),
            mode: v1alpha::WorkingCopyMode::Edit.into(),
            workspaces: Some(v1alpha::set_working_copy_action::Workspaces::Current(
                v1alpha::Selected {},
            )),
        }),
    )];
    spec(context, v1alpha::CommandKind::Edit, steps)
}

/// `jj abandon [REVS]`.
#[must_use]
pub fn abandon(
    context: &Context,
    revisions: &[String],
    retain_bookmarks: bool,
) -> v1alpha::TransactionSpec {
    let target = if revisions.is_empty() {
        "@".to_owned()
    } else {
        union(revisions)
    };
    let steps = vec![step(
        "abandon",
        A::Abandon(v1alpha::AbandonAction {
            commits: Some(revset(&target)),
            retain_bookmarks,
            ..Default::default()
        }),
    )];
    spec(context, v1alpha::CommandKind::Abandon, steps)
}

/// `jj bookmark create|set NAMES -r REV` (`create` requires new names).
#[must_use]
pub fn bookmark_set(
    context: &Context,
    names: &[String],
    revision: &str,
    create: bool,
    allow_backwards: bool,
) -> v1alpha::TransactionSpec {
    let steps = vec![step(
        "bookmark",
        A::SetRef(v1alpha::SetRefAction {
            kind: v1alpha::RefKind::Bookmark.into(),
            names: names.to_vec(),
            target: Some(v1alpha::set_ref_action::Target::Commit(commit_revset(
                revision,
            ))),
            require_new: create,
            allow_backwards,
            ..Default::default()
        }),
    )];
    spec(context, v1alpha::CommandKind::Bookmark, steps)
}

/// `jj bookmark delete NAMES`.
#[must_use]
pub fn bookmark_delete(context: &Context, names: &[String]) -> v1alpha::TransactionSpec {
    let steps = vec![step(
        "bookmark",
        A::SetRef(v1alpha::SetRefAction {
            kind: v1alpha::RefKind::Bookmark.into(),
            names: names.to_vec(),
            target: Some(v1alpha::set_ref_action::Target::Delete(
                v1alpha::Selected {},
            )),
            ..Default::default()
        }),
    )];
    spec(context, v1alpha::CommandKind::Bookmark, steps)
}

/// `jj undo`.
#[must_use]
pub fn undo(context: &Context, allow_cross_workspace: bool) -> v1alpha::TransactionSpec {
    let steps = vec![step(
        "undo",
        A::OperationRestore(v1alpha::OperationRestoreAction {
            target: Some(v1alpha::operation_restore_action::Target::Undo(
                v1alpha::Selected {},
            )),
            mode: v1alpha::OperationRestoreMode::Restore.into(),
            restore_repo: true,
            restore_remote_tracking: true,
            allow_cross_workspace,
        }),
    )];
    spec(context, v1alpha::CommandKind::Undo, steps)
}

/// `jj log` query.
#[must_use]
pub fn log(
    context: &Context,
    revisions: &[String],
    template: Option<&str>,
    limit: Option<usize>,
    no_graph: bool,
    reversed: bool,
) -> v1alpha::Query {
    let mut render = context.render.clone();
    render.template = template.unwrap_or_default().to_owned();
    render.graph = !no_graph;
    v1alpha::Query {
        invocation: context.invocation.clone(),
        workspace: Some(context.workspace.clone()),
        snapshot_policy: context.snapshot_policy.into(),
        render: Some(render),
        kind: Some(v1alpha::query::Kind::Log(v1alpha::LogQuery {
            revisions: (!revisions.is_empty()).then(|| revset(&union(revisions))),
            evolution: false,
            limit: limit.map_or(0, |l| i32::try_from(l).unwrap_or(i32::MAX)),
            reversed,
            patch: None,
            show: false,
        })),
    }
}

/// `jj status` query.
#[must_use]
pub fn status(context: &Context) -> v1alpha::Query {
    v1alpha::Query {
        invocation: context.invocation.clone(),
        workspace: Some(context.workspace.clone()),
        snapshot_policy: context.snapshot_policy.into(),
        render: Some(context.render.clone()),
        kind: Some(v1alpha::query::Kind::Status(v1alpha::StatusQuery {
            fileset: String::new(),
        })),
    }
}

/// `jj file show -r REV PATHS` query: the files' content, binary-safe.
#[must_use]
pub fn file_show(context: &Context, revision: &str, paths: &[String]) -> v1alpha::Query {
    v1alpha::Query {
        invocation: context.invocation.clone(),
        workspace: Some(context.workspace.clone()),
        snapshot_policy: context.snapshot_policy.into(),
        render: Some(context.render.clone()),
        kind: Some(v1alpha::query::Kind::File(v1alpha::FileQuery {
            revision: Some(commit_revset(revision)),
            // jj parses each path as a fileset and takes their union.
            fileset: fileset_union(paths),
            operation: Some(v1alpha::file_query::Operation::Show(v1alpha::Selected {})),
        })),
    }
}

/// `jj op log` query (compact rendering in the demo).
#[must_use]
pub fn op_log(context: &Context, limit: Option<usize>) -> v1alpha::Query {
    v1alpha::Query {
        invocation: context.invocation.clone(),
        workspace: Some(context.workspace.clone()),
        snapshot_policy: context.snapshot_policy.into(),
        render: Some(context.render.clone()),
        kind: Some(v1alpha::query::Kind::OperationLog(
            v1alpha::OperationLogQuery {
                from_operation: String::new(),
                limit: limit.map_or(0, |l| i32::try_from(l).unwrap_or(i32::MAX)),
                with_diff: false,
            },
        )),
    }
}

/// `jj diff [-r REV | --from A --to B] [format flags]`.
///
/// `-r REV` (default `@`) diffs the merged parents of REV against REV;
/// `--from/--to` diff two commits' trees (either defaults to `@`).
#[must_use]
pub fn diff(
    context: &Context,
    revision: Option<&str>,
    from_to: Option<(&str, &str)>,
    formats: &[v1alpha::DiffFormat],
    context_lines: Option<usize>,
) -> v1alpha::Query {
    let tree = |rev: &str| v1alpha::TreeRef {
        source: Some(v1alpha::tree_ref::Source::CommitTree(commit_revset(rev))),
    };
    let (source, destination) = match from_to {
        Some((from, to)) => (Some(tree(from)), Some(tree(to))),
        None => (None, Some(tree(revision.unwrap_or("@")))),
    };
    v1alpha::Query {
        invocation: context.invocation.clone(),
        workspace: Some(context.workspace.clone()),
        snapshot_policy: context.snapshot_policy.into(),
        render: Some(context.render.clone()),
        kind: Some(v1alpha::query::Kind::Diff(v1alpha::DiffQuery {
            source,
            destination,
            fileset: String::new(),
            formats: formats.iter().map(|f| (*f).into()).collect(),
            context_lines: context_lines.map_or(-1, |n| i32::try_from(n).unwrap_or(i32::MAX)),
        })),
    }
}

/// What `jj rebase` moves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RebaseTarget {
    /// `-r`: only these commits.
    Revisions,
    /// `-s`: these commits and their descendants.
    Sources,
    /// `-b`: the whole branch relative to the destination (default `@`).
    Branches,
}

/// Flags of `jj rebase`.
#[derive(Clone, Copy, Debug, Default)]
pub struct RebaseFlags {
    /// `--skip-emptied`.
    pub skip_emptied: bool,
    /// `--keep-divergent`.
    pub keep_divergent: bool,
    /// `--simplify-parents`.
    pub simplify_parents: bool,
}

/// `jj rebase -r|-s|-b REVS -o DEST` (one `MoveCommits` step).
#[must_use]
pub fn rebase(
    context: &Context,
    target: RebaseTarget,
    revisions: &[String],
    onto: &[String],
    flags: RebaseFlags,
) -> v1alpha::TransactionSpec {
    let set = revset(&if revisions.is_empty() {
        "@".to_owned()
    } else {
        union(revisions)
    });
    let target = Some(match target {
        RebaseTarget::Revisions => v1alpha::move_commits_action::Target::Revisions(set),
        RebaseTarget::Sources => v1alpha::move_commits_action::Target::Sources(set),
        RebaseTarget::Branches => v1alpha::move_commits_action::Target::Branches(set),
    });
    let steps = vec![step(
        "rebase",
        A::MoveCommits(v1alpha::MoveCommitsAction {
            target,
            location: Some(v1alpha::Location {
                onto: Some(ordered(onto)),
                insert_after: None,
                insert_before: None,
            }),
            skip_emptied: flags.skip_emptied,
            simplify_parents: flags.simplify_parents,
            keep_divergent: flags.keep_divergent,
        }),
    )];
    spec(context, v1alpha::CommandKind::Rebase, steps)
}

/// `jj show [REVS] [-T TEMPLATE] [--no-patch] [--reversed] [format flags]`.
#[must_use]
pub fn show(
    context: &Context,
    revisions: &[String],
    template: Option<&str>,
    formats: &[v1alpha::DiffFormat],
    context_lines: Option<usize>,
    no_patch: bool,
    reversed: bool,
) -> v1alpha::Query {
    let mut render = context.render.clone();
    render.template = template.unwrap_or_default().to_owned();
    render.graph = false;
    let patch = (!no_patch).then(|| v1alpha::DiffQuery {
        source: None,
        destination: None,
        fileset: String::new(),
        formats: formats.iter().map(|f| (*f).into()).collect(),
        context_lines: context_lines.map_or(-1, |n| i32::try_from(n).unwrap_or(i32::MAX)),
    });
    v1alpha::Query {
        invocation: context.invocation.clone(),
        workspace: Some(context.workspace.clone()),
        snapshot_policy: context.snapshot_policy.into(),
        render: Some(render),
        kind: Some(v1alpha::query::Kind::Log(v1alpha::LogQuery {
            revisions: Some(revset(&if revisions.is_empty() {
                "@".to_owned()
            } else {
                union(revisions)
            })),
            evolution: false,
            limit: 0,
            reversed,
            patch,
            show: true,
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context() -> Context {
        Context {
            invocation: "invocations/1".to_owned(),
            workspace: v1alpha::WorkspaceRef::default(),
            snapshot_policy: v1alpha::SnapshotPolicy::default(),
            ignore_immutable: false,
            render: v1alpha::RenderOptions::default(),
        }
    }

    fn new_commit_description(
        spec: &v1alpha::TransactionSpec,
    ) -> Option<&v1alpha::DescriptionSpec> {
        spec.steps
            .iter()
            .find_map(|step| match step.action.as_ref()?.action.as_ref()? {
                A::NewCommit(new) => Some(new),
                _ => None,
            })
            .expect("a new-commit step")
            .description
            .as_ref()
    }

    /// As stock jj commit, the new `@` gets an empty description, not
    /// `templates.new_description`, and no trailers.
    #[test]
    fn test_commit_leaves_the_new_commit_undescribed() {
        let paragraphs = ["message".to_owned()];
        let spec = commit(&context(), Some(&paragraphs));
        assert_eq!(
            new_commit_description(&spec),
            Some(&v1alpha::DescriptionSpec {
                source: Some(v1alpha::description_spec::Source::Exact(String::new())),
                add_trailers: false,
            })
        );
    }

    /// `jj file untrack` is one standalone untracking step: one path as it is,
    /// several as a union, never `track`.
    #[test]
    fn test_file_untrack() {
        let fileset = |paths: &[&str]| {
            let paths: Vec<String> = paths.iter().map(|path| (*path).to_owned()).collect();
            let spec = file_untrack(&context(), &paths);
            assert_eq!(spec.command(), v1alpha::CommandKind::File);
            let [step] = spec.steps.as_slice() else {
                panic!("one step expected: {spec:?}");
            };
            let Some(A::SetTracking(tracking)) = step.action.as_ref().unwrap().action.clone()
            else {
                panic!("not a set_tracking step: {step:?}");
            };
            assert!(!tracking.track && !tracking.include_ignored);
            tracking.fileset
        };
        assert_eq!(fileset(&["a b.env"]), "a b.env");
        assert_eq!(fileset(&["a", "b"]), "(a)|(b)");
        // A path with a space is no expression: quoted, it parses, as it
        // does for stock jj, which parses each argument on its own.
        assert_eq!(fileset(&["a b.env", "c"]), "'a b.env'|(c)");
        assert_eq!(fileset(&["c", "my dir/a b.env"]), "(c)|'my dir/a b.env'");
        // Expressions stay expressions, spaces and all.
        assert_eq!(fileset(&["a | b", "c"]), "(a | b)|(c)");
        assert_eq!(fileset(&["glob:*.env", "c"]), "(glob:*.env)|(c)");
    }

    /// `jj new` without `-m` leaves the description to jj-daemon, which
    /// renders `templates.new_description`; with `-m`, it sends the message.
    #[test]
    fn test_new_description() {
        let parents = ["@".to_owned()];
        let spec = new_commit(&context(), &parents, &[], false);
        assert_eq!(new_commit_description(&spec), None);
        let paragraphs = ["message".to_owned()];
        let spec = new_commit(&context(), &parents, &paragraphs, false);
        assert_eq!(
            new_commit_description(&spec),
            Some(&description(Some(&paragraphs)))
        );
    }
}
