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

//! Rendered queries, using jj-cli's own templater, formatter and graph log
//! as a library (proposal ADR-06): byte parity with standalone jj is the
//! acceptance test.

use std::cell::OnceCell;
use std::io::Write as _;
use std::sync::Arc;

use futures::StreamExt as _;
use futures::TryStreamExt as _;
use futures::stream;
use futures::stream::LocalBoxStream;
use jj_cli::cli_util::LogContentFormat;
use jj_cli::cli_util::load_template_aliases;
use jj_cli::commit_templater::CommitTemplateLanguage;
use jj_cli::commit_templater::CommitTemplateLanguageExtension;
use jj_cli::formatter::FormatterExt as _;
use jj_cli::formatter::PlainTextFormatter;
use jj_cli::graphlog::GraphStyle;
use jj_cli::graphlog::get_graphlog;
use jj_cli::template_builder;
use jj_cli::templater::TemplateRenderer;
use jj_cli::ui::Ui;
use jj_daemon_api::v1alpha;
use jj_lib::backend::CommitId;
use jj_lib::backend::MergedTreeValue;
use jj_lib::backend::MergedTreeValueExt as _;
use jj_lib::commit::Commit;
use jj_lib::config::ConfigLayer;
use jj_lib::config::ConfigSource;
use jj_lib::config::StackedConfig;
use jj_lib::conflicts::ConflictMaterializeOptions;
use jj_lib::conflicts::MaterializedTreeValue;
use jj_lib::conflicts::materialize_merge_result;
use jj_lib::conflicts::materialize_tree_value;
use jj_lib::file_util::copy_async_to_sync;
use jj_lib::fileset;
use jj_lib::fileset::FilePattern;
use jj_lib::fileset::FilesetDiagnostics;
use jj_lib::fileset::FilesetExpression;
use jj_lib::graph::GraphEdge;
use jj_lib::graph::GraphEdgeType;
use jj_lib::graph::TopoGroupedGraph;
use jj_lib::graph::reverse_graph;
use jj_lib::id_prefix::IdPrefixContext;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merged_tree::MergedTree;
use jj_lib::repo::ReadonlyRepo;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;
use jj_lib::settings::UserSettings;
use jj_lib::template_parser::TemplateAliasesMap;
use jj_lib::template_parser::TemplateDiagnostics;
use pollster::FutureExt as _;

use crate::engine::Revsets;
use crate::error::DaemonError;

/// Options for rendering, from `RenderOptions`.
#[derive(Clone, Debug)]
pub struct Render {
    /// "always", "never" or "debug".
    pub color: &'static str,
    /// Terminal width in columns (0 = default).
    pub width: i32,
}

/// A Ui that renders into buffers with the client's colour choice.
pub fn ui_for(config: &StackedConfig, render: &Render) -> Result<Ui, DaemonError> {
    let mut config = config.clone();
    let mut layer = ConfigLayer::empty(ConfigSource::CommandArg);
    layer
        .set_value("ui.color", render.color)
        .map_err(DaemonError::internal)?;
    if render.width > 0 {
        layer
            .set_value("ui.paginate", "never")
            .map_err(DaemonError::internal)?;
    }
    config.add_layer(layer);
    let mut ui = Ui::with_config(&config).map_err(DaemonError::config_load)?;
    if let Ok(width @ 1..) = usize::try_from(render.width) {
        ui.set_term_width(width);
    }
    Ok(ui)
}

/// Template machinery for one request.
pub struct Templates<'a> {
    repo: &'a ReadonlyRepo,
    revsets: &'a Revsets,
    id_prefix_context: IdPrefixContext,
    aliases: TemplateAliasesMap,
}

impl<'a> Templates<'a> {
    /// Builds the template environment.
    pub fn new(
        repo: &'a ReadonlyRepo,
        revsets: &'a Revsets,
        config: &StackedConfig,
    ) -> Result<Self, DaemonError> {
        let aliases =
            load_template_aliases(&Ui::null(), config).map_err(DaemonError::config_load)?;
        let id_prefix_context = revsets.env().new_id_prefix_context();
        Ok(Self {
            repo,
            revsets,
            id_prefix_context,
            aliases,
        })
    }

    fn language(&self) -> CommitTemplateLanguage<'_> {
        let env = self.revsets.env();
        let extensions: &[Arc<dyn CommitTemplateLanguageExtension>] = &[];
        CommitTemplateLanguage::new(
            self.repo,
            env.path_converter(),
            env.workspace_name(),
            env.revset_parse_context(),
            &self.id_prefix_context,
            env.immutable_expression(),
            env.conflict_marker_style(),
            extensions,
        )
    }

    /// Parses a commit template.
    pub fn commit_template(
        &self,
        text: &str,
        labels: &[&str],
    ) -> Result<TemplateRenderer<'_, Commit>, DaemonError> {
        let language = self.language();
        let mut diagnostics = TemplateDiagnostics::new();
        let template = template_builder::parse(&language, &mut diagnostics, text, &self.aliases)
            .map_err(|err| {
                // As stock jj reports it: the parse error's message, then the
                // error itself as the cause.
                DaemonError::from_command_error(
                    "TEMPLATE_PARSE",
                    &jj_cli::command_error::CommandError::from(err),
                )
            })?;
        Ok(template.labeled(labels.iter().copied()))
    }

    /// Parses a template over `Option<Commit>` (graph node symbols).
    pub fn node_template(
        &self,
        text: &str,
    ) -> Result<TemplateRenderer<'_, Option<Commit>>, DaemonError> {
        let language = self.language();
        let mut diagnostics = TemplateDiagnostics::new();
        let template = template_builder::parse(&language, &mut diagnostics, text, &self.aliases)
            .map_err(|err| DaemonError::invalid("TEMPLATE_PARSE", format!("{err}")))?;
        Ok(template.labeled(["log", "commit", "node"]))
    }
}

/// Arguments of a rendered `log` query.
#[derive(Clone, Debug, Default)]
pub struct LogArgs {
    /// Revsets (union); empty = `revsets.log`.
    pub revisions: Vec<String>,
    /// Template text; None = `templates.log`.
    pub template: Option<String>,
    /// `--limit`.
    pub limit: Option<usize>,
    /// `--no-graph`.
    pub no_graph: bool,
    /// `--reversed`.
    pub reversed: bool,
}

/// Renders `jj log` (mirrors `cli/src/commands/log.rs` without paths/patch).
pub fn render_log(
    repo: &Arc<ReadonlyRepo>,
    revsets: &Revsets,
    config: &StackedConfig,
    settings: &UserSettings,
    render: &Render,
    args: &LogArgs,
) -> Result<Vec<u8>, DaemonError> {
    let ui = ui_for(config, render)?;
    let expression = if args.revisions.is_empty() {
        revsets.parse(
            &settings
                .get_string("revsets.log")
                .map_err(DaemonError::config)?,
        )?
    } else {
        revsets.parse_union(&args.revisions)?
    };
    let ids = revsets.evaluate_expression(repo.as_ref(), expression.clone())?;
    // Read before the templates, and with `--no-graph` too, as stock jj does.
    let graph_style = GraphStyle::from_settings(settings).map_err(DaemonError::config)?;
    let use_elided_nodes = settings
        .get_bool("ui.log-synthetic-elided-nodes")
        .map_err(DaemonError::config)?;
    let with_content_format = LogContentFormat::new(&ui, settings).map_err(DaemonError::config)?;
    let templates = Templates::new(repo, revsets, config)?;
    let template_text = match &args.template {
        Some(text) => text.clone(),
        None => settings
            .get_string("templates.log")
            .map_err(DaemonError::config)?,
    };
    let template = templates.commit_template(&template_text, &["log", "commit"])?;
    let store = repo.store();
    let mut out: Vec<u8> = Vec::new();
    if args.no_graph {
        let mut ids = ids;
        if let Some(limit) = args.limit {
            ids.truncate(limit);
        }
        if args.reversed {
            ids.reverse();
        }
        let mut formatter = ui.new_formatter(&mut out);
        for id in ids {
            let commit = store.get_commit(&id).map_err(DaemonError::internal)?;
            with_content_format
                .write(formatter.as_mut(), async |formatter| {
                    template.format(&commit, formatter)
                })
                .block_on()
                .map_err(DaemonError::internal)?;
        }
        drop(formatter);
        return Ok(out);
    }
    let node_template = templates.node_template(
        &settings
            .get_string("templates.log_node")
            .map_err(DaemonError::config)?,
    )?;
    // Evaluate the graph with jj's prioritisation, like cmd_log.
    let id_prefix_context = revsets.env().new_id_prefix_context();
    let symbol_resolver = jj_lib::revset::SymbolResolver::new(
        repo.as_ref(),
        &[] as &[Box<dyn jj_lib::revset::SymbolResolverExtension>],
    )
    .with_id_prefix_context(&id_prefix_context);
    let resolved = expression
        .resolve_user_expression(repo.as_ref(), &symbol_resolver)
        .block_on()
        .map_err(|err| DaemonError::invalid("REVSET_RESOLUTION", err))?;
    let revset = resolved.evaluate().map_err(DaemonError::internal)?;
    let prio_text = settings
        .get_string("revsets.log-graph-prioritize")
        .map_err(DaemonError::config)?;
    let prio_ids = revsets.evaluate_expression(
        repo.as_ref(),
        revsets.parse(&prio_text)?.intersection(&expression),
    )?;

    let mut formatter = ui.new_formatter(&mut out);
    let mut graph = get_graphlog(&ui, graph_style, formatter.as_mut());
    let nodes: Vec<(CommitId, Vec<GraphEdge<CommitId>>)> = {
        let mut topo = TopoGroupedGraph::new(revset.stream_graph(), |id| id);
        for prio in prio_ids {
            topo.prioritize_branch(prio);
        }
        let forward: LocalBoxStream<_> = topo
            .stream()
            .take(args.limit.unwrap_or(usize::MAX))
            .boxed_local();
        let collected: Vec<_> = forward
            .try_collect()
            .block_on()
            .map_err(DaemonError::internal)?;
        if args.reversed {
            reverse_graph(
                collected.into_iter().map(Ok::<_, DaemonError>),
                |id: &CommitId| id,
            )?
        } else {
            collected
        }
    };
    let _ = stream::empty::<()>();
    for (commit_id, edges) in nodes {
        let commit = store
            .get_commit(&commit_id)
            .map_err(DaemonError::internal)?;
        let mut graphlog_edges = Vec::new();
        let mut missing_edge_id = None;
        let mut elided_targets = Vec::new();
        for edge in edges {
            match edge.edge_type {
                GraphEdgeType::Missing => missing_edge_id = Some(edge.target),
                GraphEdgeType::Direct => {
                    graphlog_edges.push(GraphEdge::direct((edge.target, false)));
                }
                GraphEdgeType::Indirect => {
                    if use_elided_nodes {
                        elided_targets.push(edge.target.clone());
                        graphlog_edges.push(GraphEdge::direct((edge.target, true)));
                    } else {
                        graphlog_edges.push(GraphEdge::indirect((edge.target, false)));
                    }
                }
            }
        }
        if let Some(missing) = missing_edge_id {
            graphlog_edges.push(GraphEdge::missing((missing, false)));
        }
        let mut buffer = Vec::new();
        let key = (commit.id().clone(), false);
        let within_graph = with_content_format.sub_width(graph.width(&key, &graphlog_edges));
        within_graph
            .write(ui.new_formatter(&mut buffer).as_mut(), async |formatter| {
                template.format(&commit, formatter)
            })
            .block_on()
            .map_err(DaemonError::internal)?;
        let commit = Some(commit.clone());
        graph
            .add_node(
                &key,
                &graphlog_edges,
                &|formatter| node_template.format(&commit, formatter),
                &String::from_utf8_lossy(&buffer),
            )
            .map_err(DaemonError::internal)?;
        for elided_target in elided_targets {
            let elided_key = (elided_target, true);
            let real_key = (elided_key.0.clone(), false);
            let edges = [GraphEdge::direct(real_key)];
            let mut buffer = Vec::new();
            let within_graph = with_content_format.sub_width(graph.width(&elided_key, &edges));
            within_graph
                .write(ui.new_formatter(&mut buffer).as_mut(), async |formatter| {
                    writeln!(formatter.labeled("elided"), "(elided revisions)")
                })
                .block_on()
                .map_err(DaemonError::internal)?;
            graph
                .add_node(
                    &elided_key,
                    &edges,
                    &|formatter| node_template.format(&None, formatter),
                    &String::from_utf8_lossy(&buffer),
                )
                .map_err(DaemonError::internal)?;
        }
    }
    drop(graph);
    drop(formatter);
    Ok(out)
}

/// Renders `commit_summary` lines for the post-transaction report, like
/// jj-cli's `WorkspaceReporter` ("Working copy  (@) now at: ...").
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors jj-cli's print_updated_working_copy_stats inputs"
)]
pub fn render_wc_report(
    repo: &Arc<ReadonlyRepo>,
    revsets: &Revsets,
    config: &StackedConfig,
    settings: &UserSettings,
    render: &Render,
    old_wc: Option<&CommitId>,
    workspace: &jj_lib::ref_name::WorkspaceName,
    stats: Option<&jj_lib::working_copy::CheckoutStats>,
) -> Result<Vec<u8>, DaemonError> {
    let mut out = Vec::new();
    let Some(new_wc_id) = repo.view().get_wc_commit_id(workspace).cloned() else {
        return Ok(out);
    };
    let checkout_line = stats
        .filter(|s| s.added_files > 0 || s.updated_files > 0 || s.removed_files > 0)
        .map(|s| {
            format!(
                "Added {} files, modified {} files, removed {} files\n",
                s.added_files, s.updated_files, s.removed_files
            )
        });
    if Some(&new_wc_id) == old_wc {
        out.extend(checkout_line.unwrap_or_default().into_bytes());
        return Ok(out);
    }
    let ui = ui_for(config, render)?;
    let templates = Templates::new(repo, revsets, config)?;
    let text = settings
        .get_string("templates.commit_summary")
        .map_err(DaemonError::config)?;
    let template = templates.commit_template(&text, &["commit"])?;
    let new_wc = repo
        .store()
        .get_commit(&new_wc_id)
        .map_err(DaemonError::internal)?;
    let mut formatter = ui.new_formatter(&mut out);
    write!(formatter, "Working copy  (@) now at: ").map_err(DaemonError::internal)?;
    template
        .format(&new_wc, formatter.as_mut())
        .map_err(DaemonError::internal)?;
    writeln!(formatter).map_err(DaemonError::internal)?;
    for parent in new_wc.parents().block_on().map_err(DaemonError::internal)? {
        write!(formatter, "Parent commit (@-)      : ").map_err(DaemonError::internal)?;
        template
            .format(&parent, formatter.as_mut())
            .map_err(DaemonError::internal)?;
        writeln!(formatter).map_err(DaemonError::internal)?;
    }
    if let Some(line) = checkout_line {
        write!(formatter, "{line}").map_err(DaemonError::internal)?;
    }
    drop(formatter);
    Ok(out)
}

/// One line of a command's own status output, printed before the
/// transaction report (e.g. "Abandoned 1 commits:", "Undid operation: ...").
#[derive(Clone, Debug)]
pub enum ReportLine {
    /// Plain text.
    Text(String),
    /// A "Warning: " line.
    Warning(String),
    /// A plain line that belongs to the warning before it (e.g. the error
    /// chain of a parse diagnostic), kept with `--quiet` as the warning is.
    WarningDetail(String),
    /// A "Hint: " line, a status message (none with `--quiet`).
    Hint(String),
    /// `prefix` followed by `templates.commit_summary` of `commit`.
    Commit { prefix: String, commit: Commit },
    /// `prefix` followed by `templates.op_summary` of `operation`.
    Operation {
        prefix: String,
        operation: jj_lib::operation::Operation,
    },
}

/// The report lines of parse diagnostics, as jj-cli's
/// `print_parse_diagnostics` prints them: for each, a warning saying
/// `context`, then the diagnostic and its sources, one per line.
pub fn parse_diagnostic_lines<'a, T: std::error::Error + 'a>(
    context: &str,
    diagnostics: impl IntoIterator<Item = &'a T>,
) -> Vec<ReportLine> {
    let mut lines = Vec::new();
    for diagnostic in diagnostics {
        lines.push(ReportLine::Warning(context.to_owned()));
        let chain = std::iter::successors(Some(diagnostic as &dyn std::error::Error), |&err| {
            err.source()
        });
        lines.extend(chain.map(|err| ReportLine::WarningDetail(err.to_string())));
    }
    lines
}

/// Renders report lines with jj-cli's templater against `repo`, the repo
/// jj-cli would use for the same message (base or transaction repo).
pub fn render_report_lines(
    repo: &Arc<ReadonlyRepo>,
    revsets: &Revsets,
    invocation: &crate::invocation::Invocation,
    render: &Render,
    lines: &[ReportLine],
) -> Result<Vec<u8>, DaemonError> {
    let mut out = Vec::new();
    if lines.is_empty() {
        return Ok(out);
    }
    let config = &invocation.config;
    let ui = ui_for(config, render)?;
    let templates = Templates::new(repo, revsets, config)?;
    let commit_text = invocation
        .settings
        .get_string("templates.commit_summary")
        .map_err(DaemonError::config)?;
    let commit_template = templates.commit_template(&commit_text, &["commit"])?;
    let op_language = jj_cli::operation_templater::OperationTemplateLanguage::new(
        repo.loader(),
        Some(repo.op_id()),
        &invocation.cwd,
        &[] as &[Arc<dyn jj_cli::operation_templater::OperationTemplateLanguageExtension>],
    );
    let op_text = invocation
        .settings
        .get_string("templates.op_summary")
        .map_err(DaemonError::config)?;
    let mut diagnostics = TemplateDiagnostics::new();
    let op_template =
        template_builder::parse(&op_language, &mut diagnostics, &op_text, &templates.aliases)
            .map_err(|err| DaemonError::invalid("TEMPLATE_PARSE", format!("{err}")))?
            .labeled(["operation"]);
    let mut formatter = ui.new_formatter(&mut out);
    for line in lines {
        match line {
            ReportLine::Text(text) => writeln!(formatter, "{text}"),
            ReportLine::Warning(text) => {
                writeln!(
                    formatter.labeled("warning").with_heading("Warning: "),
                    "{text}"
                )
            }
            ReportLine::WarningDetail(text) => writeln!(formatter, "{text}"),
            ReportLine::Hint(text) => {
                writeln!(formatter.labeled("hint").with_heading("Hint: "), "{text}")
            }
            ReportLine::Commit { prefix, commit } => write!(formatter, "{prefix}")
                .and_then(|()| commit_template.format(commit, formatter.as_mut()))
                .and_then(|()| writeln!(formatter)),
            ReportLine::Operation { prefix, operation } => write!(formatter, "{prefix}")
                .and_then(|()| op_template.format(operation, formatter.as_mut()))
                .and_then(|()| writeln!(formatter)),
        }
        .map_err(DaemonError::internal)?;
    }
    drop(formatter);
    Ok(out)
}

/// Renders `jj status` for a clean, changed or conflicted working copy (paths,
/// untracked files, conflicted ancestors and the resolved-parent hint are not
/// covered by the demo).
pub fn render_status(
    repo: &Arc<ReadonlyRepo>,
    revsets: &Revsets,
    config: &StackedConfig,
    settings: &UserSettings,
    render: &Render,
    workspace: &jj_lib::ref_name::WorkspaceName,
) -> Result<Vec<u8>, DaemonError> {
    let ui = ui_for(config, render)?;
    let mut out = Vec::new();
    let Some(wc_id) = repo.view().get_wc_commit_id(workspace).cloned() else {
        writeln!(out, "No working copy.").map_err(DaemonError::internal)?;
        return Ok(out);
    };
    let wc = repo
        .store()
        .get_commit(&wc_id)
        .map_err(DaemonError::internal)?;
    let parent_tree: MergedTree = wc
        .parent_tree(repo.index())
        .block_on()
        .map_err(DaemonError::internal)?;
    let tree = wc.tree();
    let templates = Templates::new(repo, revsets, config)?;
    let text = settings
        .get_string("templates.commit_summary")
        .map_err(DaemonError::config)?;
    let template = templates.commit_template(&text, &["commit"])?;
    let mut formatter = ui.new_formatter(&mut out);
    let mut diff_output: Vec<u8> = Vec::new();
    {
        let copy_records = jj_lib::copies::CopyRecords::default();
        let tree_diff = parent_tree.diff_with_copies(&tree, &EverythingMatcher, &copy_records);
        let mut diff_formatter = ui.new_formatter(&mut diff_output);
        // Same label stack as jj-cli's `DiffRenderer::show_diff`.
        let mut diff_formatter = diff_formatter.labeled("diff");
        jj_cli::diff_util::show_diff_summary(
            *diff_formatter.labeled("summary"),
            tree_diff,
            revsets.env().path_converter(),
        )
        .block_on()
        .map_err(DaemonError::internal)?;
    }
    if diff_output.is_empty() {
        writeln!(formatter, "The working copy has no changes.").map_err(DaemonError::internal)?;
    } else {
        writeln!(formatter, "Working copy changes:").map_err(DaemonError::internal)?;
        formatter
            .raw()
            .map_err(DaemonError::internal)?
            .write_all(&diff_output)
            .map_err(DaemonError::internal)?;
    }
    write!(formatter, "Working copy  (@) : ").map_err(DaemonError::internal)?;
    template
        .format(&wc, formatter.as_mut())
        .map_err(DaemonError::internal)?;
    writeln!(formatter).map_err(DaemonError::internal)?;
    for parent in wc.parents().block_on().map_err(DaemonError::internal)? {
        write!(formatter, "Parent commit (@-): ").map_err(DaemonError::internal)?;
        template
            .format(&parent, formatter.as_mut())
            .map_err(DaemonError::internal)?;
        writeln!(formatter).map_err(DaemonError::internal)?;
    }
    if wc.has_conflict() {
        let conflicts: Vec<_> = tree.conflicts().collect().block_on();
        writeln!(
            formatter.labeled("warning").with_heading("Warning: "),
            "There are unresolved conflicts at these paths:"
        )
        .map_err(DaemonError::internal)?;
        jj_cli::cli_util::print_conflicted_paths(
            conflicts,
            formatter.as_mut(),
            revsets.env().path_converter(),
        )
        .map_err(DaemonError::internal_debug)?;
    }
    drop(formatter);
    Ok(out)
}

/// Renders `jj op log` (mirrors `do_op_log` in
/// `cli/src/commands/operation/log.rs`, without `--op-diff`/`--patch`).
pub fn render_op_log(
    repo: &Arc<ReadonlyRepo>,
    invocation: &crate::invocation::Invocation,
    render: &Render,
    limit: Option<usize>,
    template_text: Option<&str>,
    with_graph: bool,
) -> Result<Vec<u8>, DaemonError> {
    use jj_cli::operation_templater::OperationTemplateLanguage;
    use jj_cli::operation_templater::OperationTemplateLanguageExtension;
    use jj_lib::operation::Operation;

    let settings = &invocation.settings;
    let ui = ui_for(&invocation.config, render)?;
    let aliases =
        load_template_aliases(&Ui::null(), &invocation.config).map_err(DaemonError::config_load)?;
    let language = OperationTemplateLanguage::new(
        repo.loader(),
        Some(repo.op_id()),
        &invocation.cwd,
        &[] as &[Arc<dyn OperationTemplateLanguageExtension>],
    );
    let parse =
        |text: &str, labels: &[&str]| -> Result<TemplateRenderer<'_, Operation>, DaemonError> {
            let mut diagnostics = TemplateDiagnostics::new();
            Ok(
                template_builder::parse(&language, &mut diagnostics, text, &aliases)
                    .map_err(|err| {
                        DaemonError::invalid(
                            "TEMPLATE_PARSE",
                            format!("Failed to parse template: {err}"),
                        )
                    })?
                    .labeled(labels.iter().copied()),
            )
        };
    // Read before the templates, and with `--no-graph` too, as stock jj does.
    let graph_style = GraphStyle::from_settings(settings).map_err(DaemonError::config)?;
    let with_content_format = LogContentFormat::new(&ui, settings).map_err(DaemonError::config)?;
    let text = match template_text {
        Some(text) => text.to_owned(),
        None => settings
            .get_string("templates.op_log")
            .map_err(DaemonError::config)?,
    };
    let template = parse(&text, &["op_log", "operation"])?;
    let node_text = settings
        .get_string("templates.op_log_node")
        .map_err(DaemonError::config)?;
    let node_template = parse(&node_text, &["op_log", "operation", "node"])?;
    let ops: Vec<Operation> =
        jj_lib::op_walk::walk_ancestors(std::slice::from_ref(repo.operation()))
            .take(limit.unwrap_or(usize::MAX))
            .try_collect()
            .block_on()
            .map_err(DaemonError::internal)?;
    let mut out = Vec::new();
    let mut formatter = ui.new_formatter(&mut out);
    if !with_graph {
        for op in &ops {
            with_content_format
                .write(formatter.as_mut(), async |f| template.format(op, f))
                .block_on()
                .map_err(DaemonError::internal)?;
        }
        drop(formatter);
        return Ok(out);
    }
    let mut graph = get_graphlog(&ui, graph_style, formatter.as_mut());
    for op in &ops {
        let edges: Vec<GraphEdge<jj_lib::op_store::OperationId>> = op
            .parent_ids()
            .iter()
            .cloned()
            .map(GraphEdge::direct)
            .collect();
        let mut buffer = Vec::new();
        let within_graph = with_content_format.sub_width(graph.width(op.id(), &edges));
        within_graph
            .write(ui.new_formatter(&mut buffer).as_mut(), async |f| {
                template.format(op, f)
            })
            .block_on()
            .map_err(DaemonError::internal)?;
        graph
            .add_node(
                op.id(),
                &edges,
                &|formatter| node_template.format(op, formatter),
                &String::from_utf8_lossy(&buffer),
            )
            .map_err(DaemonError::internal)?;
    }
    drop(graph);
    drop(formatter);
    Ok(out)
}

/// Port of jj-cli's private `WorkspaceReporter` conflict reporting (the
/// working-copy conflict warning and `report_repo_changes`), so transaction
/// reports match standalone jj byte for byte. Kept as a port rather than an
/// upstream visibility change: the code-change policy admits speed-only edits.
pub fn render_conflict_report(
    old_repo: &Arc<ReadonlyRepo>,
    new_repo: &Arc<ReadonlyRepo>,
    revsets: &Revsets,
    invocation: &crate::invocation::Invocation,
    render: &Render,
    old_wc: Option<&CommitId>,
    workspace: &jj_lib::ref_name::WorkspaceName,
) -> Result<Vec<u8>, DaemonError> {
    use jj_lib::revset::RevsetExpression;
    use jj_lib::revset::RevsetFilterPredicate;
    use jj_lib::revset::RevsetStreamExt as _;

    let mut out = Vec::new();
    let ui = ui_for(&invocation.config, render)?;
    let templates = Templates::new(new_repo, revsets, &invocation.config)?;
    let mut fmt = ui.new_formatter(&mut out);

    // 1. Working-copy conflict warning (print_updated_working_copy_stats).
    if let Some(new_wc_id) = new_repo.view().get_wc_commit_id(workspace)
        && Some(new_wc_id) != old_wc
    {
        let new_wc = new_repo
            .store()
            .get_commit(new_wc_id)
            .map_err(DaemonError::internal)?;
        if new_wc.has_conflict() {
            let conflicts: Vec<_> = new_wc.tree().conflicts().collect().block_on();
            writeln!(
                fmt.labeled("warning").with_heading("Warning: "),
                "There are unresolved conflicts at these paths:"
            )
            .map_err(DaemonError::internal)?;
            jj_cli::cli_util::print_conflicted_paths(
                conflicts,
                fmt.as_mut(),
                revsets.env().path_converter(),
            )
            .map_err(DaemonError::internal_debug)?;
        }
    }

    // 2. New / resolved conflicts between the two views (report_repo_changes).
    let old_heads = RevsetExpression::commits(old_repo.view().heads().iter().cloned().collect());
    let new_heads = RevsetExpression::commits(new_repo.view().heads().iter().cloned().collect());
    let conflicts = RevsetExpression::filter(RevsetFilterPredicate::HasConflict)
        .filtered(RevsetFilterPredicate::File(FilesetExpression::all()));
    let get_commits =
        |expr: Arc<jj_lib::revset::ResolvedRevsetExpression>| -> Result<Vec<Commit>, DaemonError> {
            expr.evaluate(new_repo.as_ref())
                .map_err(DaemonError::internal)?
                .stream()
                .commits(new_repo.store())
                .try_collect()
                .block_on()
                .map_err(DaemonError::internal)
        };
    let removed = get_commits(new_heads.range(&old_heads).intersection(&conflicts))?;
    let added = get_commits(old_heads.range(&new_heads).intersection(&conflicts))?;
    let by_change = |commits: &[Commit]| {
        let mut map: indexmap::IndexMap<jj_lib::backend::ChangeId, Vec<Commit>> =
            indexmap::IndexMap::new();
        for commit in commits {
            map.entry(commit.change_id().clone())
                .or_default()
                .push(commit.clone());
        }
        map
    };
    let removed_by = by_change(&removed);
    let added_by = by_change(&added);
    let mut resolved_by = removed_by.clone();
    resolved_by.retain(|id, _| !added_by.contains_key(id));
    let mut new_by = added_by.clone();
    new_by.retain(|id, _| !removed_by.contains_key(id));
    let summary_text = invocation
        .settings
        .get_string("templates.commit_summary")
        .map_err(DaemonError::config)?;
    let summary = templates.commit_template(&summary_text, &["commit"])?;
    if !resolved_by.is_empty() {
        let n: usize = resolved_by.values().map(Vec::len).sum();
        writeln!(
            fmt,
            "Existing conflicts were resolved or abandoned from {n} commits."
        )
        .map_err(DaemonError::internal)?;
    }
    if !new_by.is_empty() {
        let n: usize = new_by.values().map(Vec::len).sum();
        writeln!(fmt, "New conflicts appeared in {n} commits:").map_err(DaemonError::internal)?;
        jj_cli::cli_util::print_updated_commits(fmt.as_mut(), &summary, new_by.values().flatten())
            .map_err(DaemonError::internal)?;
    }
    if !(added.is_empty() || resolved_by.is_empty() && new_by.is_empty()) {
        if new_by.is_empty() {
            writeln!(
                fmt,
                "There are still unresolved conflicts in rebased descendants."
            )
            .map_err(DaemonError::internal)?;
        }
        let hints = invocation
            .settings
            .get_bool("hints.resolving-conflicts")
            .map_err(DaemonError::config)?;
        if hints {
            let only_one = added.len() == 1;
            let roots = get_commits(
                RevsetExpression::commits(added.iter().map(|c| c.id().clone()).collect()).roots(),
            )?;
            let instruction = if only_one {
                "To resolve the conflicts, start by creating a commit on top of\nthe conflicted \
                 commit:\n"
            } else if roots.len() == 1 {
                "To resolve the conflicts, start by creating a commit on top of\nthe first \
                 conflicted commit:\n"
            } else {
                "To resolve the conflicts, start by creating a commit on top of\none of the first \
                 conflicted commits:\n"
            };
            write!(fmt.labeled("hint").with_heading("Hint: "), "{instruction}")
                .map_err(DaemonError::internal)?;
            let short_change_id = templates.commit_template(
                "format_short_change_id_with_change_offset(self)",
                &["commit"],
            )?;
            {
                let mut hint = fmt.labeled("hint");
                for commit in &roots {
                    write!(hint, "  jj new ").map_err(DaemonError::internal)?;
                    short_change_id
                        .format(commit, *hint)
                        .map_err(DaemonError::internal)?;
                    writeln!(hint).map_err(DaemonError::internal)?;
                }
            }
            write!(
                fmt.labeled("hint"),
                "Then use `jj resolve`, or edit the conflict markers in the file directly.\nOnce \
                 the conflicts are resolved, you can inspect the result with `jj diff`.\nThen run \
                 `jj squash` to move the resolution into the conflicted commit.\n"
            )
            .map_err(DaemonError::internal)?;
        }
    }
    drop(fmt);
    Ok(out)
}

/// Builds jj-cli's `DiffRenderer` from jj's own diff format flags, parsed by
/// jj's `DiffFormatArgs` so `ui.diff-formatter` defaults resolve as in jj.
fn diff_renderer<'a>(
    repo: &'a ReadonlyRepo,
    revsets: &'a Revsets,
    invocation: &crate::invocation::Invocation,
    format_flags: &[String],
) -> Result<jj_cli::diff_util::DiffRenderer<'a>, DaemonError> {
    use clap::Args as _;
    use clap::FromArgMatches as _;
    use jj_cli::diff_util::DiffFormat;
    use jj_cli::diff_util::DiffFormatArgs;

    let matches = DiffFormatArgs::augment_args(clap::Command::new("diff"))
        .try_get_matches_from(
            std::iter::once("diff".to_owned()).chain(format_flags.iter().cloned()),
        )
        .map_err(|err| DaemonError::invalid("DIFF_FORMAT", err))?;
    let args = DiffFormatArgs::from_arg_matches(&matches)
        .map_err(|err| DaemonError::invalid("DIFF_FORMAT", err))?;
    // As stock jj reports it: a tool that can't format diffs is a CLI error,
    // a bad `ui.diff-formatter` a config error.
    let formats = jj_cli::diff_util::diff_formats_for(&invocation.settings, &args)
        .map_err(|err| DaemonError::from_command_error("DIFF_FORMAT", &err))?;
    if formats.iter().any(|f| matches!(f, DiffFormat::Tool(_))) {
        return Err(DaemonError::unimplemented(
            "external diff formatters (`--tool`, `ui.diff-formatter`) run client-side; not in the \
             demo",
        ));
    }
    Ok(jj_cli::diff_util::DiffRenderer::new(
        repo,
        revsets.env().path_converter(),
        revsets.env().conflict_marker_style(),
        formats,
    ))
}

/// Renders `jj show` (mirrors `cmd_show`): `templates.show` per commit, then
/// its patch unless `format_flags` is `None` (`--no-patch`).
#[expect(clippy::too_many_arguments, reason = "mirrors cmd_show's inputs")]
pub fn render_show(
    repo: &Arc<ReadonlyRepo>,
    revsets: &Revsets,
    invocation: &crate::invocation::Invocation,
    render: &Render,
    revset_text: &str,
    template_text: Option<&str>,
    format_flags: Option<&[String]>,
    reversed: bool,
) -> Result<Vec<u8>, DaemonError> {
    let ui = ui_for(&invocation.config, render)?;
    let templates = Templates::new(repo, revsets, &invocation.config)?;
    let text = match template_text {
        Some(text) => text.to_owned(),
        None => invocation
            .settings
            .get_string("templates.show")
            .map_err(DaemonError::config)?,
    };
    let template = templates.commit_template(&text, &["show", "commit"])?;
    let renderer = format_flags
        .map(|flags| diff_renderer(repo.as_ref(), revsets, invocation, flags))
        .transpose()?;
    let mut ids = revsets.evaluate(repo.as_ref(), revset_text)?;
    if reversed {
        ids.reverse();
    }
    let width = ui.term_width();
    let mut out = Vec::new();
    let mut formatter = ui.new_formatter(&mut out);
    for id in ids {
        let commit = repo
            .store()
            .get_commit(&id)
            .map_err(DaemonError::internal)?;
        template
            .format(&commit, formatter.as_mut())
            .map_err(DaemonError::internal)?;
        if let Some(renderer) = &renderer {
            renderer
                .show_patch(&ui, formatter.as_mut(), &commit, &EverythingMatcher, width)
                .block_on()
                .map_err(DaemonError::internal)?;
        }
    }
    drop(formatter);
    Ok(out)
}

/// Renders `jj diff` with jj-cli's own `DiffRenderer` (cmd_diff without
/// paths, templates or external tools). `format_flags` are jj's own flags
/// (`--git`, `--stat`, `--context=N`, ...), parsed by jj's `DiffFormatArgs`
/// so defaults (`ui.diff-formatter`) resolve exactly as in jj.
pub fn render_diff(
    repo: &Arc<ReadonlyRepo>,
    revsets: &Revsets,
    invocation: &crate::invocation::Invocation,
    render: &Render,
    trees: (&MergedTree, &MergedTree),
    copy_pairs: &[(CommitId, CommitId)],
    format_flags: &[String],
) -> Result<Vec<u8>, DaemonError> {
    let renderer = diff_renderer(repo.as_ref(), revsets, invocation, format_flags)?;
    let mut copy_records = jj_lib::copies::CopyRecords::default();
    for (from, to) in copy_pairs {
        let records =
            jj_cli::diff_util::get_copy_records(repo.store(), from, to, &EverythingMatcher)
                .block_on()
                .map_err(DaemonError::internal)?;
        copy_records.add_records(records);
    }
    let ui = ui_for(&invocation.config, render)?;
    let width = ui.term_width();
    let mut out = Vec::new();
    let mut formatter = ui.new_formatter(&mut out);
    renderer
        .show_diff(
            &ui,
            formatter.as_mut(),
            jj_lib::merge::Diff::new(trees.0, trees.1),
            &EverythingMatcher,
            &copy_records,
            width,
        )
        .block_on()
        .map_err(DaemonError::internal)?;
    drop(formatter);
    Ok(out)
}

/// `jj file show`: the content of the files `file.fileset` selects in
/// `file.revision`, as stock jj prints it with the default
/// `templates.file_show` (empty). Returns stdout and the warnings for
/// stderr.
pub fn render_file_show(
    repo: &ReadonlyRepo,
    revsets: &Revsets,
    file: &v1alpha::FileQuery,
) -> Result<(Vec<u8>, Vec<String>), DaemonError> {
    let revision = match file.revision.as_ref().and_then(|r| r.selector.as_ref()) {
        Some(v1alpha::commit_selector::Selector::Revset(text)) => text.as_str(),
        _ => "@",
    };
    let commit = revsets.single(repo, revision)?;
    let tree = commit.tree();
    let env = revsets.env();
    let expression = if file.fileset.is_empty() {
        FilesetExpression::all()
    } else {
        let mut diagnostics = FilesetDiagnostics::new();
        fileset::parse_maybe_bare(
            &mut diagnostics,
            &file.fileset,
            &env.fileset_parse_context(),
        )
        .map_err(|err| {
            DaemonError::invalid("FILESET_PARSE", format!("Failed to parse fileset: {err}"))
        })?
    };
    let format_path = |path: &RepoPath| env.path_converter().format_file_path(path);
    let mut out = Vec::new();
    let mut warnings = Vec::new();

    // As stock jj: one explicit path that isn't a directory is shown directly,
    // and a missing one is an error.
    if let FilesetExpression::Pattern(FilePattern::FilePath(path) | FilePattern::PrefixPath(path)) =
        &expression
    {
        let value = tree
            .path_value(path)
            .block_on()
            .map_err(DaemonError::internal)?;
        if value.is_absent() {
            return Err(DaemonError::invalid(
                "NO_SUCH_PATH",
                format!("No such path: {}", format_path(path)),
            ));
        }
        if !value.is_tree() {
            write_file_value(repo, revsets, &tree, path, value, &mut out, &mut warnings)?;
            return Ok((out, warnings));
        }
    }
    let matcher = expression.to_matcher();
    let entries: Vec<_> = tree
        .entries_matching(matcher.as_ref())
        .collect::<Vec<_>>()
        .block_on();
    for (path, value) in entries {
        let value = value.map_err(DaemonError::internal)?;
        write_file_value(repo, revsets, &tree, &path, value, &mut out, &mut warnings)?;
    }
    let unmatched: Vec<String> = expression
        .explicit_paths()
        .filter(|path| {
            tree.path_value(path)
                .block_on()
                .is_ok_and(|value| value.is_absent())
        })
        .map(format_path)
        .collect();
    if !unmatched.is_empty() {
        warnings.push(format!(
            "Warning: No matching entries for paths: {}",
            unmatched.join(", ")
        ));
    }
    Ok((out, warnings))
}

fn write_file_value(
    repo: &ReadonlyRepo,
    revsets: &Revsets,
    tree: &MergedTree,
    path: &RepoPath,
    value: MergedTreeValue,
    out: &mut Vec<u8>,
    warnings: &mut Vec<String>,
) -> Result<(), DaemonError> {
    let format_path = || revsets.env().path_converter().format_file_path(path);
    let materialized = materialize_tree_value(repo.store(), path, value, tree.labels())
        .block_on()
        .map_err(DaemonError::internal)?;
    match materialized {
        MaterializedTreeValue::Absent | MaterializedTreeValue::Tree(_) => {}
        MaterializedTreeValue::AccessDenied(err) => warnings.push(format!(
            "Warning: Path '{}' exists but access is denied: {err}",
            format_path()
        )),
        MaterializedTreeValue::File(file) => {
            copy_async_to_sync(file.reader, out)
                .block_on()
                .map_err(DaemonError::internal)?;
        }
        MaterializedTreeValue::FileConflict(file) => {
            let options = ConflictMaterializeOptions {
                marker_style: revsets.env().conflict_marker_style(),
                marker_len: None,
                merge: repo.store().merge_options().clone(),
            };
            materialize_merge_result(&file.contents, &file.labels, out, &options)
                .map_err(DaemonError::internal)?;
        }
        MaterializedTreeValue::OtherConflict { id, labels } => {
            out.extend_from_slice(id.describe(&labels).as_bytes());
        }
        MaterializedTreeValue::Symlink { .. } | MaterializedTreeValue::GitSubmodule(_) => warnings
            .push(format!(
                "Warning: Path '{}' exists but is not a file.",
                format_path()
            )),
    }
    Ok(())
}

/// The templates a transaction renders for the commits it writes. The
/// template environment is built on first use, and
/// `templates.commit_trailers` is read and parsed at most once per command,
/// as stock jj parses it once for all the commits it describes.
pub struct CommitTemplates<'a> {
    repo: &'a ReadonlyRepo,
    revsets: &'a Revsets,
    config: &'a StackedConfig,
    templates: &'a OnceCell<Templates<'a>>,
    trailers: OnceCell<Option<TemplateRenderer<'a, Commit>>>,
}

impl<'a> CommitTemplates<'a> {
    /// Templates rendered against `repo`. `templates` holds the template
    /// environment once it is built; it must outlive this value.
    pub fn new(
        repo: &'a ReadonlyRepo,
        revsets: &'a Revsets,
        config: &'a StackedConfig,
        templates: &'a OnceCell<Templates<'a>>,
    ) -> Self {
        Self {
            repo,
            revsets,
            config,
            templates,
            trailers: OnceCell::new(),
        }
    }

    fn templates(&self) -> Result<&'a Templates<'a>, DaemonError> {
        if let Some(templates) = self.templates.get() {
            return Ok(templates);
        }
        let templates = Templates::new(self.repo, self.revsets, self.config)?;
        Ok(self.templates.get_or_init(|| templates))
    }

    /// Parses `templates.commit_trailers` now, as stock jj describe does
    /// before it looks at the descriptions: a broken template fails the
    /// command even if no description gets trailers.
    pub fn check_trailers(&self) -> Result<(), DaemonError> {
        self.trailers().map(drop)
    }

    /// The template of `templates.commit_trailers`, parsed once; None if it
    /// is empty.
    fn trailers(&self) -> Result<Option<&TemplateRenderer<'a, Commit>>, DaemonError> {
        if self.trailers.get().is_none() {
            let text = config_string(self.config, "templates.commit_trailers")?;
            let template = if text.is_empty() {
                None
            } else {
                Some(self.templates()?.commit_template(&text, &[])?)
            };
            // The cell is empty, so this sets it.
            self.trailers.get_or_init(|| template);
        }
        Ok(self.trailers.get().and_then(Option::as_ref))
    }

    /// `commit`'s description with the trailers of
    /// `templates.commit_trailers` added, as jj-cli's
    /// `add_trailers_with_template`; None if that template is empty.
    pub fn add_trailers(&self, commit: &Commit) -> Result<Option<String>, DaemonError> {
        let Some(template) = self.trailers()? else {
            return Ok(None);
        };
        jj_cli::description_util::add_trailers_with_template(template, commit)
            .map(Some)
            .map_err(|err| DaemonError::from_command_error("TRAILERS", &err))
    }

    /// `templates.new_description` rendered for `commit`, as stock jj new
    /// without `-m` describes its commit; None if that template is empty.
    pub fn render_new_description(&self, commit: &Commit) -> Result<Option<String>, DaemonError> {
        let text = config_string(self.config, "templates.new_description")?;
        if text.is_empty() {
            return Ok(None);
        }
        let template = self.templates()?.commit_template(&text, &[])?;
        let mut output = Vec::new();
        template
            .format(commit, &mut PlainTextFormatter::new(&mut output))
            .map_err(DaemonError::internal)?;
        Ok(Some(jj_cli::text_util::complete_newline(
            String::from_utf8_lossy(&output).into_owned(),
        )))
    }
}

/// The string config value `name`; a config error, as in stock jj, if it is
/// missing or not a string.
fn config_string(config: &StackedConfig, name: &'static str) -> Result<String, DaemonError> {
    config.get::<String>(name).map_err(DaemonError::config)
}

/// The text stock jj opens the editor with to describe `commit`:
/// `templates.draft_commit_description`, then the line saying that `JJ:`
/// lines will be removed.
pub fn render_draft_description(
    repo: &ReadonlyRepo,
    revsets: &Revsets,
    config: &StackedConfig,
    commit: &Commit,
) -> Result<String, DaemonError> {
    let text = config_string(config, "templates.draft_commit_description")?;
    let templates = Templates::new(repo, revsets, config)?;
    let template = templates.commit_template(&text, &[])?;
    let mut output = Vec::new();
    template
        .format(commit, &mut PlainTextFormatter::new(&mut output))
        .map_err(DaemonError::internal)?;
    let mut draft = String::from_utf8_lossy(&output).into_owned();
    jj_cli::description_util::append_blank_line(&mut draft);
    draft.push_str("JJ: Lines starting with \"JJ:\" (like this one) will be removed.\n");
    Ok(draft)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Diagnostic {
        message: &'static str,
        source: Option<Box<Self>>,
    }

    impl std::fmt::Display for Diagnostic {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.message)
        }
    }

    impl std::error::Error for Diagnostic {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|source| source as &(dyn std::error::Error + 'static))
        }
    }

    /// A wrongly typed `hints.resolving-conflicts`, read when an operation
    /// made new conflicts, is a config error, not an internal one. (The
    /// report comes after the operation is published.)
    #[test]
    fn test_wrongly_typed_conflict_hint_setting_is_a_config_error() {
        use crate::vfs::testutil::Content;
        use crate::vfs::testutil::write_tree;

        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = crate::vfs::testutil::settings().config().clone();
        config.extend_layers(jj_cli::config::default_config_layers());
        config.add_layer(
            ConfigLayer::parse(
                ConfigSource::CommandArg,
                "hints.resolving-conflicts = \"x\"",
            )
            .unwrap(),
        );
        let settings =
            jj_lib::settings::UserSettings::from_config_and_home_dir(config.clone(), None).unwrap();
        let (workspace, repo) = jj_lib::workspace::Workspace::init_simple(
            &settings,
            temp_dir.path(),
            jj_lib::ref_name::WorkspaceName::DEFAULT,
        )
        .block_on()
        .unwrap();
        let store = repo.store().clone();
        let tree = |content: &[u8]| {
            write_tree(&store, &[("a.txt", Content::File(content))])
                .tree_ids()
                .as_resolved()
                .unwrap()
                .clone()
        };
        let conflicted = jj_lib::merged_tree::MergedTree::new(
            store.clone(),
            jj_lib::merge::Merge::from_vec(vec![
                tree(b"left\n"),
                tree(b"base\n"),
                tree(b"right\n"),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        let mut tx = repo.start_transaction();
        tx.repo_mut()
            .new_commit(vec![store.root_commit_id().clone()], conflicted)
            .write()
            .block_on()
            .unwrap();
        let new_repo = tx.commit("conflict").block_on().unwrap();
        let invocation = crate::invocation::Invocation {
            workspace: v1alpha::WorkspaceRef::default(),
            cwd: temp_dir.path().to_owned(),
            workspace_root: temp_dir.path().to_owned(),
            config,
            settings,
            at_operation: None,
            attributes: vec![],
            environment: vec![],
            created: std::time::Instant::now(),
            vfs: false,
        };
        let revsets = crate::engine::Revsets::new(&workspace, &invocation).unwrap();
        let render = Render {
            color: "never",
            width: 0,
        };
        let err = render_conflict_report(
            &repo,
            &new_repo,
            &revsets,
            &invocation,
            &render,
            None,
            jj_lib::ref_name::WorkspaceName::DEFAULT,
        )
        .unwrap_err();
        assert_eq!(err.reason, jj_daemon_api::reason::CONFIG, "{err:?}");
    }

    /// Each diagnostic becomes a warning with the context, then its error
    /// chain, as stock jj prints it.
    #[test]
    fn test_parse_diagnostic_lines() {
        let diagnostics = [
            Diagnostic {
                message: "outer",
                source: Some(Box::new(Diagnostic {
                    message: "inner",
                    source: None,
                })),
            },
            Diagnostic {
                message: "second",
                source: None,
            },
        ];
        let lines: Vec<String> = parse_diagnostic_lines("In name pattern", &diagnostics)
            .iter()
            .map(|line| match line {
                ReportLine::Warning(text) => format!("Warning: {text}"),
                ReportLine::WarningDetail(text) => text.clone(),
                other => panic!("unexpected line {other:?}"),
            })
            .collect();
        assert_eq!(
            lines,
            [
                "Warning: In name pattern",
                "outer",
                "inner",
                "Warning: In name pattern",
                "second",
            ]
        );
    }
}
