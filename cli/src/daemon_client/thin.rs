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

//! Running one command through jj-daemon: resolve the invocation, parse the
//! expanded command line with jj's own grammar, send a typed request and
//! display what jj-daemon renders.
//!
//! Ported from the jj-cli-daemon prototype's thin client.

use std::collections::HashMap;
use std::env;
use std::ffi::OsString;
use std::io::Write as _;
use std::os::unix::ffi::OsStrExt as _;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use clap::ArgMatches;
use jj_cli_lib::Client;
use jj_cli_lib::ClientError;
use jj_cli_lib::discovery::DaemonWorkspace;
use jj_cli_lib::recipes;
use jj_daemon_api::reason;
use jj_daemon_api::v1alpha;
use jj_daemon_api::v1alpha::run_query_response::Payload;
use jj_lib::config::ConfigLayer;
use jj_lib::config::ConfigNamePathBuf;
use jj_lib::config::ConfigSource;
use jj_lib::config::StackedConfig;
use jj_lib::settings::UserSettings;

use crate::command_error::CommandError;
use crate::command_error::internal_error;
use crate::command_error::user_error;
use crate::config::config_from_environment;
use crate::config::default_config_layers;
use crate::description_util::LineNumber;
use crate::description_util::TextEditor;
use crate::ui::Ui;

/// Global flags that take a value, separated before alias expansion.
const VALUE_FLAGS: &[&str] = &[
    "-R",
    "--repository",
    "--config",
    "--config-file",
    "--at-op",
    "--at-operation",
    "--color",
];

/// Global flags without a value that jj handles itself.
const BOOL_FLAGS: &[&str] = &[
    "--ignore-working-copy",
    "--ignore-immutable",
    "--no-pager",
    "--quiet",
    "--debug",
];

#[derive(Default)]
struct Globals {
    config: Vec<v1alpha::ConfigOverride>,
    at_operation: Option<String>,
    color: Option<String>,
    ignore_working_copy: bool,
    ignore_immutable: bool,
    no_pager: bool,
    /// The global words, put back before parsing.
    words: Vec<String>,
}

/// Separates the global flags from the command words, which jj-daemon
/// expands (aliases, default command).
fn split_globals(args: &[String]) -> (Globals, Vec<String>) {
    let mut globals = Globals::default();
    let mut rest = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            rest.extend(args[i..].iter().cloned());
            break;
        }
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_owned())),
            _ => match arg.strip_prefix("-R").filter(|value| !value.is_empty()) {
                Some(value) => ("-R", Some(value.trim_start_matches('=').to_owned())),
                None => (arg.as_str(), None),
            },
        };
        if VALUE_FLAGS.contains(&flag) {
            let value = match inline {
                Some(value) => value,
                None => {
                    i += 1;
                    args.get(i).cloned().unwrap_or_default()
                }
            };
            globals.words.push(flag.to_owned());
            globals.words.push(value.clone());
            match flag {
                // jj found the workspace itself and names it explicitly.
                "-R" | "--repository" => {}
                "--at-op" | "--at-operation" => globals.at_operation = Some(value),
                "--color" => globals.color = Some(value),
                "--config" => {
                    if let Some((name, value)) = value.split_once('=') {
                        globals.config.push(v1alpha::ConfigOverride {
                            source: Some(v1alpha::config_override::Source::NameValue(
                                v1alpha::NameValue {
                                    name: name.to_owned(),
                                    value: value.to_owned(),
                                },
                            )),
                        });
                    }
                }
                _ => {
                    // --config-file: relative to the client's cwd.
                    let path = env::current_dir()
                        .map_or_else(|_| value.clone().into(), |cwd| cwd.join(&value));
                    globals.config.push(v1alpha::ConfigOverride {
                        source: Some(v1alpha::config_override::Source::File(native_path(
                            path.as_os_str().as_bytes(),
                        ))),
                    });
                }
            }
        } else if BOOL_FLAGS.contains(&arg.as_str()) {
            match arg.as_str() {
                "--ignore-working-copy" => globals.ignore_working_copy = true,
                "--ignore-immutable" => globals.ignore_immutable = true,
                "--no-pager" => globals.no_pager = true,
                _ => {}
            }
            globals.words.push(arg.clone());
        } else {
            rest.push(arg.clone());
        }
        i += 1;
    }
    (globals, rest)
}

fn native_path(bytes: &[u8]) -> v1alpha::NativePath {
    v1alpha::NativePath {
        encoding: Some(v1alpha::native_path::Encoding::UnixBytes(bytes.to_vec())),
    }
}

/// jj-cli's `args` operation attribute.
fn args_attribute(words: &[String]) -> String {
    let escape = |arg: &String| {
        let plain = arg.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b',' | b'-' | b'.' | b'/' | b':' | b'@' | b'_')
        });
        if plain {
            arg.clone()
        } else {
            format!("'{}'", arg.replace('\'', "\\'"))
        }
    };
    let mut quoted = vec!["jj".to_owned()];
    quoted.extend(words.iter().map(escape));
    quoted.join(" ")
}

/// The environment variables jj-daemon accepts.
fn allowed_environment() -> HashMap<String, String> {
    env::vars()
        .filter(|(key, _)| jj_daemon_api::environment_key_allowed(key))
        .collect()
}

fn raw_strings(matches: &ArgMatches, id: &str) -> Vec<String> {
    matches
        .try_get_raw(id)
        .ok()
        .flatten()
        .map(|values| values.map(|v| v.to_string_lossy().into_owned()).collect())
        .unwrap_or_default()
}

fn flag(matches: &ArgMatches, id: &str) -> bool {
    matches
        .try_get_one::<bool>(id)
        .ok()
        .flatten()
        .copied()
        .unwrap_or(false)
}

fn usize_arg(matches: &ArgMatches, id: &str) -> Option<usize> {
    matches.try_get_one::<usize>(id).ok().flatten().copied()
}

fn unsupported(command: &str) -> CommandError {
    user_error(format!(
        "`jj {command}` is not supported in jj-daemon workspaces yet"
    ))
}

/// A command as jj-daemon runs it.
enum Request {
    /// A read.
    Query(v1alpha::Query),
    /// A mutating command: one transaction.
    Transaction(v1alpha::TransactionSpec),
}

/// Translates a parsed command into a request.
fn translate(
    matches: &ArgMatches,
    context: &mut recipes::Context,
) -> Result<Request, CommandError> {
    let Some((name, sub)) = matches.subcommand() else {
        return Err(unsupported(""));
    };
    let mut revisions = raw_strings(sub, "revisions_pos");
    revisions.extend(raw_strings(sub, "revisions_opt"));
    let paragraphs = raw_strings(sub, "message_paragraphs");
    match name {
        "new" => {
            if sub.try_get_raw("insert_after").ok().flatten().is_some()
                || sub.try_get_raw("insert_before").ok().flatten().is_some()
            {
                return Err(unsupported("new -A/-B"));
            }
            Ok(Request::Transaction(recipes::new_commit(
                context,
                &revisions,
                &paragraphs,
                flag(sub, "no_edit"),
            )))
        }
        "describe" | "desc" => {
            // Without -m, jj-daemon asks for the editor (EditText).
            let paragraphs = (!paragraphs.is_empty()).then_some(paragraphs.as_slice());
            Ok(Request::Transaction(recipes::describe(
                context, &revisions, paragraphs,
            )))
        }
        _ => translate_query(name, sub, context).map(Request::Query),
    }
}

/// Translates a parsed read command into a query.
fn translate_query(
    name: &str,
    sub: &ArgMatches,
    context: &mut recipes::Context,
) -> Result<v1alpha::Query, CommandError> {
    match name {
        "log" => {
            if !raw_strings(sub, "paths").is_empty() || flag(sub, "patch") {
                return Err(unsupported("log PATHS / log -p"));
            }
            let template = raw_strings(sub, "template").into_iter().next();
            Ok(recipes::log(
                context,
                &raw_strings(sub, "revisions"),
                template.as_deref(),
                usize_arg(sub, "limit"),
                flag(sub, "no_graph"),
                flag(sub, "reversed"),
            ))
        }
        "status" | "st" => Ok(recipes::status(context)),
        "file" => match sub.subcommand() {
            Some(("show", args)) => {
                if args.try_get_raw("template").ok().flatten().is_some() {
                    return Err(unsupported("file show -T"));
                }
                let revision = raw_strings(args, "revision")
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| "@".to_owned());
                Ok(recipes::file_show(
                    context,
                    &revision,
                    &raw_strings(args, "paths"),
                ))
            }
            Some((other, _)) => Err(unsupported(&format!("file {other}"))),
            None => Err(unsupported("file")),
        },
        "operation" | "op" => match sub.subcommand() {
            Some(("log", args)) => {
                if flag(args, "reversed") || flag(args, "op_diff") || flag(args, "patch") {
                    return Err(unsupported("op log --reversed / --op-diff / -p"));
                }
                context.render.graph = !flag(args, "no_graph");
                if let Some(template) = raw_strings(args, "template").into_iter().next() {
                    context.render.template = template;
                }
                Ok(recipes::op_log(context, usize_arg(args, "limit")))
            }
            Some((other, _)) => Err(unsupported(&format!("op {other}"))),
            None => Err(unsupported("op")),
        },
        other => Err(unsupported(other)),
    }
}

/// Configures `ui` from jj's defaults, the client settings jj-daemon
/// resolved (pager, colour, editor) and the global flags, and returns that
/// configuration.
fn reset_ui(
    ui: &mut Ui,
    client_settings: &HashMap<String, String>,
    globals: &Globals,
) -> Result<StackedConfig, CommandError> {
    let mut raw = config_from_environment(default_config_layers());
    let mut settings = ConfigLayer::empty(ConfigSource::User);
    for (key, value) in client_settings {
        let name: ConfigNamePathBuf = key.parse().map_err(internal_error)?;
        settings
            .set_value(&name, value.clone())
            .map_err(internal_error)?;
    }
    raw.as_mut().add_layer(settings);
    let mut args = ConfigLayer::empty(ConfigSource::CommandArg);
    if let Some(color) = &globals.color {
        args.set_value("ui.color", color.clone())
            .map_err(internal_error)?;
    }
    if globals.no_pager {
        args.set_value("ui.paginate", "never")
            .map_err(internal_error)?;
    }
    raw.as_mut().add_layer(args);
    ui.reset(raw.as_ref())?;
    Ok(raw.as_ref().clone())
}

/// How long jj keeps retrying while jj-daemon is unreachable (it may be
/// restarting) and nothing has been printed yet.
const RETRY_BUDGET: Duration = Duration::from_secs(5);
/// How long jj waits for a transaction that jj-daemon is still running,
/// for example after the connection broke and jj reconnected. Publishing
/// can take longer than reconnecting.
const RUNNING_BUDGET: Duration = Duration::from_secs(60);
const RUNNING_POLL: Duration = Duration::from_millis(200);
const FIRST_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// Why an attempt failed: talking to jj-daemon (maybe worth retrying), or
/// the command itself (never retried).
enum AttemptError {
    Client(ClientError),
    Command(CommandError),
}

impl From<ClientError> for AttemptError {
    fn from(err: ClientError) -> Self {
        Self::Client(err)
    }
}

impl From<CommandError> for AttemptError {
    fn from(err: CommandError) -> Self {
        Self::Command(err)
    }
}

/// Runs one command in `workspace` through jj-daemon.
///
/// While nothing has been printed, a failure that may be transient
/// (jj-daemon restarting, a broken connection, an expired invocation, the
/// server unreachable) starts over with back-off: connect, check
/// compatibility, resolve the invocation and send the request again. Once
/// output is printed, a failure is an error.
///
/// A mutating command keeps one `transaction_id` across attempts, and
/// jj-daemon runs a transaction at most once per id: sending it again gets
/// the recorded result if it already ran. So starting over is safe even
/// when the connection broke while jj-daemon ran it. If jj gives up then,
/// it says that the command may or may not have been applied.
pub async fn run(
    ui: &mut Ui,
    workspace: &DaemonWorkspace,
    args: Vec<OsString>,
) -> Result<(), CommandError> {
    let args = args
        .into_iter()
        .map(|arg| {
            arg.into_string()
                .map_err(|arg| user_error(format!("Non-UTF-8 argument: {}", arg.to_string_lossy())))
        })
        .collect::<Result<Vec<_>, _>>()?;
    // The budget runs from the first failure, not from the start: a command
    // may have run for a while (an editor open) before the connection broke.
    let mut deadline = None;
    let mut backoff = FIRST_BACKOFF;
    let mut state = AttemptState {
        transaction_id: recipes::new_transaction_id(),
        printed: false,
        sent: false,
    };
    loop {
        match attempt(ui, workspace, &args, &mut state).await {
            Ok(()) => return Ok(()),
            Err(AttemptError::Client(err))
                if err.is_retryable()
                    && !state.printed
                    && Instant::now() + backoff
                        < *deadline.get_or_insert_with(|| Instant::now() + RETRY_BUDGET) =>
            {
                tracing::debug!(?err, "retrying the command through jj-daemon");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
            // The transaction may have reached jj-daemon, and jj can't find
            // out what became of it.
            Err(AttemptError::Client(err))
                if state.sent
                    && (err.leaves_outcome_unknown()
                        || matches!(err, ClientError::Unavailable { .. })) =>
            {
                return Err(outcome_unknown(&err));
            }
            Err(AttemptError::Client(err)) => return Err(super::client_error(err)),
            Err(AttemptError::Command(err)) => return Err(err),
        }
    }
}

/// What carries over from one attempt to the next.
struct AttemptState {
    /// The id of the command's transaction, the same in every attempt.
    transaction_id: String,
    /// Whether output has been printed: then no attempt may follow.
    printed: bool,
    /// Whether the transaction may have reached jj-daemon.
    sent: bool,
}

fn outcome_unknown(err: &ClientError) -> CommandError {
    user_error(format!(
        "Lost the connection to jj-daemon while it ran the command; it may or may not have been applied ({err})"
    ))
    .hinted("Run `jj op log` to see whether it was.")
}

/// One attempt at the whole exchange.
async fn attempt(
    ui: &mut Ui,
    workspace: &DaemonWorkspace,
    args: &[String],
    state: &mut AttemptState,
) -> Result<(), AttemptError> {
    let client = Client::connect(&workspace.socket).await?;
    client.check_compatibility().await?;
    let (globals, rest) = split_globals(args);
    let cwd = env::current_dir().map_err(internal_error)?;
    let invocation = client
        .resolve_invocation(v1alpha::ResolveInvocationRequest {
            cwd: Some(native_path(cwd.as_os_str().as_bytes())),
            repository: None,
            config_overrides: globals.config.clone(),
            at_operation: globals.at_operation.clone().unwrap_or_default(),
            args: rest,
            environment: allowed_environment(),
            terminal_path: None,
            operation_attributes: HashMap::from([("args".to_owned(), args_attribute(args))]),
            workspace: Some(workspace.workspace.clone()),
        })
        .await?;
    let config = reset_ui(ui, &invocation.client_settings, &globals)?;

    let mut words: Vec<String> = vec!["jj".to_owned()];
    words.extend(globals.words.iter().cloned());
    words.extend(invocation.expanded_args.iter().cloned());
    let matches = crate::commands::default_app()
        .try_get_matches_from(words)
        .map_err(CommandError::from)?;

    let mut context = recipes::Context {
        invocation: invocation.name.clone(),
        workspace: workspace.workspace.clone(),
        snapshot_policy: if globals.ignore_working_copy
            || !matches!(globals.at_operation.as_deref(), None | Some("@"))
        {
            v1alpha::SnapshotPolicy::Skip
        } else {
            v1alpha::SnapshotPolicy::Auto
        },
        ignore_immutable: globals.ignore_immutable,
        render: v1alpha::RenderOptions {
            format: v1alpha::OutputFormat::Rendered.into(),
            color: if ui.color() {
                v1alpha::ColorMode::Always
            } else {
                v1alpha::ColorMode::Never
            }
            .into(),
            terminal_width: i32::try_from(ui.term_width()).unwrap_or(0),
            template: String::new(),
            graph: true,
        },
    };
    let request = translate(&matches, &mut context)?;
    for warning in &invocation.warnings {
        writeln!(ui.warning_default(), "{}", warning.message).map_err(internal_error)?;
    }
    let query = match request {
        Request::Query(query) => query,
        Request::Transaction(mut spec) => {
            spec.transaction_id.clone_from(&state.transaction_id);
            let settings = UserSettings::from_config_and_home_dir(config, env::home_dir())
                .map_err(internal_error)?;
            let editor = TextEditor::from_settings(&settings).map_err(CommandError::from)?;
            state.sent = true;
            return run_transaction(ui, &client, workspace, spec, &editor).await;
        }
    };
    ui.request_pager();
    let mut write_error = None;
    let result = client
        .run_query(query, |payload| {
            let result = match payload {
                Payload::Rendered(bytes) => ui.stdout().write_all(&bytes),
                Payload::Diagnostic(diagnostic) => writeln!(ui.stderr(), "{}", diagnostic.message),
                _ => return Ok(()),
            };
            state.printed = true;
            if let Err(err) = result {
                // Stop reading; the error is reported below.
                write_error = Some(err);
                return Err(ClientError::Protocol("output closed".to_owned()));
            }
            Ok(())
        })
        .await;
    if let Some(err) = write_error {
        return Err(CommandError::from(err).into());
    }
    result?;
    ui.stdout().flush().map_err(internal_error)?;
    Ok(())
}

/// Runs a transaction and prints its report, as stock jj prints it after a
/// mutating command. If jj-daemon is still running a transaction with this
/// id (sent by an earlier attempt), waits for it and gets its result.
async fn run_transaction(
    ui: &mut Ui,
    client: &Client,
    workspace: &DaemonWorkspace,
    spec: v1alpha::TransactionSpec,
    editor: &TextEditor,
) -> Result<(), AttemptError> {
    loop {
        let mut interaction_error = None;
        let result = client
            .execute_transaction(spec.clone(), |request| match &request.kind {
                Some(v1alpha::interaction_request::Kind::EditText(edit)) => {
                    match edit_text(editor, edit) {
                        Ok(text) => Ok(v1alpha::interaction_result::Result::Text(text)),
                        Err(err) => {
                            // Stop the transaction; the error is reported below.
                            interaction_error = Some(err);
                            Err(ClientError::Protocol("interaction failed".to_owned()))
                        }
                    }
                }
                // jj-daemon asks only for interactions the client offered.
                _ => Ok(v1alpha::interaction_result::Result::Cancelled(
                    v1alpha::Selected {},
                )),
            })
            .await;
        if let Some(err) = interaction_error {
            return Err(err.into());
        }
        match result {
            Ok(result) => {
                if let Some(report) = &result.report {
                    ui.stderr()
                        .write_all(&report.rendered)
                        .map_err(internal_error)?;
                }
                return transaction_outcome(result.transaction.unwrap_or_default())
                    .map_err(Into::into);
            }
            Err(err) if err.reason().as_deref() == Some(reason::TRANSACTION_RUNNING) => {
                wait_while_running(client, workspace, &spec.transaction_id).await?;
                // Send it again: jj-daemon returns the recorded result.
            }
            // The caller decides: start over with the same id, or report.
            Err(err) => return Err(err.into()),
        }
    }
}

/// Waits until jj-daemon has finished running `transaction_id`.
async fn wait_while_running(
    client: &Client,
    workspace: &DaemonWorkspace,
    transaction_id: &str,
) -> Result<(), AttemptError> {
    let deadline = Instant::now() + RUNNING_BUDGET;
    loop {
        let transaction = client
            .get_transaction(transaction_id, &workspace.workspace)
            .await?;
        if transaction.state() != v1alpha::TransactionState::Running {
            return Ok(());
        }
        if Instant::now() + RUNNING_POLL >= deadline {
            return Err(user_error(format!(
                "jj-daemon is still running the command after {} seconds",
                RUNNING_BUDGET.as_secs()
            ))
            .hinted("Run `jj op log` later to see whether it was applied.")
            .into());
        }
        tokio::time::sleep(RUNNING_POLL).await;
    }
}

/// Turns a finished transaction into jj's outcome.
fn transaction_outcome(transaction: v1alpha::Transaction) -> Result<(), CommandError> {
    match transaction.state() {
        v1alpha::TransactionState::Succeeded => Ok(()),
        v1alpha::TransactionState::Unresolved => Err(user_error(
            "jj-daemon stopped while it ran the command; it may or may not have been applied",
        )
        .hinted("Run `jj op log` to see whether it was.")),
        _ => {
            let (code, message) = transaction.error.map_or_else(
                || (tonic::Code::Internal, "The command failed".to_owned()),
                |status| (tonic::Code::from_i32(status.code), status.message),
            );
            Err(super::status_error(&tonic::Status::new(code, message)))
        }
    }
}

/// Answers `EditText` with the user's editor (`ui.editor`), as stock jj edits
/// a description: in a temporary `.jjdescription` file, with the cursor on
/// the first line that isn't a `JJ:` comment. jj-daemon removes the
/// comments.
fn edit_text(editor: &TextEditor, edit: &v1alpha::EditText) -> Result<String, CommandError> {
    let suffix = Path::new(&edit.file_name_hint)
        .extension()
        .and_then(|extension| extension.to_str())
        .map(|extension| format!(".{extension}"));
    let comment_lines = edit
        .initial_text
        .lines()
        .take_while(|line| line.starts_with("JJ:"))
        .count();
    let line =
        LineNumber::new(u32::try_from(comment_lines + 1).unwrap_or(1)).unwrap_or(LineNumber::MIN);
    Ok(editor
        .edit_str(&edit.initial_text, suffix.as_deref(), line)
        .map_err(|err| err.with_name("description"))?)
}
