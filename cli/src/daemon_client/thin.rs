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
use std::io;
use std::io::Read as _;
use std::io::Write as _;
use std::os::unix::ffi::OsStrExt as _;
use std::path::Path;
use std::time::Duration;

use clap::ArgMatches;
use clap::parser::ValueSource;
use jj_cli_lib::Client;
use jj_cli_lib::ClientError;
use jj_cli_lib::discovery::DaemonWorkspace;
use jj_cli_lib::recipes;
use jj_daemon_api::capability;
use jj_daemon_api::reason;
use jj_daemon_api::v1alpha;
use jj_daemon_api::v1alpha::run_query_response::Payload;
use jj_lib::config::ConfigLayer;
use jj_lib::config::ConfigNamePathBuf;
use jj_lib::config::ConfigSource;
use jj_lib::config::StackedConfig;
use jj_lib::settings::UserSettings;
use tokio::time::Instant;

use crate::command_error::CommandError;
use crate::command_error::internal_error;
use crate::command_error::user_error;
use crate::config::ConfigArgKind;
use crate::config::ConfigEnv;
use crate::config::config_from_environment;
use crate::config::default_config_layers;
use crate::config::parse_config_args;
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
    "--no-integrate-operation",
];

#[derive(Default)]
struct Globals {
    config: Vec<v1alpha::ConfigOverride>,
    /// The values of `--config` and `--config-file`, as given and in order.
    config_args: Vec<(ConfigArgKind, String)>,
    at_operation: Option<String>,
    color: Option<String>,
    ignore_working_copy: bool,
    ignore_immutable: bool,
    no_pager: bool,
    no_integrate_operation: bool,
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
                    globals
                        .config_args
                        .push((ConfigArgKind::Item, value.clone()));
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
                    globals
                        .config_args
                        .push((ConfigArgKind::File, value.clone()));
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
                "--no-integrate-operation" => globals.no_integrate_operation = true,
                // As in stock jj, --quiet is `ui.quiet`, which jj-daemon
                // applies to the report it renders.
                "--quiet" => globals.config.push(v1alpha::ConfigOverride {
                    source: Some(v1alpha::config_override::Source::NameValue(
                        v1alpha::NameValue {
                            name: "ui.quiet".to_owned(),
                            value: "true".to_owned(),
                        },
                    )),
                }),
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

/// The environment variables jj-daemon accepts: those it allows, without
/// the ones that need a capability it doesn't advertise.
fn allowed_environment(
    compatibility: &v1alpha::CheckCompatibilityResponse,
) -> HashMap<String, String> {
    forwarded_environment(env::vars(), compatibility)
}

/// [`allowed_environment`] of `vars`.
fn forwarded_environment(
    vars: impl IntoIterator<Item = (String, String)>,
    compatibility: &v1alpha::CheckCompatibilityResponse,
) -> HashMap<String, String> {
    vars.into_iter()
        .filter(|(key, _)| jj_daemon_api::environment_key_allowed(key))
        .filter(|(key, _)| {
            jj_daemon_api::environment_key_capability(key).is_none_or(|capability| {
                jj_cli_lib::require_capability(compatibility, capability).is_ok()
            })
        })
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

/// Whether `id` was given on the command line.
fn given(matches: &ArgMatches, id: &str) -> bool {
    matches.value_source(id) == Some(ValueSource::CommandLine)
}

/// The diff-format flags (`DiffFormatArgs`) by argument id. jj-daemon can't
/// show diffs in `log` or `op log` yet, and each of these flags asks for one.
const DIFF_FORMAT_FLAGS: &[(&str, &str)] = &[
    ("summary", "--summary"),
    ("stat", "--stat"),
    ("types", "--types"),
    ("name_only", "--name-only"),
    ("git", "--git"),
    ("color_words", "--color-words"),
    ("tool", "--tool"),
    ("context", "--context"),
    ("ignore_all_space", "--ignore-all-space"),
    ("ignore_space_change", "--ignore-space-change"),
];

/// Refuses `jj {command}` if any diff-format flag was given.
fn refuse_diff_formats(command: &str, matches: &ArgMatches) -> Result<(), CommandError> {
    match DIFF_FORMAT_FLAGS.iter().find(|(id, _)| given(matches, id)) {
        Some((_, flag)) => Err(unsupported(&format!("{command} {flag}"))),
        None => Ok(()),
    }
}

/// A command as jj-daemon runs it.
enum Request {
    /// A read, and whether to print what jj-daemon renders.
    Query { query: v1alpha::Query, print: bool },
    /// A mutating command: one transaction.
    Transaction(v1alpha::TransactionSpec),
}

/// Refuses a request that needs `capability` if jj-daemon, as it answered
/// `CheckCompatibility`, lacks it: it is older than jj.
fn require(
    compatibility: &v1alpha::CheckCompatibilityResponse,
    capability: &str,
) -> Result<(), CommandError> {
    jj_cli_lib::require_capability(compatibility, capability).map_err(super::client_error)
}

/// Whether `spec` asks jj-daemon to add trailers to a description it sets
/// and that isn't empty (or comes from the editor), as jj-daemon does.
fn asks_for_trailers(spec: &v1alpha::TransactionSpec) -> bool {
    use v1alpha::action::Action as A;
    use v1alpha::description_spec::Source;
    spec.steps
        .iter()
        .filter_map(|step| step.action.as_ref()?.action.as_ref())
        .filter_map(|action| match action {
            A::Rewrite(rewrite) => rewrite.description.as_ref(),
            A::NewCommit(new) => new.description.as_ref(),
            _ => None,
        })
        .any(|description| {
            description.add_trailers
                && match &description.source {
                    Some(Source::Editor(_)) => true,
                    Some(Source::MessageParagraphs(message)) => {
                        message.paragraphs.iter().any(|p| !p.is_empty())
                    }
                    Some(Source::Exact(text)) => !text.is_empty(),
                    _ => false,
                }
        })
}

/// Whether `spec` is `jj new` without `-m`: stock jj describes the new commit
/// from `templates.new_description`, then adds the trailers to it.
fn new_without_description(command: Option<&str>, spec: &v1alpha::TransactionSpec) -> bool {
    use v1alpha::action::Action as A;
    command == Some("new")
        && spec
            .steps
            .iter()
            .filter_map(|step| step.action.as_ref()?.action.as_ref())
            .any(|action| matches!(action, A::NewCommit(new) if new.description.is_none()))
}

/// Whether `templates.{name}` is set, as far as jj can tell without
/// jj-daemon: from the user config, the environment and `--config`. The
/// repository's config lives in the backing workspace, which only jj-daemon
/// reads. A value of the wrong type counts as set: jj-daemon would fail on
/// it. So does a value in a conditional (`--when`) layer or table: jj-daemon
/// matches the conditions against the backing workspace's paths, which jj
/// doesn't know.
fn template_configured(globals: &Globals, name: &str) -> Result<bool, CommandError> {
    let config_env = ConfigEnv::from_environment();
    let mut raw = config_from_environment(default_config_layers());
    config_env.reload_user_config(&mut raw)?;
    let args: Vec<(ConfigArgKind, &str)> = globals
        .config_args
        .iter()
        .map(|(kind, text)| (*kind, text.as_str()))
        .collect();
    for layer in parse_config_args(&args)? {
        raw.as_mut().add_layer(layer);
    }
    if raw
        .as_ref()
        .layers()
        .iter()
        .any(|layer| sets_template_conditionally(layer.data.as_table(), name, false))
    {
        return Ok(true);
    }
    let config = config_env.resolve_config(&raw)?;
    Ok(config
        .get::<String>(["templates", name])
        .map_or(true, |text| !text.is_empty()))
}

/// Whether `table` (conditional if `conditional`, or if it has a `--when`)
/// or one of its `--scope` tables sets `templates.{name}` to
/// anything but an empty string under a condition.
fn sets_template_conditionally(table: &toml_edit::Table, name: &str, conditional: bool) -> bool {
    let conditional = conditional || table.contains_key("--when");
    let sets = table
        .get("templates")
        .and_then(toml_edit::Item::as_table_like)
        .and_then(|templates| templates.get(name))
        .is_some_and(|item| item.as_str() != Some(""));
    (conditional && sets)
        || table
            .get("--scope")
            .and_then(toml_edit::Item::as_array_of_tables)
            .is_some_and(|scopes| {
                scopes
                    .iter()
                    .any(|scope| sets_template_conditionally(scope, name, true))
            })
}

/// Translates a parsed command into a request for a jj-daemon that answered
/// `CheckCompatibility` with `compatibility`. `stdin` keeps what
/// `describe --stdin` read, so that a later attempt sends the same text.
fn translate(
    matches: &ArgMatches,
    compatibility: &v1alpha::CheckCompatibilityResponse,
    context: &mut recipes::Context,
    stdin: &mut Option<String>,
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
            // Several parents go as an ordered `Revsets`. A union of them in
            // one revset would be no fallback: it orders the parents by the
            // index, not as given, and `jj new A B` makes A the first
            // parent. One parent goes as a plain revset (see
            // `recipes::new_commit`).
            if revisions.len() > 1 {
                require(compatibility, capability::REVISION_SET_REVSETS)?;
            }
            Ok(Request::Transaction(recipes::new_commit(
                context,
                &revisions,
                &paragraphs,
                flag(sub, "no_edit"),
            )))
        }
        "edit" => {
            // Exactly one of the two: clap requires the group.
            let mut revision = raw_strings(sub, "revision_pos");
            revision.extend(raw_strings(sub, "revision_opt"));
            let [revision] = revision.as_slice() else {
                return Err(unsupported("edit"));
            };
            Ok(Request::Transaction(recipes::edit(context, revision)))
        }
        "commit" => {
            // An older jj-daemon would ignore the bookmarks to advance and
            // the trailers, and succeed: no fallback.
            require(compatibility, capability::TRANSACTION_COMMIT)?;
            // A partial commit needs a tree computed from filesets, which
            // jj-daemon can't do yet.
            if !raw_strings(sub, "paths").is_empty() {
                return Err(unsupported("commit PATHS"));
            }
            if flag(sub, "interactive") {
                return Err(unsupported("commit --interactive"));
            }
            if given(sub, "tool") {
                return Err(unsupported("commit --tool"));
            }
            // As for describe: -m or the editor, not one and then the other.
            if flag(sub, "editor") && !paragraphs.is_empty() {
                return Err(unsupported("commit --editor"));
            }
            // Without -m, jj-daemon asks for the editor (EditText).
            let paragraphs = (!paragraphs.is_empty()).then_some(paragraphs.as_slice());
            Ok(Request::Transaction(recipes::commit(context, paragraphs)))
        }
        "file" if matches!(sub.subcommand(), Some(("untrack", _))) => {
            let Some(("untrack", args)) = sub.subcommand() else {
                return Err(unsupported("file"));
            };
            // An older jj-daemon would not keep the files on disk.
            require(compatibility, capability::FILE_UNTRACK)?;
            Ok(Request::Transaction(recipes::file_untrack(
                context,
                &raw_strings(args, "paths"),
            )))
        }
        "describe" | "desc" => {
            // jj-daemon edits the description either from -m or in the
            // editor, not one and then the other.
            if flag(sub, "editor") && (!paragraphs.is_empty() || flag(sub, "stdin")) {
                return Err(unsupported("describe --editor"));
            }
            let paragraphs = if flag(sub, "stdin") {
                // As stock jj: stdin as it is, ending with a newline, which
                // is how jj-daemon takes a single paragraph.
                if stdin.is_none() {
                    let mut text = String::new();
                    io::stdin().read_to_string(&mut text)?;
                    *stdin = Some(text);
                }
                vec![stdin.clone().unwrap_or_default()]
            } else {
                paragraphs
            };
            // Without -m or --stdin, jj-daemon asks for the editor (EditText).
            let paragraphs = (!paragraphs.is_empty()).then_some(paragraphs.as_slice());
            Ok(Request::Transaction(recipes::describe(
                context, &revisions, paragraphs,
            )))
        }
        _ => {
            let mut print = true;
            let query = translate_query(name, sub, context, &mut print)?;
            Ok(Request::Query { query, print })
        }
    }
}

/// `-n`/`--limit`. jj-daemon reads a limit of 0 as no limit, so `-n 0` asks
/// for one entry and clears `print`: stock jj prints nothing, but still fails
/// as it would without `-n 0`, for example on a revision that doesn't exist.
fn limit_arg(matches: &ArgMatches, print: &mut bool) -> Option<usize> {
    match usize_arg(matches, "limit") {
        Some(0) => {
            *print = false;
            Some(1)
        }
        limit => limit,
    }
}

/// Translates a parsed read command into a query. Clears `print` if jj must
/// not print what jj-daemon renders.
fn translate_query(
    name: &str,
    sub: &ArgMatches,
    context: &mut recipes::Context,
    print: &mut bool,
) -> Result<v1alpha::Query, CommandError> {
    match name {
        "log" => {
            if !raw_strings(sub, "paths").is_empty() || flag(sub, "patch") {
                return Err(unsupported("log PATHS / log -p"));
            }
            if flag(sub, "count") {
                return Err(unsupported("log --count"));
            }
            refuse_diff_formats("log", sub)?;
            let template = raw_strings(sub, "template").into_iter().next();
            Ok(recipes::log(
                context,
                &raw_strings(sub, "revisions"),
                template.as_deref(),
                limit_arg(sub, print),
                flag(sub, "no_graph"),
                flag(sub, "reversed"),
            ))
        }
        "status" | "st" => {
            if !raw_strings(sub, "paths").is_empty() {
                return Err(unsupported("status PATHS"));
            }
            Ok(recipes::status(context))
        }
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
                refuse_diff_formats("op log", args)?;
                context.render.graph = !flag(args, "no_graph");
                if let Some(template) = raw_strings(args, "template").into_iter().next() {
                    context.render.template = template;
                }
                Ok(recipes::op_log(context, limit_arg(args, print)))
            }
            Some((other, _)) => Err(unsupported(&format!("op {other}"))),
            None => Err(unsupported("op")),
        },
        other => Err(unsupported(other)),
    }
}

/// Configures `ui` from jj's defaults, the client settings jj-daemon
/// resolved (pager, colour, editor, `ui.quiet`, the `colors` table) and the
/// global flags, and returns that configuration.
fn reset_ui(
    ui: &mut Ui,
    invocation: &v1alpha::Invocation,
    globals: &Globals,
) -> Result<StackedConfig, CommandError> {
    let mut raw = config_from_environment(default_config_layers());
    if !invocation.colors_toml.is_empty() {
        // Already merged over the user's layers, jj's defaults included: one
        // layer above the same defaults here gives the same rules, in the
        // same order.
        let colors = ConfigLayer::parse(ConfigSource::User, &invocation.colors_toml)
            .map_err(internal_error)?;
        raw.as_mut().add_layer(colors);
    }
    let mut settings = ConfigLayer::empty(ConfigSource::User);
    for (key, value) in &invocation.client_settings {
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
    if invocation.quiet {
        args.set_value("ui.quiet", true).map_err(internal_error)?;
    }
    raw.as_mut().add_layer(args);
    ui.reset(raw.as_ref())?;
    Ok(raw.as_ref().clone())
}

/// How long jj keeps retrying while jj-daemon is unreachable (it may be
/// restarting) and nothing has been printed yet.
const RETRY_BUDGET: Duration = Duration::from_secs(5);
/// How long jj keeps trying to reach a jj-daemon it hasn't reached yet in
/// this command, which is also how long jj takes to report that jj-daemon
/// isn't running. A jj-daemon that is restarting refuses connections from
/// the moment it starts to stop until the requests in flight finish, then
/// may wait up to 2 s for blocking work before it exits (its
/// `SHUTDOWN_TIMEOUT`); the new one listens tens of milliseconds after it
/// starts. So this covers that wait, the new start and about a second of
/// requests in flight. jj tries until the deadline itself: the last wait is
/// cut to what is left.
const STARTUP_BUDGET: Duration = Duration::from_secs(3);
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
/// output is printed, a failure is an error. Until jj reaches jj-daemon,
/// it may be restarting, but only briefly: with jj-daemon down, jj fails
/// within [`STARTUP_BUDGET`].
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
    version: &'static str,
) -> Result<(), CommandError> {
    let args = args
        .into_iter()
        .map(|arg| {
            arg.into_string()
                .map_err(|arg| user_error(format!("Non-UTF-8 argument: {}", arg.to_string_lossy())))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let (globals, rest) = split_globals(&args);
    // `jj --version` and `jj version` need no repository: answer them here,
    // as stock jj does, even when jj-daemon is down. Stock jj still reports a
    // malformed --config first.
    if matches!(
        rest.first().map(String::as_str),
        Some("--version" | "-V" | "version")
    ) {
        check_config_args(&globals)?;
        record_command("version");
        return print_version(ui, workspace, &args, version).await;
    }
    if is_workspace_fetch(&rest) {
        record_command("workspace");
        return fetch_workspace(ui, workspace, &globals, &rest).await;
    }
    check_globals(&globals)?;
    let mut backoff = FIRST_BACKOFF;
    let mut state = AttemptState {
        transaction_id: recipes::new_transaction_id(),
        ..Default::default()
    };
    loop {
        let err = match attempt(ui, workspace, &args, &mut state).await {
            Ok(()) => return Ok(()),
            Err(AttemptError::Client(err)) => err,
            Err(AttemptError::Command(err)) => return Err(err),
        };
        let wait = after_failure(&mut state, err, Instant::now(), backoff)?;
        tokio::time::sleep(wait).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// Records the command's name, one of jj's subcommands as parsed, in the
/// command's span (see `run_if_daemon_workspace`): never its arguments.
fn record_command(name: &str) {
    tracing::Span::current().record("jj.command", name);
}

/// Whether the command is `jj workspace fetch`, which exists only in
/// jj-daemon workspaces: stock jj has no such command, so jj's parser doesn't
/// know it.
fn is_workspace_fetch(words: &[String]) -> bool {
    matches!(
        words,
        [workspace, fetch, ..] if workspace == "workspace" && fetch == "fetch"
    )
}

/// The help of `jj workspace fetch`.
const FETCH_ABOUT: &str = "Bring the mount's files to the workspace's latest head";
const FETCH_LONG_ABOUT: &str = "Bring the mount's files to the workspace's latest head

Another machine that mounts the same workspace may have moved its head; jj-daemon learns of it \
                                only when asked. If the head moved, jj-daemon records the mount's \
                                writes that no snapshot has seen, merged into the head's \
                                working-copy commit, and checks that commit out in the mount.

Only in VFS workspaces (mounted by jjfsd).";

/// `jj workspace fetch`: brings the workspace's files to its latest head,
/// which another machine may have moved. jj-daemon learns of other machines'
/// operations only when asked: there are no server subscriptions yet.
///
/// Of the global flags, `-R` picks the workspace (as for every command) and
/// `--quiet` hides the status line; `--color`, `--no-pager` and `--debug`
/// change nothing (the output is a line or two of plain text); the others
/// are refused. No configuration is resolved, so `ui.quiet` from a config
/// file is ignored.
async fn fetch_workspace(
    ui: &mut Ui,
    workspace: &DaemonWorkspace,
    globals: &Globals,
    words: &[String],
) -> Result<(), CommandError> {
    check_config_args(globals)?;
    let args = &words[2..];
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        let mut command = clap::Command::new("fetch")
            .bin_name("jj workspace fetch")
            .about(FETCH_ABOUT)
            .long_about(FETCH_LONG_ABOUT);
        let help = if args.iter().any(|arg| arg == "--help") {
            command.render_long_help()
        } else {
            command.render_help()
        };
        write!(ui.stdout(), "{help}").map_err(internal_error)?;
        return Ok(());
    }
    if !args.is_empty() {
        return Err(user_error(format!(
            "`jj workspace fetch` takes no arguments, got `{}`",
            args.join(" ")
        )));
    }
    if globals.ignore_working_copy || globals.at_operation.is_some() {
        return Err(user_error(
            "`jj workspace fetch` moves the working copy to the latest operation; drop \
             --ignore-working-copy and --at-operation",
        ));
    }
    if globals.no_integrate_operation || globals.ignore_immutable || !globals.config_args.is_empty()
    {
        return Err(user_error(
            "`jj workspace fetch` takes no --no-integrate-operation, --ignore-immutable, --config \
             or --config-file",
        ));
    }
    let quiet = globals.words.iter().any(|word| word == "--quiet");
    let mut waiting = || {
        if !quiet {
            writeln!(ui.status(), "Waiting for jj-daemon to fetch...").ok();
        }
    };
    let response = fetch_with_retries(workspace, &mut waiting).await?;
    for notice in &response.notices {
        if !quiet {
            writeln!(ui.status(), "{notice}").map_err(internal_error)?;
        }
    }
    for warning in &response.warnings {
        writeln!(ui.warning_default(), "{warning}").map_err(internal_error)?;
    }
    if !quiet {
        writeln!(ui.status(), "{}", fetch_message(&response)).map_err(internal_error)?;
    }
    Ok(())
}

/// Sends `FetchWorkspace`, starting over with back-off while jj-daemon may
/// be restarting, as other commands do. Fetch can write operations (it
/// snapshots the mount's writes and may merge operation heads), but sending
/// it again is safe: jj-daemon runs it under the workspace's command lock,
/// and a fetch that finds the working copy at the head writes nothing, so a
/// repeat after one that already ran just reports "Nothing changed.". Once
/// jj-daemon may still be running it (no answer in time), jj stops and says
/// so instead of queueing another fetch behind it; so does a connection that
/// broke after the fetch went out.
///
/// Calls `waiting` once if the fetch takes longer than [`FETCH_PROGRESS_AFTER`].
async fn fetch_with_retries(
    workspace: &DaemonWorkspace,
    waiting: &mut dyn FnMut(),
) -> Result<v1alpha::FetchWorkspaceResponse, CommandError> {
    let mut waited = false;
    let start = Instant::now();
    // Until jj reaches jj-daemon, it may be starting up, but only briefly.
    let mut deadline = start + STARTUP_BUDGET;
    let mut backoff = FIRST_BACKOFF;
    // jj-daemon's build, once its `CheckCompatibility` answer came.
    let mut daemon_build = None;
    loop {
        // Whether `FetchWorkspace` went out: connecting or the handshake may
        // time out too, before any fetch.
        let mut sent = false;
        let mut reached = false;
        let result = async {
            let client = Client::connect(&workspace.socket).await?;
            reached = true;
            let compatibility = client.check_compatibility().await?;
            daemon_build = Some(compatibility.jj_version.clone());
            jj_cli_lib::require_capability(&compatibility, capability::WORKSPACE_FETCH)?;
            sent = true;
            let fetch =
                client.fetch_workspace(&workspace.workspace, allowed_environment(&compatibility));
            let mut fetch = std::pin::pin!(fetch);
            if waited {
                return fetch.await;
            }
            match tokio::time::timeout(FETCH_PROGRESS_AFTER, &mut fetch).await {
                Ok(result) => result,
                Err(_) => {
                    waited = true;
                    waiting();
                    fetch.await
                }
            }
        }
        .await;
        let err = match result {
            Ok(response) => return Ok(response),
            Err(err) => err,
        };
        if let Some(err) = fetch_not_answered(&err, sent) {
            return Err(err);
        }
        if reached {
            // jj-daemon was there: it may be restarting.
            deadline = deadline.max(start + RETRY_BUDGET);
        }
        let now = Instant::now();
        if !err.is_retryable() || now >= deadline {
            return Err(super::daemon_error(err, daemon_build.as_deref()));
        }
        tokio::time::sleep(backoff.min(deadline - now)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// How long a fetch runs before jj says it is waiting for jj-daemon.
const FETCH_PROGRESS_AFTER: Duration = Duration::from_secs(2);

/// The error for a `FetchWorkspace` call that went out (`sent`) but got no
/// answer: it timed out, or the transport broke. jj-daemon may still be
/// running it, so jj doesn't send it again. `None` for any other failure,
/// including one before the call went out and any answer from jj-daemon.
fn fetch_not_answered(err: &ClientError, sent: bool) -> Option<CommandError> {
    if !sent {
        return None;
    }
    let message = match err {
        ClientError::NoAnswer(timeout) => {
            format!("jj-daemon didn't finish the fetch within {timeout:?}; it may still be applied")
        }
        _ => format!(
            "Lost the connection to jj-daemon during the fetch ({}); it may still be applied",
            transport_failure(err)?
        ),
    };
    Some(
        user_error(message).hinted("Run `jj workspace fetch` again to see where the workspace is."),
    )
}

/// What broke, if `err` is the transport failing rather than an answer from
/// jj-daemon: a status without jj-daemon's error details, with a code that
/// only the transport gives (an `UNKNOWN` one only with the transport's
/// cause attached).
fn transport_failure(err: &ClientError) -> Option<String> {
    match err {
        ClientError::ConnectionLost(message) => Some(message.clone()),
        ClientError::Status(status) if err.reason().is_none() => {
            let transport = match status.code() {
                tonic::Code::Unavailable
                | tonic::Code::Cancelled
                | tonic::Code::DeadlineExceeded => true,
                tonic::Code::Unknown => std::error::Error::source(&**status).is_some(),
                _ => false,
            };
            transport.then(|| status.message().to_owned())
        }
        _ => None,
    }
}

/// What `jj workspace fetch` prints: as `jj workspace update-stale`, the
/// new `@` and its parents (which jj-daemon renders), then the operation
/// fetched and whether the mount's files changed.
fn fetch_message(response: &v1alpha::FetchWorkspaceResponse) -> String {
    let short = |id: &[u8]| {
        let mut hex = jj_lib::hex_util::encode_hex(id);
        hex.truncate(12);
        hex
    };
    if !response.updated {
        return "Nothing changed.".to_owned();
    }
    let working_copy = if response.report.is_empty() {
        // From a jj-daemon that doesn't render the report.
        format!(
            "Working copy  (@) now at: {}\n",
            short(&response.working_copy_commit_id)
        )
    } else {
        response.report.clone()
    };
    let files = if response.checked_out {
        " and updated the files"
    } else {
        "; no files changed"
    };
    format!(
        "{working_copy}Fetched operation {}{files}",
        short(&response.operation_id)
    )
}

/// Decides what follows an attempt that failed with `err` at `now`: `Ok`
/// with how long to wait before trying again (`backoff`, cut to what is
/// left before the deadline), or the error to report.
fn after_failure(
    state: &mut AttemptState,
    err: ClientError,
    now: Instant,
    backoff: Duration,
) -> Result<Duration, CommandError> {
    // Once a transaction may have reached jj-daemon and the connection
    // broke, its outcome stays unknown until jj-daemon reports it, even if a
    // later attempt fails for another reason.
    state.outcome_unknown |= state.sent && err.leaves_outcome_unknown();
    // The budget runs from the first failure, not from the start: a command
    // may have run for a while (an editor open) before the connection broke.
    // A jj-daemon that jj never reached gets only a moment to start up.
    let budget = if state.reached || !matches!(err, ClientError::Unavailable { .. }) {
        RETRY_BUDGET
    } else {
        STARTUP_BUDGET
    };
    let deadline = *state.deadline.get_or_insert(now + budget);
    if err.is_retryable() && !state.printed && now < deadline {
        tracing::debug!(?err, "retrying the command through jj-daemon");
        return Ok(backoff.min(deadline - now));
    }
    // The transaction may have reached jj-daemon, and jj can't find out what
    // became of it.
    let err = if state.outcome_unknown
        || (state.sent && matches!(err, ClientError::Unavailable { .. }))
    {
        outcome_unknown(err)
    } else {
        super::daemon_error(err, state.daemon_build.as_deref())
    };
    Err(keep_edited(err, state.edited.as_deref()))
}

/// Answers `jj --version` and `jj version`. clap checks the global flags as
/// in stock jj, and answers `--version` with an error that the caller prints.
/// `jj version` prints jj's line, then jj-daemon's from the handshake, with a
/// warning if jj-daemon speaks another major protocol version, or a warning
/// if jj-daemon doesn't answer: stock `jj version` never fails.
async fn print_version(
    ui: &mut Ui,
    workspace: &DaemonWorkspace,
    args: &[String],
    version: &'static str,
) -> Result<(), CommandError> {
    let mut app = crate::commands::default_app().version(version);
    let words = std::iter::once("jj").chain(args.iter().map(String::as_str));
    app.try_get_matches_from_mut(words)
        .map_err(CommandError::from)?;
    write!(ui.stdout(), "{}", app.render_version()).map_err(internal_error)?;
    match daemon_version(&workspace.socket).await {
        Ok((line, warning)) => {
            writeln!(ui.stdout(), "{line}").map_err(internal_error)?;
            if let Some(warning) = warning {
                writeln!(ui.warning_default(), "{warning}").map_err(internal_error)?;
            }
        }
        Err(warning) => writeln!(ui.warning_default(), "{warning}").map_err(internal_error)?,
    }
    Ok(())
}

/// What `jj version` prints after jj's own line, from jj-daemon at `socket`:
/// jj-daemon's line and a warning if it speaks another major protocol
/// version, or only a warning if it doesn't answer.
async fn daemon_version(socket: &Path) -> Result<(String, Option<String>), String> {
    let compatibility = async { Client::connect(socket).await?.compatibility().await };
    match compatibility.await {
        Ok(compatibility) => {
            let line = format!(
                "jj-daemon {} (protocol {})",
                compatibility.jj_version, compatibility.protocol_version
            );
            // The case where the user most needs both versions.
            let warning = jj_cli_lib::check_compatibility_response(&compatibility)
                .err()
                .map(|err| err.to_string());
            Ok((line, warning))
        }
        Err(err) => Err(format!("Couldn't get jj-daemon's version: {err}")),
    }
}

/// What carries over from one attempt to the next.
#[derive(Default)]
struct AttemptState {
    /// The id of the command's transaction, the same in every attempt.
    transaction_id: String,
    /// Whether output has been printed: then no attempt may follow.
    printed: bool,
    /// Whether the invocation's warnings have been printed: each attempt
    /// resolves the invocation again and gets the same warnings.
    warned: bool,
    /// Whether jj connected to jj-daemon in some attempt.
    reached: bool,
    /// Whether the transaction may have reached jj-daemon.
    sent: bool,
    /// Whether the connection broke after the transaction may have reached
    /// jj-daemon, so that only jj-daemon's report can tell its outcome.
    outcome_unknown: bool,
    /// When to stop retrying: set at the first failure, cleared when jj
    /// first reaches jj-daemon and when jj-daemon reports progress (a
    /// running transaction finished).
    deadline: Option<Instant>,
    /// The text the user last wrote in the editor, kept until jj-daemon
    /// reports that it used it.
    edited: Option<String>,
    /// What `describe --stdin` read: stdin can be read only once.
    stdin: Option<String>,
    /// The text to open the editor on when the command runs again under a
    /// new id, because the earlier attempt applied nothing.
    rerun_text: Option<String>,
    /// jj-daemon's build, from its `CheckCompatibility` answer, for errors
    /// that say jj-daemon is older than jj.
    daemon_build: Option<String>,
}

impl AttemptState {
    /// Records that jj connected to jj-daemon: retries from now on are for
    /// a jj-daemon that may be restarting, with their own budget.
    fn reached(&mut self) {
        if !self.reached {
            self.reached = true;
            self.deadline = None;
        }
    }
}

fn outcome_unknown(err: ClientError) -> CommandError {
    crate::command_error::user_error_with_message(
        "Lost the connection to jj-daemon while it ran the command; it may or may not have been \
         applied",
        err,
    )
    .hinted("Run `jj op log` to see whether it was.")
}

/// Adds stock jj's hint for text the user wrote in the editor that may not
/// have been used, after saving it to a file, so that it isn't lost.
fn keep_edited(mut err: CommandError, edited: Option<&str>) -> CommandError {
    let Some(text) = edited else {
        return err;
    };
    let saved = tempfile::Builder::new()
        .prefix("editor-")
        .suffix(".jjdescription")
        .tempfile()
        .and_then(|mut file| {
            file.write_all(text.as_bytes())?;
            file.keep().map_err(|err| err.error)
        });
    match saved {
        Ok((_, path)) => err.add_hint(format!(
            "Edited description is left in {path}",
            path = path.display()
        )),
        Err(io_err) => tracing::warn!(?io_err, "couldn't save the edited description"),
    }
    err
}

/// Checks the global flags before jj talks to jj-daemon: fails on a
/// malformed `--config`, as stock jj does, and refuses the flags jj-daemon
/// can't honour yet.
fn check_globals(globals: &Globals) -> Result<(), CommandError> {
    check_config_args(globals)?;
    if globals.no_integrate_operation {
        // jj-daemon always publishes the operation.
        return Err(unsupported("--no-integrate-operation"));
    }
    Ok(())
}

fn check_config_args(globals: &Globals) -> Result<(), CommandError> {
    // Stock jj reports a malformed --config (no `=`, a bad name or value) or
    // a --config-file it can't read before anything else.
    let args = globals
        .config_args
        .iter()
        .map(|(kind, value)| (*kind, value.as_str()))
        .collect::<Vec<_>>();
    parse_config_args(&args)?;
    Ok(())
}

/// One attempt at the whole exchange.
async fn attempt(
    ui: &mut Ui,
    workspace: &DaemonWorkspace,
    args: &[String],
    state: &mut AttemptState,
) -> Result<(), AttemptError> {
    let client = Client::connect(&workspace.socket).await?;
    state.reached();
    let compatibility = client.check_compatibility().await?;
    state.daemon_build = Some(compatibility.jj_version.clone());
    let (globals, rest) = split_globals(args);
    let cwd = env::current_dir().map_err(internal_error)?;
    let invocation = client
        .resolve_invocation(v1alpha::ResolveInvocationRequest {
            cwd: Some(native_path(cwd.as_os_str().as_bytes())),
            repository: None,
            config_overrides: globals.config.clone(),
            at_operation: globals.at_operation.clone().unwrap_or_default(),
            args: rest,
            environment: allowed_environment(&compatibility),
            terminal_path: None,
            operation_attributes: HashMap::from([("args".to_owned(), args_attribute(args))]),
            workspace: Some(workspace.workspace.clone()),
        })
        .await?;
    let config = reset_ui(ui, &invocation, &globals)?;

    let mut words: Vec<String> = vec!["jj".to_owned()];
    words.extend(globals.words.iter().cloned());
    words.extend(invocation.expanded_args.iter().cloned());
    let matches = crate::commands::default_app()
        .try_get_matches_from(words)
        .map_err(CommandError::from)?;
    if let Some(name) = matches.subcommand_name() {
        record_command(name);
    }
    // The global flags on the command line are handled above. jj-daemon
    // expands aliases only after it resolved the configuration, so global
    // flags that come from an alias (or `ui.default-command`) would be
    // ignored: refuse them instead.
    if let Some(flag) = split_globals(&invocation.expanded_args)
        .0
        .words
        .iter()
        .find(|word| word.starts_with('-'))
    {
        return Err(user_error(format!(
            "Global flags in aliases (`{flag}`) are not supported in jj-daemon workspaces yet"
        ))
        .into());
    }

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
            local_tz_offset_minutes: Some(crate::template_builder::local_tz_offset_mins()),
            template: String::new(),
            graph: true,
        },
    };
    let request = translate(&matches, &compatibility, &mut context, &mut state.stdin)?;
    // An older jj-daemon accepts `add_trailers` and leaves the trailers
    // out: refuse rather than lose them, but only when there are any to add.
    // `jj new` without `-m` adds them to the description of
    // `templates.new_description`, if that is set.
    if let Request::Transaction(spec) = &request
        && let Err(err) =
            jj_cli_lib::require_capability(&compatibility, capability::DESCRIPTION_TRAILERS)
        && (asks_for_trailers(spec)
            || (new_without_description(matches.subcommand_name(), spec)
                && template_configured(&globals, "new_description")?))
        && template_configured(&globals, "commit_trailers")?
    {
        return Err(super::client_error(err).into());
    }
    if !state.warned {
        for warning in &invocation.warnings {
            writeln!(ui.warning_default(), "{}", warning.message).map_err(internal_error)?;
            print_hints(ui, warning).map_err(internal_error)?;
        }
        state.warned = true;
    }
    let (query, print) = match request {
        Request::Query { query, print } => (query, print),
        Request::Transaction(mut spec) => {
            spec.transaction_id.clone_from(&state.transaction_id);
            let settings = UserSettings::from_config_and_home_dir(config, env::home_dir())
                .map_err(internal_error)?;
            let editor = TextEditor::from_settings(&settings).map_err(CommandError::from)?;
            state.sent = true;
            return run_transaction(ui, &client, &workspace.workspace, spec, &editor, state).await;
        }
    };
    if print {
        ui.request_pager();
    }
    let mut write_error = None;
    let result = client
        .run_query(query, |payload| {
            let result = match payload {
                Payload::Rendered(bytes) if print => ui.stdout().write_all(&bytes),
                Payload::Diagnostic(diagnostic) => writeln!(ui.stderr(), "{}", diagnostic.message)
                    .and_then(|()| print_hints(ui, &diagnostic)),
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

/// The calls [`run_transaction`] makes, so that tests can script jj-daemon's
/// answers.
trait TransactionCalls {
    async fn execute_transaction(
        &self,
        spec: v1alpha::TransactionSpec,
        on_interaction: impl FnMut(
            &v1alpha::InteractionRequest,
        ) -> Result<v1alpha::interaction_result::Result, ClientError>,
    ) -> Result<v1alpha::TransactionResult, ClientError>;

    async fn get_transaction(
        &self,
        transaction_id: &str,
        workspace: &v1alpha::WorkspaceRef,
    ) -> Result<v1alpha::Transaction, ClientError>;
}

impl TransactionCalls for Client {
    async fn execute_transaction(
        &self,
        spec: v1alpha::TransactionSpec,
        on_interaction: impl FnMut(
            &v1alpha::InteractionRequest,
        ) -> Result<v1alpha::interaction_result::Result, ClientError>,
    ) -> Result<v1alpha::TransactionResult, ClientError> {
        Self::execute_transaction(self, spec, on_interaction).await
    }

    async fn get_transaction(
        &self,
        transaction_id: &str,
        workspace: &v1alpha::WorkspaceRef,
    ) -> Result<v1alpha::Transaction, ClientError> {
        Self::get_transaction(self, transaction_id, workspace).await
    }
}

/// Runs a transaction and prints its report, as stock jj prints it after a
/// mutating command. If jj-daemon is still running a transaction with this
/// id (sent by an earlier attempt), waits for it and gets its result.
async fn run_transaction(
    ui: &mut Ui,
    client: &impl TransactionCalls,
    workspace: &v1alpha::WorkspaceRef,
    mut spec: v1alpha::TransactionSpec,
    editor: &TextEditor,
    state: &mut AttemptState,
) -> Result<(), AttemptError> {
    loop {
        let mut interaction_error = None;
        let previous = state.rerun_text.clone();
        let edited = &mut state.edited;
        let result = client
            .execute_transaction(spec.clone(), |request| match &request.kind {
                Some(v1alpha::interaction_request::Kind::EditText(edit)) => {
                    match edit_text(editor, edit, previous.as_deref()) {
                        Ok(text) => {
                            *edited = Some(text.clone());
                            Ok(v1alpha::interaction_result::Result::Text(text))
                        }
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
                let transaction = result.transaction.unwrap_or_default();
                if let Some(err) = nothing_published(&transaction) {
                    // jj-daemon couldn't reach the server and recorded that
                    // it applied nothing: the command runs again, under a
                    // new id, since this one's outcome is final.
                    spec.transaction_id = recipes::new_transaction_id();
                    state.transaction_id.clone_from(&spec.transaction_id);
                    state.sent = false;
                    // The new id hasn't left the client: its outcome is known.
                    state.outcome_unknown = false;
                    // The editor opens on what the user already wrote.
                    state.rerun_text.clone_from(&state.edited);
                    return Err(err.into());
                }
                if let Some(report) = &result.report {
                    ui.stderr()
                        .write_all(&report.rendered)
                        .map_err(internal_error)?;
                }
                return transaction_outcome(ui, transaction, state.edited.as_deref())
                    .map_err(Into::into);
            }
            Err(err) if err.reason().as_deref() == Some(reason::TRANSACTION_RUNNING) => {
                wait_while_running(client, workspace, &spec.transaction_id)
                    .await
                    .map_err(|err| match err {
                        AttemptError::Command(err) => {
                            AttemptError::Command(keep_edited(err, state.edited.as_deref()))
                        }
                        err => err,
                    })?;
                // jj-daemon made progress: a later failure gets a fresh
                // retry budget.
                state.deadline = None;
                // Send it again: jj-daemon returns the recorded result.
            }
            // The caller decides: start over with the same id, or report.
            Err(err) => return Err(err.into()),
        }
    }
}

/// Waits until jj-daemon has finished running `transaction_id`.
async fn wait_while_running(
    client: &impl TransactionCalls,
    workspace: &v1alpha::WorkspaceRef,
    transaction_id: &str,
) -> Result<(), AttemptError> {
    let deadline = Instant::now() + RUNNING_BUDGET;
    loop {
        let transaction = client.get_transaction(transaction_id, workspace).await?;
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

/// The error of a transaction that failed because jj-daemon couldn't reach
/// the server, which leaves nothing applied, if `transaction` is one.
fn nothing_published(transaction: &v1alpha::Transaction) -> Option<ClientError> {
    if transaction.state() != v1alpha::TransactionState::Failed {
        return None;
    }
    let err = ClientError::from(jj_cli_lib::transaction_error_status(
        transaction.error.clone()?,
    ));
    (err.reason().as_deref() == Some(reason::SERVER_UNAVAILABLE)).then_some(err)
}

/// Turns a finished transaction into jj's outcome. `edited` is the text the
/// user wrote in the editor, if any: it is saved for the user if the
/// transaction may not have used it.
fn transaction_outcome(
    ui: &Ui,
    transaction: v1alpha::Transaction,
    edited: Option<&str>,
) -> Result<(), CommandError> {
    let status = transaction
        .error
        .clone()
        .map(jj_cli_lib::transaction_error_status);
    match transaction.state() {
        v1alpha::TransactionState::Succeeded => Ok(()),
        // The command was applied, and something failed after that (e.g.
        // updating the working copy, or recording the outcome): a warning
        // with jj-daemon's details, and success.
        v1alpha::TransactionState::SucceededWithErrors => {
            if let Some(status) = status {
                print_warning(ui, &status).map_err(internal_error)?;
            }
            Ok(())
        }
        v1alpha::TransactionState::Unresolved => {
            let message =
                "jj-daemon stopped while it ran the command; it may or may not have been applied";
            let err = match status {
                // What jj-daemon recorded, e.g. the panic that stopped it,
                // unless it only repeats the message.
                Some(status) if status.message() != message => {
                    crate::command_error::user_error_with_message(
                        message,
                        super::remote_error(&status),
                    )
                }
                _ => user_error(message),
            };
            Err(keep_edited(
                err.hinted("Run `jj op log` to see whether it was."),
                edited,
            ))
        }
        _ => {
            let status = status.unwrap_or_else(|| tonic::Status::internal("The command failed"));
            let err = super::status_error(&status);
            // jj-daemon stopped waiting for the editor's text (the
            // connection broke): it didn't apply the command.
            let interaction_failed = ClientError::from(status)
                .reason()
                .is_some_and(|reason| reason.starts_with("INTERACTION_"));
            Err(if interaction_failed {
                keep_edited(err, edited)
            } else {
                err
            })
        }
    }
}

/// Prints the hints that follow jj-daemon's `diagnostic`, as stock jj prints
/// hints after a warning.
fn print_hints(ui: &Ui, diagnostic: &v1alpha::Diagnostic) -> std::io::Result<()> {
    for hint in &diagnostic.hints {
        writeln!(ui.hint_default(), "{hint}")?;
    }
    Ok(())
}

/// Prints jj-daemon's error in `status` as a warning, with its causes and
/// hints.
fn print_warning(ui: &Ui, status: &tonic::Status) -> std::io::Result<()> {
    let error = super::remote_error(status);
    writeln!(ui.warning_default(), "{error}")?;
    crate::command_error::print_error_sources(ui, std::error::Error::source(&error))?;
    for hint in jj_cli_lib::error_hints(status) {
        writeln!(ui.hint_default(), "{hint}")?;
    }
    Ok(())
}

/// Answers `EditText` with the user's editor (`ui.editor`), as stock jj edits
/// a description: in a temporary `.jjdescription` file, with the cursor on
/// the first line that isn't a `JJ:` comment. jj-daemon removes the
/// comments.
///
/// `previous` is what the user wrote in an earlier attempt that applied
/// nothing: the editor opens on it instead of jj-daemon's text, so the
/// user's edit isn't lost.
fn edit_text(
    editor: &TextEditor,
    edit: &v1alpha::EditText,
    previous: Option<&str>,
) -> Result<String, CommandError> {
    let initial_text = previous.unwrap_or(&edit.initial_text);
    let suffix = Path::new(&edit.file_name_hint)
        .extension()
        .and_then(|extension| extension.to_str())
        .map(|extension| format!(".{extension}"));
    let comment_lines = initial_text
        .lines()
        .take_while(|line| line.starts_with("JJ:"))
        .count();
    let line =
        LineNumber::new(u32::try_from(comment_lines + 1).unwrap_or(1)).unwrap_or(LineNumber::MIN);
    Ok(editor
        .edit_str(initial_text, suffix.as_deref(), line)
        .map_err(|err| err.with_name("description"))?)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::collections::VecDeque;

    use jj_daemon_api::protos::google::rpc;
    use prost::Message as _;

    use super::*;

    /// jj-daemon's error with `reason`.
    fn rpc_status(reason: &str) -> rpc::Status {
        let info = rpc::ErrorInfo {
            reason: reason.to_owned(),
            domain: jj_daemon_api::ERROR_DOMAIN.to_owned(),
            metadata: Default::default(),
        };
        rpc::Status {
            code: tonic::Code::FailedPrecondition as i32,
            message: "message".to_owned(),
            details: vec![prost_types::Any {
                type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_owned(),
                value: info.encode_to_vec(),
            }],
        }
    }

    /// jj-daemon's error with `reason`, as the client gets it.
    fn client_error(reason: &str) -> ClientError {
        jj_cli_lib::transaction_error_status(rpc_status(reason)).into()
    }

    /// A transaction in `state` that failed with jj-daemon's `reason`.
    fn transaction(state: v1alpha::TransactionState, reason: &str) -> v1alpha::Transaction {
        v1alpha::Transaction {
            state: state.into(),
            error: Some(rpc_status(reason)),
            ..Default::default()
        }
    }

    /// A transaction's result in `state`, failed with `reason` unless it
    /// succeeded.
    fn result(state: v1alpha::TransactionState, reason: &str) -> v1alpha::TransactionResult {
        let mut transaction = transaction(state, reason);
        if state == v1alpha::TransactionState::Succeeded {
            transaction.error = None;
        }
        v1alpha::TransactionResult {
            transaction: Some(transaction),
            ..Default::default()
        }
    }

    /// An editor that leaves the text as it is.
    fn unchanging_editor() -> TextEditor {
        let mut config = jj_lib::config::StackedConfig::with_defaults();
        config.add_layer(
            jj_lib::config::ConfigLayer::parse(
                jj_lib::config::ConfigSource::User,
                "ui.editor = 'true'",
            )
            .unwrap(),
        );
        let settings = UserSettings::from_config_and_home_dir(config, None).unwrap();
        TextEditor::from_settings(&settings).unwrap()
    }

    /// One answer to `ExecuteTransaction`: the editor's initial text if it
    /// asks for the editor first, and the result.
    type ScriptedExecute = (
        Option<&'static str>,
        Result<v1alpha::TransactionResult, ClientError>,
    );

    /// A jj-daemon that answers with a script.
    #[derive(Default)]
    struct Script {
        /// The answers to `ExecuteTransaction`, in order. An answer may first
        /// ask for the editor with the text given.
        executes: RefCell<VecDeque<ScriptedExecute>>,
        /// The states `GetTransaction` reports, in order; the last one
        /// repeats.
        gets: RefCell<VecDeque<v1alpha::TransactionState>>,
        /// The ids of the transactions sent.
        sent: RefCell<Vec<String>>,
        /// The texts the client answered the editor requests with.
        edited: RefCell<Vec<String>>,
        get_calls: Cell<usize>,
    }

    impl TransactionCalls for Script {
        async fn execute_transaction(
            &self,
            spec: v1alpha::TransactionSpec,
            mut on_interaction: impl FnMut(
                &v1alpha::InteractionRequest,
            )
                -> Result<v1alpha::interaction_result::Result, ClientError>,
        ) -> Result<v1alpha::TransactionResult, ClientError> {
            self.sent.borrow_mut().push(spec.transaction_id);
            let (edit, answer) = self
                .executes
                .borrow_mut()
                .pop_front()
                .expect("no more ExecuteTransaction answers");
            if let Some(initial_text) = edit {
                let request = v1alpha::InteractionRequest {
                    kind: Some(v1alpha::interaction_request::Kind::EditText(
                        v1alpha::EditText {
                            initial_text: initial_text.to_owned(),
                            file_name_hint: "editor.jjdescription".to_owned(),
                        },
                    )),
                    ..Default::default()
                };
                match on_interaction(&request)? {
                    v1alpha::interaction_result::Result::Text(text) => {
                        self.edited.borrow_mut().push(text);
                    }
                    other => panic!("unexpected answer {other:?}"),
                }
            }
            answer
        }

        async fn get_transaction(
            &self,
            transaction_id: &str,
            _workspace: &v1alpha::WorkspaceRef,
        ) -> Result<v1alpha::Transaction, ClientError> {
            self.get_calls.set(self.get_calls.get() + 1);
            // Polling without pause would never end: time is paused in the
            // tests and only advances while the client sleeps.
            assert!(self.get_calls.get() < 1000, "GetTransaction in a busy loop");
            let mut gets = self.gets.borrow_mut();
            let state = if gets.len() > 1 {
                gets.pop_front().unwrap()
            } else {
                *gets.front().expect("no GetTransaction answers")
            };
            Ok(v1alpha::Transaction {
                name: format!("transactions/{transaction_id}"),
                state: state.into(),
                ..Default::default()
            })
        }
    }

    impl Script {
        fn execute(self, answer: Result<v1alpha::TransactionResult, ClientError>) -> Self {
            self.execute_after_edit(None, answer)
        }

        fn execute_after_edit(
            self,
            edit: Option<&'static str>,
            answer: Result<v1alpha::TransactionResult, ClientError>,
        ) -> Self {
            self.executes.borrow_mut().push_back((edit, answer));
            self
        }

        fn get(self, states: &[v1alpha::TransactionState]) -> Self {
            self.gets.borrow_mut().extend(states);
            self
        }
    }

    /// Runs the transaction of `state` against `script`.
    async fn run_scripted(script: &Script, state: &mut AttemptState) -> Result<(), AttemptError> {
        let spec = v1alpha::TransactionSpec {
            transaction_id: state.transaction_id.clone(),
            ..Default::default()
        };
        run_transaction(
            &mut Ui::null(),
            script,
            &v1alpha::WorkspaceRef::default(),
            spec,
            &unchanging_editor(),
            state,
        )
        .await
    }

    fn command_error(result: Result<(), AttemptError>) -> CommandError {
        match result {
            Err(AttemptError::Command(err)) => err,
            Err(AttemptError::Client(err)) => panic!("client error {err:?}"),
            Ok(()) => panic!("no error"),
        }
    }

    /// The file named by the "Edited description is left in" hint, if any.
    fn left_in(err: &CommandError) -> Option<std::path::PathBuf> {
        err.hints.iter().find_map(|hint| match hint {
            crate::command_error::ErrorHint::PlainText(text) => text
                .strip_prefix("Edited description is left in ")
                .map(Into::into),
            _ => None,
        })
    }

    #[test]
    fn test_edited_text_is_kept_when_maybe_unused() {
        use v1alpha::TransactionState::*;
        // jj-daemon stopped waiting for the answer, or stopped running.
        for (state, reason) in [
            (Failed, "INTERACTION_CANCELLED"),
            (Failed, "INTERACTION_DEADLINE"),
            (Unresolved, "INTERNAL"),
        ] {
            let err =
                transaction_outcome(&Ui::null(), transaction(state, reason), Some("my text\n"))
                    .unwrap_err();
            let path = left_in(&err).unwrap_or_else(|| panic!("no hint for {reason}"));
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "my text\n");
            std::fs::remove_file(path).unwrap();
        }
        // The command failed for its own reasons, or nothing was edited.
        let err = transaction_outcome(
            &Ui::null(),
            transaction(Failed, "IMMUTABLE_COMMIT"),
            Some("my text\n"),
        )
        .unwrap_err();
        assert_eq!(left_in(&err), None);
        let err = transaction_outcome(&Ui::null(), transaction(Unresolved, "INTERNAL"), None)
            .unwrap_err();
        assert_eq!(left_in(&err), None);
        assert!(
            transaction_outcome(&Ui::null(), transaction(Succeeded, ""), Some("my text\n")).is_ok()
        );
    }

    #[test]
    fn test_unresolved_cause_not_repeated() {
        let message =
            "jj-daemon stopped while it ran the command; it may or may not have been applied";
        let mut same = transaction(v1alpha::TransactionState::Unresolved, "INTERNAL");
        same.error.as_mut().unwrap().message = message.to_owned();
        let err = transaction_outcome(&Ui::null(), same, None).unwrap_err();
        assert_eq!(err.error.to_string(), message);
        assert!(err.error.source().is_none());
        // jj-daemon recorded something else, e.g. a panic: it is the cause.
        let other = transaction(v1alpha::TransactionState::Unresolved, "INTERNAL");
        let err = transaction_outcome(&Ui::null(), other, None).unwrap_err();
        assert!(err.error.source().is_some());
    }

    #[test]
    fn test_edit_text_starts_from_previous_text() {
        let editor = unchanging_editor();
        let edit = v1alpha::EditText {
            initial_text: "from jj-daemon\n".to_owned(),
            file_name_hint: "editor.jjdescription".to_owned(),
        };
        assert_eq!(edit_text(&editor, &edit, None).unwrap(), "from jj-daemon\n");
        assert_eq!(
            edit_text(&editor, &edit, Some("written before\n")).unwrap(),
            "written before\n"
        );
    }

    #[test]
    fn test_is_workspace_fetch() {
        let words = |words: &[&str]| words.iter().map(|w| (*w).to_owned()).collect::<Vec<_>>();
        assert!(is_workspace_fetch(&words(&["workspace", "fetch"])));
        assert!(is_workspace_fetch(&words(&["workspace", "fetch", "x"])));
        assert!(!is_workspace_fetch(&words(&["workspace", "update-stale"])));
        assert!(!is_workspace_fetch(&words(&["git", "fetch"])));
        assert!(!is_workspace_fetch(&words(&["workspace"])));
    }

    #[test]
    fn test_fetch_not_answered() {
        let message = |err: &ClientError, sent| {
            fetch_not_answered(err, sent).map(|err| {
                assert!(!err.hints.is_empty());
                err.error.to_string()
            })
        };
        let timeout = ClientError::NoAnswer(Duration::from_secs(240));
        assert_eq!(
            message(&timeout, true).as_deref(),
            Some("jj-daemon didn't finish the fetch within 240s; it may still be applied")
        );
        // A timeout while connecting: no fetch went out.
        assert_eq!(message(&timeout, false), None);
        // The connection broke after the fetch went out: jj-daemon may still
        // be running it, so jj doesn't send another. The transport's own
        // text is quoted, not tonic's debug form.
        let lost = |status: tonic::Status| ClientError::from(status);
        let reset = lost(tonic::Status::unavailable("connection reset"));
        assert_eq!(
            message(&reset, true).as_deref(),
            Some(
                "Lost the connection to jj-daemon during the fetch (connection reset); it may \
                 still be applied"
            )
        );
        for status in [
            tonic::Status::cancelled("cancelled"),
            tonic::Status::deadline_exceeded("deadline"),
            tonic::Status::from_error(Box::new(std::io::Error::other("broken pipe"))),
        ] {
            assert!(message(&lost(status.clone()), true).is_some(), "{status:?}");
        }
        assert!(message(&ClientError::ConnectionLost("gone".to_owned()), true).is_some());
        // Lost before it went out: jj tries again.
        assert_eq!(message(&reset, false), None);
        // An answer from jj-daemon keeps its own mapping, even without
        // jj-daemon's error details: an internal error, an unknown one
        // without a transport cause, or jj-daemon's own error.
        for err in [
            lost(tonic::Status::internal("panicked")),
            lost(tonic::Status::unimplemented("no such call")),
            lost(tonic::Status::unknown("unknown")),
            client_error("VFS_BUSY"),
        ] {
            assert_eq!(message(&err, true), None, "{err:?}");
        }
    }

    #[test]
    fn test_fetch_message() {
        let response = |updated, checked_out| v1alpha::FetchWorkspaceResponse {
            updated,
            old_operation_id: vec![0x11; 64],
            operation_id: vec![0xab; 64],
            working_copy_commit_id: if updated { vec![0x0c; 20] } else { vec![] },
            checked_out,
            ..Default::default()
        };
        assert_eq!(fetch_message(&response(false, false)), "Nothing changed.");
        let report = concat!(
            "Working copy  (@) now at: kkmpptxz 0c0c0c0c (empty) (no description set)\n",
            "Parent commit (@-)      : qpvuntsm 12345678 first\n",
        );
        let rendered = |checked_out| v1alpha::FetchWorkspaceResponse {
            report: report.to_owned(),
            ..response(true, checked_out)
        };
        assert_eq!(
            fetch_message(&rendered(true)),
            format!("{report}Fetched operation abababababab and updated the files")
        );
        assert_eq!(
            fetch_message(&rendered(false)),
            format!("{report}Fetched operation abababababab; no files changed")
        );
        // Without a rendered report, the commit id.
        assert_eq!(
            fetch_message(&response(true, false)),
            "Working copy  (@) now at: 0c0c0c0c0c0c\nFetched operation abababababab; no files \
             changed"
        );
    }

    #[test]
    fn test_nothing_published() {
        use v1alpha::TransactionState::*;
        let err = nothing_published(&transaction(Failed, reason::SERVER_UNAVAILABLE)).unwrap();
        assert!(err.is_retryable());
        assert!(nothing_published(&transaction(Failed, "INTERACTION_CANCELLED")).is_none());
        assert!(nothing_published(&transaction(Unresolved, reason::SERVER_UNAVAILABLE)).is_none());
    }

    #[test]
    fn test_limit_zero_asks_for_one_entry() {
        let limit = |args: &[&str]| {
            let matches = crate::commands::default_app()
                .try_get_matches_from(["jj"].iter().chain(args))
                .unwrap();
            let (_, sub) = matches.subcommand().unwrap();
            let mut print = true;
            (limit_arg(sub, &mut print), print)
        };
        // jj-daemon reads 0 as no limit: jj asks for one entry and prints
        // nothing.
        assert_eq!(limit(&["log", "-n", "0"]), (Some(1), false));
        assert_eq!(limit(&["log", "-n", "3"]), (Some(3), true));
        assert_eq!(limit(&["log"]), (None, true));
    }

    /// Something that takes the connection and never answers, like a stopped
    /// jj-daemon: `jj version` gives up on it once the answer timeout has
    /// passed, and says so.
    #[tokio::test(start_paused = true)]
    async fn test_version_of_a_hung_jj_daemon() {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket = temp_dir.path().join("run/jj-daemon/daemon.sock");
        jj_daemon_api::endpoint::prepare(&socket).unwrap();
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            let mut accepted = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                accepted.push(stream);
            }
        });
        let start = tokio::time::Instant::now();
        let version = daemon_version(&socket).await;
        let elapsed = start.elapsed();
        assert!(elapsed >= jj_cli_lib::ANSWER_TIMEOUT, "{elapsed:?}");
        assert!(
            elapsed < jj_cli_lib::ANSWER_TIMEOUT + Duration::from_millis(100),
            "{elapsed:?}"
        );
        assert_eq!(
            version,
            Err(
                "Couldn't get jj-daemon's version: jj-daemon didn't answer within 10 seconds"
                    .to_owned()
            )
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_waits_while_running() {
        use v1alpha::TransactionState::*;
        let script = Script::default()
            .execute(Err(client_error(reason::TRANSACTION_RUNNING)))
            .execute(Ok(result(Succeeded, "")))
            .get(&[Running, Running, Succeeded]);
        let start = Instant::now();
        let mut state = AttemptState {
            transaction_id: "t1".to_owned(),
            deadline: Some(start),
            ..Default::default()
        };
        assert!(run_scripted(&script, &mut state).await.is_ok());
        // Sent again under the same id once it finished, polling in between.
        assert_eq!(*script.sent.borrow(), ["t1", "t1"]);
        assert_eq!(script.get_calls.get(), 3);
        assert!(start.elapsed() >= 2 * RUNNING_POLL);
        // jj-daemon made progress: a later failure gets a new budget.
        assert_eq!(state.deadline, None);
    }

    #[tokio::test(start_paused = true)]
    async fn test_running_too_long() {
        use v1alpha::TransactionState::*;
        let script = Script::default()
            .execute(Err(client_error(reason::TRANSACTION_RUNNING)))
            .get(&[Running]);
        let start = Instant::now();
        let mut state = AttemptState {
            transaction_id: "t1".to_owned(),
            edited: Some("my text\n".to_owned()),
            ..Default::default()
        };
        let err = command_error(run_scripted(&script, &mut state).await);
        assert_eq!(
            err.error.to_string(),
            "jj-daemon is still running the command after 60 seconds"
        );
        assert!(start.elapsed() >= RUNNING_BUDGET - RUNNING_POLL);
        let path = left_in(&err).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "my text\n");
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_rerun_when_nothing_published() {
        use v1alpha::TransactionState::*;
        let script = Script::default()
            .execute_after_edit(
                Some("first\n"),
                Ok(result(Failed, reason::SERVER_UNAVAILABLE)),
            )
            .execute_after_edit(Some("second\n"), Ok(result(Succeeded, "")));
        let mut state = AttemptState {
            transaction_id: "t1".to_owned(),
            sent: true,
            outcome_unknown: true,
            ..Default::default()
        };
        let Err(AttemptError::Client(err)) = run_scripted(&script, &mut state).await else {
            panic!("expected a client error");
        };
        assert!(err.is_retryable());
        // Nothing was applied: a new id, whose outcome is known.
        assert_ne!(state.transaction_id, "t1");
        assert!(!state.sent);
        assert!(!state.outcome_unknown);
        // The next attempt opens the editor on what the user wrote.
        let new_id = state.transaction_id.clone();
        assert!(run_scripted(&script, &mut state).await.is_ok());
        assert_eq!(*script.sent.borrow(), ["t1".to_owned(), new_id]);
        assert_eq!(*script.edited.borrow(), ["first\n", "first\n"]);
    }

    #[test]
    fn test_forwarded_environment_needs_the_capability_of_gnupghome() {
        let vars = || {
            [
                ("GNUPGHOME", "/g"),
                ("SSH_AUTH_SOCK", "/s"),
                ("CARGO_HOME", "/c"),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
        };
        let keys = |compatibility| {
            let mut keys: Vec<_> = forwarded_environment(vars(), &compatibility)
                .into_keys()
                .collect();
            keys.sort();
            keys
        };
        // An older jj-daemon would reject GNUPGHOME: it is left out.
        assert_eq!(
            keys(v1alpha::CheckCompatibilityResponse::default()),
            ["SSH_AUTH_SOCK"]
        );
        let newer = v1alpha::CheckCompatibilityResponse {
            daemon_capabilities: vec![capability::ENVIRONMENT_PROGRAMS.to_owned()],
            ..Default::default()
        };
        assert_eq!(keys(newer), ["GNUPGHOME", "SSH_AUTH_SOCK"]);
    }

    #[test]
    fn test_succeeded_with_errors_is_success() {
        use v1alpha::TransactionState::*;
        let transaction = transaction(SucceededWithErrors, "INTERNAL");
        assert!(transaction_outcome(&Ui::null(), transaction, Some("my text\n")).is_ok());
    }

    #[test]
    fn test_after_failure() {
        let now = Instant::now();
        let backoff = FIRST_BACKOFF;
        let lost = || ClientError::ConnectionLost("closed".to_owned());
        let unavailable = || ClientError::Unavailable {
            socket: "/socket".into(),
            source: std::io::Error::other("refused"),
        };
        let message = |err: CommandError| err.error.to_string();
        let unknown = "Lost the connection to jj-daemon while it ran the command; it may or may \
                       not have been applied";

        // A transient failure before anything was printed: try again, within
        // the budget, which runs from the first failure.
        let mut state = AttemptState::default();
        assert!(after_failure(&mut state, lost(), now, backoff).is_ok());
        assert_eq!(state.deadline, Some(now + RETRY_BUDGET));
        let late = now + RETRY_BUDGET;
        let err = after_failure(&mut state, lost(), late, backoff).unwrap_err();
        assert_eq!(message(err), "Lost the connection to jj-daemon: closed");

        // jj-daemon was never reached: it may be starting up, but only
        // briefly.
        let mut state = AttemptState::default();
        assert!(after_failure(&mut state, unavailable(), now, backoff).is_ok());
        assert_eq!(state.deadline, Some(now + STARTUP_BUDGET));
        // Until the deadline itself, whatever the back-off: the last wait is
        // cut to what is left.
        let almost = now + STARTUP_BUDGET - Duration::from_millis(100);
        let wait = after_failure(&mut state, unavailable(), almost, MAX_BACKOFF).unwrap();
        assert_eq!(wait, Duration::from_millis(100));
        let err =
            after_failure(&mut state, unavailable(), now + STARTUP_BUDGET, backoff).unwrap_err();
        assert!(message(err).starts_with("jj-daemon is not running"));
        // Once reached, it may be restarting: the startup deadline is gone,
        // and a failure from then on gets the restart budget.
        state.reached();
        assert_eq!(state.deadline, None);
        let later = now + STARTUP_BUDGET;
        assert!(after_failure(&mut state, unavailable(), later, backoff).is_ok());
        assert_eq!(state.deadline, Some(later + RETRY_BUDGET));
        let almost = later + RETRY_BUDGET - Duration::from_millis(1);
        assert!(after_failure(&mut state, unavailable(), almost, backoff).is_ok());
        // Reaching it again doesn't extend the budget.
        state.reached();
        assert_eq!(state.deadline, Some(later + RETRY_BUDGET));

        // Never once something was printed.
        let mut state = AttemptState {
            printed: true,
            ..Default::default()
        };
        assert!(after_failure(&mut state, lost(), now, backoff).is_err());

        // A transaction that may have reached jj-daemon stays unknown, even
        // if a later attempt fails for another reason.
        let mut state = AttemptState {
            sent: true,
            ..Default::default()
        };
        assert!(after_failure(&mut state, lost(), now, backoff).is_ok());
        assert!(state.outcome_unknown);
        let err = after_failure(
            &mut state,
            client_error("INVOCATION_NOT_FOUND"),
            now,
            backoff,
        )
        .unwrap_err();
        assert_eq!(message(err), unknown);

        // jj-daemon went away after the transaction was sent.
        let mut state = AttemptState {
            sent: true,
            deadline: Some(now),
            ..Default::default()
        };
        let err = after_failure(&mut state, unavailable(), late, backoff).unwrap_err();
        assert_eq!(message(err), unknown);
        // Before it was sent, jj-daemon just isn't running.
        let mut state = AttemptState {
            deadline: Some(now),
            ..Default::default()
        };
        let err = after_failure(&mut state, unavailable(), late, backoff).unwrap_err();
        assert!(message(err).starts_with("jj-daemon is not running"));

        // The edited text is kept when jj gives up.
        let mut state = AttemptState {
            edited: Some("my text\n".to_owned()),
            deadline: Some(now),
            ..Default::default()
        };
        let err = after_failure(&mut state, unavailable(), late, backoff).unwrap_err();
        let path = left_in(&err).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "my text\n");
        std::fs::remove_file(path).unwrap();
    }
}
