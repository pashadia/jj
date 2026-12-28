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

//! jj's path in a jj-daemon workspace.
//!
//! In a jj-daemon workspace, the repository lives in jj-daemon: jj parses the
//! command line, sends jj-daemon typed requests and displays what it
//! renders. Everywhere else jj runs as stock jj, unchanged. The binary's
//! `main` calls [`run_if_daemon_workspace`] before anything else.

mod early_args;
#[cfg(all(unix, feature = "otel"))]
mod telemetry;
#[cfg(unix)]
mod thin;

use std::env;
use std::io::Write as _;
use std::path::Path;

use jj_cli_lib::ClientError;
use jj_cli_lib::discovery;
use jj_cli_lib::discovery::DaemonWorkspace;

use crate::command_error::BROKEN_PIPE_EXIT_CODE;
use crate::command_error::CommandError;
use crate::command_error::ErrorHint;
use crate::command_error::cli_error;
use crate::command_error::config_error;
use crate::command_error::handle_command_result;
use crate::command_error::internal_error;
use crate::command_error::user_error;
use crate::config::config_from_environment;
use crate::config::default_config_layers;
use crate::formatter::FormatRecorder;
use crate::formatter::Formatter as _;
use crate::ui::Ui;

/// Runs the command if the workspace it is for is a jj-daemon workspace, and
/// returns its exit code. Returns `None` to let stock jj run it: outside a
/// jj-daemon workspace, nothing here changes what jj does.
///
/// The workspace is the one `-R`/`--repository` names, or the nearest
/// ancestor of the current directory with a `.jj`, as in stock jj. Only its
/// `.jj/working_copy/type` is read to decide. `version` is jj's version, as
/// `jj version` prints it.
pub fn run_if_daemon_workspace(version: &'static str) -> Option<u8> {
    let scanned = early_args::scan(env::args_os().skip(1));
    let Ok(cwd) = env::current_dir() else {
        // Stock jj reports this.
        return None;
    };
    let root = match &scanned.repository {
        // As stock jj does with -R: no search upwards.
        Some(path) => {
            let path = cwd.join(path);
            dunce::canonicalize(&path).unwrap_or(path)
        }
        None => discovery::find_workspace_root(&cwd).to_owned(),
    };
    let detected = discovery::detect(&root);
    if matches!(detected, Ok(None)) && !scanned.vfs {
        return None;
    }
    // Stock jj answers these without loading the workspace, so they work
    // while jj-daemon is down, and in a jj-daemon workspace whose identity or
    // address is broken. `--vfs` is jj-daemon's own flag: stock jj would
    // refuse it.
    if !scanned.vfs && needs_no_repository(&scanned.args) {
        return None;
    }
    // Tell crossterm to ignore NO_COLOR (Ui checks it), as stock jj does.
    crossterm::style::force_color_output(true);
    // jj's defaults until jj-daemon has resolved the user's config.
    let config = config_from_environment(default_config_layers());
    let mut ui = Ui::with_config(config.as_ref())
        .expect("default config should be valid, env vars are stringly typed");
    #[cfg(all(unix, feature = "otel"))]
    let spans = telemetry::install();
    // The command's span, error output included: its requests to jj-daemon
    // carry its trace context when spans are exported (see `telemetry`).
    // `thin::run` records the command's name. It ends before the wait for
    // the pager to quit, but includes the time jj is blocked writing to it,
    // once the output fills the pipe.
    let span = tracing::info_span!(
        "jj",
        jj.command = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    );
    #[cfg(all(unix, feature = "otel"))]
    telemetry::set_parent_from_environment(&span, |name| env::var(name).ok());
    let entered = span.enter();
    let result = match detected {
        Ok(None) => Err(not_a_daemon_workspace(&root)),
        Ok(Some(workspace)) => run(&mut ui, &workspace, scanned.args, version),
        Err(err) => Err(user_error(err)),
    };
    // Prints the outcome the way stock jj does.
    let exit_code = handle_command_result(&mut ui, result);
    if is_failure(exit_code) {
        span.record("otel.status_code", "ERROR");
    }
    drop(entered);
    drop(span);
    ui.finalize_pager();
    // Sends jj's span, closed above, once the runtime is gone.
    #[cfg(all(unix, feature = "otel"))]
    drop(spans);
    Some(exit_code)
}

/// Whether `args` (without the program name) is a command stock jj runs
/// without a repository, as jj's parser reads it before any alias:
/// - help: `--help`, `-h` and `help`, for jj or any of its commands;
/// - `jj util completion`;
/// - `jj config path`, `edit`, `set` and `unset` with `--user`: the user's
///   config is a file on this machine. jj-daemon resolves the repository's
///   and the workspace's config from the repository it serves.
///
/// A malformed command among these (`jj util completion nosuchshell`) is
/// handed over too, so that stock jj reports it.
///
/// Anything else, an alias included, goes to jj-daemon as before. jj-daemon
/// answers `--version` and `version` itself (see `thin::run`).
fn needs_no_repository(args: &[std::ffi::OsString]) -> bool {
    let words = || std::iter::once("jj".into()).chain(args.iter().cloned());
    match crate::commands::default_app().try_get_matches_from(words()) {
        Ok(matches) => is_repository_free(&matches),
        Err(err)
            if matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp
                    | clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
            ) =>
        {
            true
        }
        // Which command it is, as far as the parser gets. It may stop
        // before `--user` (`jj config path --bad-flag --user`): stock jj
        // reports the bad flag whatever their order, without the repository.
        Err(_) => crate::commands::default_app()
            .ignore_errors(true)
            .try_get_matches_from(words())
            .is_ok_and(|matches| {
                is_repository_free(&matches)
                    || (is_user_config_command(&matches) && args.iter().any(|arg| arg == "--user"))
            }),
    }
}

/// Whether the parsed command is `jj config path`, `edit`, `set` or `unset`,
/// which [`needs_no_repository`] hands over with `--user`.
fn is_user_config_command(matches: &clap::ArgMatches) -> bool {
    match matches.subcommand() {
        Some(("config", config)) => {
            matches!(
                config.subcommand_name(),
                Some("path" | "edit" | "set" | "unset")
            )
        }
        _ => false,
    }
}

/// Whether the parsed command is one of [`needs_no_repository`]'s.
fn is_repository_free(matches: &clap::ArgMatches) -> bool {
    match matches.subcommand() {
        Some(("help", _)) => true,
        Some(("util", util)) => matches!(util.subcommand(), Some(("completion", _))),
        Some(("config", config)) => match config.subcommand() {
            Some(("path" | "edit" | "set" | "unset", sub)) => {
                sub.try_get_one::<bool>("user").ok().flatten() == Some(&true)
            }
            _ => false,
        },
        _ => false,
    }
}

/// Whether the command's span reports an error. This follows the exit code,
/// not the result: `jj log --help` is an `Err` that exits 0, and a closed
/// pipe (`jj log | head`) is not an error either.
fn is_failure(exit_code: u8) -> bool {
    exit_code != 0 && exit_code != BROKEN_PIPE_EXIT_CODE
}

fn not_a_daemon_workspace(root: &Path) -> CommandError {
    user_error(format!(
        r#"There is no jj-daemon workspace in "{}""#,
        root.display()
    ))
    .hinted(format!(
        "{} requires a workspace that jj-daemon serves. Drop it to use a regular workspace.",
        early_args::VFS_FLAG
    ))
}

#[cfg(unix)]
fn run(
    ui: &mut Ui,
    workspace: &DaemonWorkspace,
    args: Vec<std::ffi::OsString>,
    version: &'static str,
) -> Result<(), CommandError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(internal_error)?;
    runtime.block_on(thin::run(ui, workspace, args, version))
}

#[cfg(not(unix))]
fn run(
    _ui: &mut Ui,
    _workspace: &DaemonWorkspace,
    _args: Vec<std::ffi::OsString>,
    _version: &'static str,
) -> Result<(), CommandError> {
    Err(user_error(
        "jj-daemon workspaces are only supported on Unix",
    ))
}

/// The hint for a jj-daemon that is older than jj.
const OLDER_DAEMON_HINT: &str =
    "jj-daemon is older than jj. Restart or upgrade it, or ask whoever runs it on this machine.";

/// Maps a client error to jj's error categories.
#[cfg_attr(not(unix), expect(dead_code))]
fn client_error(err: ClientError) -> CommandError {
    daemon_error(err, None)
}

/// [`client_error`], with jj-daemon's build (`jj_version` of its
/// `CheckCompatibility` answer) if jj got that far.
#[cfg_attr(not(unix), expect(dead_code))]
fn daemon_error(err: ClientError, daemon_build: Option<&str>) -> CommandError {
    // UNIMPLEMENTED that isn't jj-daemon's own error (it sends those with
    // its `ErrorInfo`): gRPC's answer to a request that jj-daemon's build
    // doesn't have, so it is older than jj.
    let request_unknown = matches!(&err, ClientError::Status(status)
        if status.code() == tonic::Code::Unimplemented)
        && err.reason().is_none();
    match err {
        ClientError::Unavailable { .. } => user_error(err).hinted(
            "jj doesn't start jj-daemon. Start it, or ask whoever runs it on this machine.",
        ),
        ClientError::Untrusted { .. } => user_error(err),
        ClientError::IncompatibleProtocol { .. } => {
            let hint = match err.daemon_is_older() {
                Some(true) => OLDER_DAEMON_HINT,
                Some(false) => {
                    "jj is older than jj-daemon. Upgrade jj to the version of jj-daemon, or ask \
                     whoever runs jj-daemon on this machine which jj to use."
                }
                None => "Use a jj and a jj-daemon of the same version.",
            };
            user_error(err).hinted(hint)
        }
        ClientError::Status(status) if request_unknown => {
            let daemon = daemon_build.map(jj_cli_lib::daemon_name);
            // gRPC's own UNIMPLEMENTED says nothing: tonic answers a service
            // the server doesn't have with an empty message, and a method it
            // doesn't have with no message at all. Say what's missing.
            let message = match (status.message(), daemon) {
                ("", Some(daemon)) => format!("{daemon} doesn't have this request"),
                ("", None) => "This jj-daemon doesn't have this request".to_owned(),
                (message, Some(daemon)) => format!("Not supported by {daemon}: {message}"),
                (message, None) => format!("Not supported by this jj-daemon: {message}"),
            };
            user_error(message).hinted(OLDER_DAEMON_HINT)
        }
        // The README's advice after an upgrade: jj-daemon runs in the
        // foreground, so it is restarted by whoever started it.
        ClientError::MissingCapability { .. } => user_error(err).hinted(
            "Restart jj-daemon (stop `jj-daemon serve` and start it again), then run the command \
             again.",
        ),
        ClientError::Status(status) => status_error(&status),
        ClientError::ConnectionLost(_) | ClientError::NoAnswer(_) => user_error(err),
        ClientError::Protocol(_) => internal_error(err),
    }
}

/// Maps jj-daemon's error to jj's categories: what jj reports as a user error
/// (exit code 1) comes as INVALID_ARGUMENT, FAILED_PRECONDITION, NOT_FOUND
/// or UNIMPLEMENTED, or with `SERVER_AUTH_FAILED` or a jjfsd reason
/// (`VFS_CONTROL_FAILED`, `VFS_CHECKOUT_UNCERTAIN`, `VFS_FILES_CHANGED`);
/// anything else is internal (exit code 255). A config or CLI error comes
/// with its kind (`errorKind`), and is reported as stock jj reports it:
/// "Config error:" and exit code 1, or exit code 2.
/// The error's cause chain (`ErrorSources`) and hints (`google.rpc.Help`)
/// come back as stock jj prints them ("Caused by:", "Hint:").
pub(crate) fn status_error(status: &tonic::Status) -> CommandError {
    let error = remote_error(status);
    let client_error = jj_cli_lib::ClientError::from(status.clone());
    let reason = client_error.reason();
    let kind = client_error.error_kind();
    let mut err = match status.code() {
        // A config error in stock jj, which prints it as one. jj-daemon
        // sends its kind; one from before that, only these reasons.
        _ if kind.as_deref() == Some(jj_daemon_api::error_kind::CONFIG)
            || matches!(
                reason.as_deref(),
                Some("INVALID_IMMUTABLE_HEADS" | jj_daemon_api::reason::CONFIG)
            ) =>
        {
            config_error(error)
        }
        // A CLI error in stock jj, which exits with code 2 for it.
        _ if kind.as_deref() == Some(jj_daemon_api::error_kind::CLI) => cli_error(error),
        // jjfsd failed a request, its answer was lost, or files changed
        // during the command: jj-daemon sends UNAVAILABLE or ABORTED, but
        // the user can act on it, with jj-daemon's hint.
        _ if matches!(
            reason.as_deref(),
            Some("VFS_CONTROL_FAILED" | "VFS_CHECKOUT_UNCERTAIN" | "VFS_FILES_CHANGED")
        ) =>
        {
            user_error(error)
        }
        tonic::Code::InvalidArgument
        | tonic::Code::FailedPrecondition
        | tonic::Code::NotFound
        | tonic::Code::AlreadyExists
        | tonic::Code::Unimplemented => user_error(error),
        // jj-server refused jj-daemon's request: mostly a token to fix, with
        // jj-daemon's hint, never retried.
        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied
            if reason.as_deref() == Some(jj_daemon_api::reason::SERVER_AUTH_FAILED) =>
        {
            user_error(error)
        }
        _ => internal_error(error),
    };
    err.hints.extend(error_hints(status));
    err
}

/// jj-daemon's hints in `status`, with their labels where jj-daemon sent
/// them (`FormattedHints`), so that stock jj's printing colours them as it
/// colours its own.
fn error_hints(status: &tonic::Status) -> Vec<ErrorHint> {
    let texts = jj_cli_lib::error_hints(status);
    let formatted = jj_cli_lib::error_formatted_hints(status);
    if formatted.len() != texts.len() {
        return texts.into_iter().map(ErrorHint::PlainText).collect();
    }
    texts
        .into_iter()
        .zip(formatted)
        .map(|(text, formatted)| {
            // Only a formatted hint that says what the Help says: one with a
            // span this jj can't read (a newer jj-daemon's) stays plain.
            if !formatted.spans.is_empty() && formatted_plain_text(&formatted) == text {
                ErrorHint::Formatted(format_recorder(&formatted))
            } else {
                ErrorHint::PlainText(text)
            }
        })
        .collect()
}

/// The text of `formatted` without labels or escapes, and without its final
/// newline, as jj-daemon writes it in the hint's Help link.
fn formatted_plain_text(formatted: &jj_daemon_api::v1alpha::FormattedText) -> String {
    use jj_daemon_api::v1alpha::formatted_span::Content;
    let text: String = formatted
        .spans
        .iter()
        .filter_map(|span| match &span.content {
            Some(Content::Text(text)) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    text.strip_suffix('\n').unwrap_or(&text).to_owned()
}

/// `text` recorded as jj-daemon's formatter wrote it: each span under its
/// labels.
fn format_recorder(text: &jj_daemon_api::v1alpha::FormattedText) -> FormatRecorder {
    use jj_daemon_api::v1alpha::formatted_span::Content;
    let mut recorder = FormatRecorder::new(true);
    for span in &text.spans {
        for label in &span.labels {
            recorder.push_label(label);
        }
        let written = match &span.content {
            Some(Content::Text(text)) => recorder.write_all(text.as_bytes()),
            Some(Content::RawEscape(raw)) => recorder.raw().and_then(|mut out| out.write_all(raw)),
            None => Ok(()),
        };
        written.expect("write() to FormatRecorder should never fail");
        for _ in &span.labels {
            recorder.pop_label();
        }
    }
    recorder
}

/// jj-daemon's error in `status`, with its cause chain.
fn remote_error(status: &tonic::Status) -> RemoteError {
    RemoteError::new(
        status.message().to_owned(),
        jj_cli_lib::error_sources(status),
    )
}

/// jj-daemon's error, rebuilt from its message and cause chain.
///
/// The chain is as long as jj-daemon sent it, so dropping and debugging it
/// go along it in a loop: recursing would overflow the stack on a very long
/// one, which only a broken jj-daemon sends.
struct RemoteError {
    message: String,
    source: Option<Box<Self>>,
}

impl RemoteError {
    /// The error with `message`, caused by `sources` (outermost first).
    fn new(message: String, sources: Vec<String>) -> Self {
        let source = sources.into_iter().rev().fold(None, |source, message| {
            Some(Box::new(Self { message, source }))
        });
        Self { message, source }
    }
}

impl Drop for RemoteError {
    fn drop(&mut self) {
        let mut source = self.source.take();
        while let Some(mut error) = source {
            // `error` drops here with no source left to drop.
            source = error.source.take();
        }
    }
}

impl std::fmt::Debug for RemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sources: Vec<&str> =
            std::iter::successors(self.source.as_deref(), |error| error.source.as_deref())
                .map(|error| error.message.as_str())
                .collect();
        f.debug_struct("RemoteError")
            .field("message", &self.message)
            .field("sources", &sources)
            .finish()
    }
}

impl std::fmt::Display for RemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RemoteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}

#[cfg(test)]
mod tests {
    use jj_daemon_api::protos::google::rpc;
    use prost::Message as _;

    use super::*;
    use crate::command_error::CommandErrorKind;

    #[test]
    fn test_commands_that_need_no_repository() {
        let needs_none =
            |args: &[&str]| needs_no_repository(&args.iter().map(Into::into).collect::<Vec<_>>());
        for args in [
            &["--help"][..],
            &["-h"],
            &["help"],
            &["help", "-k", "config"],
            &["log", "--help"],
            &["--no-pager", "operation", "log", "-h"],
            &["config"],
            &["util", "completion", "zsh"],
            &["config", "path", "--user"],
            &["config", "edit", "--user"],
            &["config", "set", "--user", "a.b", "c"],
            &["config", "unset", "--user", "a.b"],
            // Malformed: stock jj reports them.
            &["util", "completion", "nosuchshell"],
            &["config", "set", "--user", "a.b"],
            &["config", "path", "--user", "extra"],
            &["config", "path", "--bad-flag", "--user"],
            &["config", "set", "--bad-flag", "--user", "a.b", "c"],
        ] {
            assert!(needs_none(args), "{args:?}");
        }
        for args in [
            &[][..],
            &["log"],
            &["log", "-r", "help"],
            // An alias: jj-daemon expands it, from the repository's config too.
            &["l", "--help"],
            &["config", "list"],
            &["config", "get", "user.name"],
            &["config", "path", "--repo"],
            &["config", "set", "--workspace", "a.b", "c"],
            &["config", "edit"],
            &["util", "gc"],
            &["--version"],
            &["version"],
            &["config", "list", "--bogus"],
            &["config", "path", "--bad-flag"],
            &["config", "list", "--bad-flag", "--user"],
            &["l", "--bogus"],
        ] {
            assert!(!needs_none(args), "{args:?}");
        }
    }

    /// The command's span reports an error for a failed command, not for
    /// success (also `--help`) or a closed pipe.
    #[test]
    fn test_span_status_follows_the_exit_code() {
        assert!(!is_failure(0));
        assert!(is_failure(1));
        assert!(is_failure(2));
        assert!(!is_failure(BROKEN_PIPE_EXIT_CODE));
    }

    /// jj-daemon's error with `code`, `reason` and the hint `hint`.
    fn status(code: tonic::Code, reason: &str, hint: &str) -> tonic::Status {
        status_of_kind(code, reason, None, hint)
    }

    /// [`status`], with the error's `kind` in its `ErrorInfo.metadata`.
    fn status_of_kind(
        code: tonic::Code,
        reason: &str,
        kind: Option<&str>,
        hint: &str,
    ) -> tonic::Status {
        let info = rpc::ErrorInfo {
            reason: reason.to_owned(),
            domain: jj_daemon_api::ERROR_DOMAIN.to_owned(),
            metadata: kind
                .map(|kind| (jj_daemon_api::error_kind::KEY.to_owned(), kind.to_owned()))
                .into_iter()
                .collect(),
        };
        let help = rpc::Help {
            links: vec![rpc::help::Link {
                description: hint.to_owned(),
                url: String::new(),
            }],
        };
        let any = |type_name: &str, value: Vec<u8>| prost_types::Any {
            type_url: format!("type.googleapis.com/{type_name}"),
            value,
        };
        jj_cli_lib::transaction_error_status(rpc::Status {
            code: code as i32,
            message: "message".to_owned(),
            details: vec![
                any("google.rpc.ErrorInfo", info.encode_to_vec()),
                any("google.rpc.Help", help.encode_to_vec()),
            ],
        })
    }

    fn hints(err: &CommandError) -> Vec<String> {
        err.hints
            .iter()
            .map(|hint| match hint {
                ErrorHint::PlainText(text) => text.clone(),
                ErrorHint::Formatted(_) => panic!("unexpected formatted hint"),
            })
            .collect()
    }

    /// jj-daemon's hints with their labels become formatted hints, which
    /// stock jj's printing colours; a hint without spans stays plain text.
    /// If the two lists don't match, every hint is plain text.
    #[test]
    fn test_formatted_hints_from_jj_daemon() {
        use jj_daemon_api::v1alpha;
        use jj_daemon_api::v1alpha::formatted_span::Content;
        let span = |labels: &[&str], content| v1alpha::FormattedSpan {
            labels: labels.iter().map(|label| (*label).to_owned()).collect(),
            content: Some(content),
        };
        let formatted = v1alpha::FormattedText {
            spans: vec![
                span(&[], Content::Text("Commit: ".to_owned())),
                span(&["commit", "change_id"], Content::Text("abc".to_owned())),
                span(&["commit"], Content::RawEscape(b"<raw>".to_vec())),
                span(&[], Content::Text(" end\n".to_owned())),
            ],
        };
        let status_with = |formatted_hints: Vec<v1alpha::FormattedText>| {
            let help = rpc::Help {
                links: ["Plain hint", "Commit: abc end"]
                    .map(|text| rpc::help::Link {
                        description: text.to_owned(),
                        url: String::new(),
                    })
                    .to_vec(),
            };
            let any = |type_name: &str, value: Vec<u8>| prost_types::Any {
                type_url: format!("type.googleapis.com/{type_name}"),
                value,
            };
            let formatted_hints = v1alpha::FormattedHints {
                hints: formatted_hints,
            };
            jj_cli_lib::transaction_error_status(rpc::Status {
                code: tonic::Code::InvalidArgument as i32,
                message: "message".to_owned(),
                details: vec![
                    any("google.rpc.Help", help.encode_to_vec()),
                    any(
                        "jj.daemon.v1alpha.FormattedHints",
                        formatted_hints.encode_to_vec(),
                    ),
                ],
            })
        };

        let hints = error_hints(&status_with(vec![
            v1alpha::FormattedText::default(),
            formatted.clone(),
        ]));
        assert!(matches!(&hints[0], ErrorHint::PlainText(text) if text == "Plain hint"));
        let ErrorHint::Formatted(recorded) = &hints[1] else {
            panic!("{hints:?}");
        };
        // Replayed with colours in debug mode, which shows the labels.
        let mut output = vec![];
        let mut formatter =
            crate::formatter::ColorFormatter::new(&mut output, Default::default(), true);
        recorded.replay(&mut formatter).unwrap();
        drop(formatter);
        assert_eq!(
            String::from_utf8(output).unwrap(),
            "Commit: <<commit change_id::abc>><<commit::<raw>>> end\n"
        );

        // A span this jj can't read (a newer jj-daemon's), or text that isn't
        // the Help's: the hint stays plain text, not an empty one.
        let unreadable = v1alpha::FormattedText {
            spans: vec![v1alpha::FormattedSpan {
                labels: vec!["commit".to_owned()],
                content: None,
            }],
        };
        let other_text = v1alpha::FormattedText {
            spans: vec![span(&["commit"], Content::Text("Other text".to_owned()))],
        };
        let hints = error_hints(&status_with(vec![unreadable, other_text]));
        assert!(
            matches!(&hints[..], [ErrorHint::PlainText(a), ErrorHint::PlainText(b)]
                if a == "Plain hint" && b == "Commit: abc end"),
            "{hints:?}"
        );

        // One entry missing: the labels can't be matched to the hints, and
        // every hint is still printed, as plain text.
        let hints = error_hints(&status_with(vec![formatted]));
        assert!(
            matches!(&hints[..], [ErrorHint::PlainText(a), ErrorHint::PlainText(b)]
                if a == "Plain hint" && b == "Commit: abc end"),
            "{hints:?}"
        );
        // An empty `FormattedHints` (what the client sees from a jj-daemon that
        // sends none): the same.
        let hints = error_hints(&status_with(vec![]));
        assert!(
            matches!(&hints[..], [ErrorHint::PlainText(a), ErrorHint::PlainText(b)]
                if a == "Plain hint" && b == "Commit: abc end"),
            "{hints:?}"
        );
    }

    /// A checkout that jjfsd failed or whose answer was lost is the user's
    /// to act on (exit code 1, with jj-daemon's hint), not an internal
    /// error, although jj-daemon sends it as UNAVAILABLE.
    #[test]
    fn test_jjfsd_failures_are_user_errors() {
        for reason in ["VFS_CONTROL_FAILED", "VFS_CHECKOUT_UNCERTAIN"] {
            let err = status_error(&status(tonic::Code::Unavailable, reason, "do this"));
            assert!(matches!(err.kind, CommandErrorKind::User), "{reason}");
            assert_eq!(hints(&err), ["do this"], "{reason}");
        }
        let err = status_error(&status(tonic::Code::Aborted, "VFS_FILES_CHANGED", "retry"));
        assert!(matches!(err.kind, CommandErrorKind::User));
        assert_eq!(hints(&err), ["retry"]);
        let err = status_error(&status(tonic::Code::Unavailable, "OTHER", "hint"));
        assert!(matches!(err.kind, CommandErrorKind::Internal));
    }

    /// A very long cause chain, which only a broken jj-daemon sends, is
    /// read, debugged and dropped without overflowing the stack: each of them
    /// recursed before.
    #[test]
    fn test_a_long_cause_chain_does_not_overflow_the_stack() {
        use std::error::Error as _;
        let sources: Vec<String> = (0..500_000).map(|i| i.to_string()).collect();
        let error = RemoteError::new("outer".to_owned(), sources);
        let chain = std::iter::successors(error.source(), |&error| error.source());
        assert_eq!(chain.count(), 500_000);
        let debug = format!("{error:?}");
        assert!(debug.starts_with(r#"RemoteError { message: "outer", sources: ["0", "1", "#));
        assert!(
            debug.ends_with(r#""499998", "499999"] }"#),
            "{}",
            &debug[debug.len() - 50..]
        );
        drop(error);
    }

    /// A CLI or config error keeps its kind, whatever jj-daemon's reason:
    /// stock jj exits with code 2 for the first and prints "Config error:"
    /// for the second. Without a kind, the error is a user error, unless its
    /// reason is one of the config reasons from before jj-daemon sent kinds.
    #[test]
    fn test_cli_and_config_errors_keep_their_kind() {
        use jj_daemon_api::error_kind;
        let invalid = tonic::Code::InvalidArgument;
        let err = status_error(&status_of_kind(
            invalid,
            "DIFF_FORMAT",
            Some(error_kind::CLI),
            "h",
        ));
        assert!(matches!(err.kind, CommandErrorKind::Cli));
        assert_eq!(hints(&err), ["h"]);
        let err = status_error(&status_of_kind(
            invalid,
            "DIFF_FORMAT",
            Some(error_kind::CONFIG),
            "h",
        ));
        assert!(matches!(err.kind, CommandErrorKind::Config));
        assert_eq!(hints(&err), ["h"]);
        let err = status_error(&status(invalid, "DIFF_FORMAT", "h"));
        assert!(matches!(err.kind, CommandErrorKind::User));
        let err = status_error(&status_of_kind(invalid, "DIFF_FORMAT", Some("OTHER"), "h"));
        assert!(matches!(err.kind, CommandErrorKind::User));
        for reason in ["INVALID_IMMUTABLE_HEADS", jj_daemon_api::reason::CONFIG] {
            let err = status_error(&status(invalid, reason, "h"));
            assert!(matches!(err.kind, CommandErrorKind::Config), "{reason}");
        }
    }

    /// A token jj-server refuses is the user's to fix (exit code 1, with
    /// jj-daemon's hint), whether it is missing or doesn't allow the request.
    #[test]
    fn test_a_refused_token_is_a_user_error() {
        let reason = jj_daemon_api::reason::SERVER_AUTH_FAILED;
        for code in [tonic::Code::Unauthenticated, tonic::Code::PermissionDenied] {
            let err = status_error(&status(code, reason, "set the token"));
            assert!(matches!(err.kind, CommandErrorKind::User), "{code:?}");
            assert_eq!(hints(&err), ["set the token"], "{code:?}");
        }
    }
}
