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

//! Daemon errors and their mapping to gRPC status (AIP-193 style reason).

use std::error::Error as _;
use std::fmt;
use std::iter;

use jj_cli::command_error::CommandError;
use jj_cli::command_error::CommandErrorKind;
use jj_cli::command_error::ErrorHint;
use jj_cli::formatter::Formatter;
use jj_daemon_api::v1alpha::FormattedSpan;
use jj_daemon_api::v1alpha::FormattedText;
use jj_daemon_api::v1alpha::formatted_span;
use jj_lib::revset::RevsetParseError;

/// An error with a gRPC code and an `ErrorInfo`-style reason.
#[derive(Debug, Clone)]
pub struct DaemonError {
    /// gRPC code.
    pub code: tonic::Code,
    /// UPPER_SNAKE_CASE reason (ErrorInfo.reason).
    pub reason: &'static str,
    /// Human-readable message, as jj would print it after "Error: ".
    pub message: String,
    /// The error's cause chain, outermost first, as jj would print it after
    /// "Caused by:" (`ErrorSources`).
    pub sources: Vec<String>,
    /// jj's hints, as jj would print them after "Hint: " (`google.rpc.Help`).
    pub hints: Vec<String>,
    /// The labels of those `hints` that stock jj formats (`FormattedHints`),
    /// each matched to its hint by its text, so that adding plain hints
    /// with other text keeps them. They must stay in the order of their hints: replace them
    /// together with [`Self::set_hints`], never remove or reorder one.
    pub formatted_hints: Vec<FormattedText>,
    /// The kind of jj error, if stock jj reports it in its own way: sent in
    /// `ErrorInfo.metadata`.
    pub kind: Option<ErrorKind>,
}

/// A kind of jj error that stock jj reports in its own way
/// ([`jj_daemon_api::error_kind`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// A CLI error: exit code 2.
    Cli,
    /// A config error: "Config error:" and a hint about the config docs.
    Config,
}

impl ErrorKind {
    /// The kind's value in `ErrorInfo.metadata`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cli => jj_daemon_api::error_kind::CLI,
            Self::Config => jj_daemon_api::error_kind::CONFIG,
        }
    }
}

impl DaemonError {
    /// An error with `code`, `reason` and `message`.
    pub fn new(code: tonic::Code, reason: &'static str, message: impl fmt::Display) -> Self {
        Self {
            code,
            reason,
            message: message.to_string(),
            sources: vec![],
            hints: vec![],
            formatted_hints: vec![],
            kind: None,
        }
    }

    /// An error with the message, cause chain and hints of jj-cli's
    /// `CommandError`, so that the client prints what stock jj prints.
    pub fn from_command_error(reason: &'static str, err: &CommandError) -> Self {
        if let Some(refused) = Self::auth_refused(&*err.error) {
            return refused;
        }
        let code = match err.kind {
            CommandErrorKind::User | CommandErrorKind::Config | CommandErrorKind::Cli => {
                tonic::Code::InvalidArgument
            }
            CommandErrorKind::BrokenPipe | CommandErrorKind::Internal => tonic::Code::Internal,
        };
        let sources = iter::successors(err.error.source(), |&err| err.source())
            .map(|err| err.to_string())
            .collect();
        let kind = match err.kind {
            CommandErrorKind::Cli => Some(ErrorKind::Cli),
            CommandErrorKind::Config => Some(ErrorKind::Config),
            CommandErrorKind::User | CommandErrorKind::BrokenPipe | CommandErrorKind::Internal => {
                None
            }
        };
        let mut daemon_err = Self {
            sources,
            kind,
            ..Self::new(code, reason, &err.error)
        };
        daemon_err.set_hints(&err.hints);
        daemon_err
    }

    /// Replaces the error's hints with stock jj's `hints`, keeping the
    /// labels of the formatted ones that aren't too large to send.
    pub fn set_hints(&mut self, hints: &[ErrorHint]) {
        self.hints = hint_texts(hints);
        self.formatted_hints = hints
            .iter()
            .filter_map(|hint| match hint {
                ErrorHint::PlainText(_) => None,
                ErrorHint::Formatted(recorded) => formatted_text(recorded),
            })
            .collect();
    }

    /// A config value that can't be read (missing, or of the wrong type),
    /// which stock jj reports as a config error with its hints.
    pub fn config(err: jj_lib::config::ConfigGetError) -> Self {
        Self::from_command_error(jj_daemon_api::reason::CONFIG, &CommandError::from(err))
    }

    /// An error loading config or what is built from it (a file that
    /// doesn't parse, aliases or settings of the wrong type): stock jj
    /// reports it as a config error, with its cause chain and hints, and the
    /// kind tells the CLI so. Errors that jj-cli gives another kind (say, a
    /// Git repository that can't be opened) keep it.
    pub fn config_load(err: impl Into<CommandError>) -> Self {
        Self::from_command_error("CONFIG_LOAD", &err.into())
    }

    /// The error of a call to a store: [`Self::auth_refused`] if jj-server
    /// refused it, [`Self::server_unreachable`] if jj-server couldn't be
    /// reached, otherwise INTERNAL with `err`'s message and cause chain.
    pub fn from_store_error(err: &(dyn std::error::Error + 'static)) -> Self {
        Self::auth_refused(err)
            .or_else(|| Self::server_unreachable(err))
            .unwrap_or_else(|| Self {
                sources: source_chain(err),
                ..Self::internal(err)
            })
    }

    /// [`Self::server_unavailable`], with `err`'s cause chain, if the first
    /// status or transport error of jj-server's client library among `err`'s
    /// causes says that jj-server couldn't be reached. A local I/O error
    /// says nothing.
    pub(crate) fn server_unreachable(err: &(dyn std::error::Error + 'static)) -> Option<Self> {
        let cause = causes(err).find(|cause| {
            cause.is::<tonic_jj_server::Status>() || cause.is::<tonic_jj_server::transport::Error>()
        })?;
        (unreachable(cause) == Some(true)).then(|| Self {
            sources: source_chain(err),
            ..Self::server_unavailable(err)
        })
    }

    /// `SERVER_UNAVAILABLE` (code `UNAVAILABLE`) for `err`, which says that
    /// jj-server couldn't be reached, with the hint to check that it runs
    /// and is reachable: a client may run the request again.
    pub(crate) fn server_unavailable(err: &(dyn std::error::Error + 'static)) -> Self {
        Self {
            hints: vec![
                "Check that jj-server is running and that this machine can reach it, then run the \
                 command again."
                    .to_owned(),
            ],
            ..Self::new(
                tonic::Code::Unavailable,
                jj_daemon_api::reason::SERVER_UNAVAILABLE,
                format!("Cannot reach jj-server: {err}"),
            )
        }
    }

    /// `SERVER_AUTH_FAILED` if `err` or one of its causes is jj-server's
    /// refusal of the request (a status `UNAUTHENTICATED` or
    /// `PERMISSION_DENIED` from jj-server's client library, whose tonic
    /// these types are), with `err`'s whole chain as the cause, so that
    /// jj-server's own message stays visible.
    pub fn auth_refused(err: &(dyn std::error::Error + 'static)) -> Option<Self> {
        let status = causes(err)
            .filter_map(|err| err.downcast_ref::<tonic_jj_server::Status>())
            .find(|status| {
                matches!(
                    status.code(),
                    tonic_jj_server::Code::Unauthenticated
                        | tonic_jj_server::Code::PermissionDenied
                )
            })?;
        // jj-server also answers PERMISSION_DENIED when its own storage
        // refuses it, which no token fixes.
        let (code, message, hint) = if status.code() == tonic_jj_server::Code::Unauthenticated {
            (
                tonic::Code::Unauthenticated,
                "jj-server refused the request: missing or invalid token",
                "Set JJ_SERVER_CLIENT_AUTH_TOKEN in jj-daemon's environment to a token that \
                 jj-server accepts for this repository, then restart jj-daemon.",
            )
        } else {
            (
                tonic::Code::PermissionDenied,
                "jj-server refused the request: permission denied",
                "If the token is the cause, set JJ_SERVER_CLIENT_AUTH_TOKEN in jj-daemon's \
                 environment to one that allows the request, then restart jj-daemon.",
            )
        };
        Some(Self {
            sources: causes(err).map(|err| err.to_string()).collect(),
            hints: vec![hint.to_owned()],
            ..Self::new(code, jj_daemon_api::reason::SERVER_AUTH_FAILED, message)
        })
    }

    /// INTERNAL from a displayable error.
    pub fn internal(err: impl fmt::Display) -> Self {
        Self::new(tonic::Code::Internal, "INTERNAL", err)
    }

    /// INTERNAL from a debuggable error.
    pub fn internal_debug(err: impl fmt::Debug) -> Self {
        Self::new(tonic::Code::Internal, "INTERNAL", format!("{err:?}"))
    }

    /// INVALID_ARGUMENT.
    pub fn invalid(reason: &'static str, message: impl fmt::Display) -> Self {
        Self::new(tonic::Code::InvalidArgument, reason, message)
    }

    /// INVALID_ARGUMENT from a debuggable error.
    pub fn invalid_debug(err: impl fmt::Debug) -> Self {
        Self::new(
            tonic::Code::InvalidArgument,
            "INVALID_ARGUMENT",
            format!("{err:?}"),
        )
    }

    /// FAILED_PRECONDITION.
    pub fn precondition(reason: &'static str, message: impl fmt::Display) -> Self {
        Self::new(tonic::Code::FailedPrecondition, reason, message)
    }

    /// UNIMPLEMENTED (action not in the demo executor yet).
    pub fn unimplemented(message: impl fmt::Display) -> Self {
        Self::new(
            tonic::Code::Unimplemented,
            "ACTION_NOT_IMPLEMENTED",
            message,
        )
    }

    /// NOT_FOUND.
    pub fn not_found(reason: &'static str, message: impl fmt::Display) -> Self {
        Self::new(tonic::Code::NotFound, reason, message)
    }
}

/// The messages of `err`'s causes, outermost first.
fn source_chain(err: &(dyn std::error::Error + 'static)) -> Vec<String> {
    iter::successors(err.source(), |&err| err.source())
        .map(|err| err.to_string())
        .collect()
}

/// `err` and its causes, without the `#[error(transparent)]` wrappers: one
/// prints as the error it holds, and its `source()` skips that error. With
/// jj-server, that is the status of a refused commit or operation read or
/// write.
fn causes<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> impl Iterator<Item = &'a (dyn std::error::Error + 'static)> {
    iter::successors(Some(unwrap_transparent(err)), |&err| {
        err.source().map(unwrap_transparent)
    })
}

/// Whether the first cause of `err` (itself included) that says anything
/// says that jj-server couldn't be reached, the connection broke, or a
/// deadline passed. `None` if no cause says: plain text, such as the
/// client library's own deadline.
///
/// * A status `UNAVAILABLE` or `DEADLINE_EXCEEDED` says yes. So does
///   `UNKNOWN` with a cause: the client's own report of a connection that
///   broke mid-call, as the CLI reads it too; its causes may still say no,
///   as below. Any other status is jj-server's definite answer, and says
///   no.
/// * An I/O error (refused or reset connection, connect timeout, failed
///   name lookup) says yes, except `InvalidData`, `InvalidInput` and
///   `PermissionDenied`: a TLS handshake that failed on the certificate, a
///   bad address, or a connection this machine's policy forbids, which no
///   retry fixes. (A failed name lookup has none of these kinds.)
/// * A deadline (`Elapsed`) says yes.
/// * A transport error by itself says nothing: an invalid `server_url` is
///   one too. Its I/O cause, if any, decides.
///
/// jj-lib's transparent wrappers (such as `OpStoreError::Other`) are looked
/// through. jj-server's client library uses its own tonic, whose types these
/// are.
pub(crate) fn unreachable(err: &(dyn std::error::Error + 'static)) -> Option<bool> {
    causes(err).find_map(|err| {
        if let Some(status) = err.downcast_ref::<tonic_jj_server::Status>() {
            return Some(match status.code() {
                tonic_jj_server::Code::Unavailable | tonic_jj_server::Code::DeadlineExceeded => {
                    true
                }
                tonic_jj_server::Code::Unknown => status
                    .source()
                    .is_some_and(|cause| unreachable(cause) != Some(false)),
                _ => false,
            });
        }
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return Some(!matches!(
                io.kind(),
                std::io::ErrorKind::InvalidData
                    | std::io::ErrorKind::InvalidInput
                    | std::io::ErrorKind::PermissionDenied
            ));
        }
        err.is::<tokio::time::error::Elapsed>().then_some(true)
    })
}

/// The error inside jj-lib's transparent wrappers around `err`, which may be
/// nested (a `RepoLoaderError` of an `OpStoreError::Other`), or `err`.
fn unwrap_transparent<'a>(
    mut err: &'a (dyn std::error::Error + 'static),
) -> &'a (dyn std::error::Error + 'static) {
    while let Some(inner) = transparent_inner(err) {
        err = inner;
    }
    err
}

/// The error a transparent variant of jj-lib's errors holds.
fn transparent_inner<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a (dyn std::error::Error + 'static)> {
    use jj_lib::backend::BackendError;
    use jj_lib::index::IndexError;
    use jj_lib::op_store::OpStoreError;
    use jj_lib::op_walk::OpsetEvaluationError;
    use jj_lib::repo::EditCommitError;
    use jj_lib::repo::RepoLoaderError;
    use jj_lib::revset::RevsetEvaluationError;
    use jj_lib::revset::RevsetResolutionError;

    if let Some(BackendError::Other(inner)) = err.downcast_ref() {
        return Some(inner.as_ref());
    }
    if let Some(OpStoreError::Other(inner)) = err.downcast_ref() {
        return Some(inner.as_ref());
    }
    if let Some(IndexError::Other(inner)) = err.downcast_ref() {
        return Some(inner.as_ref());
    }
    if let Some(RevsetEvaluationError::Other(inner)) = err.downcast_ref() {
        return Some(inner.as_ref());
    }
    if let Some(RevsetResolutionError::Other(inner)) = err.downcast_ref() {
        return Some(inner.as_ref());
    }
    if let Some(err) = err.downcast_ref::<RepoLoaderError>() {
        return Some(match err {
            RepoLoaderError::Backend(inner) => inner,
            RepoLoaderError::Index(inner) => inner,
            RepoLoaderError::IndexStore(inner) => inner,
            RepoLoaderError::OpHeadsStoreError(inner) => inner,
            RepoLoaderError::OpStore(inner) => inner,
            RepoLoaderError::TransactionCommit(inner) => inner,
        });
    }
    if let Some(err) = err.downcast_ref::<OpsetEvaluationError>() {
        return Some(match err {
            OpsetEvaluationError::OpsetResolution(inner) => inner,
            OpsetEvaluationError::OpHeadsStore(inner) => inner,
            OpsetEvaluationError::OpStore(inner) => inner,
        });
    }
    match err.downcast_ref::<EditCommitError>()? {
        EditCommitError::BackendError(inner) => Some(inner),
        EditCommitError::IndexError(inner) => Some(inner),
        _ => None,
    }
}

impl fmt::Display for DaemonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for DaemonError {}

impl From<RevsetParseError> for DaemonError {
    /// INVALID_ARGUMENT, as stock jj reports it (`CommandError::from`).
    fn from(err: RevsetParseError) -> Self {
        Self::from_command_error("REVSET_PARSE", &CommandError::from(err))
    }
}

impl DaemonError {
    /// The error as a `google.rpc.Status`: one `google.rpc.ErrorInfo` in
    /// domain `daemon.jj-vcs.dev` (AIP-193), followed by an `ErrorSources` if
    /// the error has a cause chain and a `google.rpc.Help` if it has hints.
    /// A transaction's result carries its error in this form.
    pub fn to_rpc_status(&self) -> jj_daemon_api::protos::google::rpc::Status {
        use jj_daemon_api::protos::google::rpc;
        use jj_daemon_api::v1alpha;
        use prost::Message as _;
        let info = rpc::ErrorInfo {
            reason: self.reason.to_owned(),
            domain: jj_daemon_api::ERROR_DOMAIN.to_owned(),
            metadata: self
                .kind
                .map(|kind| {
                    (
                        jj_daemon_api::error_kind::KEY.to_owned(),
                        kind.as_str().to_owned(),
                    )
                })
                .into_iter()
                .collect(),
        };
        let mut details = vec![prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_owned(),
            value: info.encode_to_vec(),
        }];
        if !self.sources.is_empty() {
            let sources = v1alpha::ErrorSources {
                sources: self.sources.clone(),
            };
            details.push(prost_types::Any {
                type_url: "type.googleapis.com/jj.daemon.v1alpha.ErrorSources".to_owned(),
                value: sources.encode_to_vec(),
            });
        }
        if !self.hints.is_empty() {
            let help = rpc::Help {
                links: self
                    .hints
                    .iter()
                    .map(|description| rpc::help::Link {
                        description: description.clone(),
                        url: String::new(),
                    })
                    .collect(),
            };
            details.push(prost_types::Any {
                type_url: "type.googleapis.com/google.rpc.Help".to_owned(),
                value: help.encode_to_vec(),
            });
            if let Some(formatted) = self.formatted_hints_detail() {
                details.push(prost_types::Any {
                    type_url: "type.googleapis.com/jj.daemon.v1alpha.FormattedHints".to_owned(),
                    value: formatted.encode_to_vec(),
                });
            }
        }
        rpc::Status {
            code: self.code as i32,
            message: self.message.clone(),
            details,
        }
    }
}

impl DaemonError {
    /// `FormattedHints` for `hints`: for each hint, the next formatted hint
    /// with the same text, each taken once and in order, or no spans for a
    /// plain one. None if no hint is formatted, or if they are over
    /// [`MAX_FORMATTED_HINTS_BYTES`]: the client then prints the plain text.
    fn formatted_hints_detail(&self) -> Option<jj_daemon_api::v1alpha::FormattedHints> {
        // Too much text alone is enough to send none. Otherwise the whole
        // encoded detail is measured below, labels and raw escapes (a
        // hyperlink's URL) included.
        let text_bytes: usize = self.hints.iter().map(String::len).sum();
        if text_bytes > MAX_FORMATTED_HINTS_BYTES {
            return None;
        }
        let mut unused = self.formatted_hints.iter().peekable();
        let hints: Vec<FormattedText> = self
            .hints
            .iter()
            .map(|hint| {
                unused
                    .next_if(|formatted| plain_text(formatted) == *hint)
                    .cloned()
                    .unwrap_or_default()
            })
            .collect();
        let detail = jj_daemon_api::v1alpha::FormattedHints { hints };
        let any_formatted = detail
            .hints
            .iter()
            .any(|formatted| !formatted.spans.is_empty());
        (any_formatted && prost::Message::encoded_len(&detail) <= MAX_FORMATTED_HINTS_BYTES)
            .then_some(detail)
    }
}

/// The largest `FormattedHints` jj-daemon sends, encoded. The hints' text
/// then travels twice (in `Help` and `FormattedHints`), with labels and raw
/// escapes besides, and a huge hint (a commit summary of megabytes) must not
/// push the response over the client's 4 MiB message limit, which would
/// turn a refusal into a lost connection. Over it, the hints go only as
/// plain text.
///
/// This holds for errors in a response body, such as a transaction's. A
/// direct RPC error carries its details in the `grpc-status-details-bin`
/// header, whose limit is much lower (hyper's 16 KiB by default); no direct
/// RPC error carries a formatted hint today.
const MAX_FORMATTED_HINTS_BYTES: usize = 64 * 1024;

/// The text of `formatted` as [`hint_texts`] gives it: without labels or
/// escapes, and without its final newline.
fn plain_text(formatted: &FormattedText) -> String {
    let text: String = formatted
        .spans
        .iter()
        .filter_map(|span| match &span.content {
            Some(formatted_span::Content::Text(text)) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    text.strip_suffix('\n').unwrap_or(&text).to_owned()
}

/// `recorded` as spans of text under their labels, final newline included,
/// as stock jj replays it after "Hint: ". None if its spans would hold more
/// than [`MAX_FORMATTED_HINTS_BYTES`] of labels and content, each label
/// counting one byte more than its length: each span carries a copy of every
/// label around it, so a few long labels around many short spans would
/// otherwise take far more memory than the hint itself.
fn formatted_text(recorded: &jj_cli::formatter::FormatRecorder) -> Option<FormattedText> {
    let mut spans = SpanRecorder::default();
    recorded
        .replay(&mut spans)
        .expect("replay() into memory should never fail");
    spans.end_text();
    (!spans.too_large).then_some(FormattedText { spans: spans.spans })
}

/// A formatter that records what is written into it as `FormattedSpan`s,
/// until they are too large.
#[derive(Default)]
struct SpanRecorder {
    labels: Vec<String>,
    /// The length of `labels`, in bytes, plus one per label, so that empty
    /// labels count too.
    label_bytes: usize,
    /// Text written under `labels` and not yet in `spans`.
    text: Vec<u8>,
    spans: Vec<FormattedSpan>,
    /// The labels and content in `spans`, in bytes, each label counting one
    /// byte more than its length.
    span_bytes: usize,
    /// Set once the spans would be over [`MAX_FORMATTED_HINTS_BYTES`]: then
    /// nothing more is recorded, and the spans are dropped.
    too_large: bool,
}

impl SpanRecorder {
    /// Ends the text written under the current labels: a span.
    fn end_text(&mut self) {
        if !self.text.is_empty() {
            let text = String::from_utf8_lossy(&std::mem::take(&mut self.text)).into_owned();
            self.push_span(formatted_span::Content::Text(text));
        }
    }

    /// Adds a span of `content` under the current labels, unless that takes
    /// the spans over [`MAX_FORMATTED_HINTS_BYTES`].
    fn push_span(&mut self, content: formatted_span::Content) {
        let content_bytes = match &content {
            formatted_span::Content::Text(text) => text.len(),
            formatted_span::Content::RawEscape(data) => data.len(),
        };
        self.span_bytes += self.label_bytes + content_bytes;
        if self.span_bytes > MAX_FORMATTED_HINTS_BYTES {
            self.too_large = true;
            self.spans = vec![];
        }
        if !self.too_large {
            self.spans.push(FormattedSpan {
                labels: self.labels.clone(),
                content: Some(content),
            });
        }
    }
}

impl std::io::Write for SpanRecorder {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if !self.too_large {
            self.text.extend_from_slice(data);
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Where a [`SpanRecorder`]'s raw escape sequences go.
struct RawEscape<'a>(&'a mut SpanRecorder);

impl std::io::Write for RawEscape<'_> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if !self.0.too_large {
            self.0
                .push_span(formatted_span::Content::RawEscape(data.to_vec()));
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Formatter for SpanRecorder {
    fn raw(&mut self) -> std::io::Result<Box<dyn std::io::Write + '_>> {
        self.end_text();
        Ok(Box::new(RawEscape(self)))
    }

    fn push_label(&mut self, label: &str) {
        self.end_text();
        self.label_bytes += label.len() + 1;
        self.labels.push(label.to_owned());
    }

    fn pop_label(&mut self) {
        self.end_text();
        if let Some(label) = self.labels.pop() {
            self.label_bytes -= label.len() + 1;
        }
    }

    fn maybe_color(&self) -> bool {
        true
    }
}

impl From<DaemonError> for tonic::Status {
    /// The status of [`DaemonError::to_rpc_status`], carried in tonic's
    /// status details.
    fn from(err: DaemonError) -> Self {
        use prost::Message as _;
        let details = err.to_rpc_status();
        Self::with_details(err.code, err.message, details.encode_to_vec().into())
    }
}

/// The text of stock jj's `hints`, as jj-daemon sends them.
pub fn hint_texts(hints: &[ErrorHint]) -> Vec<String> {
    hints
        .iter()
        .map(|hint| match hint {
            ErrorHint::PlainText(text) => text.clone(),
            ErrorHint::Formatted(recorded) => {
                let text = String::from_utf8_lossy(recorded.data());
                text.strip_suffix('\n').unwrap_or(&text).to_owned()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only jj-server's own refusals count, through causes too; another
    /// status, or the same code from jj-daemon's tonic, doesn't.
    #[test]
    fn test_auth_refused() {
        use tonic_jj_server::Status;
        let read =
            |status: Status| jj_lib::op_heads_store::OpHeadsStoreError::Read(Box::new(status));
        let err = DaemonError::auth_refused(&read(Status::permission_denied("not yours"))).unwrap();
        assert_eq!(err.code, tonic::Code::PermissionDenied);
        assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
        assert_eq!(err.sources[0], "Failed to read operation heads");
        assert!(err.sources[1].contains("not yours"), "{err:?}");
        assert!(DaemonError::auth_refused(&read(Status::unavailable("down"))).is_none());
        assert!(DaemonError::auth_refused(&tonic::Status::unauthenticated("ours")).is_none());
    }

    /// jj-server-lib wraps any other status of a commit or operation read or
    /// write in the stores' `Other`, which is `#[error(transparent)]`: its
    /// `source()` is the status's own source, so walking `source()` from the
    /// store error skips the status. A read-only token (commit-scoped, or
    /// worker-for-actor) passes the load, then jj-server refuses the first
    /// write with `PERMISSION_DENIED`, which arrives this way.
    #[test]
    fn test_auth_refused_inside_a_store_other() {
        use tonic_jj_server::Status;
        let denied = || {
            Box::new(Status::permission_denied(
                "commit-scoped tokens are restricted to read-only RPCs",
            ))
        };
        let commit = jj_lib::backend::BackendError::Other(denied());
        let err = DaemonError::auth_refused(&commit).expect("a refusal of a commit write");
        assert_eq!(err.code, tonic::Code::PermissionDenied);
        assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
        let operation = jj_lib::op_store::OpStoreError::Other(denied());
        assert!(
            DaemonError::auth_refused(&operation).is_some(),
            "a refusal of an operation write"
        );
        // The transparent wrapper isn't a cause of its own: the CLI would
        // print the status twice.
        assert_eq!(err.sources, [denied().to_string()]);
    }

    /// A load error is a transparent wrapper around the store's, so both
    /// hide the status: `jj --at-operation` reads the operation store, not
    /// the heads.
    #[test]
    fn test_auth_refused_inside_a_load_error() {
        use tonic_jj_server::Status;
        let status = || Box::new(Status::unauthenticated("invalid bearer token"));
        let refused = || jj_lib::op_store::OpStoreError::Other(status());
        for load in [
            jj_lib::repo::RepoLoaderError::OpStore(refused()),
            jj_lib::repo::RepoLoaderError::Backend(jj_lib::backend::BackendError::Other(status())),
        ] {
            let err = DaemonError::from_store_error(&load);
            assert_eq!(err.reason, jj_daemon_api::reason::SERVER_AUTH_FAILED);
            assert_eq!(err.sources, [status().to_string()]);
        }
        let at_operation = jj_lib::op_walk::OpsetEvaluationError::OpStore(refused());
        let err = DaemonError::auth_refused(&at_operation).unwrap();
        assert_eq!(err.sources, [status().to_string()]);
    }

    /// jj-server's own storage may be what denies the permission: the error
    /// doesn't blame the token, and the hint is conditional.
    #[test]
    fn test_permission_denied_does_not_blame_the_token() {
        use tonic_jj_server::Status;
        let status = Status::permission_denied("storage backend permission denied");
        let err = DaemonError::auth_refused(&status).unwrap();
        assert_eq!(
            err.message,
            "jj-server refused the request: permission denied"
        );
        assert!(err.sources[0].contains("storage backend"), "{err:?}");
        assert!(err.hints[0].starts_with("If the token is the cause"));
    }

    /// An error whose cause chain is `inner`, outermost first.
    #[derive(Debug)]
    struct Chain {
        message: &'static str,
        inner: Option<Box<Self>>,
    }

    impl fmt::Display for Chain {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.message)
        }
    }

    impl std::error::Error for Chain {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.inner.as_deref().map(|inner| inner as _)
        }
    }

    /// "outer", caused by "middle", caused by "inner".
    fn three_errors() -> Chain {
        let link = |message, inner| Chain { message, inner };
        link(
            "outer",
            Some(Box::new(link(
                "middle",
                Some(Box::new(link("inner", None))),
            ))),
        )
    }

    /// The type names of `status`'s details, in their order.
    fn detail_types(status: &tonic::Status) -> Vec<String> {
        use jj_daemon_api::protos::google::rpc;
        use prost::Message as _;
        rpc::Status::decode(status.details())
            .unwrap()
            .details
            .into_iter()
            .map(|any| {
                any.type_url
                    .strip_prefix("type.googleapis.com/")
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    /// A command error keeps its message, its cause chain outermost first,
    /// and its hints in order, plain and formatted (without the formatted
    /// one's final newline).
    #[test]
    fn test_from_command_error() {
        use jj_cli::command_error::user_error;
        let mut command_error = user_error(three_errors()).hinted("First hint");
        command_error.add_formatted_hint_with(|f| writeln!(f, "Second hint"));
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        assert_eq!(err.code, tonic::Code::InvalidArgument);
        assert_eq!(err.reason, "SOME_REASON");
        assert_eq!(err.message, "outer");
        assert_eq!(err.sources, ["middle", "inner"]);
        assert_eq!(err.hints, ["First hint", "Second hint"]);

        let err = DaemonError::from_command_error(
            "SOME_REASON",
            &jj_cli::command_error::internal_error(three_errors()).hinted("Internal hint"),
        );
        assert_eq!(err.code, tonic::Code::Internal);
        assert_eq!(err.sources, ["middle", "inner"]);
        assert_eq!(err.hints, ["Internal hint"]);
    }

    /// Config and CLI errors are not internal errors: they get
    /// `INVALID_ARGUMENT`, not INTERNAL (exit code 255), with their kind, so
    /// that the client reports them as stock jj does.
    #[test]
    fn test_from_command_error_config_and_cli_kinds() {
        use jj_cli::command_error::cli_error;
        use jj_cli::command_error::config_error;
        use jj_daemon_api::error_kind;
        for (command_error, kind) in [
            (config_error(three_errors()), error_kind::CONFIG),
            (cli_error(three_errors()), error_kind::CLI),
        ] {
            let err = DaemonError::from_command_error("SOME_REASON", &command_error);
            assert_eq!(err.code, tonic::Code::InvalidArgument, "{kind}");
            assert_eq!(err.sources, ["middle", "inner"], "{kind}");
            assert_eq!(err.kind.map(ErrorKind::as_str), Some(kind));
            // The kind goes in `ErrorInfo.metadata`, where jj reads it.
            let client_error = jj_cli_lib::ClientError::from(tonic::Status::from(err));
            assert_eq!(client_error.error_kind().as_deref(), Some(kind));
            assert_eq!(client_error.reason().as_deref(), Some("SOME_REASON"));
        }
        // A user or internal error has no kind.
        for command_error in [
            jj_cli::command_error::user_error(three_errors()),
            jj_cli::command_error::internal_error(three_errors()),
        ] {
            let err = DaemonError::from_command_error("SOME_REASON", &command_error);
            assert_eq!(err.kind, None, "{:?}", command_error.kind);
            let client_error = jj_cli_lib::ClientError::from(tonic::Status::from(err));
            assert_eq!(client_error.error_kind(), None);
        }
    }

    /// The status carries `ErrorInfo`, `ErrorSources` and `Help`, in that
    /// order (the layout jj-daemon sends today; jj's decoder finds each by
    /// its type), and jj's decoder reads back what jj-daemon sent.
    #[test]
    fn test_status_details_round_trip() {
        let mut command_error = jj_cli::command_error::user_error(three_errors());
        command_error.add_hint("First hint");
        command_error.add_hint("Second hint");
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        let status = tonic::Status::from(err.clone());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "outer");
        assert_eq!(
            detail_types(&status),
            [
                "google.rpc.ErrorInfo",
                "jj.daemon.v1alpha.ErrorSources",
                "google.rpc.Help",
            ]
        );
        let client_error = jj_cli_lib::ClientError::from(status.clone());
        assert_eq!(client_error.reason().as_deref(), Some("SOME_REASON"));
        assert_eq!(jj_cli_lib::error_sources(&status), ["middle", "inner"]);
        assert_eq!(
            jj_cli_lib::error_hints(&status),
            ["First hint", "Second hint"]
        );

        // A transaction's result carries the same `google.rpc.Status`.
        let recorded = jj_cli_lib::transaction_error_status(err.to_rpc_status());
        assert_eq!(recorded.code(), status.code());
        assert_eq!(recorded.message(), status.message());
        assert_eq!(recorded.details(), status.details());
    }

    /// A cause chain without hints sends `ErrorSources` and no `Help`, so
    /// the client still prints "Caused by:"; hints without a cause chain
    /// still reach it.
    #[test]
    fn test_status_details_sources_without_hints() {
        let err = DaemonError::from_command_error(
            "SOME_REASON",
            &jj_cli::command_error::user_error(three_errors()),
        );
        let status = tonic::Status::from(err);
        assert_eq!(
            detail_types(&status),
            ["google.rpc.ErrorInfo", "jj.daemon.v1alpha.ErrorSources"]
        );
        assert_eq!(jj_cli_lib::error_sources(&status), ["middle", "inner"]);
        assert!(jj_cli_lib::error_hints(&status).is_empty());

        let status = tonic::Status::from(DaemonError {
            hints: vec!["A hint".to_owned()],
            ..DaemonError::invalid("SOME_REASON", "bad")
        });
        assert_eq!(jj_cli_lib::error_hints(&status), ["A hint"]);
    }

    /// A plain hint keeps its whitespace. Only a formatted hint's final
    /// newline goes: its trailing spaces and a blank line before the end
    /// stay, as stock jj prints them.
    #[test]
    fn test_formatted_hint_keeps_inner_whitespace() {
        let mut command_error = jj_cli::command_error::user_error(three_errors()).hinted("Plain  ");
        command_error.add_formatted_hint_with(|f| write!(f, "Hint  \n\n"));
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        assert_eq!(err.hints, ["Plain  ", "Hint  \n"]);
    }

    /// Without a cause chain or hints, `ErrorInfo` is the only detail.
    #[test]
    fn test_status_details_without_sources_or_hints() {
        let status = tonic::Status::from(DaemonError::not_found("NO_SUCH_THING", "gone"));
        assert_eq!(status.code(), tonic::Code::NotFound);
        assert_eq!(detail_types(&status), ["google.rpc.ErrorInfo"]);
        assert_eq!(
            jj_cli_lib::ClientError::from(status.clone())
                .reason()
                .as_deref(),
            Some("NO_SUCH_THING")
        );
        assert!(jj_cli_lib::error_sources(&status).is_empty());
        assert!(jj_cli_lib::error_hints(&status).is_empty());

        // Hints without a cause chain: `Help` follows `ErrorInfo` directly.
        let status = tonic::Status::from(DaemonError {
            hints: vec!["A hint".to_owned()],
            ..DaemonError::invalid("SOME_REASON", "bad")
        });
        assert_eq!(
            detail_types(&status),
            ["google.rpc.ErrorInfo", "google.rpc.Help"]
        );
    }

    /// A formatted hint keeps its labels, text and final newline; a plain
    /// hint among them has no spans. `FormattedHints` follows `Help`.
    #[test]
    fn test_formatted_hints() {
        use std::io::Write as _;
        let mut command_error = jj_cli::command_error::user_error("failed");
        command_error.add_hint("Plain hint");
        command_error.add_formatted_hint_with(|f| {
            write!(f, "Commit: ")?;
            f.push_label("commit");
            f.push_label("change_id");
            write!(f, "abc")?;
            f.pop_label();
            write!(f, " ")?;
            f.raw()?.write_all(b"\x1b]8;;url\x1b\\")?;
            f.pop_label();
            writeln!(f, "end")
        });
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        assert_eq!(err.hints, ["Plain hint", "Commit: abc end"]);
        let status = tonic::Status::from(err.clone());
        assert_eq!(
            detail_types(&status),
            [
                "google.rpc.ErrorInfo",
                "google.rpc.Help",
                "jj.daemon.v1alpha.FormattedHints",
            ]
        );
        let formatted = jj_cli_lib::error_formatted_hints(&status);
        let text = |labels: &[&str], text: &str| FormattedSpan {
            labels: labels.iter().map(|label| (*label).to_owned()).collect(),
            content: Some(formatted_span::Content::Text(text.to_owned())),
        };
        assert_eq!(
            formatted,
            [
                FormattedText { spans: vec![] },
                FormattedText {
                    spans: vec![
                        text(&[], "Commit: "),
                        text(&["commit", "change_id"], "abc"),
                        text(&["commit"], " "),
                        FormattedSpan {
                            labels: vec!["commit".to_owned()],
                            content: Some(formatted_span::Content::RawEscape(
                                b"\x1b]8;;url\x1b\\".to_vec()
                            )),
                        },
                        text(&[], "end\n"),
                    ],
                },
            ]
        );
        // The same in a transaction's recorded error.
        let recorded = jj_cli_lib::transaction_error_status(err.to_rpc_status());
        assert_eq!(jj_cli_lib::error_formatted_hints(&recorded), formatted);

        // A plain hint added later doesn't move the formatted one's labels
        // to another hint.
        let mut err = err;
        err.hints.insert(0, "Added hint".to_owned());
        let moved = jj_cli_lib::error_formatted_hints(&tonic::Status::from(err));
        assert_eq!(moved.len(), 3);
        assert!(moved[0].spans.is_empty());
        assert!(moved[1].spans.is_empty());
        assert_eq!(moved[2], formatted[1]);

        // A formatted hint is used once: a later hint with the same text
        // stays plain.
        let mut err = DaemonError::from_command_error("SOME_REASON", &command_error);
        err.hints.push("Commit: abc end".to_owned());
        let once = jj_cli_lib::error_formatted_hints(&tonic::Status::from(err));
        assert_eq!(once.len(), 3);
        assert_eq!(once[1], formatted[1]);
        assert!(once[2].spans.is_empty());
    }

    /// Hints too large to send twice go only as plain text.
    #[test]
    fn test_no_formatted_hints_when_they_are_large() {
        let summary = "x".repeat(MAX_FORMATTED_HINTS_BYTES + 1);
        let mut command_error = jj_cli::command_error::user_error("failed");
        command_error.add_formatted_hint_with(|f| {
            f.push_label("commit");
            writeln!(f, "{summary}")?;
            f.pop_label();
            Ok(())
        });
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        let status = tonic::Status::from(err.clone());
        assert_eq!(
            detail_types(&status),
            ["google.rpc.ErrorInfo", "google.rpc.Help"]
        );
        assert_eq!(
            jj_cli_lib::error_hints(&status),
            std::slice::from_ref(&summary)
        );

        // Under the limit, encoded, they go with their labels.
        let fits = "x".repeat(MAX_FORMATTED_HINTS_BYTES - 64);
        let mut err = err;
        err.hints = vec![fits.clone()];
        err.formatted_hints = vec![FormattedText {
            spans: vec![FormattedSpan {
                labels: vec!["commit".to_owned()],
                content: Some(formatted_span::Content::Text(format!("{fits}\n"))),
            }],
        }];
        let status = tonic::Status::from(err);
        assert_eq!(jj_cli_lib::error_formatted_hints(&status).len(), 1);
    }

    /// Short text under large labels or raw escapes is too large too: the
    /// cap measures the encoded detail, and it stays at 64 KiB.
    #[test]
    fn test_no_formatted_hints_when_their_labels_are_large() {
        // Two hints, each small enough to record, too large together.
        let label = "l".repeat(MAX_FORMATTED_HINTS_BYTES / 2);
        let mut command_error = jj_cli::command_error::user_error("failed");
        for text in ["abc", "def"] {
            command_error.add_formatted_hint_with(|f| {
                f.push_label(&label);
                write!(f, "{text}")?;
                f.pop_label();
                Ok(())
            });
        }
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        assert_eq!(err.formatted_hints.len(), 2);
        let status = tonic::Status::from(err);
        assert_eq!(
            detail_types(&status),
            ["google.rpc.ErrorInfo", "google.rpc.Help"]
        );
        assert_eq!(jj_cli_lib::error_hints(&status), ["abc", "def"]);

        let url = "u".repeat(MAX_FORMATTED_HINTS_BYTES);
        let mut command_error = jj_cli::command_error::user_error("failed");
        command_error.add_formatted_hint_with(|f| {
            f.push_label("commit");
            f.raw()?.write_all(url.as_bytes())?;
            write!(f, "abc")?;
            f.pop_label();
            Ok(())
        });
        let status = tonic::Status::from(DaemonError::from_command_error(
            "SOME_REASON",
            &command_error,
        ));
        assert!(jj_cli_lib::error_formatted_hints(&status).is_empty());

        // The cap itself: 64 KiB, far under the client's 4 MiB.
        assert_eq!(MAX_FORMATTED_HINTS_BYTES, 64 * 1024);
    }

    /// Recording a formatted hint stops once its spans are too large: each
    /// span copies the labels around it, so a long label around many short
    /// labelled spans would otherwise hold its copies many times over (here
    /// about 100 MB, from 100 KB of hint). The hint's text is still sent.
    #[test]
    fn test_formatted_hint_recording_is_bounded() {
        let label = "l".repeat(100 * 1024);
        let mut command_error = jj_cli::command_error::user_error("failed");
        command_error.add_formatted_hint_with(|f| {
            f.push_label(&label);
            for _ in 0..1000 {
                f.push_label("x");
                write!(f, "x")?;
                f.pop_label();
            }
            f.pop_label();
            Ok(())
        });
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        assert!(err.formatted_hints.is_empty());
        assert_eq!(err.hints, ["x".repeat(1000)]);

        // A small formatted hint after it keeps its labels.
        command_error.add_formatted_hint_with(|f| {
            f.push_label("commit");
            write!(f, "abc")?;
            f.pop_label();
            Ok(())
        });
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        assert_eq!(err.formatted_hints.len(), 1);
        let status = tonic::Status::from(err);
        assert_eq!(jj_cli_lib::error_formatted_hints(&status).len(), 2);

        // Where it stops: spans of exactly `MAX_FORMATTED_HINTS_BYTES` are
        // recorded, and one byte more is not. A label counts one byte more
        // than its length, so that empty labels count too.
        let recorded = |label: &str, text_bytes: usize| {
            let mut command_error = jj_cli::command_error::user_error("failed");
            command_error.add_formatted_hint_with(|f| {
                f.push_label(label);
                write!(f, "{}", "x".repeat(text_bytes))?;
                f.pop_label();
                Ok(())
            });
            let err = DaemonError::from_command_error("SOME_REASON", &command_error);
            err.formatted_hints.len() == 1
        };
        assert!(recorded("commit", MAX_FORMATTED_HINTS_BYTES - 7));
        assert!(!recorded("commit", MAX_FORMATTED_HINTS_BYTES - 6));
        assert!(recorded("", MAX_FORMATTED_HINTS_BYTES - 1));
        assert!(!recorded("", MAX_FORMATTED_HINTS_BYTES));

        // Closing a label gives back what opening it took: one byte under an
        // empty label, then the rest with none, is exactly the limit.
        let mut command_error = jj_cli::command_error::user_error("failed");
        command_error.add_formatted_hint_with(|f| {
            f.push_label("");
            write!(f, "x")?;
            f.pop_label();
            write!(f, "{}", "x".repeat(MAX_FORMATTED_HINTS_BYTES - 2))
        });
        let err = DaemonError::from_command_error("SOME_REASON", &command_error);
        assert_eq!(err.formatted_hints.len(), 1);
    }

    /// Without a formatted hint, there is no `FormattedHints`.
    #[test]
    fn test_no_formatted_hints_without_a_formatted_hint() {
        let mut command_error = jj_cli::command_error::user_error("failed");
        command_error.add_hint("Plain hint");
        let status = tonic::Status::from(DaemonError::from_command_error(
            "SOME_REASON",
            &command_error,
        ));
        assert_eq!(
            detail_types(&status),
            ["google.rpc.ErrorInfo", "google.rpc.Help"]
        );
        assert!(jj_cli_lib::error_formatted_hints(&status).is_empty());
    }

    /// jj-server's `UNAVAILABLE` while reading the operation heads (as when
    /// a repository loads): `SERVER_UNAVAILABLE` with its hint, not an
    /// internal error, keeping the cause chain.
    #[test]
    fn test_from_store_error_unavailable_server() {
        let status = tonic_jj_server::Status::unavailable("connection refused");
        let err = DaemonError::from_store_error(&jj_lib::op_heads_store::OpHeadsStoreError::Read(
            Box::new(status.clone()),
        ));
        assert_eq!(err.code, tonic::Code::Unavailable, "{err:?}");
        assert_eq!(err.reason, jj_daemon_api::reason::SERVER_UNAVAILABLE);
        assert_eq!(
            err.message,
            "Cannot reach jj-server: Failed to read operation heads"
        );
        assert!(!err.hints.is_empty(), "{err:?}");
        assert_eq!(err.sources, [status.to_string()]);
    }

    /// A refused connection to jj-server, as jj-server's client library
    /// reports it (a transport error with the I/O error as its cause):
    /// `SERVER_UNAVAILABLE`. A connection this machine's policy forbids
    /// (`EACCES`) is not retried: internal. The connector fails at once, so
    /// nothing waits on the network.
    #[tokio::test]
    async fn test_from_store_error_failed_connection() {
        for (kind, code) in [
            (
                std::io::ErrorKind::ConnectionRefused,
                tonic::Code::Unavailable,
            ),
            (std::io::ErrorKind::PermissionDenied, tonic::Code::Internal),
        ] {
            let fail = tower::service_fn(move |_: http::Uri| async move {
                Err::<hyper_util::rt::TokioIo<tokio::net::TcpStream>, _>(std::io::Error::from(kind))
            });
            let failed = tonic_jj_server::transport::Endpoint::from_static("http://jj-server:1")
                .connect_with_connector(fail)
                .await
                .unwrap_err();
            let err = DaemonError::from_store_error(
                &jj_lib::op_heads_store::OpHeadsStoreError::Read(Box::new(failed)),
            );
            assert_eq!(err.code, code, "{kind:?}: {err:?}");
        }
    }

    /// A local I/O error, even a refused connection, isn't jj-server's: it
    /// stays internal.
    #[test]
    fn test_from_store_error_local_io_error_is_internal() {
        for kind in [
            std::io::ErrorKind::ConnectionRefused,
            std::io::ErrorKind::NotFound,
        ] {
            let err =
                DaemonError::from_store_error(&jj_lib::op_heads_store::OpHeadsStoreError::Read(
                    Box::new(std::io::Error::from(kind)),
                ));
            assert_eq!(err.code, tonic::Code::Internal, "{err:?}");
        }
    }

    /// Any other store error stays internal, now with its cause chain.
    #[test]
    fn test_from_store_error_keeps_the_causes() {
        let err = DaemonError::from_store_error(&jj_lib::op_heads_store::OpHeadsStoreError::Read(
            "disk on fire".into(),
        ));
        assert_eq!(err.code, tonic::Code::Internal);
        assert_eq!(err.message, "Failed to read operation heads");
        assert_eq!(err.sources, ["disk on fire"]);
    }
}
