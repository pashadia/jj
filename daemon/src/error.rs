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
        }
    }

    /// An error with the message, cause chain and hints of jj-cli's
    /// `CommandError`, so that the client prints what stock jj prints.
    pub fn from_command_error(reason: &'static str, err: &CommandError) -> Self {
        let code = match err.kind {
            CommandErrorKind::User | CommandErrorKind::Config | CommandErrorKind::Cli => {
                tonic::Code::InvalidArgument
            }
            CommandErrorKind::BrokenPipe | CommandErrorKind::Internal => tonic::Code::Internal,
        };
        let sources = iter::successors(err.error.source(), |&err| err.source())
            .map(|err| err.to_string())
            .collect();
        let hints = err
            .hints
            .iter()
            .map(|hint| match hint {
                ErrorHint::PlainText(text) => text.clone(),
                ErrorHint::Formatted(recorded) => {
                    let text = String::from_utf8_lossy(recorded.data());
                    text.strip_suffix('\n').unwrap_or(&text).to_owned()
                }
            })
            .collect();
        Self {
            sources,
            hints,
            ..Self::new(code, reason, &err.error)
        }
    }

    /// A config value that can't be read (missing, or of the wrong type),
    /// which stock jj reports as a config error with its hints.
    pub fn config(err: jj_lib::config::ConfigGetError) -> Self {
        Self::from_command_error(jj_daemon_api::reason::CONFIG, &CommandError::from(err))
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
            metadata: Default::default(),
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
        }
        rpc::Status {
            code: self.code as i32,
            message: self.message.clone(),
            details,
        }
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
