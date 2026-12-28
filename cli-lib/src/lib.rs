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

//! Client side of the `jj.daemon.v1alpha` interface between the jj CLI and
//! jj-daemon.
//!
//! In a jj-daemon workspace, jj parses the command line itself and sends
//! jj-daemon typed requests; jj-daemon runs jj-lib and renders the output.
//! This crate is that client, without clap or terminal handling, so other
//! front ends can use it too.

#[cfg(unix)]
mod client;
pub mod discovery;
pub mod recipes;

use std::io;
use std::path::PathBuf;

#[cfg(unix)]
pub use client::ANSWER_TIMEOUT;
pub use client::Client;
#[cfg(unix)]
pub use client::FETCH_TIMEOUT;
#[cfg(unix)]
pub use client::set_request_hook;
use jj_daemon_api::v1alpha;
use thiserror::Error;

/// Errors talking to jj-daemon.
#[derive(Debug, Error)]
pub enum ClientError {
    /// Nothing listens on the socket, or it doesn't exist.
    #[error("jj-daemon is not running (nothing listens on {})", socket.display())]
    Unavailable {
        /// The socket the client tried.
        socket: PathBuf,
        /// Why connecting failed.
        #[source]
        source: io::Error,
    },
    /// The socket fails the trust checks: its directory isn't private to
    /// this user, or jj-daemon runs as another user.
    #[error("Refusing to use jj-daemon socket {}", socket.display())]
    Untrusted {
        /// The socket the client tried.
        socket: PathBuf,
        /// The failed check.
        #[source]
        source: io::Error,
    },
    /// jj-daemon speaks a different major protocol version.
    #[error(
        "jj {client_build} speaks protocol {client}, but {} speaks protocol {daemon}",
        daemon_name(.daemon_build)
    )]
    IncompatibleProtocol {
        /// The version this client speaks.
        client: String,
        /// The version jj-daemon selected.
        daemon: String,
        /// This client's build (jj's version).
        client_build: String,
        /// jj-daemon's build, as it answered `CheckCompatibility`: empty if
        /// it didn't say.
        daemon_build: String,
    },
    /// jj-daemon doesn't advertise a capability the request needs: it is
    /// older than the client.
    #[error("jj-daemon is older than jj: it lacks `{capability}`")]
    MissingCapability {
        /// The capability the request needs.
        capability: String,
    },
    /// jj-daemon answered with an error.
    #[error(transparent)]
    Status(Box<tonic::Status>),
    /// jj-daemon broke the protocol.
    #[error("jj-daemon broke the protocol: {0}")]
    Protocol(String),
    /// The connection to jj-daemon broke in the middle of a request.
    #[error("Lost the connection to jj-daemon: {0}")]
    ConnectionLost(String),
    /// jj-daemon didn't answer in time: it may be hung, or busy.
    #[error("jj-daemon didn't answer within {} seconds", .0.as_secs())]
    NoAnswer(std::time::Duration),
}

impl ClientError {
    /// The `google.rpc.ErrorInfo.reason` of jj-daemon's error, if it sent
    /// one.
    pub fn reason(&self) -> Option<String> {
        let Self::Status(status) = self else {
            return None;
        };
        error_info(status).map(|info| info.reason)
    }

    /// The kind of jj error that jj-daemon's error is
    /// ([`jj_daemon_api::error_kind`]), if it sent one.
    pub fn error_kind(&self) -> Option<String> {
        let Self::Status(status) = self else {
            return None;
        };
        let mut info = error_info(status)?;
        info.metadata.remove(jj_daemon_api::error_kind::KEY)
    }

    /// Whether running the request again may succeed, because jj-daemon may
    /// be restarting:
    ///
    /// - jj-daemon isn't reachable, or the connection broke: errors that
    ///   don't come from jj-daemon (no `ErrorInfo`);
    /// - jj-daemon says the invocation expired (it restarted) or it can't
    ///   reach the server.
    ///
    /// Any other error from jj-daemon is final, whatever its code: retrying
    /// it would only delay the report. The caller retries only while it has
    /// printed nothing, resolving the invocation again; a transaction is
    /// retried with the same `transaction_id`, which jj-daemon runs at most
    /// once.
    pub fn is_retryable(&self) -> bool {
        use jj_daemon_api::reason;
        match self {
            Self::Unavailable { .. } | Self::ConnectionLost(_) | Self::NoAnswer(_) => true,
            Self::Status(status) => match error_info(status) {
                Some(info) => [reason::INVOCATION_EXPIRED, reason::SERVER_UNAVAILABLE]
                    .contains(&info.reason.as_str()),
                // Not from jj-daemon: the transport failed.
                None => matches!(
                    status.code(),
                    tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::Cancelled
                ),
            },
            Self::Untrusted { .. }
            | Self::IncompatibleProtocol { .. }
            | Self::MissingCapability { .. }
            | Self::Protocol(_) => false,
        }
    }

    /// For [`Self::IncompatibleProtocol`], whether jj-daemon speaks an older
    /// major protocol version than this client: `None` for any other error,
    /// or if a version has no major number to compare.
    pub fn daemon_is_older(&self) -> Option<bool> {
        let Self::IncompatibleProtocol { client, daemon, .. } = self else {
            return None;
        };
        Some(protocol_major_number(daemon)? < protocol_major_number(client)?)
    }

    /// Whether this error leaves the outcome of a transaction unknown: the
    /// connection broke, so jj-daemon may or may not have run it. An error
    /// from jj-daemon means it refused the transaction before running it.
    pub fn leaves_outcome_unknown(&self) -> bool {
        match self {
            // jj-daemon may have got the request and be running it.
            Self::ConnectionLost(_) | Self::NoAnswer(_) => true,
            // UNIMPLEMENTED without jj-daemon's details is gRPC's answer to a
            // request jj-daemon doesn't have: it ran nothing.
            Self::Status(status) => {
                error_info(status).is_none() && status.code() != tonic::Code::Unimplemented
            }
            Self::Unavailable { .. }
            | Self::Untrusted { .. }
            | Self::IncompatibleProtocol { .. }
            | Self::MissingCapability { .. }
            | Self::Protocol(_) => false,
        }
    }
}

/// The details of type `M` (named `type_name`) among `status`'s details.
/// Details that don't decode are skipped.
fn status_details<M: prost::Message + Default>(
    status: &tonic::Status,
    type_name: &str,
) -> impl Iterator<Item = M> {
    use jj_daemon_api::protos::google::rpc;
    use prost::Message as _;
    let suffix = format!("/{type_name}");
    rpc::Status::decode(status.details())
        .map(|details| details.details)
        .unwrap_or_default()
        .into_iter()
        .filter(move |any| any.type_url.ends_with(&suffix))
        .filter_map(|any| M::decode(any.value.as_slice()).ok())
}

/// The `google.rpc.ErrorInfo` in jj-daemon's domain among `status`'s
/// details.
fn error_info(status: &tonic::Status) -> Option<jj_daemon_api::protos::google::rpc::ErrorInfo> {
    use jj_daemon_api::protos::google::rpc;
    status_details::<rpc::ErrorInfo>(status, "google.rpc.ErrorInfo")
        .find(|info| info.domain == jj_daemon_api::ERROR_DOMAIN)
}

/// The cause chain of jj-daemon's error (its `ErrorSources`), outermost
/// first. Empty if the error has none.
pub fn error_sources(status: &tonic::Status) -> Vec<String> {
    status_details::<v1alpha::ErrorSources>(status, "jj.daemon.v1alpha.ErrorSources")
        .flat_map(|sources| sources.sources)
        .collect()
}

/// jj's hints for jj-daemon's error: the descriptions of its
/// `google.rpc.Help` links.
pub fn error_hints(status: &tonic::Status) -> Vec<String> {
    use jj_daemon_api::protos::google::rpc;
    status_details::<rpc::Help>(status, "google.rpc.Help")
        .flat_map(|help| help.links)
        .map(|link| link.description)
        .collect()
}

/// jj's hints for jj-daemon's error with their labels (its
/// `FormattedHints`): one entry per hint of [`error_hints`], in the same
/// order, with no spans for a hint that has no labels. Empty if jj-daemon
/// sent none.
pub fn error_formatted_hints(status: &tonic::Status) -> Vec<v1alpha::FormattedText> {
    status_details::<v1alpha::FormattedHints>(status, "jj.daemon.v1alpha.FormattedHints")
        .flat_map(|formatted| formatted.hints)
        .collect()
}

/// The error that a failed transaction carries (`Transaction.error`), as a
/// `tonic::Status` with its details, so that `error_sources` and
/// `error_hints` read it like any other error.
pub fn transaction_error_status(
    error: jj_daemon_api::protos::google::rpc::Status,
) -> tonic::Status {
    use prost::Message as _;
    let code = tonic::Code::from_i32(error.code);
    let message = error.message.clone();
    tonic::Status::with_details(code, message, error.encode_to_vec().into())
}

impl From<tonic::Status> for ClientError {
    fn from(status: tonic::Status) -> Self {
        Self::Status(Box::new(status))
    }
}

/// The major part of a protocol version: "v1" for "v1alpha" or "v1beta2".
fn protocol_major(version: &str) -> &str {
    let digits = version.strip_prefix('v').map_or(0, |rest| {
        rest.len() - rest.trim_start_matches(|c: char| c.is_ascii_digit()).len()
    });
    if digits == 0 {
        version
    } else {
        &version[..1 + digits]
    }
}

/// The number in `version`'s major part (`1` in `v1alpha`), if it has one.
fn protocol_major_number(version: &str) -> Option<u64> {
    protocol_major(version).strip_prefix('v')?.parse().ok()
}

/// jj-daemon's name with its build (`jj_version` of its `CheckCompatibility`
/// answer): plain "jj-daemon" if the build is empty.
pub fn daemon_name(build: &str) -> String {
    if build.is_empty() {
        "jj-daemon".to_owned()
    } else {
        format!("jj-daemon {build}")
    }
}

/// Checks jj-daemon's `CheckCompatibility` answer: only a different major
/// protocol version refuses. Additions within a major version are backwards
/// compatible.
pub fn check_compatibility_response(
    response: &v1alpha::CheckCompatibilityResponse,
) -> Result<(), ClientError> {
    let client = jj_daemon_api::PROTOCOL_VERSION;
    let daemon = &response.protocol_version;
    if protocol_major(daemon) == protocol_major(client) {
        Ok(())
    } else {
        Err(ClientError::IncompatibleProtocol {
            client: client.to_owned(),
            daemon: daemon.clone(),
            client_build: env!("CARGO_PKG_VERSION").to_owned(),
            daemon_build: response.jj_version.clone(),
        })
    }
}

/// Checks that jj-daemon advertised `capability` (one of
/// [`jj_daemon_api::capability`]) in its `CheckCompatibility` answer. A
/// client calls this before it sends a request variant added to `v1alpha`
/// after jj-daemon's first release, unless it can send an equivalent older
/// request instead.
///
/// # Errors
///
/// [`ClientError::MissingCapability`] if jj-daemon doesn't advertise it.
pub fn require_capability(
    response: &v1alpha::CheckCompatibilityResponse,
    capability: &str,
) -> Result<(), ClientError> {
    if response.daemon_capabilities.iter().any(|c| c == capability) {
        Ok(())
    } else {
        Err(ClientError::MissingCapability {
            capability: capability.to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reason_and_retryable() {
        use jj_daemon_api::protos::google::rpc;
        use prost::Message as _;
        let status = |code: tonic::Code, reason: &str| {
            let info = rpc::ErrorInfo {
                reason: reason.to_owned(),
                domain: jj_daemon_api::ERROR_DOMAIN.to_owned(),
                metadata: Default::default(),
            };
            let details = rpc::Status {
                code: code as i32,
                message: "message".to_owned(),
                details: vec![prost_types::Any {
                    type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_owned(),
                    value: info.encode_to_vec(),
                }],
            };
            ClientError::from(tonic::Status::with_details(
                code,
                "message",
                details.encode_to_vec().into(),
            ))
        };
        let expired = status(
            tonic::Code::NotFound,
            jj_daemon_api::reason::INVOCATION_EXPIRED,
        );
        assert_eq!(expired.reason().as_deref(), Some("INVOCATION_EXPIRED"));
        assert!(expired.is_retryable());
        assert!(status(tonic::Code::Unavailable, "SERVER_UNAVAILABLE").is_retryable());
        assert!(ClientError::from(tonic::Status::unavailable("connection refused")).is_retryable());
        assert!(!status(tonic::Code::NotFound, "INVOCATION_NOT_FOUND").is_retryable());
        assert!(!status(tonic::Code::InvalidArgument, "REVSET_PARSE").is_retryable());
        // A jj-daemon error is final whatever its code, even UNKNOWN.
        assert!(!status(tonic::Code::Unknown, "INTERNAL").is_retryable());
        assert!(!status(tonic::Code::InvalidArgument, "WORKSPACE_MISMATCH").is_retryable());
        assert!(!status(tonic::Code::Unimplemented, "ACTION_NOT_IMPLEMENTED").is_retryable());
        // Transport failures (no ErrorInfo) are retried, a bare INTERNAL (a
        // panic in jj-daemon) is not.
        assert!(ClientError::from(tonic::Status::unknown("h2 protocol error")).is_retryable());
        assert!(ClientError::from(tonic::Status::cancelled("stream reset")).is_retryable());
        assert!(!ClientError::from(tonic::Status::internal("panicked")).is_retryable());
        assert!(ClientError::ConnectionLost("closed".to_owned()).is_retryable());
        // Whether a transaction's outcome is unknown after the error.
        assert!(ClientError::ConnectionLost("closed".to_owned()).leaves_outcome_unknown());
        let no_answer = ClientError::NoAnswer(std::time::Duration::from_secs(10));
        assert!(no_answer.is_retryable());
        assert!(no_answer.leaves_outcome_unknown());
        assert!(ClientError::from(tonic::Status::unavailable("reset")).leaves_outcome_unknown());
        assert!(
            !ClientError::from(tonic::Status::unimplemented("no such method"))
                .leaves_outcome_unknown()
        );
        assert!(!expired.leaves_outcome_unknown());
        assert!(
            !status(tonic::Code::InvalidArgument, "WORKSPACE_MISMATCH").leaves_outcome_unknown()
        );
        assert_eq!(
            ClientError::from(tonic::Status::internal("x")).reason(),
            None
        );
    }

    #[test]
    fn test_error_sources_and_hints() {
        use jj_daemon_api::protos::google::rpc;
        use prost::Message as _;
        let any = |type_name: &str, value: Vec<u8>| prost_types::Any {
            type_url: format!("type.googleapis.com/{type_name}"),
            value,
        };
        let sources = v1alpha::ErrorSources {
            sources: vec!["outer".to_owned(), "inner".to_owned()],
        };
        let help = rpc::Help {
            links: vec![rpc::help::Link {
                description: "a hint".to_owned(),
                url: String::new(),
            }],
        };
        let details = rpc::Status {
            code: tonic::Code::InvalidArgument as i32,
            message: "message".to_owned(),
            details: vec![
                any("jj.daemon.v1alpha.ErrorSources", sources.encode_to_vec()),
                any("google.rpc.Help", help.encode_to_vec()),
                any("google.rpc.Unknown", vec![1, 2, 3]),
            ],
        };
        let status = tonic::Status::with_details(
            tonic::Code::InvalidArgument,
            "message",
            details.encode_to_vec().into(),
        );
        assert_eq!(error_sources(&status), ["outer", "inner"]);
        assert_eq!(error_hints(&status), ["a hint"]);
        let bare = tonic::Status::invalid_argument("message");
        assert!(error_sources(&bare).is_empty());
        assert!(error_hints(&bare).is_empty());
    }

    #[test]
    fn test_protocol_major() {
        assert_eq!(protocol_major("v1alpha"), "v1");
        assert_eq!(protocol_major("v1beta2"), "v1");
        assert_eq!(protocol_major("v1"), "v1");
        assert_eq!(protocol_major("v12alpha"), "v12");
        assert_eq!(protocol_major("v2"), "v2");
        assert_eq!(protocol_major(""), "");
        assert_eq!(protocol_major("alpha"), "alpha");
    }

    #[test]
    fn test_check_compatibility_response() {
        let response = |version: &str| v1alpha::CheckCompatibilityResponse {
            protocol_version: version.to_owned(),
            jj_version: "9.9.9".to_owned(),
            ..Default::default()
        };
        check_compatibility_response(&response("v1alpha")).unwrap();
        check_compatibility_response(&response("v1beta")).unwrap();
        let err = check_compatibility_response(&response("v2")).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "jj {} speaks protocol v1alpha, but jj-daemon 9.9.9 speaks protocol v2",
                env!("CARGO_PKG_VERSION")
            )
        );
        assert_eq!(err.daemon_is_older(), Some(false));
        let older = check_compatibility_response(&response("v0")).unwrap_err();
        assert_eq!(older.daemon_is_older(), Some(true));
        // A daemon that selects no version is just as incompatible, and
        // neither older nor newer.
        let none = check_compatibility_response(&response("")).unwrap_err();
        assert_eq!(none.daemon_is_older(), None);
        // A daemon that doesn't say its build is named without one.
        let unnamed = check_compatibility_response(&v1alpha::CheckCompatibilityResponse {
            protocol_version: "v2".to_owned(),
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(
            unnamed.to_string(),
            format!(
                "jj {} speaks protocol v1alpha, but jj-daemon speaks protocol v2",
                env!("CARGO_PKG_VERSION")
            )
        );
        assert_eq!(
            ClientError::Protocol("x".to_owned()).daemon_is_older(),
            None
        );
    }
}
