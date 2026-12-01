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
pub use client::Client;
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
    #[error("jj speaks protocol {client}, but jj-daemon speaks protocol {daemon}")]
    IncompatibleProtocol {
        /// The version this client speaks.
        client: String,
        /// The version jj-daemon selected.
        daemon: String,
    },
    /// jj-daemon answered with an error.
    #[error(transparent)]
    Status(Box<tonic::Status>),
    /// jj-daemon broke the protocol.
    #[error("jj-daemon broke the protocol: {0}")]
    Protocol(String),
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

/// Checks jj-daemon's `CheckCompatibility` answer: only a different major
/// protocol version refuses. Additions within a major version are backwards
/// compatible.
fn check_compatibility_response(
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
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            ..Default::default()
        };
        check_compatibility_response(&response("v1alpha")).unwrap();
        check_compatibility_response(&response("v1beta")).unwrap();
        let err = check_compatibility_response(&response("v2")).unwrap_err();
        assert_eq!(
            err.to_string(),
            "jj speaks protocol v1alpha, but jj-daemon speaks protocol v2"
        );
        // A daemon that selects no version is just as incompatible.
        check_compatibility_response(&response("")).unwrap_err();
    }
}
