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

use std::fmt;

/// An error with a gRPC code and an `ErrorInfo`-style reason.
#[derive(Debug, Clone)]
pub struct DaemonError {
    /// gRPC code.
    pub code: tonic::Code,
    /// UPPER_SNAKE_CASE reason (ErrorInfo.reason).
    pub reason: &'static str,
    /// Human-readable message, as jj would print it after "Error: ".
    pub message: String,
}

impl DaemonError {
    fn new(code: tonic::Code, reason: &'static str, message: impl fmt::Display) -> Self {
        Self {
            code,
            reason,
            message: message.to_string(),
        }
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

impl From<DaemonError> for tonic::Status {
    /// A `google.rpc.Status` with one `google.rpc.ErrorInfo` in domain
    /// `daemon.jj-vcs.dev` (AIP-193), carried in tonic's status details.
    fn from(err: DaemonError) -> Self {
        use jj_daemon_api::protos::google::rpc;
        use prost::Message as _;
        let info = rpc::ErrorInfo {
            reason: err.reason.to_owned(),
            domain: jj_daemon_api::ERROR_DOMAIN.to_owned(),
            metadata: Default::default(),
        };
        let details = rpc::Status {
            code: err.code as i32,
            message: err.message.clone(),
            details: vec![prost_types::Any {
                type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_owned(),
                value: info.encode_to_vec(),
            }],
        };
        Self::with_details(err.code, err.message, details.encode_to_vec().into())
    }
}
