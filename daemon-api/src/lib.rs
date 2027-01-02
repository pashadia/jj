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

//! The `jj.daemon.v1alpha` interface between the jj CLI and jj-daemon.
//!
//! The messages and gRPC stubs are generated from
//! `src/protos/jj/daemon/v1alpha/daemon.proto` by the `gen-protos` crate and
//! checked in, like jj's other protobuf definitions. Both sides depend on
//! this crate for the wire format; it has no jj-lib dependency.

#![expect(missing_docs)]

#[cfg(unix)]
pub mod endpoint;
// The generated docs come from proto comments, which use `<placeholder>`
// text, such as "clientip:<ip address of client>" in Google's error_details.
// rustdoc would read that as unclosed HTML tags.
#[allow(rustdoc::invalid_html_tags)]
pub mod protos;

/// jj-daemon's diagnostics (`jj-daemon debug`), outside the
/// `jj.daemon.v1alpha` contract: they may change without notice.
pub use protos::jj::daemon::debug::v1alpha as debug_v1alpha;
pub use protos::jj::daemon::v1alpha;

/// Protocol version this crate implements. `CheckCompatibility` refuses a
/// peer that doesn't speak it.
pub const PROTOCOL_VERSION: &str = "v1alpha";

/// Version of the action catalogue (the `Action` and `Query` kinds) this
/// crate implements.
pub const ACTION_CATALOG_VERSION: i32 = 1;

/// Capabilities in `CheckCompatibilityResponse.daemon_capabilities` (and
/// `client_capabilities`).
///
/// `v1alpha` grows without a version bump, and a jj-daemon older than the
/// client rejects what it doesn't know with confusing errors, or ignores a
/// field and does something else. So every new request variant (an RPC, a
/// oneof case, an action, or a field that changes what a request does) gets
/// a capability here. jj-daemon advertises it once it implements the
/// variant, and a client checks it before sending the variant: it sends an
/// equivalent older request if there is one, and otherwise refuses with
/// "jj-daemon is older than jj".
pub mod capability {
    /// jj-daemon asks the client to edit text (`InteractionRequest.edit_text`),
    /// and the client can answer.
    pub const EDIT_TEXT: &str = "interaction.edit_text";
    /// `RevisionSet.revsets`: revset expressions evaluated in the order
    /// given (`jj new A B`).
    pub const REVISION_SET_REVSETS: &str = "revision_set.revsets";
    /// `WorkspaceService.FetchWorkspace` (`jj workspace fetch`).
    pub const WORKSPACE_FETCH: &str = "workspace.fetch";
    /// `jj commit` as jj-cli-lib's `recipes::commit` sends it: the
    /// `AdvanceBookmarks` action and `DescriptionSpec.add_trailers`, which an
    /// older jj-daemon accepts and ignores, and the checks and hints of
    /// `CommandKind::COMMIT`.
    pub const TRANSACTION_COMMIT: &str = "transaction.commit";
    /// `DescriptionSpec.add_trailers` honoured in every action that takes a
    /// description (`jj describe`, `jj new -m`). An older jj-daemon accepts
    /// the field and leaves the trailers out.
    pub const DESCRIPTION_TRAILERS: &str = "description.trailers";
    /// `Action.set_tracking` with `track = false` (`jj file untrack`), which
    /// jj-daemon runs in a VFS workspace only. An older jj-daemon answers
    /// the action with UNIMPLEMENTED, or, if it ran it as another action,
    /// would not keep the files on disk.
    pub const FILE_UNTRACK: &str = "file.untrack";
    /// The forwarded environment is the whole environment of the programs a
    /// command starts (e.g. gpg or ssh-keygen to sign), and it may hold
    /// `GNUPGHOME`, which an older jj-daemon rejects.
    pub const ENVIRONMENT_PROGRAMS: &str = "environment.programs";
    /// The forwarded environment may hold the variables a passphrase prompt
    /// (gpg's pinentry) needs to reach the user's terminal or display
    /// ([`PROMPT_ENVIRONMENT`](crate::PROMPT_ENVIRONMENT)), which an older
    /// jj-daemon rejects.
    pub const ENVIRONMENT_PROMPT: &str = "environment.prompt";
}

/// The largest gRPC message jj and jj-daemon decode from each other: no
/// limit, instead of tonic's 4 MiB. Stock jj has none, and a message can be
/// that large through repository data alone (a commit's description in a
/// request, or in the hint of an error). Both ends are processes of the same
/// user.
pub const MAX_MESSAGE_SIZE: usize = usize::MAX;

/// `google.rpc.ErrorInfo.domain` of every error jj-daemon returns.
pub const ERROR_DOMAIN: &str = "daemon.jj-vcs.dev";

/// `google.rpc.ErrorInfo.reason` values that this interface defines on top of
/// the prototype's.
pub mod reason {
    /// `FAILED_PRECONDITION`: this jj-daemon doesn't serve the named
    /// workspace.
    pub const WORKSPACE_NOT_SERVED: &str = "WORKSPACE_NOT_SERVED";
    /// `INVALID_ARGUMENT`: a request names a different workspace from its
    /// invocation.
    pub const WORKSPACE_MISMATCH: &str = "WORKSPACE_MISMATCH";
    /// `NOT_FOUND`: the invocation is from before a jj-daemon restart, or its
    /// lease expired. The CLI checks compatibility and resolves the
    /// invocation again.
    pub const INVOCATION_EXPIRED: &str = "INVOCATION_EXPIRED";
    /// `INVALID_ARGUMENT`: a config value can't be read (for example, it
    /// has the wrong type). Stock jj reports it as a config error, and so
    /// does the CLI.
    pub const CONFIG: &str = "CONFIG";
    /// `UNAVAILABLE`: jj-daemon can't reach the server. The CLI retries with
    /// back-off while it has printed nothing.
    pub const SERVER_UNAVAILABLE: &str = "SERVER_UNAVAILABLE";
    /// `UNAUTHENTICATED` or `PERMISSION_DENIED`: jj-server refused
    /// jj-daemon's request. `UNAUTHENTICATED`: its token
    /// (`JJ_SERVER_CLIENT_AUTH_TOKEN` in jj-daemon's environment) is missing
    /// or invalid. `PERMISSION_DENIED`: the token doesn't allow the request,
    /// or jj-server's own storage denied it. The cause chain keeps
    /// jj-server's status. The CLI reports a user error and doesn't retry.
    pub const SERVER_AUTH_FAILED: &str = "SERVER_AUTH_FAILED";
    /// `ABORTED`, on ExecuteTransaction: a transaction with this
    /// `transaction_id` is running. The CLI waits for it (GetTransaction),
    /// then sends the same begin again to get its result.
    pub const TRANSACTION_RUNNING: &str = "TRANSACTION_RUNNING";
    /// `NOT_FOUND`, on GetTransaction: jj-daemon has no record of this
    /// transaction. Either it never got the transaction, or the record was
    /// removed after the retention period, and then whether it was applied
    /// is not known.
    pub const TRANSACTION_NOT_FOUND: &str = "TRANSACTION_NOT_FOUND";
    /// `UNKNOWN`, the error of a transaction in state `UNRESOLVED`: jj-daemon
    /// stopped or failed while it published the operation, so the
    /// transaction may or may not have been applied.
    pub const TRANSACTION_UNRESOLVED: &str = "TRANSACTION_UNRESOLVED";
    /// `FAILED_PRECONDITION`: in a workspace whose repository is in
    /// jj-server, another client moved the workspace's record (its `@`) to
    /// an operation this command or snapshot didn't build on. A command
    /// changed nothing and may be run again once the other change is
    /// published. A VFS snapshot that gave up after several attempts says
    /// whether the mount keeps its writes; if it does, the next snapshot
    /// records them.
    pub const WORKSPACE_MOVED_ON_SERVER: &str = "WORKSPACE_MOVED_ON_SERVER";
    /// `FAILED_PRECONDITION`: with the local stores, another jj process or
    /// mount published an operation while a VFS snapshot was being
    /// recorded, in every attempt. The mount keeps the writes, and the next
    /// snapshot records them.
    pub const VFS_HEAD_MOVED: &str = "VFS_HEAD_MOVED";
}

/// The `google.rpc.ErrorInfo.metadata` entry that says which kind of jj error
/// an `INVALID_ARGUMENT` is, when stock jj reports that kind in its own way.
/// Without it, the CLI reports the error as a user error (exit code 1).
pub mod error_kind {
    /// The metadata key.
    pub const KEY: &str = "errorKind";
    /// A CLI error that isn't one of clap's: stock jj prints it after
    /// "Error: " and exits with code 2.
    pub const CLI: &str = "CLI";
    /// A config error: stock jj prints it after "Config error: ", with a
    /// hint about the config docs, and exits with code 1.
    pub const CONFIG: &str = "CONFIG";
}

/// Environment variables a client may forward in `ResolveInvocation`, plus
/// [`PROMPT_ENVIRONMENT`] and any `GIT_*`. jj-daemon rejects every other key,
/// so a client must filter its environment to these.
pub const ALLOWED_ENVIRONMENT: &[&str] = &[
    "JJ_USER",
    "JJ_EMAIL",
    "JJ_TIMESTAMP",
    "JJ_OP_TIMESTAMP",
    "JJ_OP_HOSTNAME",
    "JJ_OP_USERNAME",
    "JJ_RANDOMNESS_SEED",
    "JJ_CONFIG",
    "JJ_EDITOR",
    "EDITOR",
    "VISUAL",
    "HOME",
    "XDG_CONFIG_HOME",
    "PATH",
    "SSH_AUTH_SOCK",
    "GPG_TTY",
    "GNUPGHOME",
    "NO_COLOR",
];

/// More environment variables a client may forward: those a passphrase
/// prompt (gpg's pinentry, started by a gpg-agent that gpg starts) needs to
/// reach the user's terminal (`TERM`), X11 or Wayland display, D-Bus session
/// and Qt platform. That is GnuPG's own list of session variables, plus
/// `XDG_RUNTIME_DIR`, where a Wayland display named without a path is found.
/// A client forwards them only to a jj-daemon that advertises
/// [`capability::ENVIRONMENT_PROMPT`]; `GPG_TTY` is not one of them and is
/// forwarded to every jj-daemon. jj-daemon's own work in VFS workspaces
/// never gets them.
pub const PROMPT_ENVIRONMENT: &[&str] = &[
    "TERM",
    "DISPLAY",
    "XAUTHORITY",
    "WAYLAND_DISPLAY",
    "XDG_SESSION_TYPE",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "QT_QPA_PLATFORM",
];

/// Whether a client may forward the environment variable `key`.
pub fn environment_key_allowed(key: &str) -> bool {
    ALLOWED_ENVIRONMENT.contains(&key)
        || PROMPT_ENVIRONMENT.contains(&key)
        || key.starts_with("GIT_")
}

/// The capability jj-daemon must advertise before a client forwards the
/// environment variable `key`, if any: an older jj-daemon rejects the key.
pub fn environment_key_capability(key: &str) -> Option<&'static str> {
    match key {
        "GNUPGHOME" => Some(capability::ENVIRONMENT_PROGRAMS),
        _ if PROMPT_ENVIRONMENT.contains(&key) => Some(capability::ENVIRONMENT_PROMPT),
        _ => None,
    }
}
