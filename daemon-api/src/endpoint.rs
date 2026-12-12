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

//! jj-daemon's owner-only Unix socket.
//!
//! One jj-daemon per user listens on one socket for all the workspaces it
//! serves. Each workspace's `.jj/daemon.sock` is a symlink to it. Both sides
//! use this module so they apply the same path rule and the same trust
//! checks: the socket's directory belongs to the user and has mode 0700, and
//! each side checks the peer's UID ([`check_peer`], [`connect_checked`]).

use std::ffi::OsStr;
use std::fs;
use std::io;
use std::os::unix::fs::DirBuilderExt as _;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::path::PathBuf;

/// File name of the socket in its directory.
pub const SOCKET_FILE_NAME: &str = "daemon.sock";

/// The effective UID of this process.
pub fn euid() -> u32 {
    rustix::process::geteuid().as_raw()
}

/// Where this user's jj-daemon listens: `$XDG_RUNTIME_DIR/jj-daemon/daemon.sock`,
/// or `/tmp/jj-daemon-<uid>/daemon.sock` without `XDG_RUNTIME_DIR`.
///
/// jj-daemon (or the service manager that starts it) creates the socket
/// there, and a new workspace's `.jj/daemon.sock` links to it. The CLI never
/// uses this path directly; it follows the workspace's link.
pub fn default_socket_path() -> PathBuf {
    socket_path(std::env::var_os("XDG_RUNTIME_DIR").as_deref(), euid())
}

/// [`default_socket_path`] for the given `XDG_RUNTIME_DIR` and UID. An empty
/// `XDG_RUNTIME_DIR` counts as unset.
pub fn socket_path(xdg_runtime_dir: Option<&OsStr>, uid: u32) -> PathBuf {
    let dir = match xdg_runtime_dir {
        Some(runtime_dir) if !runtime_dir.is_empty() => Path::new(runtime_dir).join("jj-daemon"),
        _ => PathBuf::from(format!("/tmp/jj-daemon-{uid}")),
    };
    dir.join(SOCKET_FILE_NAME)
}

/// Checks that the peer of a connected socket runs as this process's
/// effective UID: the one check both sides make on every connection, so
/// that neither talks to another user's process, whoever created the
/// socket.
///
/// # Errors
///
/// `PermissionDenied` naming the peer's UID (the message speaks of
/// jj-daemon, as only clients show it), or an error reading the peer's
/// credentials.
pub fn check_peer(stream: &tokio::net::UnixStream) -> io::Result<()> {
    let peer_uid = stream.peer_cred()?.uid();
    if peer_uid != euid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("jj-daemon runs as another user (UID {peer_uid})"),
        ));
    }
    Ok(())
}

/// Client side: connects to `socket` and [`check_peer`]s the other end.
///
/// # Errors
///
/// The connection fails, or [`check_peer`] fails.
pub async fn connect_checked(socket: &Path) -> io::Result<tokio::net::UnixStream> {
    let stream = tokio::net::UnixStream::connect(socket).await?;
    check_peer(&stream)?;
    Ok(stream)
}

/// Checks that `dir` is a directory (not a symlink to one), owned by this
/// process's effective UID, and not accessible to group or others.
///
/// A directory that another local user created first fails this check, so
/// neither side talks through an endpoint that someone else controls.
///
/// # Errors
///
/// `NotFound` if `dir` doesn't exist, `PermissionDenied` naming the violated
/// property, or another I/O error.
pub fn verify_private_dir(dir: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(dir)?;
    let deny = |what: &str| {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{}: {what}", dir.display()),
        ))
    };
    if !metadata.file_type().is_dir() {
        return deny("not a directory (symlinks are refused)");
    }
    if metadata.uid() != euid() {
        return deny("owned by another user");
    }
    if metadata.mode() & 0o077 != 0 {
        return deny("accessible to group or others (expected mode 0700)");
    }
    Ok(())
}

/// jj-daemon side: takes an exclusive lock on `<socket>.lock`, next to the
/// socket (creating the socket's directory as [`prepare`] does), for as
/// long as the returned file lives. Only the jj-daemon holding it may
/// replace or remove the socket: without it, a second jj-daemon with
/// another transaction ledger would take over a running one's socket.
///
/// # Errors
///
/// Another jj-daemon holds the lock (`ResourceBusy`), I/O errors, or a
/// directory that fails [`verify_private_dir`].
pub fn lock(socket: &Path) -> io::Result<fs::File> {
    create_private_dir(socket)?;
    let mut name = socket.file_name().unwrap_or_default().to_owned();
    name.push(".lock");
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(socket.with_file_name(name))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            format!(
                "Another jj-daemon is serving on {}; stop it before starting this one, or give \
                 this one another --socket",
                socket.display()
            ),
        )),
        Err(fs::TryLockError::Error(err)) => Err(err),
    }
}

/// Creates the socket's directory with mode 0700, or checks an existing one
/// with [`verify_private_dir`].
fn create_private_dir(socket: &Path) -> io::Result<()> {
    if let Some(dir) = socket.parent() {
        if let Some(parent) = dir.parent() {
            fs::create_dir_all(parent)?;
        }
        match fs::DirBuilder::new().mode(0o700).create(dir) {
            Err(err) if err.kind() != io::ErrorKind::AlreadyExists => return Err(err),
            _ => {}
        }
        verify_private_dir(dir)?;
    }
    Ok(())
}

/// jj-daemon side: creates the socket's directory with mode 0700 (or checks
/// an existing one with [`verify_private_dir`]) and removes a stale socket,
/// so that binding to `socket` succeeds. Call with the [`lock`] held.
///
/// # Errors
///
/// I/O errors, or a directory that fails [`verify_private_dir`].
pub fn prepare(socket: &Path) -> io::Result<()> {
    create_private_dir(socket)?;
    match fs::remove_file(socket) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    #[test]
    fn test_socket_path() {
        assert_eq!(
            socket_path(Some(OsStr::new("/run/user/1000")), 1000),
            Path::new("/run/user/1000/jj-daemon/daemon.sock")
        );
        assert_eq!(
            socket_path(None, 1000),
            Path::new("/tmp/jj-daemon-1000/daemon.sock")
        );
        assert_eq!(
            socket_path(Some(OsStr::new("")), 1000),
            Path::new("/tmp/jj-daemon-1000/daemon.sock")
        );
    }

    #[test]
    fn test_prepare_creates_private_dir() {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket = temp_dir.path().join("run/jj-daemon/daemon.sock");
        prepare(&socket).unwrap();
        let mode = fs::metadata(socket.parent().unwrap()).unwrap().mode();
        assert_eq!(mode & 0o777, 0o700);
    }

    #[test]
    fn test_prepare_removes_stale_socket() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("jj-daemon");
        let socket = dir.join(SOCKET_FILE_NAME);
        prepare(&socket).unwrap();
        fs::write(&socket, "").unwrap();
        prepare(&socket).unwrap();
        assert!(!socket.exists());
    }

    #[test]
    fn test_verify_private_dir_refuses_open_mode() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("jj-daemon");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        let err = verify_private_dir(&dir).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        // prepare() doesn't fix someone else's mistake either.
        let err = prepare(&dir.join(SOCKET_FILE_NAME)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn test_verify_private_dir_refuses_symlink() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().join("real");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        let link = temp_dir.path().join("jj-daemon");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        verify_private_dir(&dir).unwrap();
        let err = verify_private_dir(&link).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    }

    #[tokio::test]
    async fn test_connect_checked_accepts_this_user() {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket = temp_dir.path().join(SOCKET_FILE_NAME);
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let stream = connect_checked(&socket).await.unwrap();
        let (accepted, _) = listener.accept().await.unwrap();
        // Both ends run as this user.
        check_peer(&stream).unwrap();
        check_peer(&accepted).unwrap();
    }

    #[tokio::test]
    async fn test_connect_checked_without_a_listener() {
        let temp_dir = tempfile::tempdir().unwrap();
        let err = connect_checked(&temp_dir.path().join(SOCKET_FILE_NAME))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn test_verify_private_dir_missing() {
        let temp_dir = tempfile::tempdir().unwrap();
        let err = verify_private_dir(&temp_dir.path().join("missing")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }
}
