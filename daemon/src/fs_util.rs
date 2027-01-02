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

//! File system helpers.

use std::fs::File;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::path::PathBuf;

use jj_lib::file_util;

/// What a failure to sync the directory after the rename in
/// [`write_durably`] means. The new file is visible either way.
#[derive(Clone, Copy, Debug)]
pub(crate) enum DirSync {
    /// Only a warning: a caller that took it for a failed write would undo
    /// work whose result is already there, for example remove a workspace
    /// that is registered.
    Warn,
    /// The write's error, for a caller that must not go on before the
    /// rename survives a crash. It must not take the error for the old file
    /// still being there.
    Required,
}

/// Replaces `path` with `contents` whole, through a temporary file beside
/// it and a rename, so that a reader or a crash never sees a partial file.
/// jj-lib's [`file_util::persist_temp_file`] syncs the file before the
/// rename; this also syncs its directory after it, which jj-lib leaves to
/// the caller, so that the rename survives a crash too (for the VFS state
/// file, so that a re-attach can tell whether jjfsd applied the pending
/// checkout it records). `dir_sync` says what a failure of that sync means.
pub(crate) fn write_durably(
    path: &Path,
    contents: &[u8],
    dir_sync: DirSync,
) -> Result<(), WriteError> {
    use std::io::Write as _;

    // A unique temporary file with the old file's permissions; `path` is
    // the symlink's target if it is one.
    let (mut temp, path) = file_util::new_temp_file_for_replacement(path)?;
    temp.write_all(contents)?;
    file_util::persist_temp_file(temp, &path)?;
    // The new file is visible now. A crash may still lose the rename, as
    // it would have without the sync.
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    match (sync_dir(dir), dir_sync) {
        (Ok(()), _) => Ok(()),
        (Err(source), DirSync::Required) => Err(WriteError::DirNotSynced(DirNotSynced {
            path: path.clone(),
            source,
        })),
        (Err(err), DirSync::Warn) => {
            eprintln!(
                "jj-daemon: warning: wrote {} but couldn't sync its directory: {err}",
                path.display()
            );
            Ok(())
        }
    }
}

/// Why [`write_durably`] failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum WriteError {
    /// The file wasn't replaced.
    #[error(transparent)]
    Write(#[from] std::io::Error),
    /// With [`DirSync::Required`]: the file was replaced, but the rename
    /// may not survive a crash.
    #[error(transparent)]
    DirNotSynced(DirNotSynced),
}

impl From<WriteError> for std::io::Error {
    fn from(err: WriteError) -> Self {
        match err {
            WriteError::Write(err) => err,
            WriteError::DirNotSynced(err) => Self::new(err.source.kind(), err),
        }
    }
}

/// The file at `path` was written, but its directory couldn't be synced.
#[derive(Debug, thiserror::Error)]
#[error("Wrote {} but couldn't sync its directory", path.display())]
pub(crate) struct DirNotSynced {
    pub(crate) path: PathBuf,
    #[source]
    pub(crate) source: std::io::Error,
}

pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    sync_file(SyncKind::Directory, dir, &File::open(dir)?)
}

/// `err`, with `path` in its message and its kind kept.
fn named(path: &Path, err: std::io::Error) -> std::io::Error {
    std::io::Error::new(err.kind(), format!("{}: {err}", path.display()))
}

/// Open handles on the filesystems that hold some paths, one per
/// filesystem, to sync them later. Opened once, before the writes they are
/// to sync, and kept: syncfs(2) reports every write-back error since the
/// handle was opened, even one another caller saw first, and none from
/// before. If they can't be opened, a sync opens them, and keeps them once
/// it can; only a sync needs them.
pub(crate) struct Filesystems {
    paths: Vec<PathBuf>,
    /// The handles, or None while they couldn't be opened. Locked only by
    /// [`Self::sync`], on its blocking thread, which it serializes.
    handles: std::sync::Mutex<Option<Vec<(PathBuf, File)>>>,
}

impl Filesystems {
    /// Opens the filesystems that hold `paths`. A failure is left for
    /// [`Self::sync`], which tries again.
    pub(crate) fn open(paths: &[PathBuf]) -> Self {
        Self {
            paths: paths.to_vec(),
            handles: std::sync::Mutex::new(open_filesystems(paths).ok()),
        }
    }

    /// Writes out their dirty data, and waits for it where the platform can
    /// (see [`sync_filesystem`]), first opening them if that failed so far.
    /// Blocking, with no deadline: the system calls can't be interrupted.
    /// The error names the path.
    pub(crate) fn sync(&self) -> std::io::Result<()> {
        let mut handles = self
            .handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if handles.is_none() {
            *handles = Some(open_filesystems(&self.paths)?);
        }
        for (path, file) in handles.iter().flatten() {
            sync_file(SyncKind::Filesystem, path, file).map_err(|err| named(path, err))?;
        }
        Ok(())
    }
}

/// A handle on each filesystem that holds `paths`, with its path. The
/// error names the path.
fn open_filesystems(paths: &[PathBuf]) -> std::io::Result<Vec<(PathBuf, File)>> {
    let mut filesystems: Vec<(PathBuf, File)> = Vec::new();
    let mut devices = Vec::new();
    for path in paths {
        #[cfg(test)]
        run_sync_hooks(SyncKind::Open, path).map_err(|err| named(path, err))?;
        let file = File::open(path).map_err(|err| named(path, err))?;
        let device = file.metadata().map_err(|err| named(path, err))?.dev();
        if !devices.contains(&device) {
            devices.push(device);
            filesystems.push((path.clone(), file));
        }
    }
    Ok(filesystems)
}

/// Syncs `file`, at `path`, as `kind` says. `EINVAL` or `ENOTSUP` means
/// the sync wasn't made: the filesystem doesn't support it there (some
/// network filesystems answer a directory sync so), or, rarely, another
/// fault that jj-daemon can't tell apart. Either way it gets a warning, not
/// an error, and the caller goes on without the guarantee: failing would
/// stop every snapshot on such a filesystem for good. Other errors, `EIO`
/// among them, stay errors.
fn sync_file(kind: SyncKind, path: &Path, file: &File) -> std::io::Result<()> {
    match sync_file_once(kind, path, file) {
        Err(err) if can_not_sync(&err) => {
            eprintln!(
                "jj-daemon: warning: the filesystem of {} can't be synced: {err}",
                path.display()
            );
            Ok(())
        }
        result => result,
    }
}

/// The system call behind [`sync_file`], without its error tolerance.
fn sync_file_once(kind: SyncKind, path: &Path, file: &File) -> std::io::Result<()> {
    #[cfg(test)]
    run_sync_hooks(kind, path)?;
    #[cfg(not(test))]
    let _ = path;
    match kind {
        SyncKind::Filesystem => sync_filesystem(file),
        SyncKind::Directory => file.sync_all(),
        #[cfg(test)]
        SyncKind::Open => Ok(()),
    }
}

fn can_not_sync(err: &std::io::Error) -> bool {
    use rustix::io::Errno;
    let errno = Errno::from_io_error(err);
    // `OPNOTSUPP` is `NOTSUP` on Linux, another code elsewhere.
    matches!(errno, Some(Errno::INVAL | Errno::NOTSUP)) || errno == Some(Errno::OPNOTSUPP)
}

/// Writes out the dirty data of the filesystem that holds `file`. On Linux
/// with syncfs(2), which waits for it and reports a write-back error (since
/// Linux 5.8). Elsewhere with sync(2), which is best effort: it need not
/// wait, and doesn't flush the drive's cache (that would be `F_FULLFSYNC`
/// on every file and directory written, which jj-daemon can't list). jjfsd
/// runs on Linux only, so only tests reach the best-effort path.
fn sync_filesystem(file: &File) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    rustix::fs::syncfs(file)?;
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        rustix::fs::sync();
    }
    Ok(())
}

/// What is synced, or opened to sync later (a test hook's argument).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SyncKind {
    /// A filesystem ([`Filesystems::sync`]).
    Filesystem,
    /// A directory ([`sync_dir`]).
    Directory,
    /// A path opened to sync its filesystem later ([`Filesystems::open`]).
    #[cfg(test)]
    Open,
}

#[cfg(test)]
type SyncHook = Box<dyn FnMut(SyncKind, &Path) -> std::io::Result<()> + Send>;

/// Hooks by id, with their directory, canonical. For tests.
#[cfg(test)]
static SYNC_HOOKS: std::sync::Mutex<Vec<(u64, PathBuf, SyncHook)>> =
    std::sync::Mutex::new(Vec::new());

/// Calls `hook` before each sync of a path in `dir`, with the path; an
/// error it returns is the sync's, which is then not made. Until the guard
/// is dropped.
#[cfg(test)]
pub(crate) fn on_sync(
    dir: &Path,
    hook: impl FnMut(SyncKind, &Path) -> std::io::Result<()> + Send + 'static,
) -> SyncHookGuard {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = dunce::canonicalize(dir).unwrap();
    SYNC_HOOKS.lock().unwrap().push((id, dir, Box::new(hook)));
    SyncHookGuard(id)
}

/// Removes its [`on_sync`] hook when dropped.
#[cfg(test)]
#[must_use]
pub(crate) struct SyncHookGuard(u64);

#[cfg(test)]
impl Drop for SyncHookGuard {
    fn drop(&mut self) {
        SYNC_HOOKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|(id, _, _)| *id != self.0);
    }
}

#[cfg(test)]
fn run_sync_hooks(kind: SyncKind, path: &Path) -> std::io::Result<()> {
    let path = dunce::canonicalize(path).unwrap_or_else(|_| path.to_owned());
    let mut hooks = SYNC_HOOKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (_, dir, hook) in hooks.iter_mut() {
        if path.starts_with(dir) {
            hook(kind, &path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    /// [`super::write_durably`] replaces the file whole and leaves no temporary
    /// file behind.
    #[test]
    fn test_write_durably_replaces_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.toml");
        super::write_durably(&path, b"first = 1\n", super::DirSync::Warn).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first = 1\n");
        super::write_durably(&path, b"second = 2\n", super::DirSync::Warn).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"second = 2\n");
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["state.toml"]);
    }

    /// A file left behind by an interrupted write, or being written by
    /// another writer, doesn't get in the way: each write has a temporary
    /// file of its own.
    #[test]
    fn test_write_durably_with_a_stale_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.toml");
        std::fs::create_dir(dir.path().join("state.toml.tmp")).unwrap();
        super::write_durably(&path, b"first = 1\n", super::DirSync::Warn).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first = 1\n");
    }

    /// The new file keeps the permissions of the file it replaces.
    #[cfg(unix)]
    #[test]
    fn test_write_durably_keeps_the_permissions() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.toml");
        std::fs::write(&path, b"first = 1\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        super::write_durably(&path, b"second = 2\n", super::DirSync::Warn).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    /// Once the rename made the new file visible, a failure to sync its
    /// directory is only a warning with [`super::DirSync::Warn`], and the
    /// error with [`super::DirSync::Required`]; the new file is in place
    /// either way.
    #[test]
    fn test_write_durably_on_a_directory_sync_failure() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.toml");
        let _hook = super::on_sync(dir.path(), |_, _| {
            Err(std::io::Error::other("injected directory sync failure"))
        });
        super::write_durably(&path, b"first = 1\n", super::DirSync::Warn).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first = 1\n");
        super::write_durably(&path, b"second = 2\n", super::DirSync::Required).unwrap_err();
        assert_eq!(std::fs::read(&path).unwrap(), b"second = 2\n");
    }

    /// An `O_PATH` descriptor on `dir`, which allows no I/O: the kernel
    /// answers a sync on it with `EBADF`.
    #[cfg(target_os = "linux")]
    fn path_only(dir: &std::path::Path) -> std::fs::File {
        let fd = rustix::fs::open(
            dir,
            rustix::fs::OFlags::PATH | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .unwrap();
        std::fs::File::from(fd)
    }

    #[cfg(target_os = "linux")]
    fn assert_bad_fd(err: std::io::Error) {
        let bad_fd = std::io::Error::from_raw_os_error(rustix::io::Errno::BADF.raw_os_error());
        assert!(err.to_string().contains(&bad_fd.to_string()), "{err}");
    }

    /// Both syncs are real system calls on the descriptor (`EBADF` on an
    /// `O_PATH` one; without the call, the sync would succeed), made by the
    /// code that production calls. This can't tell `syncfs` from another
    /// sync, nor that the data reached the disk.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_syncs_make_the_system_call() {
        let dir = tempfile::tempdir().unwrap();
        let filesystems = super::Filesystems {
            paths: Vec::new(),
            handles: std::sync::Mutex::new(Some(vec![(
                dir.path().to_owned(),
                path_only(dir.path()),
            )])),
        };
        assert_bad_fd(filesystems.sync().unwrap_err());
        assert_bad_fd(
            super::sync_file(
                super::SyncKind::Directory,
                dir.path(),
                &path_only(dir.path()),
            )
            .unwrap_err(),
        );
    }

    /// A filesystem that can't sync (`EINVAL`, `ENOTSUP`) gets a warning;
    /// `EIO` stays an error, and with [`super::DirSync::Required`] the error
    /// says the file was written.
    #[test]
    fn test_a_filesystem_that_cannot_sync_gets_a_warning() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.toml");
        let errno = std::sync::Arc::new(std::sync::Mutex::new(rustix::io::Errno::INVAL));
        let _hook = super::on_sync(dir.path(), {
            let errno = errno.clone();
            move |kind, _| match kind {
                super::SyncKind::Open => Ok(()),
                _ => Err(std::io::Error::from_raw_os_error(
                    errno.lock().unwrap().raw_os_error(),
                )),
            }
        });
        let filesystems = super::Filesystems::open(&[dir.path().to_owned()]);
        for unsupported in [rustix::io::Errno::INVAL, rustix::io::Errno::NOTSUP] {
            *errno.lock().unwrap() = unsupported;
            super::write_durably(&path, b"first = 1\n", super::DirSync::Required).unwrap();
            filesystems.sync().unwrap();
        }
        *errno.lock().unwrap() = rustix::io::Errno::IO;
        let err =
            super::write_durably(&path, b"second = 2\n", super::DirSync::Required).unwrap_err();
        assert!(matches!(err, super::WriteError::DirNotSynced(_)), "{err:?}");
        let err = filesystems.sync().unwrap_err();
        assert!(
            err.to_string().contains(&dir.path().display().to_string()),
            "{err}"
        );
    }

    /// Paths on one filesystem are synced once. A path that can't be opened
    /// fails the sync, not the open, with an error that names it.
    #[test]
    fn test_sync_filesystems_syncs_each_filesystem_once() {
        let dir = tempfile::tempdir().unwrap();
        let paths = [dir.path().join("a"), dir.path().join("b")];
        for path in &paths {
            std::fs::create_dir(path).unwrap();
        }
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let _hook = super::on_sync(dir.path(), {
            let calls = calls.clone();
            move |kind, _| {
                if kind == super::SyncKind::Filesystem {
                    calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                Ok(())
            }
        });
        super::Filesystems::open(&paths).sync().unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let missing = super::Filesystems::open(&[dir.path().join("missing")]);
        let err = missing.sync().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        assert!(err.to_string().contains("missing"), "{err}");
    }
}
