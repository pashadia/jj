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

use std::path::Path;

use jj_lib::file_util;

/// Replaces `path` with `contents` whole, through a temporary file beside
/// it and a rename, so that a reader or a crash never sees a partial file.
/// jj-lib's [`file_util::persist_temp_file`] syncs the file before the
/// rename; this also syncs its directory after it, which jj-lib leaves to
/// the caller, so that the rename survives a crash too (for the VFS state
/// file, so that a re-attach can tell whether jjfsd applied the pending
/// checkout it records). A failure to sync the directory is only a
/// warning, since the new file is visible by then.
pub(crate) fn write_durably(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    write_durably_with(path, contents, |dir| std::fs::File::open(dir)?.sync_all())
}

fn write_durably_with(
    path: &Path,
    contents: &[u8],
    sync_dir: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use std::io::Write as _;

    // A unique temporary file with the old file's permissions; `path` is
    // the symlink's target if it is one.
    let (mut temp, path) = file_util::new_temp_file_for_replacement(path)?;
    temp.write_all(contents)?;
    file_util::persist_temp_file(temp, &path)?;
    // The new file is visible now: a caller that took a failure here for a
    // failed write would undo work whose result is already there, for
    // example remove a workspace that is registered. A crash may still lose
    // the rename, as it would have without the sync.
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    if let Err(err) = sync_dir(dir) {
        eprintln!(
            "jj-daemon: warning: wrote {} but couldn't sync its directory: {err}",
            path.display()
        );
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
        super::write_durably(&path, b"first = 1\n").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first = 1\n");
        super::write_durably(&path, b"second = 2\n").unwrap();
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
        super::write_durably(&path, b"first = 1\n").unwrap();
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
        super::write_durably(&path, b"second = 2\n").unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    /// Once the rename made the new file visible, a failure to sync its
    /// directory doesn't fail the write: a caller that took it for a
    /// failure would undo work whose result is already there.
    #[test]
    fn test_write_durably_ignores_a_directory_sync_failure() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.toml");
        super::write_durably_with(&path, b"first = 1\n", |_| {
            Err(std::io::Error::other("injected directory sync failure"))
        })
        .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first = 1\n");
    }
}
