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

//! The fixture every test starts from, and its manifest: path, kind, mode,
//! size and SHA-256 of every entry. Tests compare what they see against the
//! manifest, never against a second copy of the fixture.
//!
//! It has regular files, an executable, two symlinks (one into another
//! directory), an empty file, nested directories, a 10 MiB file of seeded
//! pseudo-random bytes (generated, never committed to this repository) and a
//! directory of 1,000 entries.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

use sha2::Digest as _;
use sha2::Sha256;

/// Size of `big.bin`.
pub const BIG_SIZE: usize = 10 * 1024 * 1024;
/// SHA-256 of `big.bin`; pinned so a change to the generator shows.
pub const BIG_SHA256: &str = "7281e04a1e8c90e8de84546f5ce3012088698bdaee51e324a3e072106294cce9";
/// Entries in `many/`.
pub const MANY: usize = 1000;
/// The bookmark on the fixture commit.
pub const BOOKMARK: &str = "main";
/// The fixture commit's description.
pub const DESCRIPTION: &str = "fixture";

/// The Git submodules of [`crate::Stack::start_with_submodules`]'s fixture:
/// one below `docs/`, next to [`paths::GUIDE`], and one at the root.
pub const SUBMODULES: [&str; 2] = ["docs/sub", "module"];
/// The commit every submodule of [`SUBMODULES`] names. No repository has
/// it: a submodule's commit is never read.
pub const SUBMODULE_COMMIT: &str = "1111111111111111111111111111111111111111";

/// What a manifest entry is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    File,
    Symlink { target: String },
    Dir,
}

/// One entry of the manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub kind: Kind,
    /// Git's mode: 0o100644, 0o100755, 0o120000 or 0o040000.
    pub mode: u32,
    /// Bytes of content; for a symlink, of its target; 0 for a directory.
    pub size: u64,
    /// SHA-256 of the content (of the target for a symlink); empty for a
    /// directory.
    pub sha256: String,
}

impl Entry {
    pub fn executable(&self) -> bool {
        self.mode == 0o100755
    }
}

/// Fixture paths a test refers to by name.
pub mod paths {
    pub const README: &str = "README.md";
    pub const LIB: &str = "src/lib.rs";
    pub const GUIDE: &str = "docs/guide.md";
    pub const RUN: &str = "bin/run.sh";
    pub const EMPTY: &str = "empty.txt";
    pub const BIG: &str = "big.bin";
    pub const LINK: &str = "link-to-readme";
}

/// The fixture's content: path to (bytes, executable) for files, to the
/// target for symlinks.
enum Source {
    File(Vec<u8>, bool),
    Symlink(&'static str),
}

fn sources() -> BTreeMap<String, Source> {
    let file = |text: &str| Source::File(text.as_bytes().to_vec(), false);
    let mut sources = BTreeMap::from([
        (
            paths::README.to_owned(),
            file("hello from the acceptance fixture\n"),
        ),
        (
            paths::LIB.to_owned(),
            file("pub fn answer() -> u32 {\n    42\n}\n"),
        ),
        ("src/nested/deeper/deep.txt".to_owned(), file("deep\n")),
        (
            paths::RUN.to_owned(),
            Source::File(b"#!/bin/sh\necho run\n".to_vec(), true),
        ),
        (paths::GUIDE.to_owned(), file("guide\n")),
        (paths::EMPTY.to_owned(), file("")),
        (paths::LINK.to_owned(), Source::Symlink("README.md")),
        ("src/run-link".to_owned(), Source::Symlink("../bin/run.sh")),
        (paths::BIG.to_owned(), Source::File(big_content(), false)),
    ]);
    for i in 0..MANY {
        sources.insert(
            format!("many/entry-{i:04}.txt"),
            file(&format!("entry {i}\n")),
        );
    }
    sources
}

/// The 10 MiB file: splitmix64 from a fixed seed, little-endian.
pub fn big_content() -> Vec<u8> {
    let mut state: u64 = 0x6a6a_6163_6365_7074;
    let mut bytes = Vec::with_capacity(BIG_SIZE);
    while bytes.len() < BIG_SIZE {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        bytes.extend_from_slice(&z.to_le_bytes());
    }
    bytes.truncate(BIG_SIZE);
    bytes
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// Lower-case hex of `bytes`.
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        write!(out, "{byte:02x}").unwrap();
        out
    })
}

/// Every path of the fixture, directories included, to its entry.
pub fn manifest() -> BTreeMap<String, Entry> {
    let mut manifest = BTreeMap::new();
    for (path, source) in sources() {
        let entry = match source {
            Source::File(bytes, executable) => Entry {
                kind: Kind::File,
                mode: if executable { 0o100755 } else { 0o100644 },
                size: bytes.len() as u64,
                sha256: sha256_hex(&bytes),
            },
            Source::Symlink(target) => Entry {
                kind: Kind::Symlink {
                    target: target.to_owned(),
                },
                mode: 0o120000,
                size: target.len() as u64,
                sha256: sha256_hex(target.as_bytes()),
            },
        };
        let mut parent = Path::new(&path).parent();
        while let Some(dir) = parent.filter(|dir| !dir.as_os_str().is_empty()) {
            manifest.insert(
                dir.to_str().unwrap().to_owned(),
                Entry {
                    kind: Kind::Dir,
                    mode: 0o040000,
                    size: 0,
                    sha256: String::new(),
                },
            );
            parent = dir.parent();
        }
        manifest.insert(path, entry);
    }
    manifest
}

/// Writes the fixture's files and symlinks under `root`.
pub fn write(root: &Path) {
    for (path, source) in sources() {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        match source {
            Source::File(bytes, executable) => {
                std::fs::write(&path, bytes).unwrap();
                let mode = if executable { 0o755 } else { 0o644 };
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            }
            Source::Symlink(target) => std::os::unix::fs::symlink(target, &path).unwrap(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_big_file_is_stable() {
        let big = big_content();
        assert_eq!(big.len(), BIG_SIZE);
        assert_eq!(sha256_hex(&big), BIG_SHA256);
    }

    #[test]
    fn test_manifest_shape() {
        let manifest = manifest();
        let in_many = manifest
            .keys()
            .filter(|path| path.starts_with("many/"))
            .count();
        assert_eq!(in_many, MANY);
        assert_eq!(manifest["src/nested"].kind, Kind::Dir);
        assert!(manifest[paths::RUN].executable());
        assert_eq!(manifest[paths::EMPTY].size, 0);
        assert_eq!(manifest[paths::BIG].sha256, BIG_SHA256);
    }
}
