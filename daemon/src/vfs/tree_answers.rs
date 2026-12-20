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

//! Finished `ReadTree` answers of jj-server trees, so that a directory
//! listed again needs no tree read, size call or symlink read. jj-lib's own
//! tree cache holds 1,000 trees, fewer than a build lists.
//!
//! An answer depends only on the tree: its entries are checked against the
//! tree id, and the directory's path is not in them. Only complete answers
//! are kept (every file with a size, every symlink with its target), bounded
//! by their encoded bytes, least recently used first out. They are lost when
//! jj-daemon stops.
//!
//! A file size in an answer is jj-server's listed size. When a length learned
//! from content contradicts a listed size, every answer is dropped
//! ([`TreeAnswers::clear`]): rare, and it leaves no answer with the wrong
//! size behind, whatever the size cache keeps.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;

use clru::CLruCache;
use clru::CLruCacheConfig;
use clru::WeightScale;
use jj_lib::backend::TreeId;
use jjfsd_proto::v1alpha;
use prost::Message as _;

/// How many bytes of answers, as encoded in `ReadTreeResponse`, jj-daemon
/// keeps. A budget of payload, not of memory: the decoded entries, their
/// keys and the cache's bookkeeping take roughly three times as much
/// (an estimate, not measured).
const MAX_BYTES: usize = 64 << 20;

/// An answer's key: the content cache's namespace of the store's backing
/// repository, and the tree id.
pub(crate) type Key = (String, TreeId);

struct Answer {
    entries: Arc<Vec<v1alpha::TreeEntry>>,
    /// The entries' encoded length, at least 1, so that empty answers count.
    bytes: usize,
}

/// Weighs an answer by its encoded bytes.
struct ByBytes;

impl WeightScale<Key, Answer> for ByBytes {
    fn weight(&self, _key: &Key, answer: &Answer) -> usize {
        answer.bytes
    }
}

/// `ReadTree` answers by tree, bounded by bytes.
pub(crate) struct TreeAnswers {
    inner: Mutex<Inner>,
    max_bytes: usize,
}

struct Inner {
    answers: CLruCache<Key, Answer, std::collections::hash_map::RandomState, ByBytes>,
    /// Grows with each [`TreeAnswers::clear`]: an answer made before a
    /// clear is not kept after it.
    generation: u64,
}

impl Default for TreeAnswers {
    fn default() -> Self {
        Self::with_max_bytes(MAX_BYTES)
    }
}

impl TreeAnswers {
    /// A cache of answers of fewer than `max_bytes` encoded bytes in all.
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Self {
        let capacity = NonZeroUsize::new(max_bytes).expect("a capacity above 0");
        Self {
            inner: Mutex::new(Inner {
                answers: CLruCache::with_config(CLruCacheConfig::new(capacity).with_scale(ByBytes)),
                generation: 0,
            }),
            max_bytes,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("tree answers lock")
    }

    /// The answer of `key`, if kept.
    pub(crate) fn get(&self, key: &Key) -> Option<Arc<Vec<v1alpha::TreeEntry>>> {
        self.lock()
            .answers
            .get(key)
            .map(|answer| answer.entries.clone())
    }

    /// The generation to pass to [`Self::insert`] for an answer made from
    /// now on.
    pub(crate) fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// Drops every answer, and those being made: their generation is past.
    pub(crate) fn clear(&self) {
        let mut inner = self.lock();
        inner.generation += 1;
        inner.answers.clear();
    }

    /// Keeps `entries` as the answer of `key` if they are complete, fit, and
    /// were made in `generation` (no [`Self::clear`] since). Returns how many
    /// answers went to make room.
    pub(crate) fn insert(
        &self,
        key: Key,
        entries: &[v1alpha::TreeEntry],
        generation: u64,
    ) -> usize {
        let bytes = encoded_len(entries).max(1);
        // clru refuses an answer of the whole capacity or more: refuse it
        // before copying it.
        if bytes >= self.max_bytes || !is_complete(entries) {
            return 0;
        }
        let answer = Answer {
            bytes,
            entries: Arc::new(entries.to_vec()),
        };
        let mut inner = self.lock();
        if inner.generation != generation {
            return 0;
        }
        let answers = &mut inner.answers;
        let before = answers.len() + usize::from(!answers.contains(&key));
        match answers.put_with_weight(key, answer) {
            Ok(_) => before - answers.len(),
            Err(_) => 0,
        }
    }
}

/// The length of `entries` in an encoded `ReadTreeResponse`, with each
/// entry's field tag and length.
fn encoded_len(entries: &[v1alpha::TreeEntry]) -> usize {
    entries
        .iter()
        .map(|entry| {
            let len = entry.encoded_len();
            1 + prost::encoding::encoded_len_varint(len as u64) + len
        })
        .sum()
}

/// Whether `entries` answer everything jjfsd would otherwise ask for: every
/// file has a size, every symlink its target.
fn is_complete(entries: &[v1alpha::TreeEntry]) -> bool {
    entries.iter().all(|entry| match &entry.kind {
        Some(v1alpha::tree_entry::Kind::File(file)) => file.size.is_some(),
        Some(v1alpha::tree_entry::Kind::Symlink(symlink)) => symlink.target.is_some(),
        _ => true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(name: &str, size: Option<u64>) -> v1alpha::TreeEntry {
        v1alpha::TreeEntry {
            name: name.to_owned(),
            kind: Some(v1alpha::tree_entry::Kind::File(v1alpha::FileEntry {
                file_id: vec![1; 20],
                executable: false,
                size,
            })),
        }
    }

    fn files(count: usize) -> Vec<v1alpha::TreeEntry> {
        (0..count)
            .map(|i| file(&format!("f{i}"), Some(1)))
            .collect()
    }

    fn key(namespace: &str, n: u8) -> Key {
        (namespace.to_owned(), TreeId::new(vec![n; 20]))
    }

    /// With room for two answers, the least recently used one goes.
    #[test]
    fn test_the_byte_bound_evicts_the_least_recently_used() {
        let entries = files(1);
        // clru counts each answer's slot too.
        let answers = TreeAnswers::with_max_bytes(2 * (encoded_len(&entries) + 1) + 1);
        assert_eq!(answers.insert(key("ns", 1), &entries, 0), 0);
        assert_eq!(answers.insert(key("ns", 2), &entries, 0), 0);
        assert!(answers.get(&key("ns", 1)).is_some());
        assert_eq!(answers.insert(key("ns", 3), &entries, 0), 1);
        assert!(answers.get(&key("ns", 2)).is_none());
        assert!(answers.get(&key("ns", 1)).is_some());
        assert!(answers.get(&key("ns", 3)).is_some());
    }

    /// Answers are weighed by their bytes: a large one pushes out as many
    /// small ones as it needs.
    #[test]
    fn test_a_large_answer_evicts_by_bytes() {
        let (small, large) = (files(1), files(10));
        let answers = TreeAnswers::with_max_bytes(encoded_len(&large) + encoded_len(&small) + 3);
        answers.insert(key("ns", 1), &small, 0);
        answers.insert(key("ns", 2), &small, 0);
        assert_eq!(answers.insert(key("ns", 3), &large, 0), 1);
        assert!(answers.get(&key("ns", 1)).is_none());
        assert!(answers.get(&key("ns", 2)).is_some());
        // An answer as large as the whole cache is not kept, and evicts
        // nothing.
        assert_eq!(answers.insert(key("ns", 4), &files(20), 0), 0);
        assert!(answers.get(&key("ns", 4)).is_none());
        assert!(answers.get(&key("ns", 3)).is_some());
    }

    /// The same tree id in two namespaces names two answers.
    #[test]
    fn test_namespaces_do_not_share_answers() {
        let answers = TreeAnswers::default();
        answers.insert(key("one", 1), &files(1), 0);
        assert!(answers.get(&key("two", 1)).is_none());
        assert_eq!(answers.get(&key("one", 1)).unwrap().len(), 1);
    }

    /// An answer with a file whose size is unknown is not kept.
    #[test]
    fn test_an_incomplete_answer_is_not_kept() {
        let answers = TreeAnswers::default();
        answers.insert(key("ns", 1), &[file("a", Some(1)), file("b", None)], 0);
        assert!(answers.get(&key("ns", 1)).is_none());
    }

    /// A clear drops every answer, and one made before it is not kept after
    /// it.
    #[test]
    fn test_an_answer_made_before_a_clear_is_not_kept() {
        let answers = TreeAnswers::default();
        let before = answers.generation();
        answers.insert(key("ns", 1), &files(1), before);
        answers.clear();
        assert!(answers.get(&key("ns", 1)).is_none());
        answers.insert(key("ns", 2), &files(1), before);
        assert!(answers.get(&key("ns", 2)).is_none());
        answers.insert(key("ns", 2), &files(1), answers.generation());
        assert!(answers.get(&key("ns", 2)).is_some());
    }
}
