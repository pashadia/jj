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

//! File sizes jj-daemon knows without reading the files, for `StatFile` and
//! `ReadTree`. Ids are content hashes, so an id's size never changes; the
//! cache only has to stay bounded.
//!
//! A length learned from a file's content wins over a size a tree listing
//! gave for it: jj-server sends listed sizes unchecked, and jjfsd ends a read
//! at the size it was given.

use std::num::NonZeroUsize;
use std::sync::Mutex;

use clru::CLruCache;
use jj_lib::backend::FileId;
use jj_lib::backend::TreeId;
use jj_lib::object_id::ObjectId as _;

/// How many listed file sizes jj-daemon keeps: about 100 bytes each.
const SIZE_CAPACITY: usize = 1 << 18;

/// How many learned file lengths jj-daemon keeps: they come from file reads,
/// far fewer than the sizes listings give.
const LEARNED_CAPACITY: usize = 1 << 16;

/// How many trees jj-daemon remembers having had the sizes of.
const TREE_CAPACITY: usize = 1 << 15;

/// File sizes by file id, and the trees whose sizes were recorded, all least
/// recently used first out.
pub(crate) struct SizeCache {
    inner: Mutex<Inner>,
}

struct Inner {
    /// Lengths learned from file content: a read, a download or an upload.
    /// By the id's bytes, so that a list of ids is looked up without
    /// building ids ([`SizeCache::learned_lengths`]).
    learned: CLruCache<Vec<u8>, u64>,
    /// Sizes from tree listings. Kept apart from `learned`, so that a
    /// listing can neither replace a learned length nor push it out.
    listed: CLruCache<FileId, u64>,
    /// Trees whose sizes were recorded with [`SizeCache::insert_tree_sizes`],
    /// with how many sizes there were: a tree with fewer of them cached lost
    /// some to eviction, while files without a size have none to ask for.
    trees: CLruCache<TreeId, usize>,
}

impl Default for SizeCache {
    fn default() -> Self {
        Self::with_capacity(LEARNED_CAPACITY, SIZE_CAPACITY, TREE_CAPACITY)
    }
}

impl SizeCache {
    /// A cache of at most `learned` learned lengths, `listed` listed sizes
    /// and `trees` trees.
    pub(crate) fn with_capacity(learned: usize, listed: usize, trees: usize) -> Self {
        let capacity = |n: usize| NonZeroUsize::new(n).expect("a capacity above 0");
        Self {
            inner: Mutex::new(Inner {
                learned: CLruCache::new(capacity(learned)),
                listed: CLruCache::new(capacity(listed)),
                trees: CLruCache::new(capacity(trees)),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("size cache lock")
    }

    /// The size of `id`, if known: the learned length if there is one.
    pub(crate) fn get(&self, id: &FileId) -> Option<u64> {
        let mut inner = self.lock();
        match inner.learned.get(id.as_bytes()) {
            Some(size) => Some(*size),
            None => inner.listed.get(id).copied(),
        }
    }

    /// The length of `id` learned from its content, if known.
    pub(crate) fn learned(&self, id: &FileId) -> Option<u64> {
        self.lock().learned.peek(id.as_bytes()).copied()
    }

    /// The learned lengths of the files with ids `ids`, in order, looked up
    /// under one lock.
    pub(crate) fn learned_lengths<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a [u8]>,
    ) -> Vec<Option<u64>> {
        let inner = self.lock();
        ids.into_iter()
            .map(|id| inner.learned.peek(id).copied())
            .collect()
    }

    /// Forgets the learned length of `id`, as eviction would.
    #[cfg(test)]
    pub(crate) fn forget_learned(&self, id: &FileId) {
        self.lock().learned.pop(id.as_bytes());
    }

    /// Records the length of `id` learned from its content. Returns whether
    /// it contradicts the size a listing gave for `id`.
    pub(crate) fn insert(&self, id: FileId, size: u64) -> bool {
        let mut inner = self.lock();
        let listed = inner.listed.pop(&id);
        inner.learned.put(id.as_bytes().to_vec(), size);
        listed.is_some_and(|listed| listed != size)
    }

    /// Records the sizes a listing of `tree` gave for its files, but none
    /// that has a learned length, and that they were recorded.
    pub(crate) fn insert_tree_sizes(
        &self,
        tree: TreeId,
        sizes: impl IntoIterator<Item = (FileId, u64)>,
    ) {
        let mut inner = self.lock();
        let mut count = 0;
        for (id, size) in sizes {
            if !inner.learned.contains(id.as_bytes()) {
                inner.listed.put(id, size);
            }
            count += 1;
        }
        inner.trees.put(tree, count);
    }

    /// How many sizes were recorded for `tree`'s files, if they were (and
    /// the tree wasn't evicted since).
    pub(crate) fn tree_size_count(&self, tree: &TreeId) -> Option<usize> {
        self.lock().trees.get(tree).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(n: u8) -> FileId {
        FileId::new(vec![n; 20])
    }

    fn tree(n: u8) -> TreeId {
        TreeId::new(vec![n; 20])
    }

    /// The least recently used size goes first once the cache is full.
    #[test]
    fn test_sizes_are_bounded() {
        let cache = SizeCache::with_capacity(2, 2, 2);
        cache.insert(file(1), 1);
        cache.insert(file(2), 2);
        assert_eq!(cache.get(&file(1)), Some(1));
        cache.insert(file(3), 3);
        assert_eq!(cache.get(&file(2)), None);
        assert_eq!(cache.get(&file(1)), Some(1));
        assert_eq!(cache.get(&file(3)), Some(3));
    }

    /// A tree's sizes are recorded with the tree, whether or not the server
    /// had a size for every file, so that it isn't asked for them again.
    #[test]
    fn test_a_tree_is_remembered_with_its_sizes() {
        let cache = SizeCache::with_capacity(10, 10, 2);
        assert_eq!(cache.tree_size_count(&tree(1)), None);
        cache.insert_tree_sizes(tree(1), [(file(1), 1)]);
        assert_eq!(cache.tree_size_count(&tree(1)), Some(1));
        assert_eq!(cache.get(&file(1)), Some(1));
        cache.insert_tree_sizes(tree(2), []);
        assert_eq!(cache.tree_size_count(&tree(2)), Some(0));
        cache.insert_tree_sizes(tree(3), []);
        assert_eq!(cache.tree_size_count(&tree(1)), None, "bounded too");
    }

    /// A listed size never replaces a learned length, whichever came first.
    #[test]
    fn test_a_learned_length_wins_over_a_listed_size() {
        let cache = SizeCache::with_capacity(10, 10, 10);
        cache.insert(file(1), 10);
        cache.insert_tree_sizes(tree(1), [(file(1), 99)]);
        assert_eq!(cache.get(&file(1)), Some(10));
        assert_eq!(cache.tree_size_count(&tree(1)), Some(1));

        cache.insert_tree_sizes(tree(2), [(file(2), 99)]);
        assert_eq!(cache.get(&file(2)), Some(99));
        cache.insert(file(2), 20);
        assert_eq!(cache.get(&file(2)), Some(20));
        cache.insert_tree_sizes(tree(3), [(file(2), 99)]);
        assert_eq!(cache.get(&file(2)), Some(20));
    }

    /// Listings that fill the cache don't evict a learned length, so a
    /// wrong listed size can't come back while the learned length is kept.
    #[test]
    fn test_listings_do_not_evict_a_learned_length() {
        let cache = SizeCache::with_capacity(2, 2, 10);
        cache.insert(file(1), 10);
        cache.insert_tree_sizes(tree(1), [(file(2), 2), (file(3), 3), (file(4), 4)]);
        cache.insert_tree_sizes(tree(2), [(file(1), 99)]);
        assert_eq!(cache.get(&file(1)), Some(10));
        // Listed sizes are bounded on their own.
        assert_eq!(cache.get(&file(2)), None);
        assert_eq!(cache.get(&file(4)), Some(4));
    }

    /// Two listings with wrong sizes, published at once, leave the learned
    /// length in place, and both trees are recorded. The lock serializes the
    /// listings: this checks the outcome in either order, not a race.
    #[test]
    fn test_two_listings_published_at_once() {
        let cache = SizeCache::with_capacity(10, 10, 10);
        cache.insert(file(1), 10);
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for n in [1, 2] {
                let (cache, start) = (&cache, &start);
                scope.spawn(move || {
                    start.wait();
                    cache.insert_tree_sizes(
                        tree(n),
                        [(file(1), 90 + u64::from(n)), (file(n + 1), 5)],
                    );
                });
            }
        });
        assert_eq!(cache.get(&file(1)), Some(10));
        assert_eq!(cache.tree_size_count(&tree(1)), Some(2));
        assert_eq!(cache.tree_size_count(&tree(2)), Some(2));
    }

    /// Once its learned length is evicted, a file's size is unknown, not the
    /// wrong size a listing gave after the length was learned.
    #[test]
    fn test_a_listing_after_a_learned_length_leaves_no_size_behind() {
        let cache = SizeCache::with_capacity(1, 10, 10);
        cache.insert(file(1), 10);
        cache.insert_tree_sizes(tree(1), [(file(1), 99)]);
        cache.insert(file(2), 20);
        assert_eq!(cache.get(&file(1)), None);
    }

    /// Learning a length drops the listed size, so that it doesn't come back
    /// once the learned length is evicted.
    #[test]
    fn test_learning_a_length_drops_the_listed_size() {
        let cache = SizeCache::with_capacity(1, 10, 10);
        cache.insert_tree_sizes(tree(1), [(file(1), 99)]);
        cache.insert(file(1), 10);
        cache.insert(file(2), 20);
        assert_eq!(cache.get(&file(1)), None);
    }

    /// A learned length that differs from the listed size contradicts it.
    #[test]
    fn test_a_learned_length_reports_a_contradiction() {
        let cache = SizeCache::with_capacity(10, 10, 10);
        assert!(!cache.insert(file(1), 10), "nothing listed");
        cache.insert_tree_sizes(tree(1), [(file(2), 20), (file(3), 99)]);
        assert!(!cache.insert(file(2), 20));
        assert!(cache.insert(file(3), 30));
        assert_eq!(
            cache.learned_lengths([file(3).as_bytes(), file(4).as_bytes()]),
            [Some(30), None]
        );
    }
}
