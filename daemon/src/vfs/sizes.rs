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

use std::num::NonZeroUsize;
use std::sync::Mutex;

use clru::CLruCache;
use jj_lib::backend::FileId;
use jj_lib::backend::TreeId;

/// How many file sizes jj-daemon keeps: about 100 bytes each.
const SIZE_CAPACITY: usize = 1 << 18;

/// How many trees jj-daemon remembers having had the sizes of.
const TREE_CAPACITY: usize = 1 << 15;

/// File sizes by file id, and the trees whose sizes were recorded, both least
/// recently used first out.
pub(crate) struct SizeCache {
    inner: Mutex<Inner>,
}

struct Inner {
    sizes: CLruCache<FileId, u64>,
    /// Trees whose sizes were recorded with [`SizeCache::insert_tree_sizes`],
    /// with how many sizes there were: a tree with fewer of them cached lost
    /// some to eviction, while files without a size have none to ask for.
    trees: CLruCache<TreeId, usize>,
}

impl Default for SizeCache {
    fn default() -> Self {
        Self::with_capacity(SIZE_CAPACITY, TREE_CAPACITY)
    }
}

impl SizeCache {
    /// A cache of at most `sizes` sizes and `trees` trees.
    pub(crate) fn with_capacity(sizes: usize, trees: usize) -> Self {
        let capacity = |n: usize| NonZeroUsize::new(n).expect("a capacity above 0");
        Self {
            inner: Mutex::new(Inner {
                sizes: CLruCache::new(capacity(sizes)),
                trees: CLruCache::new(capacity(trees)),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("size cache lock")
    }

    /// The size of `id`, if known.
    pub(crate) fn get(&self, id: &FileId) -> Option<u64> {
        self.lock().sizes.get(id).copied()
    }

    /// Records the size of `id`.
    pub(crate) fn insert(&self, id: FileId, size: u64) {
        self.lock().sizes.put(id, size);
    }

    /// Records the sizes of `tree`'s files, and that they were recorded.
    pub(crate) fn insert_tree_sizes(
        &self,
        tree: TreeId,
        sizes: impl IntoIterator<Item = (FileId, u64)>,
    ) {
        let mut inner = self.lock();
        let mut count = 0;
        for (id, size) in sizes {
            inner.sizes.put(id, size);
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
        let cache = SizeCache::with_capacity(2, 2);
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
        let cache = SizeCache::with_capacity(10, 2);
        assert_eq!(cache.tree_size_count(&tree(1)), None);
        cache.insert_tree_sizes(tree(1), [(file(1), 1)]);
        assert_eq!(cache.tree_size_count(&tree(1)), Some(1));
        assert_eq!(cache.get(&file(1)), Some(1));
        cache.insert_tree_sizes(tree(2), []);
        assert_eq!(cache.tree_size_count(&tree(2)), Some(0));
        cache.insert_tree_sizes(tree(3), []);
        assert_eq!(cache.tree_size_count(&tree(1)), None, "bounded too");
    }
}
