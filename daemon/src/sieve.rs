//! Arena-backed doubly-linked-list SIEVE with O(1) touch/insert/remove.
//! Ported from V3 (`sieve/mod.rs`, the generic core only). Used for LRU eviction of
//! modules and shared-memory slots.

pub mod module_sieve;
pub mod shm_sieve;

use std::collections::HashMap;
use std::hash::Hash;

pub struct Sieve<K: Hash + Eq + Clone, V> {
    capacity: usize,
    nodes: Vec<Option<Node<K, V>>>,
    free_slots: Vec<usize>,
    index: HashMap<K, usize>,
    head: Option<usize>, // LRU end (oldest)
    tail: Option<usize>, // MRU end (newest)
    pub eviction_count: u64,
}

struct Node<K, V> {
    key: K,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
}

impl<K: Hash + Eq + Clone, V> Sieve<K, V> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            nodes: Vec::new(),
            free_slots: Vec::new(),
            index: HashMap::new(),
            head: None,
            tail: None,
            eviction_count: 0,
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.index.len() >= self.capacity
    }

    pub fn contains(&self, key: &K) -> bool {
        self.index.contains_key(key)
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.index.get(key).and_then(|&idx| {
            self.nodes[idx].as_ref().map(|n| &n.value)
        })
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.index.get(key).copied().and_then(|idx| {
            self.nodes[idx].as_mut().map(|n| &mut n.value)
        })
    }

    /// Insert or update. If key exists, update value and touch (move to MRU).
    pub fn insert(&mut self, key: K, value: V) {
        if let Some(&idx) = self.index.get(&key) {
            // Update existing
            if let Some(node) = self.nodes[idx].as_mut() {
                node.value = value;
            }
            self.touch_idx(idx);
        } else {
            // Insert new
            let idx = self.alloc_slot(key.clone(), value);
            self.link_at_tail(idx);
            self.index.insert(key, idx);
        }
    }

    /// Move key to MRU position. O(1).
    pub fn touch(&mut self, key: &K) {
        if let Some(&idx) = self.index.get(key) {
            self.touch_idx(idx);
        }
    }

    /// Remove a specific key. Returns the value if found.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        if let Some(idx) = self.index.remove(key) {
            self.unlink(idx);
            let node = self.nodes[idx].take();
            self.free_slots.push(idx);
            node.map(|n| n.value)
        } else {
            None
        }
    }

    /// Evict the LRU entry matching a predicate. Returns (key, value) if found.
    /// Walks from head (oldest) toward tail (newest).
    pub fn evict_lru_where<F: Fn(&K, &V) -> bool>(&mut self, pred: F) -> Option<(K, V)> {
        let mut cursor = self.head;
        while let Some(idx) = cursor {
            let node = self.nodes[idx].as_ref()?;
            if pred(&node.key, &node.value) {
                let key = node.key.clone();
                self.eviction_count += 1;
                return self.remove(&key).map(|v| (key, v));
            }
            cursor = self.nodes[idx].as_ref().and_then(|n| n.next);
        }
        None
    }

    /// Iterate all entries (LRU -> MRU order).
    pub fn iter(&self) -> SieveIter<'_, K, V> {
        SieveIter { sieve: self, cursor: self.head }
    }

    // --- Internal helpers ---

    fn alloc_slot(&mut self, key: K, value: V) -> usize {
        let node = Node { key, value, prev: None, next: None };
        if let Some(idx) = self.free_slots.pop() {
            self.nodes[idx] = Some(node);
            idx
        } else {
            let idx = self.nodes.len();
            self.nodes.push(Some(node));
            idx
        }
    }

    fn link_at_tail(&mut self, idx: usize) {
        if let Some(node) = self.nodes[idx].as_mut() {
            node.prev = self.tail;
            node.next = None;
        }
        if let Some(old_tail) = self.tail
            && let Some(node) = self.nodes[old_tail].as_mut()
        {
            node.next = Some(idx);
        }
        self.tail = Some(idx);
        if self.head.is_none() {
            self.head = Some(idx);
        }
    }

    fn unlink(&mut self, idx: usize) {
        let (prev, next) = match self.nodes[idx].as_ref() {
            Some(node) => (node.prev, node.next),
            None => return,
        };
        match prev {
            Some(p) => { if let Some(n) = self.nodes[p].as_mut() { n.next = next; } }
            None => { self.head = next; }
        }
        match next {
            Some(n) => { if let Some(nd) = self.nodes[n].as_mut() { nd.prev = prev; } }
            None => { self.tail = prev; }
        }
    }

    fn touch_idx(&mut self, idx: usize) {
        // Already at tail (MRU) — nothing to do
        if self.tail == Some(idx) {
            return;
        }
        self.unlink(idx);
        self.link_at_tail(idx);
    }
}

pub struct SieveIter<'a, K: Hash + Eq + Clone, V> {
    sieve: &'a Sieve<K, V>,
    cursor: Option<usize>,
}

impl<'a, K: Hash + Eq + Clone, V> Iterator for SieveIter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(idx) = self.cursor {
            if let Some(node) = self.sieve.nodes[idx].as_ref() {
                self.cursor = node.next;
                return Some((&node.key, &node.value));
            }
            self.cursor = None;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_and_get() {
        let mut s: Sieve<String, i32> = Sieve::new(3);
        s.insert("a".into(), 1);
        s.insert("b".into(), 2);
        s.insert("c".into(), 3);
        assert_eq!(s.get(&"a".into()), Some(&1));
        assert_eq!(s.get(&"b".into()), Some(&2));
        assert_eq!(s.get(&"c".into()), Some(&3));
        assert_eq!(s.len(), 3);
        assert!(s.is_full());
    }

    #[test]
    fn touch_moves_to_mru() {
        let mut s: Sieve<String, i32> = Sieve::new(3);
        s.insert("a".into(), 1);
        s.insert("b".into(), 2);
        s.insert("c".into(), 3);
        // a is LRU, c is MRU
        s.touch(&"a".into());
        // Now b is LRU, a is MRU
        let evicted = s.evict_lru_where(|_, _| true);
        assert_eq!(evicted.map(|(k, _)| k), Some("b".into()));
    }

    #[test]
    fn evict_lru_with_predicate() {
        let mut s: Sieve<String, bool> = Sieve::new(3);
        s.insert("persistent".into(), false); // not evictable
        s.insert("demand1".into(), true);     // evictable
        s.insert("demand2".into(), true);     // evictable
        // LRU order: persistent, demand1, demand2
        let evicted = s.evict_lru_where(|_, &evictable| evictable);
        assert_eq!(evicted.map(|(k, _)| k), Some("demand1".into()));
        assert_eq!(s.len(), 2);
        assert_eq!(s.eviction_count, 1);
    }

    #[test]
    fn remove_specific() {
        let mut s: Sieve<String, i32> = Sieve::new(3);
        s.insert("a".into(), 1);
        s.insert("b".into(), 2);
        s.insert("c".into(), 3);
        assert_eq!(s.remove(&"b".into()), Some(2));
        assert_eq!(s.len(), 2);
        assert!(!s.contains(&"b".into()));
        // LRU order should be: a, c
        let evicted = s.evict_lru_where(|_, _| true);
        assert_eq!(evicted.map(|(k, _)| k), Some("a".into()));
    }

    #[test]
    fn update_existing_key() {
        let mut s: Sieve<String, i32> = Sieve::new(3);
        s.insert("a".into(), 1);
        s.insert("b".into(), 2);
        s.insert("a".into(), 10); // update and touch
        assert_eq!(s.get(&"a".into()), Some(&10));
        assert_eq!(s.len(), 2);
        // b is now LRU
        let evicted = s.evict_lru_where(|_, _| true);
        assert_eq!(evicted.map(|(k, _)| k), Some("b".into()));
    }

    #[test]
    fn iter_lru_to_mru() {
        let mut s: Sieve<String, i32> = Sieve::new(4);
        s.insert("a".into(), 1);
        s.insert("b".into(), 2);
        s.insert("c".into(), 3);
        let keys: Vec<&str> = s.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, vec!["a", "b", "c"]);
    }

    #[test]
    fn free_slot_reuse() {
        let mut s: Sieve<String, i32> = Sieve::new(3);
        s.insert("a".into(), 1);
        s.insert("b".into(), 2);
        s.remove(&"a".into());
        s.insert("c".into(), 3);
        // Should reuse slot from removed "a"
        assert_eq!(s.len(), 2);
        assert!(s.contains(&"b".into()));
        assert!(s.contains(&"c".into()));
    }
}
