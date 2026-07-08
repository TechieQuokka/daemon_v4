//! Dual-index id->controller mapping for response routing (base spec §6.3). Re-derived from V3.
//!
//! - `by_id`: message_id -> mapping (primary lookup, consumed on response)
//! - `by_module`: module_id -> set of message_ids (for O(k) bulk delete on module crash)

use std::collections::{HashMap, HashSet};

pub struct IdMapping {
    pub controller_id: String,
    pub module_id: String,
}

#[derive(Default)]
pub struct IdControllerMap {
    by_id: HashMap<String, IdMapping>,
    by_module: HashMap<String, HashSet<String>>,
}

impl IdControllerMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, msg_id: String, controller_id: String, module_id: String) {
        self.by_module.entry(module_id.clone()).or_default().insert(msg_id.clone());
        self.by_id.insert(msg_id, IdMapping { controller_id, module_id });
    }

    /// Consume a mapping by message id, removing it from both indexes.
    pub fn consume(&mut self, msg_id: &str) -> Option<IdMapping> {
        let mapping = self.by_id.remove(msg_id)?;
        if let Some(set) = self.by_module.get_mut(&mapping.module_id) {
            set.remove(msg_id);
            if set.is_empty() {
                self.by_module.remove(&mapping.module_id);
            }
        }
        Some(mapping)
    }

    /// Remove all mappings for a module. O(k) where k = in-flight commands for this module.
    pub fn remove_by_module(&mut self, module_id: &str) -> Vec<IdMapping> {
        match self.by_module.remove(module_id) {
            Some(msg_ids) => msg_ids.into_iter().filter_map(|id| self.by_id.remove(&id)).collect(),
            None => vec![],
        }
    }

    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_and_consume() {
        let mut map = IdControllerMap::new();
        map.insert("msg1".into(), "ctrl1".into(), "mod1".into());
        let m = map.consume("msg1").unwrap();
        assert_eq!(m.controller_id, "ctrl1");
        assert_eq!(m.module_id, "mod1");
        assert_eq!(map.len(), 0);
    }

    #[test]
    fn consume_nonexistent() {
        let mut map = IdControllerMap::new();
        assert!(map.consume("nope").is_none());
    }

    #[test]
    fn remove_by_module() {
        let mut map = IdControllerMap::new();
        map.insert("msg1".into(), "ctrl1".into(), "mod1".into());
        map.insert("msg2".into(), "ctrl2".into(), "mod1".into());
        map.insert("msg3".into(), "ctrl1".into(), "mod2".into());

        let removed = map.remove_by_module("mod1");
        assert_eq!(removed.len(), 2);
        assert_eq!(map.len(), 1);
        let m = map.consume("msg3").unwrap();
        assert_eq!(m.module_id, "mod2");
    }

    #[test]
    fn remove_by_module_empty() {
        let mut map = IdControllerMap::new();
        assert!(map.remove_by_module("nonexistent").is_empty());
    }

    #[test]
    fn consume_cleans_by_module_index() {
        let mut map = IdControllerMap::new();
        map.insert("msg1".into(), "ctrl1".into(), "mod1".into());
        map.consume("msg1");
        assert!(map.remove_by_module("mod1").is_empty());
    }
}
