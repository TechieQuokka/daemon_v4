//! Controller records and registry (base spec §5.2, §11). Re-derived from V3.

pub mod mapping;

use std::collections::{HashMap, HashSet};
use tokio::sync::{mpsc, oneshot};

pub struct ControllerRecord {
    pub name: String,
    pub authenticated: bool,
    pub tcp_tx: mpsc::Sender<String>,
    pub subscribed_modules: HashSet<String>,
    pub disconnect_tx: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
pub struct ControllerRegistry {
    records: HashMap<String, ControllerRecord>,
}

impl ControllerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, id: String, record: ControllerRecord) {
        self.records.insert(id, record);
    }

    pub fn remove(&mut self, id: &str) -> Option<ControllerRecord> {
        self.records.remove(id)
    }

    pub fn get(&self, id: &str) -> Option<&ControllerRecord> {
        self.records.get(id)
    }

    pub fn get_mut(&mut self, id: &str) -> Option<&mut ControllerRecord> {
        self.records.get_mut(id)
    }

    pub fn all_ids(&self) -> Vec<String> {
        self.records.keys().cloned().collect()
    }

    pub fn tcp_tx(&self, id: &str) -> Option<mpsc::Sender<String>> {
        self.records.get(id).map(|r| r.tcp_tx.clone())
    }

    pub fn count(&self) -> usize {
        self.records.len()
    }

    /// All controller ids subscribed to a specific module.
    pub fn subscribers_of(&self, module_name: &str) -> Vec<String> {
        self.records
            .iter()
            .filter(|(_, r)| r.subscribed_modules.contains(module_name))
            .map(|(id, _)| id.clone())
            .collect()
    }
}
