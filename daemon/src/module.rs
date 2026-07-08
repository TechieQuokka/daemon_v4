//! Module records, registry, and lifecycle (base spec §5). Re-derived from V3.
//!
//! All status mutations go through `state_machine::apply` — never by direct assignment.

pub mod pending;
pub mod process;
pub mod state_machine;

use crate::config::ModuleEntry;
use crate::sieve::module_sieve::{ModuleMetadata, ModuleSieve};
use crate::types::ModuleType;
use pending::PendingQueue;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::mpsc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModuleStatus {
    Starting,
    Running,
    Error,
    Stopping,
    Stopped,
    Suspended,
}

pub struct ModuleRecord {
    pub name: String,
    pub path: String,
    pub module_type: ModuleType,
    pub config: Value,
    pub status: ModuleStatus,
    pub pid: Option<u32>,
    pub started_at: Option<std::time::Instant>,
    pub stdin_tx: Option<mpsc::Sender<String>>,
    pub pending: PendingQueue,
    pub subscriber_ref_count: usize,
    pub last_error: Option<String>,
    pub exit_code: Option<i32>,
}

impl ModuleRecord {
    pub fn new(name: String, path: String, module_type: ModuleType, config: Value) -> Self {
        Self {
            name,
            path,
            module_type,
            config,
            status: ModuleStatus::Stopped,
            pid: None,
            started_at: None,
            stdin_tx: None,
            pending: PendingQueue::new(),
            subscriber_ref_count: 0,
            last_error: None,
            exit_code: None,
        }
    }
}

pub struct ModuleStatusSnapshot {
    pub name: String,
    pub status: ModuleStatus,
    pub module_type: ModuleType,
    pub pid: Option<u32>,
    pub uptime_secs: Option<u64>,
    pub subscriber_count: usize,
}

pub struct ModuleRegistry {
    records: HashMap<String, ModuleRecord>,
    sieve: ModuleSieve,
}

impl ModuleRegistry {
    pub fn new(capacity: usize) -> Self {
        Self { records: HashMap::new(), sieve: ModuleSieve::new(capacity) }
    }

    pub fn seed_from_config(&mut self, entries: &[ModuleEntry]) {
        for e in entries {
            let rec = ModuleRecord::new(e.name.clone(), e.path.clone(), e.module_type, e.config.clone());
            self.sieve.insert(ModuleMetadata { name: e.name.clone(), module_type: e.module_type });
            self.records.insert(e.name.clone(), rec);
        }
    }

    pub fn get(&self, name: &str) -> Option<&ModuleRecord> {
        self.records.get(name)
    }

    pub fn get_mut(&mut self, name: &str) -> Option<&mut ModuleRecord> {
        self.records.get_mut(name)
    }

    /// Insert or update a module record. §7.1: "If stopped/suspended, new config
    /// overwrites and Module restarts." Always updates path/type/config so subsequent
    /// auto-respawns use the latest values.
    pub fn ensure_record(&mut self, name: &str, path: &str, module_type: ModuleType, config: Value) {
        if let Some(rec) = self.records.get_mut(name) {
            rec.path = path.to_string();
            rec.module_type = module_type;
            rec.config = config;
            self.sieve.update_type(name, module_type);
        } else {
            let rec = ModuleRecord::new(name.to_string(), path.to_string(), module_type, config);
            self.records.insert(name.to_string(), rec);
            self.sieve.insert(ModuleMetadata { name: name.to_string(), module_type });
        }
    }

    pub fn set_module_type(&mut self, name: &str, module_type: ModuleType) {
        if let Some(rec) = self.records.get_mut(name) {
            rec.module_type = module_type;
        }
        self.sieve.update_type(name, module_type);
    }

    pub fn increment_ref(&mut self, name: &str) {
        if let Some(rec) = self.records.get_mut(name) {
            rec.subscriber_ref_count += 1;
        }
    }

    pub fn decrement_ref(&mut self, name: &str) -> usize {
        if let Some(rec) = self.records.get_mut(name) {
            rec.subscriber_ref_count = rec.subscriber_ref_count.saturating_sub(1);
            rec.subscriber_ref_count
        } else {
            0
        }
    }

    pub fn all_names(&self) -> Vec<String> {
        self.records.keys().cloned().collect()
    }

    pub fn sieve_is_full(&self) -> bool {
        self.sieve.is_full()
    }

    pub fn sieve_eviction_count(&self) -> u64 {
        self.sieve.eviction_count()
    }

    pub fn status_snapshot(&self) -> Vec<ModuleStatusSnapshot> {
        self.records
            .values()
            .map(|r| ModuleStatusSnapshot {
                name: r.name.clone(),
                status: r.status.clone(),
                module_type: r.module_type,
                pid: r.pid,
                uptime_secs: r.started_at.map(|t| t.elapsed().as_secs()),
                subscriber_count: r.subscriber_ref_count,
            })
            .collect()
    }

    /// Evict the LRU demand module with no subscribers, in Running state.
    /// Returns (module_name, stdin_tx) so the caller can send a Shutdown command.
    ///
    /// The SIEVE slot is pre-checked against the record state BEFORE removal to avoid a
    /// SIEVE/record inconsistency, and the state change goes through the state machine's
    /// `Suspend` transition (never a direct assignment).
    pub fn try_evict_demand(&mut self) -> Option<(String, Option<mpsc::Sender<String>>)> {
        let candidate = {
            let records = &self.records;
            self.sieve
                .0
                .iter()
                .find(|(name, meta)| {
                    meta.module_type == ModuleType::Demand
                        && records
                            .get(name.as_str())
                            .is_some_and(|r| r.subscriber_ref_count == 0 && r.status == ModuleStatus::Running)
                })
                .map(|(name, _)| name.clone())
        };

        let name = candidate?;

        self.sieve.0.remove(&name);
        self.sieve.0.eviction_count += 1;

        let stdin_tx = self.records.get(&name).and_then(|r| r.stdin_tx.clone());

        if let Some(rec) = self.records.get_mut(&name)
            && let Err(e) = state_machine::apply(rec, state_machine::Transition::Suspend)
        {
            tracing::error!(module = %name, "eviction suspend transition failed: {}", e);
            // Re-insert into SIEVE to maintain consistency.
            let module_type = rec.module_type;
            self.sieve.insert(ModuleMetadata { name: name.clone(), module_type });
            return None;
        }

        Some((name, stdin_tx))
    }

    pub fn sieve_len(&self) -> usize {
        self.sieve.0.len()
    }

    pub fn suspended_count(&self) -> usize {
        self.records.values().filter(|r| r.status == ModuleStatus::Suspended).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_registry(capacity: usize) -> ModuleRegistry {
        ModuleRegistry::new(capacity)
    }

    fn insert_module(reg: &mut ModuleRegistry, name: &str, mtype: ModuleType) {
        reg.ensure_record(name, &format!("/bin/{name}"), mtype, Value::Null);
    }

    fn start_module(reg: &mut ModuleRegistry, name: &str) {
        let (tx, _rx) = mpsc::channel(1);
        state_machine::apply(reg.get_mut(name).unwrap(), state_machine::Transition::Start { pid: 100, stdin_tx: tx }).unwrap();
        state_machine::apply(reg.get_mut(name).unwrap(), state_machine::Transition::InitComplete).unwrap();
    }

    #[test]
    fn evict_demand_uses_state_machine() {
        let mut reg = make_registry(2);
        insert_module(&mut reg, "mod_a", ModuleType::Demand);
        insert_module(&mut reg, "mod_b", ModuleType::Demand);
        start_module(&mut reg, "mod_a");
        start_module(&mut reg, "mod_b");
        assert!(reg.sieve_is_full());

        let (name, _stdin_tx) = reg.try_evict_demand().expect("should evict");
        let rec = reg.get(&name).unwrap();
        assert_eq!(rec.status, ModuleStatus::Suspended);
        assert!(rec.pid.is_none());
        assert!(rec.stdin_tx.is_none());
    }

    #[test]
    fn evict_skips_modules_with_subscribers() {
        let mut reg = make_registry(2);
        insert_module(&mut reg, "mod_a", ModuleType::Demand);
        insert_module(&mut reg, "mod_b", ModuleType::Demand);
        start_module(&mut reg, "mod_a");
        start_module(&mut reg, "mod_b");
        reg.increment_ref("mod_a");

        let (name, _) = reg.try_evict_demand().expect("should evict");
        assert_eq!(name, "mod_b");
        assert_eq!(reg.get("mod_a").unwrap().status, ModuleStatus::Running);
    }

    #[test]
    fn evict_skips_non_running_modules() {
        let mut reg = make_registry(3);
        insert_module(&mut reg, "mod_a", ModuleType::Demand);
        insert_module(&mut reg, "mod_b", ModuleType::Demand);
        insert_module(&mut reg, "mod_c", ModuleType::Demand);
        start_module(&mut reg, "mod_b");
        start_module(&mut reg, "mod_c");

        let (name, _) = reg.try_evict_demand().expect("should evict");
        assert_eq!(name, "mod_b");
    }

    #[test]
    fn evict_returns_none_when_all_persistent() {
        let mut reg = make_registry(2);
        insert_module(&mut reg, "mod_a", ModuleType::Persistent);
        insert_module(&mut reg, "mod_b", ModuleType::Persistent);
        start_module(&mut reg, "mod_a");
        start_module(&mut reg, "mod_b");
        assert!(reg.try_evict_demand().is_none());
    }

    #[test]
    fn evict_returns_none_when_all_have_subscribers() {
        let mut reg = make_registry(2);
        insert_module(&mut reg, "mod_a", ModuleType::Demand);
        insert_module(&mut reg, "mod_b", ModuleType::Demand);
        start_module(&mut reg, "mod_a");
        start_module(&mut reg, "mod_b");
        reg.increment_ref("mod_a");
        reg.increment_ref("mod_b");
        assert!(reg.try_evict_demand().is_none());
    }

    #[test]
    fn evict_maintains_sieve_consistency() {
        let mut reg = make_registry(2);
        insert_module(&mut reg, "mod_a", ModuleType::Demand);
        insert_module(&mut reg, "mod_b", ModuleType::Demand);
        start_module(&mut reg, "mod_a");
        start_module(&mut reg, "mod_b");
        assert_eq!(reg.sieve_len(), 2);

        reg.try_evict_demand().expect("should evict");
        assert_eq!(reg.sieve_len(), 1);
        assert_eq!(reg.sieve.0.eviction_count, 1);
    }

    #[test]
    fn seed_from_config_creates_records() {
        let mut reg = make_registry(4);
        let entries = vec![
            ModuleEntry { name: "calc".into(), path: "/bin/calc".into(), module_type: ModuleType::Demand, config: Value::Null },
            ModuleEntry { name: "logger".into(), path: "/bin/logger".into(), module_type: ModuleType::Persistent, config: serde_json::json!({"level": "info"}) },
        ];
        reg.seed_from_config(&entries);
        assert_eq!(reg.all_names().len(), 2);
        assert_eq!(reg.get("calc").unwrap().status, ModuleStatus::Stopped);
        assert_eq!(reg.get("logger").unwrap().module_type, ModuleType::Persistent);
        assert_eq!(reg.sieve_len(), 2);
    }

    #[test]
    fn ref_count_saturating_sub() {
        let mut reg = make_registry(2);
        insert_module(&mut reg, "mod_a", ModuleType::Demand);
        assert_eq!(reg.decrement_ref("mod_a"), 0);
        reg.increment_ref("mod_a");
        reg.increment_ref("mod_a");
        assert_eq!(reg.get("mod_a").unwrap().subscriber_ref_count, 2);
        assert_eq!(reg.decrement_ref("mod_a"), 1);
        assert_eq!(reg.decrement_ref("mod_a"), 0);
        assert_eq!(reg.decrement_ref("mod_a"), 0);
    }
}
