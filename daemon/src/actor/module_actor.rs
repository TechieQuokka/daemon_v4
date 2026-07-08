//! Module actor: owns the `ModuleRegistry` exclusively. Re-derived from V3.

use crate::config::ModuleEntry;
use crate::module::pending::PendingEntry;
use crate::module::state_machine::{self, Transition, TransitionError};
use crate::module::{ModuleRegistry, ModuleStatus, ModuleStatusSnapshot};
use crate::types::ModuleType;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

pub enum ModuleRequest {
    SeedFromConfig { entries: Vec<ModuleEntry> },
    EnsureRecord { name: String, path: String, module_type: ModuleType, config: Value },
    GetStatus { name: String, reply: oneshot::Sender<Option<ModuleStatus>> },
    GetStdinTx { name: String, reply: oneshot::Sender<Option<mpsc::Sender<String>>> },
    GetRecord { name: String, reply: oneshot::Sender<Option<RecordSnapshot>> },
    ApplyTransition { name: String, transition: Transition, reply: oneshot::Sender<Result<ModuleStatus, TransitionError>> },
    PushPending { name: String, entry: PendingEntry, reply: oneshot::Sender<bool> },
    DrainPending { name: String, reply: oneshot::Sender<Vec<PendingEntry>> },
    IncrementRef { name: String },
    DecrementRef { name: String, reply: oneshot::Sender<usize> },
    SetModuleType { name: String, module_type: ModuleType },
    SieveIsFull { reply: oneshot::Sender<bool> },
    TryEvictDemand { reply: oneshot::Sender<Option<(String, Option<mpsc::Sender<String>>)>> },
    StatusSnapshot { reply: oneshot::Sender<(Vec<ModuleStatusSnapshot>, SieveStats)> },
    AllNames { reply: oneshot::Sender<Vec<String>> },
}

pub struct RecordSnapshot {
    pub name: String,
    pub path: String,
    pub module_type: ModuleType,
    pub config: Value,
    pub status: ModuleStatus,
    pub pid: Option<u32>,
    pub stdin_tx: Option<mpsc::Sender<String>>,
}

pub struct SieveStats {
    pub len: usize,
    pub capacity: usize,
    pub eviction_count: u64,
    pub suspended_count: usize,
}

pub async fn run(mut rx: mpsc::Receiver<ModuleRequest>, capacity: usize) {
    let mut registry = ModuleRegistry::new(capacity);
    let sieve_capacity = capacity;

    while let Some(req) = rx.recv().await {
        match req {
            ModuleRequest::SeedFromConfig { entries } => registry.seed_from_config(&entries),
            ModuleRequest::EnsureRecord { name, path, module_type, config } => {
                registry.ensure_record(&name, &path, module_type, config);
            }
            ModuleRequest::GetStatus { name, reply } => {
                let _ = reply.send(registry.get(&name).map(|r| r.status.clone()));
            }
            ModuleRequest::GetStdinTx { name, reply } => {
                let _ = reply.send(registry.get(&name).and_then(|r| r.stdin_tx.clone()));
            }
            ModuleRequest::GetRecord { name, reply } => {
                let snap = registry.get(&name).map(|r| RecordSnapshot {
                    name: r.name.clone(),
                    path: r.path.clone(),
                    module_type: r.module_type,
                    config: r.config.clone(),
                    status: r.status.clone(),
                    pid: r.pid,
                    stdin_tx: r.stdin_tx.clone(),
                });
                let _ = reply.send(snap);
            }
            ModuleRequest::ApplyTransition { name, transition, reply } => {
                let result = match registry.get_mut(&name) {
                    Some(rec) => state_machine::apply(rec, transition),
                    None => Err(TransitionError::NotFound),
                };
                let _ = reply.send(result);
            }
            ModuleRequest::PushPending { name, entry, reply } => {
                let ok = registry.get_mut(&name).map(|r| r.pending.push(entry)).unwrap_or(false);
                let _ = reply.send(ok);
            }
            ModuleRequest::DrainPending { name, reply } => {
                let entries = registry.get_mut(&name).map(|r| r.pending.drain()).unwrap_or_default();
                let _ = reply.send(entries);
            }
            ModuleRequest::IncrementRef { name } => registry.increment_ref(&name),
            ModuleRequest::DecrementRef { name, reply } => {
                let _ = reply.send(registry.decrement_ref(&name));
            }
            ModuleRequest::SetModuleType { name, module_type } => registry.set_module_type(&name, module_type),
            ModuleRequest::SieveIsFull { reply } => {
                let _ = reply.send(registry.sieve_is_full());
            }
            ModuleRequest::TryEvictDemand { reply } => {
                let _ = reply.send(registry.try_evict_demand());
            }
            ModuleRequest::StatusSnapshot { reply } => {
                let snapshots = registry.status_snapshot();
                let stats = SieveStats {
                    len: registry.sieve_len(),
                    capacity: sieve_capacity,
                    eviction_count: registry.sieve_eviction_count(),
                    suspended_count: registry.suspended_count(),
                };
                let _ = reply.send((snapshots, stats));
            }
            ModuleRequest::AllNames { reply } => {
                let _ = reply.send(registry.all_names());
            }
        }
    }
}

#[derive(Clone)]
pub struct ModuleHandle {
    tx: mpsc::Sender<ModuleRequest>,
}

impl ModuleHandle {
    pub fn new(tx: mpsc::Sender<ModuleRequest>) -> Self {
        Self { tx }
    }

    pub async fn seed_from_config(&self, entries: Vec<ModuleEntry>) {
        let _ = self.tx.send(ModuleRequest::SeedFromConfig { entries }).await;
    }

    pub async fn ensure_record(&self, name: String, path: String, module_type: ModuleType, config: Value) {
        let _ = self.tx.send(ModuleRequest::EnsureRecord { name, path, module_type, config }).await;
    }

    pub async fn get_status(&self, name: &str) -> Option<ModuleStatus> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::GetStatus { name: name.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn get_stdin_tx(&self, name: &str) -> Option<mpsc::Sender<String>> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::GetStdinTx { name: name.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn get_record(&self, name: &str) -> Option<RecordSnapshot> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::GetRecord { name: name.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn apply_transition(&self, name: &str, transition: Transition) -> Result<ModuleStatus, TransitionError> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::ApplyTransition { name: name.into(), transition, reply }).await;
        rx.await.unwrap_or(Err(TransitionError::NotFound))
    }

    pub async fn push_pending(&self, name: &str, entry: PendingEntry) -> bool {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::PushPending { name: name.into(), entry, reply }).await;
        rx.await.unwrap_or(false)
    }

    pub async fn drain_pending(&self, name: &str) -> Vec<PendingEntry> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::DrainPending { name: name.into(), reply }).await;
        rx.await.unwrap_or_default()
    }

    pub async fn increment_ref(&self, name: &str) {
        let _ = self.tx.send(ModuleRequest::IncrementRef { name: name.into() }).await;
    }

    pub async fn decrement_ref(&self, name: &str) -> usize {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::DecrementRef { name: name.into(), reply }).await;
        rx.await.unwrap_or(0)
    }

    pub async fn set_module_type(&self, name: &str, module_type: ModuleType) {
        let _ = self.tx.send(ModuleRequest::SetModuleType { name: name.into(), module_type }).await;
    }

    pub async fn sieve_is_full(&self) -> bool {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::SieveIsFull { reply }).await;
        rx.await.unwrap_or(false)
    }

    pub async fn try_evict_demand(&self) -> Option<(String, Option<mpsc::Sender<String>>)> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::TryEvictDemand { reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn status_snapshot(&self) -> (Vec<ModuleStatusSnapshot>, SieveStats) {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::StatusSnapshot { reply }).await;
        rx.await.unwrap_or((vec![], SieveStats { len: 0, capacity: 0, eviction_count: 0, suspended_count: 0 }))
    }

    pub async fn all_names(&self) -> Vec<String> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ModuleRequest::AllNames { reply }).await;
        rx.await.unwrap_or_default()
    }
}
