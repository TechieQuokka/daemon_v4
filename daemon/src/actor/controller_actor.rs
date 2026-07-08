//! Controller actor: owns the `ControllerRegistry` exclusively. Re-derived from V3.

use crate::controller::{ControllerRecord, ControllerRegistry};
use std::collections::HashSet;
use tokio::sync::{mpsc, oneshot};

pub enum ControllerRequest {
    Add { id: String, record: ControllerRecord },
    Remove { id: String, reply: oneshot::Sender<Option<ControllerRecord>> },
    GetName { id: String, reply: oneshot::Sender<Option<String>> },
    IsAuthenticated { id: String, reply: oneshot::Sender<bool> },
    SetAuthenticated { id: String, name: String },
    GetTcpTx { id: String, reply: oneshot::Sender<Option<mpsc::Sender<String>>> },
    AddSubscription { id: String, module: String },
    RemoveSubscription { id: String, module: String },
    IsSubscribed { id: String, module: String, reply: oneshot::Sender<bool> },
    GetSubscribedModules { id: String, reply: oneshot::Sender<HashSet<String>> },
    SubscribersOf { module: String, reply: oneshot::Sender<Vec<String>> },
    AllIds { reply: oneshot::Sender<Vec<String>> },
    Count { reply: oneshot::Sender<usize> },
    GetDisconnectTx { id: String, reply: oneshot::Sender<Option<oneshot::Sender<()>>> },
    Snapshot { reply: oneshot::Sender<Vec<ControllerSnapshot>> },
}

pub struct ControllerSnapshot {
    pub id: String,
    pub name: String,
    pub subscribed_modules: HashSet<String>,
}

pub async fn run(mut rx: mpsc::Receiver<ControllerRequest>) {
    let mut registry = ControllerRegistry::new();

    while let Some(req) = rx.recv().await {
        match req {
            ControllerRequest::Add { id, record } => registry.add(id, record),
            ControllerRequest::Remove { id, reply } => {
                let _ = reply.send(registry.remove(&id));
            }
            ControllerRequest::GetName { id, reply } => {
                let _ = reply.send(registry.get(&id).map(|r| r.name.clone()));
            }
            ControllerRequest::IsAuthenticated { id, reply } => {
                let _ = reply.send(registry.get(&id).is_some_and(|r| r.authenticated));
            }
            ControllerRequest::SetAuthenticated { id, name } => {
                if let Some(rec) = registry.get_mut(&id) {
                    rec.authenticated = true;
                    rec.name = name;
                }
            }
            ControllerRequest::GetTcpTx { id, reply } => {
                let _ = reply.send(registry.tcp_tx(&id));
            }
            ControllerRequest::AddSubscription { id, module } => {
                if let Some(rec) = registry.get_mut(&id) {
                    rec.subscribed_modules.insert(module);
                }
            }
            ControllerRequest::RemoveSubscription { id, module } => {
                if let Some(rec) = registry.get_mut(&id) {
                    rec.subscribed_modules.remove(&module);
                }
            }
            ControllerRequest::IsSubscribed { id, module, reply } => {
                let _ = reply.send(registry.get(&id).is_some_and(|r| r.subscribed_modules.contains(&module)));
            }
            ControllerRequest::GetSubscribedModules { id, reply } => {
                let modules = registry.get(&id).map(|r| r.subscribed_modules.clone()).unwrap_or_default();
                let _ = reply.send(modules);
            }
            ControllerRequest::SubscribersOf { module, reply } => {
                let _ = reply.send(registry.subscribers_of(&module));
            }
            ControllerRequest::AllIds { reply } => {
                let _ = reply.send(registry.all_ids());
            }
            ControllerRequest::Count { reply } => {
                let _ = reply.send(registry.count());
            }
            ControllerRequest::GetDisconnectTx { id, reply } => {
                let tx = registry.get_mut(&id).and_then(|r| r.disconnect_tx.take());
                let _ = reply.send(tx);
            }
            ControllerRequest::Snapshot { reply } => {
                let snaps = registry
                    .all_ids()
                    .into_iter()
                    .filter_map(|id| {
                        registry.get(&id).map(|r| ControllerSnapshot {
                            id: id.clone(),
                            name: r.name.clone(),
                            subscribed_modules: r.subscribed_modules.clone(),
                        })
                    })
                    .collect();
                let _ = reply.send(snaps);
            }
        }
    }
}

#[derive(Clone)]
pub struct ControllerHandle {
    tx: mpsc::Sender<ControllerRequest>,
}

impl ControllerHandle {
    pub fn new(tx: mpsc::Sender<ControllerRequest>) -> Self {
        Self { tx }
    }

    pub async fn add(&self, id: String, record: ControllerRecord) {
        let _ = self.tx.send(ControllerRequest::Add { id, record }).await;
    }

    pub async fn remove(&self, id: &str) -> Option<ControllerRecord> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::Remove { id: id.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn get_name(&self, id: &str) -> Option<String> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::GetName { id: id.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn is_authenticated(&self, id: &str) -> bool {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::IsAuthenticated { id: id.into(), reply }).await;
        rx.await.unwrap_or(false)
    }

    pub async fn set_authenticated(&self, id: &str, name: String) {
        let _ = self.tx.send(ControllerRequest::SetAuthenticated { id: id.into(), name }).await;
    }

    pub async fn get_tcp_tx(&self, id: &str) -> Option<mpsc::Sender<String>> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::GetTcpTx { id: id.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn add_subscription(&self, id: &str, module: String) {
        let _ = self.tx.send(ControllerRequest::AddSubscription { id: id.into(), module }).await;
    }

    pub async fn remove_subscription(&self, id: &str, module: String) {
        let _ = self.tx.send(ControllerRequest::RemoveSubscription { id: id.into(), module }).await;
    }

    pub async fn is_subscribed(&self, id: &str, module: &str) -> bool {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::IsSubscribed { id: id.into(), module: module.into(), reply }).await;
        rx.await.unwrap_or(false)
    }

    pub async fn get_subscribed_modules(&self, id: &str) -> HashSet<String> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::GetSubscribedModules { id: id.into(), reply }).await;
        rx.await.unwrap_or_default()
    }

    pub async fn subscribers_of(&self, module: &str) -> Vec<String> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::SubscribersOf { module: module.into(), reply }).await;
        rx.await.unwrap_or_default()
    }

    pub async fn all_ids(&self) -> Vec<String> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::AllIds { reply }).await;
        rx.await.unwrap_or_default()
    }

    pub async fn count(&self) -> usize {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::Count { reply }).await;
        rx.await.unwrap_or(0)
    }

    pub async fn get_disconnect_tx(&self, id: &str) -> Option<oneshot::Sender<()>> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::GetDisconnectTx { id: id.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn snapshot(&self) -> Vec<ControllerSnapshot> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ControllerRequest::Snapshot { reply }).await;
        rx.await.unwrap_or_default()
    }
}
