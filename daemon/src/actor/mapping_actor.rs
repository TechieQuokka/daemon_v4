//! Mapping actor: owns the `IdControllerMap` exclusively. Re-derived from V3.

use crate::controller::mapping::{IdControllerMap, IdMapping};
use tokio::sync::{mpsc, oneshot};

pub enum MappingRequest {
    Insert { msg_id: String, controller_id: String, module_id: String },
    Consume { msg_id: String, reply: oneshot::Sender<Option<IdMapping>> },
    RemoveByModule { module_id: String, reply: oneshot::Sender<Vec<IdMapping>> },
    Len { reply: oneshot::Sender<usize> },
}

pub async fn run(mut rx: mpsc::Receiver<MappingRequest>) {
    let mut map = IdControllerMap::new();

    while let Some(req) = rx.recv().await {
        match req {
            MappingRequest::Insert { msg_id, controller_id, module_id } => {
                map.insert(msg_id, controller_id, module_id);
            }
            MappingRequest::Consume { msg_id, reply } => {
                let _ = reply.send(map.consume(&msg_id));
            }
            MappingRequest::RemoveByModule { module_id, reply } => {
                let _ = reply.send(map.remove_by_module(&module_id));
            }
            MappingRequest::Len { reply } => {
                let _ = reply.send(map.len());
            }
        }
    }
}

#[derive(Clone)]
pub struct MappingHandle {
    tx: mpsc::Sender<MappingRequest>,
}

impl MappingHandle {
    pub fn new(tx: mpsc::Sender<MappingRequest>) -> Self {
        Self { tx }
    }

    pub async fn insert(&self, msg_id: String, controller_id: String, module_id: String) {
        let _ = self.tx.send(MappingRequest::Insert { msg_id, controller_id, module_id }).await;
    }

    pub async fn consume(&self, msg_id: &str) -> Option<IdMapping> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(MappingRequest::Consume { msg_id: msg_id.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn remove_by_module(&self, module_id: &str) -> Vec<IdMapping> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(MappingRequest::RemoveByModule { module_id: module_id.into(), reply }).await;
        rx.await.unwrap_or_default()
    }

    pub async fn len(&self) -> usize {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(MappingRequest::Len { reply }).await;
        rx.await.unwrap_or(0)
    }

    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }
}
