//! Controller-disconnect auto-cleanup (base spec §5.2, §14.3). Re-derived from V3.
//! Both registries (module subscriptions + bus) are cleaned independently.

use crate::actor::Handles;

pub async fn handle_controller_disconnected(controller_id: &str, handles: &Handles) {
    let Some(rec) = handles.controllers.remove(controller_id).await else {
        return;
    };

    tracing::info!(controller = %controller_id, name = %rec.name, modules = rec.subscribed_modules.len(), "controller disconnected");

    // Decrement demand-module reference counts for every module this controller was subscribed to.
    for module_name in &rec.subscribed_modules {
        handles.modules.decrement_ref(module_name).await;
    }

    // Remove bus subscriptions using the correct subscriber_id format (§5.2).
    let sub_id = format!("controller:{}:{}", rec.name, controller_id);
    handles.bus.remove_subscriber(&sub_id).await;
}
