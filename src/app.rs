use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use openraft::Config;
use openraft::network;
use tokio::sync::RwLock;

use crate::app_store::new_storage;
use crate::types::NodeId;
use crate::types::Raft;

// Representation of an application state. This struct can be shared around to share
// instances of raft, store and more.
pub struct App {
    pub id: NodeId,
    pub addr: String,
    pub raft: Raft,
    pub key_values: Arc<RwLock<BTreeMap<String, Vec<u8>>>>,
    pub config: Arc<Config>,
}

pub async fn start_raft_node<P>(node_id: NodeId, dir: P, addr: String) -> std::io::Result<()>
where
    P: AsRef<Path>,
{
    // Create a configuration for the raft instance.
    let config = Config {
        heartbeat_interval: 250,
        election_timeout_min: 299,
        ..Default::default()
    };

    let config = Arc::new(config.validate().unwrap());

    let (log_store, state_machine_store) = new_storage(&dir).await;

    let kvs = state_machine_store.data.kvs.clone();

    // Define the networking interface
    let network = todo!();

    // Create a local raft instance.
    // let raft = openraft::Raft::new(node_id, config.clone(), network, log_store, state_machine_store).await.unwrap();

    todo!()
}
