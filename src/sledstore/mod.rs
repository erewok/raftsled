//! This sled backend storage implement the v2 storage API: [`RaftLogStorage`] and
//! [`RaftStateMachine`] traits. Its state machine is pure in-memory store with persisted
//! snapshot. In other words, `applying` a log entry does not flush data to disk at once.
//! These data will be flushed to disk when a snapshot is created.
//! This is based on the rocks-db implementation from the openraft examples
//! From: https://github.com/databendlabs/openraft/blob/c4a47d1ac1e8f5a136f854d9ca29c4695c3f2cfa/examples/rocksstore/src/lib.rs
use std::path::Path;
use std::sync::Arc;

use openraft::RaftTypeConfig;

pub mod log_store;
pub mod meta;
pub mod state_machine;


/// Create a pair of `SledLogStore` and `SledStateMachine` that are backed by a same sled db
/// instance.
pub async fn new<C, P: AsRef<Path>>(db_path: P) -> (log_store::SledLogStore<C>, state_machine::SledStateMachine)
where
    C: RaftTypeConfig,
{
    let _db = sled::open(db_path).unwrap();
    let db = Arc::new(_db);
    (
        log_store::SledLogStore::new(db.clone()),
        state_machine::SledStateMachine::new(db).await,
    )
}
