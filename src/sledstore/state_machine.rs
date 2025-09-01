use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::Cursor;

use std::sync::Arc;

use openraft::AnyError;
use openraft::Entry;
use openraft::EntryPayload;
use openraft::LogId;
use openraft::RaftSnapshotBuilder;
use openraft::SnapshotMeta;
use openraft::StorageError;
use openraft::StoredMembership;
use openraft::alias::SnapshotDataOf;
use openraft::entry::RaftEntry;
use openraft::storage::RaftStateMachine;
use openraft::storage::Snapshot;
use rand::Rng;
use serde::Deserialize;
use serde::Serialize;
use sled::{Db, Tree};

use crate::encoding::get_bincode_config;

pub type SledNodeId = u64;

openraft::declare_raft_types!(
    /// Declare the type configuration.
    pub TypeConfig:
        D = SledRequest,
        R = SledResponse,
);

/**
 * Here you will set the types of request that will interact with the raft nodes.
 * For example the `Set` will be used to write data (key and value) to the raft database.
 * The `AddNode` will append a new node to the current existing shared list of nodes.
 * You will want to add any request that can write data in all nodes here.
 */
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum SledRequest {
    Set { key: String, value: Vec<u8> },
}

/**
 * Here you will defined what type of answer you expect from reading the data of a node.
 * In this example it will return a optional value from a given key in
 * the `SledRequest.Set`.
 */
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SledResponse {
    pub value: Option<Vec<u8>>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct SledSnapshot {
    pub meta: SnapshotMeta<TypeConfig>,

    /// The data of the state machine at the time of this snapshot.
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StateMachine {
    pub last_applied_log: Option<LogId<TypeConfig>>,

    pub last_membership: StoredMembership<TypeConfig>,

    /// Application data.
    pub data: BTreeMap<String, Vec<u8>>,
}

// TODO: restore state from snapshot
/// State machine in this implementation is a pure in-memory store.
/// It depends on the latest snapshot to restore the state when restarted.
#[derive(Debug, Clone)]
pub struct SledStateMachine {
    db: Arc<Db>,
    sm: StateMachine,
}

impl SledStateMachine {
    pub async fn new(db: Arc<Db>) -> SledStateMachine {
        let mut state_machine = Self {
            db,
            sm: Default::default(),
        };
        let snapshot = state_machine.get_current_snapshot().await.unwrap();

        // Restore previous state from snapshot
        if let Some(s) = snapshot {
            // bincode::serde::decode_from_slice(s.snapshot.get_ref(), get_bincode_config())
            let prev: StateMachine =
                bincode::serde::decode_from_slice(s.snapshot.get_ref(), get_bincode_config())
                    .map(|t| t.0)
                    .unwrap();
            state_machine.sm = prev;
        }

        state_machine
    }
    fn sm_meta_tree(&self) -> Tree {
        self.db.open_tree("sm_meta").unwrap()
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SledStateMachine {
    #[tracing::instrument(level = "trace", skip(self))]
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<TypeConfig>> {
        // Serialize the data of the state machine.
        let data = bincode::serde::encode_to_vec(&self.sm, get_bincode_config())
            .map_err(|e| StorageError::read_state_machine(&e))?;

        let last_applied_log = self.sm.last_applied_log;
        let last_membership = self.sm.last_membership.clone();

        // Generate a random snapshot index.
        let snapshot_idx: u64 = rand::rng().random_range(0..1000);

        let snapshot_id = if let Some(last) = last_applied_log {
            format!(
                "{}-{}-{}",
                last.committed_leader_id(),
                last.index(),
                snapshot_idx
            )
        } else {
            format!("--{}", snapshot_idx)
        };

        let meta = SnapshotMeta {
            last_log_id: last_applied_log,
            last_membership,
            snapshot_id,
        };

        let snapshot = SledSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        };

        let serialized_snapshot = bincode::serde::encode_to_vec(&snapshot, get_bincode_config())
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e)))?;

        self.sm_meta_tree()
            .insert(b"snapshot", serialized_snapshot)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e)))?;

        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for SledStateMachine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<TypeConfig>>, StoredMembership<TypeConfig>), StorageError<TypeConfig>>
    {
        Ok((self.sm.last_applied_log, self.sm.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<SledResponse>, StorageError<TypeConfig>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
    {
        let entries_iter = entries.into_iter();
        let mut res = Vec::with_capacity(entries_iter.size_hint().0);

        let sm = &mut self.sm;

        for entry in entries_iter {
            tracing::debug!(%entry.log_id, "replicate to sm");

            sm.last_applied_log = Some(entry.log_id());

            match entry.payload {
                EntryPayload::Blank => res.push(SledResponse { value: None }),
                EntryPayload::Normal(ref req) => match req {
                    SledRequest::Set { key, value } => {
                        sm.data.insert(key.clone(), value.clone());
                        res.push(SledResponse {
                            value: Some(value.clone()),
                        })
                    }
                },
                EntryPayload::Membership(ref mem) => {
                    sm.last_membership = StoredMembership::new(Some(entry.log_id), mem.clone());
                    res.push(SledResponse { value: None })
                }
            };
        }
        Ok(res)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<SnapshotDataOf<TypeConfig>, StorageError<TypeConfig>> {
        Ok(Cursor::new(Vec::new()))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<TypeConfig>,
        snapshot: SnapshotDataOf<TypeConfig>,
    ) -> Result<(), StorageError<TypeConfig>> {
        tracing::info!(
            { snapshot_size = snapshot.get_ref().len() },
            "decoding snapshot for installation"
        );

        let new_snapshot = SledSnapshot {
            meta: meta.clone(),
            data: snapshot.into_inner(),
        };

        // Update the state machine.
        let updated_state_machine: StateMachine =
            bincode::serde::decode_from_slice(&new_snapshot.data, get_bincode_config())
                .map(|t| t.0)
                .map_err(|e| {
                    StorageError::read_snapshot(Some(new_snapshot.meta.signature()), &e)
                })?;

        self.sm = updated_state_machine;

        // Save snapshot

        let serialized_snapshot =
            bincode::serde::encode_to_vec(&new_snapshot, get_bincode_config()).map_err(|e| {
                StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e))
            })?;

        self.sm_meta_tree()
            .insert(b"snapshot", serialized_snapshot)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e)))?;

        self.sm_meta_tree()
            .flush_async()
            .await
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), &e))?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<TypeConfig>> {
        let x = self
            .sm_meta_tree()
            .get(b"snapshot")
            .map_err(|e| StorageError::write_snapshot(None, AnyError::new(&e)))?;

        let bytes = match x {
            Some(x) => x,
            None => return Ok(None),
        };

        let snapshot: SledSnapshot =
            bincode::serde::decode_from_slice(&bytes, get_bincode_config())
                .map(|t| t.0)
                .map_err(|e| StorageError::write_snapshot(None, AnyError::new(&e)))?;

        let data = snapshot.data.clone();

        Ok(Some(Snapshot {
            meta: snapshot.meta,
            snapshot: Cursor::new(data),
        }))
    }
}
