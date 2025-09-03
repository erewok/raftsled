use std::error::Error;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::ops::RangeBounds;
use std::sync::Arc;

use openraft::LogState;
use openraft::OptionalSend;
use openraft::RaftLogReader;
use openraft::RaftTypeConfig;
use openraft::StorageError;
use openraft::alias::EntryOf;
use openraft::alias::LogIdOf;
use openraft::alias::VoteOf;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::storage::RaftLogStorage;

use sled::{Db, Tree};

use super::meta::{LastPurged, StoreMeta, Vote};
use crate::encoding::{bin_to_id, get_bincode_config, id_to_bin};

#[derive(Debug, Clone)]
pub struct SledLogStore<C>
where
    C: RaftTypeConfig,
{
    db: Arc<Db>,
    _p: PhantomData<C>,
}

impl<C> SledLogStore<C>
where
    C: RaftTypeConfig,
{
    pub fn new(db: Arc<Db>) -> Self {
        Self {
            db,
            _p: Default::default(),
        }
    }

    fn meta_tree(&self) -> Tree {
        self.db.open_tree("meta").unwrap()
    }

    fn logs_tree(&self) -> Tree {
        self.db.open_tree("logs").unwrap()
    }

    /// Get a store metadata.
    ///
    /// It returns `None` if the store does not have such a metadata stored.
    fn get_meta<M: StoreMeta<C>>(&self) -> Result<Option<M::Value>, StorageError<C>> {
        let bytes = self.meta_tree().get(M::KEY).map_err(M::read_err)?;

        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let t: <M as StoreMeta<C>>::Value =
            bincode::serde::decode_from_slice(&bytes, get_bincode_config())
                .map(|t| t.0)
                .map_err(M::read_err)?;
        Ok(Some(t))
    }

    /// Save a store metadata.
    fn put_meta<M: StoreMeta<C>>(&self, value: &M::Value) -> Result<(), StorageError<C>> {
        let bytes = bincode::serde::encode_to_vec(value, get_bincode_config())
            .map_err(|e| M::write_err(value, e))?;
        self.meta_tree()
            .insert(M::KEY, bytes)
            .map_err(|e| M::write_err(value, e))?;

        Ok(())
    }
}

impl<C> RaftLogReader<C> for SledLogStore<C>
where
    C: RaftTypeConfig,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<C>> {
        let start = match range.start_bound() {
            std::ops::Bound::Included(x) => *x,
            std::ops::Bound::Excluded(x) => *x + 1,
            std::ops::Bound::Unbounded => 0,
        };

        let mut res = Vec::new();
        for item_res in self.logs_tree().iter().skip(start as usize) {
            let (id, val) = item_res.map_err(read_logs_err)?;

            let id = bin_to_id(&id);
            if !range.contains(&id) {
                break;
            }

            let entry: EntryOf<C> = bincode::serde::decode_from_slice(val.as_ref(), get_bincode_config())
                .map(|t| t.0)
                .map_err(|e| {
                    tracing::error!("Failed to get_log_state, {}", &e);
                    read_logs_err(e)
                })?;

            assert_eq!(id, entry.index());

            res.push(entry);
        }
        Ok(res)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, StorageError<C>> {
        self.get_meta::<Vote>()
    }
}

impl<C> RaftLogStorage<C> for SledLogStore<C>
where
    C: RaftTypeConfig,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, StorageError<C>> {
        let last = self.logs_tree().iter().last();
        let last_log_id = match last {
            None => None,
            Some(Err(e)) => return Err(read_logs_err(e)),
            Some(Ok((res, _))) => {
                let entry: EntryOf<C> =
                    bincode::serde::decode_from_slice(res.as_ref(), get_bincode_config())
                        .map(|t| t.0)
                        .map_err(|e| {
                            tracing::error!("Failed to get_log_state, {}", &e);
                            read_logs_err(e)
                        })?;
                Some(entry.log_id())
            }
        };

        let last_purged_log_id = self.get_meta::<LastPurged>()?;

        let last_log_id = match last_log_id {
            None => last_purged_log_id.clone(),
            Some(x) => Some(x),
        };

        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), StorageError<C>> {
        self.put_meta::<Vote>(vote)?;
        self.meta_tree()
            .flush_async()
            .await
            .map_err(|e| StorageError::write_vote(&e))?;

        Ok(())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), StorageError<C>>
    where
        I: IntoIterator<Item = EntryOf<C>> + Send,
    {
        for entry in entries {
            let id = id_to_bin(entry.index());
            assert_eq!(bin_to_id(&id), entry.index());
            self.logs_tree()
                .insert(
                    id,
                    bincode::serde::encode_to_vec(&entry, get_bincode_config())
                        .map_err(|e| StorageError::write_logs(&e))?,
                )
                .map_err(|e| StorageError::write_logs(&e))?;
        }

        self.logs_tree()
            .flush_async()
            .await
            .map_err(|e| StorageError::write_logs(&e))?;

        // If there is error, the callback will be dropped.
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
        tracing::debug!("truncate: [{:?}, +oo)", log_id);

        let from = id_to_bin(log_id.index());
        for result in self.logs_tree().range(from..) {
            match result {
                Ok((key, _)) => {
                    if let Err(e) = self.logs_tree().remove(key) {
                        tracing::error!("failed to remove log entry: {}", e);
                    }
                }
                Err(e) => {
                    tracing::error!("failed to read log entry: {}", e);
                }
            }
        }

        self.logs_tree()
            .flush_async()
            .await
            .map_err(|e| StorageError::write_logs(&e))?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
        tracing::debug!("delete_log: [0, {:?}]", log_id);

        // Write the last-purged log id before purging the logs.
        // The logs at and before last-purged log id will be ignored by openraft.
        // Therefore, there is no need to do it in a transaction.
        let to = id_to_bin(log_id.index());
        for result in self.logs_tree().range(..=to) {
            match result {
                Ok((key, _)) => {
                    if let Err(e) = self.logs_tree().remove(key) {
                        tracing::error!("failed to remove log entry: {}", e);
                    }
                }
                Err(e) => {
                    tracing::error!("failed to read log entry: {}", e);
                }
            }
        }
        self.put_meta::<LastPurged>(&log_id)?;

        self.logs_tree()
            .flush_async()
            .await
            .map_err(|e| StorageError::write_logs(&e))?;

        // Purging does not need to be persistent.
        Ok(())
    }
}

fn read_logs_err<C>(e: impl Error + 'static) -> StorageError<C>
where
    C: RaftTypeConfig,
{
    StorageError::read_logs(&e)
}
