use std::collections::BTreeSet;

use openraft::alias::{LogIdOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::RaftLogStorage;
use openraft::storage::RaftStateMachine;
use openraft::storage::StorageHelper;
use openraft::testing::log::StoreBuilder;
use openraft::testing::log::Suite;
use openraft::vote::{RaftLeaderId, RaftLeaderIdExt, RaftVote};
use openraft::{Entry, Membership, RaftLogReader, RaftTypeConfig, StorageError};
use tempfile::TempDir;

use raftsled::sledstore::log_store::SledLogStore;
use raftsled::sledstore::state_machine::{SledStateMachine, TypeConfig};

/// Helper to construct a `BTreeSet` of `C::NodeId` from numbers.
macro_rules! btreeset {
    ($($key:expr,)+) => (btreeset!($($key),+));
    ( $($key:expr),* ) => {{
        let mut _set: BTreeSet<u64> = BTreeSet::new();
        $( _set.insert($key); )*
        _set
    }};
}

struct SledBuilder {}

impl StoreBuilder<TypeConfig, SledLogStore<TypeConfig>, SledStateMachine, TempDir> for SledBuilder {
    async fn build(
        &self,
    ) -> Result<(TempDir, SledLogStore<TypeConfig>, SledStateMachine), StorageError<TypeConfig>>
    {
        let td = TempDir::new().expect("couldn't create temp dir");
        let (log_store, sm) = raftsled::sledstore::new(td.path()).await;
        Ok((td, log_store, sm))
    }
}

#[tokio::test]
pub async fn test_sled_store() -> Result<(), StorageError<TypeConfig>> {
    Suite::test_all(SledBuilder {}).await?;
    Ok(())
}

fn log_id(term: u64, node_id: u64, index: u64) -> LogIdOf<TypeConfig> {
    LogIdOf::<TypeConfig>::new(
        <TypeConfig as RaftTypeConfig>::LeaderId::new_committed(term.into(), node_id.into()),
        index,
    )
}

/// Create a blank log entry with node_id 0 for test.
pub fn make_entry(term: u64, index: u64) -> Entry<TypeConfig> {
    <TypeConfig as RaftTypeConfig>::Entry::new_blank(log_id(term, 0, index))
}

/// Create a membership entry with node_id 0 for test.
fn membership_ent(
    term: <TypeConfig as RaftTypeConfig>::Term,
    node_id: u64,
    index: u64,
    bs: BTreeSet<<TypeConfig as RaftTypeConfig>::NodeId>,
) -> <TypeConfig as RaftTypeConfig>::Entry {
    <TypeConfig as RaftTypeConfig>::Entry::new_membership(
        log_id(term, node_id, index),
        Membership::new_with_defaults(vec![bs], []),
    )
}

#[tokio::test]
pub async fn save_vote() -> Result<(), StorageError<TypeConfig>> {
    let builder = SledBuilder {};
    let (_g, mut store, _sm) = builder.build().await?;
    let leader_id =
        <raftsled::sledstore::state_machine::TypeConfig as RaftTypeConfig>::LeaderId::new(
            100u64.into(),
            1u64.into(),
        );
    let vote = RaftVote::from_leader_id(leader_id, false);
    store.save_vote(&vote).await?;

    let got: Option<VoteOf<TypeConfig>> = store.read_vote().await?;

    assert_eq!(Some(vote), got);
    Ok(())
}

#[tokio::test]
pub async fn test_apply() -> Result<(), StorageError<TypeConfig>> {
    let builder = SledBuilder {};
    let (_g, mut store, mut sm) = builder.build().await?;
    let entries = [make_entry(1, 1), membership_ent(1, 0, 2, btreeset! {3,4,5})];
    let resp = &sm.apply(entries).await?;

    let mem = StorageHelper::new(&mut store, &mut sm)
        .last_membership_in_log(0)
        .await?;

    assert!(mem.is_empty());
    Ok(())
}
