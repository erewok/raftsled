use openraft::testing::log::StoreBuilder;
use openraft::testing::log::Suite;
use openraft::StorageError;
use tempfile::TempDir;

use raftsled::sledstore::log_store::SledLogStore;
use raftsled::sledstore::state_machine::{SledStateMachine, TypeConfig};


struct SledBuilder {}

impl StoreBuilder<TypeConfig, SledLogStore<TypeConfig>, SledStateMachine, TempDir> for SledBuilder {
    async fn build(&self) -> Result<(TempDir, SledLogStore<TypeConfig>, SledStateMachine), StorageError<TypeConfig>> {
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