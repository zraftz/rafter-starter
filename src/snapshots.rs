//! Shared ownership of the file store selected by the runtime.

use std::sync::{Arc, Mutex, MutexGuard};

use rafter::{
    PendingSnapshotTransfer, RaftSnapshot, SnapshotChunkRequest, SnapshotChunkSource,
    StagedSnapshotChunk,
};
use rafter_storage::{
    FileRaftSnapshotStore, PersistedRaftSnapshot, RaftSnapshotStore, RaftSnapshotStoreWriteError,
};

#[derive(Clone)]
pub(crate) struct Snapshots(Arc<Mutex<FileRaftSnapshotStore>>);

impl Snapshots {
    pub(crate) fn new(store: FileRaftSnapshotStore) -> Self {
        Self(Arc::new(Mutex::new(store)))
    }

    pub(crate) fn read_installed(&self, request: SnapshotChunkRequest<'_>) -> Option<Vec<u8>> {
        self.0
            .lock()
            .expect("snapshot store mutex poisoned")
            .snapshot_chunk(request)
    }

    fn lock_for_write(
        &self,
    ) -> Result<MutexGuard<'_, FileRaftSnapshotStore>, RaftSnapshotStoreWriteError> {
        self.0
            .lock()
            .map_err(|_| RaftSnapshotStoreWriteError::StoreRequiresReopen)
    }
}

impl RaftSnapshotStore for Snapshots {
    fn write_snapshot(
        &mut self,
        snapshot: PersistedRaftSnapshot,
    ) -> Result<(), RaftSnapshotStoreWriteError> {
        self.lock_for_write()?.write_snapshot(snapshot)
    }

    fn write_snapshot_from_source(
        &mut self,
        snapshot: &RaftSnapshot,
        source: &dyn SnapshotChunkSource,
    ) -> Result<(), RaftSnapshotStoreWriteError> {
        self.lock_for_write()?
            .write_snapshot_from_source(snapshot, source)
    }

    fn current_snapshot(&self) -> Option<RaftSnapshot> {
        self.0
            .lock()
            .expect("snapshot store mutex poisoned")
            .current_snapshot()
    }

    fn stage_snapshot_chunk(
        &mut self,
        chunk: &StagedSnapshotChunk,
    ) -> Result<(), RaftSnapshotStoreWriteError> {
        self.lock_for_write()?.stage_snapshot_chunk(chunk)
    }

    fn promote_staged_snapshot(
        &mut self,
        snapshot: &RaftSnapshot,
    ) -> Result<(), RaftSnapshotStoreWriteError> {
        self.lock_for_write()?.promote_staged_snapshot(snapshot)
    }

    fn clear_pending_snapshot_transfer(&mut self) -> Result<(), RaftSnapshotStoreWriteError> {
        self.lock_for_write()?.clear_pending_snapshot_transfer()
    }

    fn current_pending_snapshot_transfer(&self) -> Option<PendingSnapshotTransfer> {
        self.0
            .lock()
            .expect("snapshot store mutex poisoned")
            .current_pending_snapshot_transfer()
    }
}

impl SnapshotChunkSource for Snapshots {
    fn snapshot_chunk(&self, request: SnapshotChunkRequest<'_>) -> Option<Vec<u8>> {
        // A busy store can decline a read. In particular, a source backed by
        // this same handle must not reenter the lock during streamed writes.
        self.0.try_lock().ok()?.snapshot_chunk(request)
    }
}
