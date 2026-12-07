//! Owns a durable replica and drives peer messages, ticks, and client futures.

use std::{
    fs::{self, File},
    future::Future,
    io,
    path::{Path, PathBuf},
    task::{Context, Poll, Waker},
    thread,
    time::{Duration, Instant},
};

use rafter::{
    ApplicationSnapshotKind, ApplicationSnapshotMetadata, ApplicationSnapshotVersion, LogIndex,
    Message, NodeConfig, NodeId, RaftSnapshotMetadata, Role, SnapshotGroupId, Term,
};
use rafter_app::{
    group::RaftGroup,
    state_machine::{ApplicationSnapshot, ReplicatedStateMachine},
};
use rafter_runtime::DurableRaftNode;
use rafter_service::{
    DriverUnavailableReason, InboundEnvelopeError, ReadConsistency, ReadError,
    TransportDriverOptions, TransportRaftDriver, WriteError,
};
use rafter_storage::{
    FileRaftHardStateStore, FileRaftLogSegment, FileRaftNodeStores, PersistedRaftSnapshot,
    RaftHardStateStore,
};
use rafter_transport_tls::{TlsPeerDirectory, TlsSender};

use crate::{
    checkpoint,
    kv::{Kv, SNAPSHOT_KIND, SNAPSHOT_VERSION},
    node_directory,
    peer::{self, GroupCodec, PeerTransport},
    snapshots::Snapshots,
    Result, GROUP_ID, NODE_IDS,
};

const TICK: Duration = Duration::from_millis(75);
pub(crate) const LOOP_PAUSE: Duration = Duration::from_millis(5);
pub(crate) const CLIENT_DEADLINE: Duration = Duration::from_secs(5);

type Runtime = DurableRaftNode<FileRaftHardStateStore, FileRaftLogSegment, Snapshots>;
type Driver = TransportRaftDriver<
    String,
    Kv,
    Runtime,
    TlsSender<String, GroupCodec>,
    TlsPeerDirectory<String>,
>;

pub(crate) struct Replica {
    driver: Driver,
    transport: PeerTransport,
    checkpoint_path: PathBuf,
    checkpoint_epoch: u64,
    snapshot_chunks_received: u64,
    next_tick: Instant,
}

impl Replica {
    pub(crate) fn open(root: &Path, node_id: NodeId, base: u16) -> Result<Self> {
        let directory = node_directory(root, node_id);
        fs::create_dir_all(&directory)?;
        File::open(root)?.sync_all()?;
        let (hard, log, snapshots) =
            FileRaftNodeStores::open_repairing_uncommitted_log_tail(&directory)?.into_parts();
        let hard_state = hard.current();
        let fresh = hard_state.current_term == Term(0) && hard_state.commit_index == LogIndex(0);
        let checkpoint_path = directory.join("peer-control.state");
        let provision = fresh && !checkpoint_path.try_exists()?;
        let checkpoint = checkpoint::load(&checkpoint_path, GROUP_ID, fresh)?;

        let snapshots = Snapshots::new(snapshots);
        let mut app = Kv::open(directory.join("application.state"), snapshots.clone())?;
        let peers = NODE_IDS
            .into_iter()
            .filter(|peer| *peer != node_id)
            .collect();
        let config = NodeConfig::new(node_id, peers, 8)?;
        let (runtime, replay) = Runtime::recover_with_storage_and_snapshot_store_applied_through(
            config,
            hard,
            log,
            snapshots.clone(),
            app.applied_index()?,
        )?
        .into_parts();
        if let Some(snapshot) = runtime.snapshot() {
            let index = snapshot.metadata.last_included_index;
            if app.applied_index()? < index {
                app.install_snapshot(ApplicationSnapshot {
                    applied_index: index,
                    payload: Vec::new(),
                    raft_snapshot: Some(snapshot.clone()),
                })?;
            }
        }
        let applied = app.applied_index()?;
        let group =
            RaftGroup::with_applied_index(GROUP_ID.to_owned(), node_id, runtime, app, applied);
        if provision {
            peer::provision(root, node_id)?;
        }
        let (transport, validator) = peer::bind(root, node_id, base, snapshots)?;
        let driver = Driver::with_control_plane_checkpoint(
            group,
            replay,
            transport.sender(),
            validator,
            TransportDriverOptions::default(),
            checkpoint,
        )?;
        if driver.with_group(|group| group.state_machine().applied_index())??
            < driver.committed_application_index()?
        {
            return Err(
                io::Error::other("recovery left a committed application entry unapplied").into(),
            );
        }
        checkpoint::save(&checkpoint_path, &driver.control_plane_checkpoint())?;
        let checkpoint_epoch = driver.control_plane_checkpoint_epoch();
        transport.start()?;
        Ok(Self {
            driver,
            transport,
            checkpoint_path,
            checkpoint_epoch,
            snapshot_chunks_received: 0,
            next_tick: Instant::now() + TICK,
        })
    }

    pub(crate) fn advance(&mut self) -> Result<()> {
        for envelope in self.transport.inbound().drain(128)? {
            if matches!(envelope.message, Message::InstallSnapshotChunk(_)) {
                self.snapshot_chunks_received = self.snapshot_chunks_received.saturating_add(1);
            }
            let delivered = self.driver.deliver(envelope);
            self.persist_checkpoint()?;
            match delivered {
                Ok(()) => {}
                Err(InboundEnvelopeError::Driver { source, .. }) => return Err(source.into()),
                Err(error) => eprintln!("discarded peer message: {error}"),
            }
        }
        if Instant::now() >= self.next_tick {
            let ticked = self.driver.tick();
            self.persist_checkpoint()?;
            ticked?;
            self.next_tick = Instant::now() + TICK;
        }
        let driven = self.driver.drive_pending_reads();
        self.persist_checkpoint()?;
        driven?;
        Ok(())
    }

    pub(crate) fn status(&self) -> Result<String> {
        Ok(self.driver.with_group(|group| {
            let status = group.metrics();
            format!(
                "OK status role={:?} term={} commit={} applied={} snapshot={}",
                status.role,
                status.term.0,
                status.commit_index.0,
                status.applied_index.0,
                status.snapshot_index.0,
            )
        })?)
    }

    pub(crate) fn diagnostics(&self) -> Result<String> {
        let (raft, snapshot, (source_resolved, source_refused)) =
            self.driver.with_group(|group| {
                let runtime = group.runtime();
                (
                    group.metrics(),
                    runtime.snapshot_transfer_status(),
                    runtime.snapshot_store().source_counters(),
                )
            })?;
        let mut peers = Vec::new();
        for node in NODE_IDS.into_iter().filter(|node| *node != raft.node_id) {
            peers.push(self.transport.peer_diagnostics(&peer::peer_id(node)?)?);
        }
        let transport = self.transport.diagnostics();
        let queues = self.transport.queue_depths()?;
        let terminal_failure = self.transport.terminal_failure();
        let refused_sends = self.driver.refused_sends();
        let received_chunks = self.snapshot_chunks_received;
        Ok(format!(
            "OK diagnostics raft={raft:?} snapshot={snapshot:?} \
             source_resolved={source_resolved} source_refused={source_refused} \
             received_chunks={received_chunks} refused_sends={refused_sends} \
             transport={transport:?} queues={queues:?} terminal_failure={terminal_failure:?} \
             peers={peers:?}"
        ))
    }

    pub(crate) fn admission(&self, draining: Option<bool>) -> Result<String> {
        let handle = self.driver.handle();
        let status = match draining {
            Some(true) => handle.begin_drain()?,
            Some(false) => handle.cancel_drain()?,
            None => handle.drain_status()?,
        };
        Ok(format!(
            "OK drain draining={} pending_reads={} pending_writes={}",
            status.draining, status.pending_reads, status.pending_writes
        ))
    }

    pub(crate) fn transfer(&mut self, target: NodeId) -> Result<String> {
        let handle = self.driver.handle();
        self.wait(handle.transfer_leadership(target))?
            .ok_or_else(|| io::Error::other("leadership transfer acceptance timed out"))??;
        Ok(format!("OK transfer target={}", target.0))
    }

    pub(crate) fn put(&mut self, key: String, value: String) -> Result<String> {
        let handle = self.driver.handle();
        Ok(match self.wait(handle.write((key, value)))? {
            Some(Ok(receipt)) if receipt.result => format!("OK put index={}", receipt.index.0),
            Some(Ok(_)) => "ERR key capacity reached".to_owned(),
            Some(Err(WriteError::Unavailable {
                reason: DriverUnavailableReason::Draining,
            })) => "ERR maintenance admission closed".to_owned(),
            Some(Err(error)) => format!("ERR {error}"),
            None => "ERR write outcome is unknown after timeout".to_owned(),
        })
    }

    pub(crate) fn get(&mut self, key: String) -> Result<String> {
        let handle = self.driver.handle();
        Ok(
            match self.wait(handle.read(key, ReadConsistency::Linearizable))? {
                Some(Ok(receipt)) => match receipt.result {
                    Some(value) => format!("OK value {value}"),
                    None => "OK missing".to_owned(),
                },
                Some(Err(ReadError::Unavailable {
                    reason: DriverUnavailableReason::Draining,
                })) => "ERR maintenance admission closed".to_owned(),
                Some(Err(error)) => format!("ERR {error}"),
                None => "ERR read timed out".to_owned(),
            },
        )
    }

    pub(crate) fn compact(&mut self) -> Result<String> {
        let (role, applied, previous_snapshot) = self.driver.with_group(|group| {
            let metrics = group.metrics();
            (metrics.role, metrics.applied_index, metrics.snapshot_index)
        })?;
        if role != Role::Leader {
            return Ok("ERR compaction requires the leader".to_owned());
        }
        if applied <= previous_snapshot {
            return Ok("ERR no new application state to compact".to_owned());
        }
        if !self.driver.pending_writes().is_empty() || !self.driver.pending_reads().is_empty() {
            return Ok("ERR compaction requires no outstanding client requests".to_owned());
        }

        let checkpoint = self.driver.control_plane_checkpoint();
        let mut parts = self.driver.release_group()?.into_parts();
        let term = parts
            .runtime
            .term_at_index(applied)
            .ok_or_else(|| io::Error::other("snapshot boundary term is absent"))?;
        let metadata = RaftSnapshotMetadata::new(
            SnapshotGroupId::new(GROUP_ID)?,
            parts.runtime.id(),
            applied,
            term,
            parts.runtime.current_term(),
            ApplicationSnapshotMetadata::new(
                ApplicationSnapshotKind::new(SNAPSHOT_KIND)?,
                ApplicationSnapshotVersion::new(SNAPSHOT_VERSION)?,
            ),
        )?;
        let snapshot = parts.state_machine.build_snapshot(applied)?;
        parts
            .runtime
            .compact_log_with_snapshot(PersistedRaftSnapshot {
                metadata,
                application_payload: snapshot.payload,
            })?;
        let adopted = self.driver.adopt_group_with_checkpoint(
            RaftGroup::from_parts(parts, applied),
            Vec::new(),
            checkpoint,
        );
        self.persist_checkpoint()?;
        adopted?;
        Ok(format!("OK compact snapshot={}", applied.0))
    }

    pub(crate) fn shutdown(mut self) -> Result<()> {
        let handle = self.driver.handle();
        let shutdown = self.wait(handle.shutdown());
        self.transport.join()?;
        shutdown?.ok_or_else(|| io::Error::other("driver shutdown timed out"))??;
        Ok(())
    }

    fn persist_checkpoint(&mut self) -> Result<()> {
        let epoch = self.driver.control_plane_checkpoint_epoch();
        if epoch != self.checkpoint_epoch {
            checkpoint::save(
                &self.checkpoint_path,
                &self.driver.control_plane_checkpoint(),
            )?;
            self.checkpoint_epoch = epoch;
        }
        Ok(())
    }

    fn wait<F: Future>(&mut self, future: F) -> Result<Option<F::Output>> {
        let mut future = std::pin::pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        let deadline = Instant::now() + CLIENT_DEADLINE;
        loop {
            let polled = future.as_mut().poll(&mut context);
            self.persist_checkpoint()?;
            if let Poll::Ready(output) = polled {
                return Ok(Some(output));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            self.advance()?;
            thread::sleep(LOOP_PAUSE);
        }
    }
}
