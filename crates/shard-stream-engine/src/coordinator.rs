use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread::{self, JoinHandle};

use ordered_segment_map::DenseOrderedMap;
use shard_stream_core::{
    BatchId, LeaderEpoch, LogicalOffset, LogicalPartitionId, Placement, PlacementSequence,
    RecordId, Reservation, RingEpoch, SequencerState, ShardId, TopicId, TopicPartition,
    TopicSequencer,
};
use shard_stream_protocol::{
    AppendResponse, AtomicGroupIdentity, Durability, FetchMode, ProducerIdentity,
};
use shardlog::{
    CoordinatorJournal, DIGEST_XXH3_128, ExtentCatalogEntry, JournalEvent, ProducerSequence,
    StorageError,
};

use crate::{
    AtomicGroupInspection, AtomicGroupState, EngineConfig, EngineError, EngineResult,
    PartitionEpochs, PartitionReplicationPolicy, PartitionWatermarks, ProducerProgress,
    TopicConfig,
};

#[path = "coordinator_fetch.rs"]
mod bounded_fetch;
pub(crate) use bounded_fetch::Failure as BoundedFetchCoordinatorFailure;

#[path = "coordinator_resume.rs"]
mod bounded_resume;

#[path = "coordinator_origin_progress.rs"]
mod bounded_origin_progress;
#[cfg(test)]
pub(crate) use bounded_origin_progress::observe as observe_origin_progress;
pub(crate) use bounded_origin_progress::{
    Ticket as OriginProgressTicket, command_cost as origin_progress_command_cost,
};

mod catalog;
pub(crate) use catalog::apply_recovered_catalog_event;

#[cfg(unix)]
mod retention;
#[cfg(unix)]
pub(crate) use retention::{Checkpoint, CheckpointFacts, CheckpointFailure, bind_replayed};

mod proposal;
mod replica;
pub(crate) use proposal::{
    AppendIntent, CommitControl, CommitOutcome, PrepareOutcome, PreparedAppend,
};
pub(crate) use replica::{PrepareReplicaOutcome, PreparedReplica, ReplicaIntent};

const COORDINATOR_QUEUE_SLOTS: usize = 16_384;
const CONTROL_QUEUE_SLOTS: usize = 1_024;
const MAX_RECOVERED_GAP_BATCHES: u128 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BatchStatus {
    Pending,
    Committed,
    Unresolved,
    Aborted,
}

#[derive(Debug, Clone)]
struct BatchRuntime {
    reservation: Reservation,
    status: BatchStatus,
    durable_replicas: u32,
    replica_acks: u64,
    producer: Option<ProducerIdentity>,
    atomic_group: Option<AtomicGroupIdentity>,
    payload_digest: Option<[u8; 16]>,
    payload_bytes: u64,
    object_durable: bool,
    // Active unit owned by this real reservation through physical settlement.
    query_lineage_active: bool,
}

#[derive(Debug, Clone)]
struct AtomicGroupRuntime {
    state: AtomicGroupState,
    batch_ids: Vec<u128>,
    next_sequence: u64,
    payload_bytes: u64,
    record_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProducerCursor {
    epoch: u32,
    next_sequence: u64,
    failed: bool,
}

#[derive(Debug, Clone, Copy)]
struct DedupRecord {
    digest_algorithm: u8,
    payload_digest: [u8; 16],
    event_id: Option<RecordId>,
    record_count: u32,
    durable_replicas: u32,
    object_durable: bool,
    response: AppendResponse,
}

#[derive(Debug)]
pub(crate) struct CommittedBatchSet {
    first_batch_id: u128,
    len: usize,
    words: Vec<u64>,
}

impl CommittedBatchSet {
    fn new(first_batch_id: u128, len: usize) -> Self {
        Self {
            first_batch_id,
            len,
            words: vec![0; len.div_ceil(u64::BITS as usize)],
        }
    }

    fn insert(&mut self, batch_id: BatchId) {
        let Some(relative) = batch_id.get().checked_sub(self.first_batch_id) else {
            return;
        };
        let Ok(relative) = usize::try_from(relative) else {
            return;
        };
        if relative >= self.len {
            return;
        }
        self.words[relative / u64::BITS as usize] |= 1u64 << (relative % u64::BITS as usize);
    }

    pub(crate) fn contains(&self, batch_id: BatchId) -> bool {
        let Some(relative) = batch_id.get().checked_sub(self.first_batch_id) else {
            return false;
        };
        let Ok(relative) = usize::try_from(relative) else {
            return false;
        };
        relative < self.len
            && self.words[relative / u64::BITS as usize] & (1u64 << (relative % u64::BITS as usize))
                != 0
    }
}

/// Select the coordinator view without changing the public fetch modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FetchVisibility {
    Committed,
    Replication,
    SinkReplay,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct FetchBounds {
    pub(crate) physical_end: LogicalOffset,
    pub(crate) ordered_end: LogicalOffset,
    pub(crate) replicated_end: LogicalOffset,
}

impl FetchBounds {
    pub(crate) fn end_for(self, visibility: FetchVisibility, mode: FetchMode) -> LogicalOffset {
        match visibility {
            FetchVisibility::Committed => match mode {
                FetchMode::Replicated => self.replicated_end,
                FetchMode::Ordered | FetchMode::AsAvailable => self.ordered_end,
            },
            FetchVisibility::Replication | FetchVisibility::SinkReplay => self.physical_end,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VisibilityMode {
    Ordered,
    Replicated,
}

#[derive(Debug)]
pub(crate) struct PartitionState {
    query_lineage: Arc<crate::query_lineage::Source>,
    sequencer: TopicSequencer,
    log_start: LogicalOffset,
    #[cfg(unix)]
    checkpoint: Option<Checkpoint>,
    #[cfg(unix)]
    replayed_checkpoint: Option<CheckpointFacts>,
    batches: DenseOrderedMap<BatchRuntime>,
    replication_policy: PartitionReplicationPolicy,
    next_contiguous_batch: u128,
    contiguous_log_end: LogicalOffset,
    next_stable_batch: u128,
    last_stable_offset: LogicalOffset,
    // A failed write with an unknown outcome also leaves a Pending batch.
    // Only recovery can distinguish its durable records from a missing write.
    append_outcome_unknown: bool,
    next_replicated_batch: u128,
    replicated_high_watermark: LogicalOffset,
    atomic_groups: HashMap<u128, AtomicGroupRuntime>,
    finalized_groups: HashMap<u128, AtomicGroupState>,
    producers: HashMap<u128, ProducerCursor>,
    dedup: HashMap<(u128, u32, u64), DedupRecord>,
    ordered_waiters: BTreeMap<u64, Vec<SyncSender<EngineResult<()>>>>,
    replicated_waiters: BTreeMap<u64, Vec<SyncSender<EngineResult<()>>>>,
}

impl PartitionState {
    fn empty(sequencer: TopicSequencer, replication_policy: PartitionReplicationPolicy) -> Self {
        Self {
            query_lineage: Arc::new(crate::query_lineage::Source::default()),
            sequencer,
            log_start: LogicalOffset::new(0),
            #[cfg(unix)]
            checkpoint: None,
            #[cfg(unix)]
            replayed_checkpoint: None,
            batches: DenseOrderedMap::new(0),
            replication_policy,
            next_contiguous_batch: 0,
            contiguous_log_end: LogicalOffset::new(0),
            next_stable_batch: 0,
            last_stable_offset: LogicalOffset::new(0),
            append_outcome_unknown: false,
            next_replicated_batch: 0,
            replicated_high_watermark: LogicalOffset::new(0),
            atomic_groups: HashMap::new(),
            finalized_groups: HashMap::new(),
            producers: HashMap::new(),
            dedup: HashMap::new(),
            ordered_waiters: BTreeMap::new(),
            replicated_waiters: BTreeMap::new(),
        }
    }

    fn watermarks(&self) -> PartitionWatermarks {
        PartitionWatermarks {
            log_start: self.log_start,
            allocated_end: self.sequencer.next_offset(),
            contiguous_log_end: self.contiguous_log_end,
            replicated_high_watermark: self.replicated_high_watermark,
            last_stable_offset: self.last_stable_offset,
        }
    }

    fn fetch_bounds(&self, start_offset: LogicalOffset) -> EngineResult<FetchBounds> {
        if start_offset < self.log_start {
            return Err(EngineError::OffsetOutOfRange {
                requested: start_offset,
                log_start: self.log_start,
            });
        }
        Ok(FetchBounds {
            physical_end: self.contiguous_log_end,
            ordered_end: self.last_stable_offset,
            replicated_end: self.replicated_high_watermark.min(self.last_stable_offset),
        })
    }

    fn committed_candidates(
        &self,
        candidates: &[BatchId],
        visibility: FetchVisibility,
    ) -> EngineResult<CommittedBatchSet> {
        bounded_fetch::committed_candidates(self, candidates, visibility, None, usize::MAX)
            .map_err(bounded_fetch::Failure::into_engine_error)
    }

    fn advance_cached_watermarks(&mut self) {
        while let Some(batch) = self.batches.get(self.next_contiguous_batch) {
            if batch.reservation.first_offset != self.contiguous_log_end
                || batch.status == BatchStatus::Pending
            {
                break;
            }
            self.contiguous_log_end = next_offset(batch.reservation);
            self.next_contiguous_batch = self
                .next_contiguous_batch
                .checked_add(1)
                .expect("sequencer never exhausts the batch ID space");
        }

        while let Some(batch) = self.batches.get(self.next_stable_batch) {
            if batch.reservation.first_offset != self.last_stable_offset
                || matches!(batch.status, BatchStatus::Pending | BatchStatus::Unresolved)
            {
                break;
            }
            self.last_stable_offset = next_offset(batch.reservation);
            self.next_stable_batch = self
                .next_stable_batch
                .checked_add(1)
                .expect("sequencer never exhausts the batch ID space");
        }

        while let Some(batch) = self.batches.get(self.next_replicated_batch) {
            if batch.reservation.first_offset != self.replicated_high_watermark
                || batch.status == BatchStatus::Pending
                || (batch.status != BatchStatus::Aborted
                    && batch.durable_replicas < self.replication_policy.min_in_sync_replicas)
            {
                break;
            }
            self.replicated_high_watermark = next_offset(batch.reservation);
            self.next_replicated_batch = self
                .next_replicated_batch
                .checked_add(1)
                .expect("sequencer never exhausts the batch ID space");
        }
        Self::notify_waiters(&mut self.ordered_waiters, self.last_stable_offset);
        Self::notify_waiters(
            &mut self.replicated_waiters,
            self.replicated_high_watermark.min(self.last_stable_offset),
        );
    }

    fn wait_until_visible(
        &mut self,
        through: LogicalOffset,
        mode: VisibilityMode,
        response: SyncSender<EngineResult<()>>,
    ) {
        let (visible, waiters) = match mode {
            VisibilityMode::Ordered => (self.last_stable_offset, &mut self.ordered_waiters),
            VisibilityMode::Replicated => (
                self.replicated_high_watermark.min(self.last_stable_offset),
                &mut self.replicated_waiters,
            ),
        };
        if visible >= through {
            let _ = response.send(Ok(()));
        } else {
            waiters.entry(through.get()).or_default().push(response);
        }
    }

    fn notify_waiters(
        waiters: &mut BTreeMap<u64, Vec<SyncSender<EngineResult<()>>>>,
        visible: LogicalOffset,
    ) {
        let ready = waiters
            .range(..=visible.get())
            .map(|(offset, _)| *offset)
            .collect::<Vec<_>>();
        for offset in ready {
            if let Some(responses) = waiters.remove(&offset) {
                for response in responses {
                    let _ = response.send(Ok(()));
                }
            }
        }
    }

    fn reset_cached_watermarks_after_truncate(&mut self) {
        self.next_contiguous_batch = self.batches.first_key();
        self.contiguous_log_end = self.log_start;
        self.next_stable_batch = self.batches.first_key();
        self.last_stable_offset = self.log_start;
        self.next_replicated_batch = self.batches.first_key();
        self.replicated_high_watermark = self.log_start;
        self.advance_cached_watermarks();
    }

    fn compute_replicated_high_watermark(&self, min_in_sync_replicas: u32) -> LogicalOffset {
        let first_visible = self.first_batch_with_last_at_or_after(self.log_start);
        let mut replicated_end = self.log_start;
        for batch in self.batches.values_from(first_visible) {
            if batch.reservation.first_offset != replicated_end
                || batch.status == BatchStatus::Pending
                || (batch.status != BatchStatus::Aborted
                    && batch.durable_replicas < min_in_sync_replicas)
            {
                break;
            }
            replicated_end = next_offset(batch.reservation);
        }
        replicated_end
    }

    fn first_batch_with_last_at_or_after(&self, offset: LogicalOffset) -> u128 {
        self.batches
            .binary_search_by(|_, batch| {
                if batch.reservation.last_offset < offset {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            })
            .unwrap_or_else(|key| key)
    }

    fn batch_key_at_first_offset(&self, offset: LogicalOffset) -> Option<u128> {
        self.batches
            .binary_search_by(|_, batch| batch.reservation.first_offset.cmp(&offset))
            .ok()
    }
}

fn next_offset(reservation: Reservation) -> LogicalOffset {
    LogicalOffset::new(
        reservation
            .last_offset
            .get()
            .checked_add(1)
            .expect("sequencer never allocates an unrepresentable end offset"),
    )
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ReserveOutcome {
    Duplicate {
        response: AppendResponse,
        durable_replicas: u32,
        object_durable: bool,
        replication_policy: PartitionReplicationPolicy,
    },
    Reserved {
        reservation: Reservation,
        producer: Option<ProducerSequence>,
        replication_policy: PartitionReplicationPolicy,
    },
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CompleteAppend {
    pub reservation: Reservation,
    pub producer: Option<ProducerIdentity>,
    pub payload_digest: [u8; 16],
    pub durable_replicas: u32,
    pub object_durable: bool,
    pub response: AppendResponse,
}

#[derive(Clone, Default)]
struct ControlProfile {
    #[cfg(unix)]
    generation: Option<Arc<crate::generation::Generation>>,
    #[cfg(all(test, unix))]
    drop_checkpoint_reply: Arc<std::sync::atomic::AtomicBool>,
}

enum ControlCommand {
    #[cfg(unix)]
    Checkpoint {
        facts: CheckpointFacts,
        response: SyncSender<EngineResult<Checkpoint>>,
    },
    Append {
        event: JournalEvent,
        response: SyncSender<Result<(), String>>,
    },
    Sync {
        response: SyncSender<Result<(), String>>,
    },
}

#[derive(Clone)]
struct ControlJournalHandle {
    sender: SyncSender<ControlCommand>,
    #[cfg(unix)]
    profile: ControlProfile,
}

impl ControlJournalHandle {
    fn append(&self, event: JournalEvent) -> EngineResult<()> {
        let (response, receiver) = sync_channel(1);
        self.sender
            .send(ControlCommand::Append { event, response })
            .map_err(|_| coordinator_stopped("control journal"))?;
        receive_control(receiver)
    }

    #[cfg(unix)]
    fn checkpoint(&self, facts: CheckpointFacts) -> EngineResult<Checkpoint> {
        let generation = self.profile.generation.as_ref().ok_or_else(|| {
            EngineError::InvalidConfig("native checkpoint producer is not installed".into())
        })?;
        let (response, receiver) = sync_channel(1);
        self.sender
            .send(ControlCommand::Checkpoint { facts, response })
            .map_err(|_| coordinator_stopped("control journal"))?;
        receiver.recv().map_err(|_| {
            generation.refuse_unknown_checkpoint();
            coordinator_stopped("control journal checkpoint outcome is unknown")
        })?
    }

    fn sync(&self) -> EngineResult<()> {
        let (response, receiver) = sync_channel(1);
        self.sender
            .send(ControlCommand::Sync { response })
            .map_err(|_| coordinator_stopped("control journal"))?;
        receive_control(receiver)
    }
}

pub(crate) struct ControlJournal {
    handle: Option<ControlJournalHandle>,
    thread: Option<JoinHandle<()>>,
}

impl ControlJournal {
    pub(crate) fn spawn(journal: CoordinatorJournal) -> EngineResult<Self> {
        Self::spawn_profile(journal, ControlProfile::default())
    }

    #[cfg(unix)]
    pub(crate) fn spawn_with_generation(
        journal: CoordinatorJournal,
        generation: Arc<crate::generation::Generation>,
    ) -> EngineResult<Self> {
        Self::spawn_profile(
            journal,
            ControlProfile {
                generation: Some(generation),
                #[cfg(test)]
                drop_checkpoint_reply: Arc::default(),
            },
        )
    }

    fn spawn_profile(
        mut journal: CoordinatorJournal,
        profile: ControlProfile,
    ) -> EngineResult<Self> {
        let (sender, receiver) = sync_channel(CONTROL_QUEUE_SLOTS);
        #[cfg(unix)]
        let handle_profile = profile.clone();
        let thread = thread::Builder::new()
            .name("shard-stream-coordinator-journal".into())
            .spawn(move || {
                while let Ok(command) = receiver.recv() {
                    execute_control(&mut journal, &profile, command);
                }
            })
            .map_err(|error| {
                EngineError::InvalidConfig(format!(
                    "failed to spawn control journal worker: {error}"
                ))
            })?;
        Ok(Self {
            handle: Some(ControlJournalHandle {
                sender,
                #[cfg(unix)]
                profile: handle_profile,
            }),
            thread: Some(thread),
        })
    }

    // Same native journal loop and physical Drop, original owned clock only.
    #[cfg(unix)]
    pub(crate) fn spawn_until(
        mut journal: CoordinatorJournal,
        expiry: std::time::Instant,
    ) -> EngineResult<Self> {
        recovery_start_clock(expiry)?;
        let (sender, receiver) = sync_channel(CONTROL_QUEUE_SLOTS);
        recovery_start_clock(expiry)?;
        let thread = thread::Builder::new()
            .name("shard-stream-coordinator-journal".into())
            .spawn(move || {
                while let Ok(command) = receiver.recv() {
                    execute_control(&mut journal, &ControlProfile::default(), command);
                }
            })
            .map_err(|error| {
                EngineError::InvalidConfig(format!(
                    "failed to spawn control journal worker: {error}"
                ))
            })?;
        let result = Self {
            handle: Some(ControlJournalHandle {
                sender,
                profile: ControlProfile::default(),
            }),
            thread: Some(thread),
        };
        recovery_start_clock(expiry)?;
        Ok(result)
    }

    #[cfg(all(test, unix))]
    pub(crate) fn drop_checkpoint_reply_for_test(&self) {
        self.handle()
            .profile
            .drop_checkpoint_reply
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(all(test, unix))]
    pub(crate) fn unqualified_checkpoint_for_test(&self, event: JournalEvent) -> EngineResult<()> {
        self.handle().append(event)
    }

    fn handle(&self) -> ControlJournalHandle {
        self.handle
            .as_ref()
            .expect("control journal is active")
            .clone()
    }

    pub(crate) fn sync(&self) -> EngineResult<()> {
        self.handle().sync()
    }
}

fn execute_control(
    journal: &mut CoordinatorJournal,
    _profile: &ControlProfile,
    command: ControlCommand,
) {
    match command {
        ControlCommand::Append { event, response } => {
            let result = journal
                .append(&event, true)
                .map_err(|error| error.to_string());
            let _ = response.send(result);
        }
        ControlCommand::Sync { response } => {
            let result = journal.sync().map_err(|error| error.to_string());
            let _ = response.send(result);
        }
        #[cfg(unix)]
        ControlCommand::Checkpoint { facts, response } => {
            let result = (|| {
                let generation = _profile.generation.as_ref().ok_or_else(|| {
                    EngineError::InvalidConfig("native checkpoint producer is not installed".into())
                })?;
                let prefix = journal.append_checkpoint_with_prefix(&facts.event())?;
                let completion =
                    Checkpoint::committed(facts, Arc::clone(generation), prefix, false);
                if completion.is_err() {
                    generation.refuse_unknown_checkpoint();
                }
                completion
            })();
            #[cfg(test)]
            if _profile
                .drop_checkpoint_reply
                .swap(false, std::sync::atomic::Ordering::AcqRel)
            {
                if let Some(generation) = &_profile.generation {
                    generation.refuse_unknown_checkpoint();
                }
                drop(response);
                return;
            }
            if response.send(result).is_err() {
                // A lost reply cannot make an actually written checkpoint a
                // no-effect result while coordinator state remains uncertain.
                if let Some(generation) = &_profile.generation {
                    generation.refuse_unknown_checkpoint();
                }
            }
        }
    }
}

impl Drop for ControlJournal {
    fn drop(&mut self) {
        self.handle.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

enum CoordinatorCommand {
    QueryLineageSource {
        topic_partition: TopicPartition,
        response: SyncSender<EngineResult<Arc<crate::query_lineage::Source>>>,
    },
    BoundedFetch(bounded_fetch::Command),
    BoundedResume(bounded_resume::Command),
    BoundedOriginProgress(bounded_origin_progress::Command),
    Create {
        topic_partition: TopicPartition,
        shards: Vec<ShardId>,
        replication_policy: PartitionReplicationPolicy,
        response: SyncSender<EngineResult<()>>,
    },
    Reserve {
        topic_partition: TopicPartition,
        request_id: u128,
        producer: Option<ProducerIdentity>,
        atomic_group: Option<AtomicGroupIdentity>,
        record_count: NonZeroU32,
        payload_bytes: u64,
        payload_digest: [u8; 16],
        durability: Durability,
        admitted_leader_epoch: Option<LeaderEpoch>,
        response: SyncSender<EngineResult<ReserveOutcome>>,
    },
    Prepare {
        intent: AppendIntent,
        response: SyncSender<EngineResult<PrepareOutcome>>,
    },
    CommitPrepared {
        prepared: PreparedAppend,
        control: std::sync::Arc<CommitControl>,
        response: SyncSender<EngineResult<ReserveOutcome>>,
    },
    PrepareReplica {
        intent: ReplicaIntent,
        response: SyncSender<EngineResult<PrepareReplicaOutcome>>,
    },
    CommitPreparedReplica {
        prepared: PreparedReplica,
        control: std::sync::Arc<CommitControl>,
        response: SyncSender<EngineResult<ReserveOutcome>>,
    },
    ReserveReplica {
        topic_partition: TopicPartition,
        reservation: Reservation,
        producer: Option<ProducerIdentity>,
        atomic_group: Option<AtomicGroupIdentity>,
        payload_bytes: u64,
        payload_digest: [u8; 16],
        response: SyncSender<EngineResult<ReserveOutcome>>,
    },
    ObserveLeaderEpoch {
        topic_partition: TopicPartition,
        leader_epoch: LeaderEpoch,
        response: SyncSender<EngineResult<Option<crate::query_lineage::Mutation>>>,
    },
    Complete {
        topic_partition: TopicPartition,
        completion: CompleteAppend,
        response: SyncSender<EngineResult<AppendResponse>>,
    },
    ReplicaCountDurable {
        topic_partition: TopicPartition,
        reservation: Reservation,
        durable_replicas: u32,
        response: SyncSender<EngineResult<()>>,
    },
    ReplicaCountDurableAsync {
        topic_partition: TopicPartition,
        reservation: Reservation,
        durable_replicas: u32,
    },
    Fail {
        topic_partition: TopicPartition,
        reservation: Reservation,
        producer: Option<ProducerIdentity>,
        definitely_not_written: bool,
        response: SyncSender<EngineResult<()>>,
    },
    FetchSnapshot {
        topic_partition: TopicPartition,
        start_offset: LogicalOffset,
        response: SyncSender<EngineResult<FetchBounds>>,
    },
    CommittedCandidates {
        topic_partition: TopicPartition,
        candidates: Vec<BatchId>,
        visibility: FetchVisibility,
        response: SyncSender<EngineResult<CommittedBatchSet>>,
    },
    Watermarks {
        topic_partition: TopicPartition,
        response: SyncSender<EngineResult<PartitionWatermarks>>,
    },
    ReplicationPolicy {
        topic_partition: TopicPartition,
        response: SyncSender<EngineResult<PartitionReplicationPolicy>>,
    },
    ProducerProgress {
        topic_partition: TopicPartition,
        producer_id: u128,
        response: SyncSender<EngineResult<Option<ProducerProgress>>>,
    },
    IdempotentReceipt {
        topic_partition: TopicPartition,
        producer: ProducerIdentity,
        response: SyncSender<EngineResult<Option<AppendResponse>>>,
    },
    PartitionEpochs {
        topic_partition: TopicPartition,
        response: SyncSender<EngineResult<PartitionEpochs>>,
    },
    InspectAtomicGroup {
        topic_partition: TopicPartition,
        transaction_id: u128,
        response: SyncSender<EngineResult<AtomicGroupInspection>>,
    },
    FinalizeAtomicGroup {
        topic_partition: TopicPartition,
        transaction_id: u128,
        outcome: AtomicGroupState,
        response: SyncSender<EngineResult<AtomicGroupInspection>>,
    },
    WaitUntilVisible {
        topic_partition: TopicPartition,
        through: LogicalOffset,
        mode: VisibilityMode,
        response: SyncSender<EngineResult<()>>,
    },
    ReplicaNextBatch {
        topic_partition: TopicPartition,
        response: SyncSender<EngineResult<BatchId>>,
    },
    Reconfigure {
        topic_partition: TopicPartition,
        ring_epoch: RingEpoch,
        shards: Vec<ShardId>,
        response: SyncSender<EngineResult<()>>,
    },
    UpdateReplicationPolicy {
        topic_partition: TopicPartition,
        expected_policy_generation: u64,
        replication_policy: PartitionReplicationPolicy,
        response: SyncSender<EngineResult<()>>,
    },
    Truncate {
        topic_partition: TopicPartition,
        log_start: LogicalOffset,
        response: SyncSender<EngineResult<PartitionWatermarks>>,
    },
    #[cfg(unix)]
    NativeCheckpoint {
        topic_partition: TopicPartition,
        log_start: LogicalOffset,
        generation: Arc<crate::generation::Generation>,
        max_partition_slots: Option<usize>,
        response: SyncSender<Result<TruncateCompletion, CheckpointFailure>>,
    },
    #[cfg(unix)]
    NativeRetainedCheckpoints {
        remaining: Vec<Checkpoint>,
        exclude: TopicPartition,
        max_floors: usize,
        max_scan_slots: usize,
        response: SyncSender<EngineResult<Vec<Checkpoint>>>,
    },
    TopicPartitions {
        topic_id: TopicId,
        response: SyncSender<Vec<LogicalPartitionId>>,
    },
    AllPartitions {
        response: SyncSender<Vec<TopicPartition>>,
    },
}

struct CoordinatorWorker {
    sender: Option<SyncSender<CoordinatorCommand>>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for CoordinatorWorker {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(crate) struct CoordinatorPool {
    workers: Vec<CoordinatorWorker>,
    #[cfg(unix)]
    generation: Option<Arc<crate::generation::Generation>>,
}

#[derive(Clone)]
pub(crate) struct CoordinatorRouter {
    senders: Vec<SyncSender<CoordinatorCommand>>,
}

impl CoordinatorRouter {
    pub(crate) fn prepare(&self, intent: AppendIntent) -> EngineResult<PrepareOutcome> {
        let (response, receiver) = sync_channel(1);
        self.try_send(
            intent.topic_partition,
            CoordinatorCommand::Prepare { intent, response },
        )?;
        receiver.recv_timeout(proposal::RPC_TIMEOUT).map_err(|_| {
            EngineError::Fenced(
                "reservation preparation did not complete before its deadline".into(),
            )
        })?
    }

    pub(crate) fn commit_prepared(
        &self,
        prepared: PreparedAppend,
        control: std::sync::Arc<CommitControl>,
    ) -> CommitOutcome {
        let (response, receiver) = sync_channel(1);
        if let Err(error) = self.try_send(
            prepared.intent.topic_partition,
            CoordinatorCommand::CommitPrepared {
                prepared,
                control: control.clone(),
                response,
            },
        ) {
            // A rejected queue admission cannot have reached the coordinator.
            control.cancel();
            return CommitOutcome::Unallocated(error);
        }
        proposal::await_commit(receiver, &control)
    }

    pub(crate) fn prepare_replica(
        &self,
        intent: ReplicaIntent,
    ) -> EngineResult<PrepareReplicaOutcome> {
        let (response, receiver) = sync_channel(1);
        self.try_send(
            intent.topic_partition(),
            CoordinatorCommand::PrepareReplica { intent, response },
        )?;
        receiver.recv_timeout(proposal::RPC_TIMEOUT).map_err(|_| {
            EngineError::Fenced("replica preparation did not complete before its deadline".into())
        })?
    }

    pub(crate) fn commit_prepared_replica(
        &self,
        prepared: PreparedReplica,
        control: std::sync::Arc<CommitControl>,
    ) -> CommitOutcome {
        let (response, receiver) = sync_channel(1);
        if let Err(error) = self.try_send(
            prepared.intent().topic_partition(),
            CoordinatorCommand::CommitPreparedReplica {
                prepared,
                control: control.clone(),
                response,
            },
        ) {
            control.cancel();
            return CommitOutcome::Unallocated(error);
        }
        proposal::await_commit(receiver, &control)
    }

    fn try_send(
        &self,
        topic_partition: TopicPartition,
        command: CoordinatorCommand,
    ) -> EngineResult<()> {
        let index = coordinator_index(topic_partition, self.senders.len());
        self.senders[index].try_send(command).map_err(|_| {
            EngineError::Fenced(
                "reservation coordinator is unavailable or its bounded queue is full".into(),
            )
        })
    }

    pub(crate) fn replica_count_durable(&self, reservation: Reservation, durable_replicas: u32) {
        let topic_partition = TopicPartition::new(reservation.topic_id, reservation.partition_id);
        let index = coordinator_index(topic_partition, self.senders.len());
        let _ = self.senders[index].send(CoordinatorCommand::ReplicaCountDurableAsync {
            topic_partition,
            reservation,
            durable_replicas,
        });
    }
}

impl CoordinatorPool {
    pub(crate) fn spawn(
        worker_count: usize,
        mut recovered: HashMap<TopicPartition, PartitionState>,
        journal: &ControlJournal,
    ) -> EngineResult<Self> {
        let worker_count = worker_count.max(1);
        let mut worker_states = (0..worker_count)
            .map(|_| HashMap::new())
            .collect::<Vec<_>>();
        for (topic_partition, state) in recovered.drain() {
            let index = coordinator_index(topic_partition, worker_count);
            worker_states[index].insert(topic_partition, state);
        }

        let mut workers = Vec::with_capacity(worker_count);
        for (index, states) in worker_states.into_iter().enumerate() {
            let (sender, receiver) = sync_channel(COORDINATOR_QUEUE_SLOTS);
            let control = journal.handle();
            let thread = thread::Builder::new()
                .name(format!("shard-stream-coordinator-{index}"))
                .spawn(move || run_coordinator(states, receiver, control))
                .map_err(|error| {
                    EngineError::InvalidConfig(format!(
                        "failed to spawn partition coordinator: {error}"
                    ))
                })?;
            workers.push(CoordinatorWorker {
                sender: Some(sender),
                thread: Some(thread),
            });
        }
        Ok(Self {
            workers,
            #[cfg(unix)]
            generation: journal.handle().profile.generation.clone(),
        })
    }

    // Already-created CoordinatorWorker values physically join on any late error.
    #[cfg(unix)]
    pub(crate) fn spawn_until(
        worker_count: usize,
        mut recovered: HashMap<TopicPartition, PartitionState>,
        journal: &ControlJournal,
        expiry: std::time::Instant,
    ) -> EngineResult<Self> {
        recovery_start_clock(expiry)?;
        let worker_count = worker_count.max(1);
        let mut worker_states = (0..worker_count)
            .map(|_| HashMap::new())
            .collect::<Vec<_>>();
        for (topic_partition, state) in recovered.drain() {
            recovery_start_clock(expiry)?;
            let index = coordinator_index(topic_partition, worker_count);
            worker_states[index].insert(topic_partition, state);
        }

        let mut workers = Vec::with_capacity(worker_count);
        for (index, states) in worker_states.into_iter().enumerate() {
            recovery_start_clock(expiry)?;
            let (sender, receiver) = sync_channel(COORDINATOR_QUEUE_SLOTS);
            let control = journal.handle();
            recovery_start_clock(expiry)?;
            let thread = thread::Builder::new()
                .name(format!("shard-stream-coordinator-{index}"))
                .spawn(move || run_coordinator(states, receiver, control))
                .map_err(|error| {
                    EngineError::InvalidConfig(format!(
                        "failed to spawn partition coordinator: {error}"
                    ))
                })?;
            workers.push(CoordinatorWorker {
                sender: Some(sender),
                thread: Some(thread),
            });
        }
        let result = Self {
            workers,
            generation: journal.handle().profile.generation.clone(),
        };
        recovery_start_clock(expiry)?;
        Ok(result)
    }

    pub(crate) fn create_topic(
        &self,
        topic: TopicConfig,
        shards: Vec<ShardId>,
        replication_policy: PartitionReplicationPolicy,
    ) -> EngineResult<()> {
        for partition_id in 0..topic.partitions {
            let topic_partition =
                TopicPartition::new(topic.topic_id, LogicalPartitionId::new(partition_id));
            let (response, receiver) = sync_channel(1);
            self.send(
                topic_partition,
                CoordinatorCommand::Create {
                    topic_partition,
                    shards: shards.clone(),
                    replication_policy,
                    response,
                },
            )?;
            receive(receiver)?;
        }
        Ok(())
    }

    pub(crate) fn create_partition_affine_topic(
        &self,
        topic: TopicConfig,
        shards: Vec<ShardId>,
        replication_policy: PartitionReplicationPolicy,
    ) -> EngineResult<()> {
        for partition_id in 0..topic.partitions {
            let topic_partition =
                TopicPartition::new(topic.topic_id, LogicalPartitionId::new(partition_id));
            let owner = shards[partition_id as usize % shards.len()];
            let (response, receiver) = sync_channel(1);
            self.send(
                topic_partition,
                CoordinatorCommand::Create {
                    topic_partition,
                    shards: vec![owner],
                    replication_policy,
                    response,
                },
            )?;
            receive(receiver)?;
        }
        Ok(())
    }

    pub(crate) fn router(&self) -> CoordinatorRouter {
        CoordinatorRouter {
            senders: self
                .workers
                .iter()
                .map(|worker| {
                    worker
                        .sender
                        .as_ref()
                        .expect("coordinator pool is active")
                        .clone()
                })
                .collect(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn reserve(
        &self,
        topic_partition: TopicPartition,
        request_id: u128,
        producer: Option<ProducerIdentity>,
        atomic_group: Option<AtomicGroupIdentity>,
        record_count: NonZeroU32,
        payload_bytes: u64,
        payload_digest: [u8; 16],
        durability: Durability,
        admitted_leader_epoch: Option<LeaderEpoch>,
    ) -> EngineResult<ReserveOutcome> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::Reserve {
                topic_partition,
                request_id,
                producer,
                atomic_group,
                record_count,
                payload_bytes,
                payload_digest,
                durability,
                admitted_leader_epoch,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn reserve_replica(
        &self,
        topic_partition: TopicPartition,
        reservation: Reservation,
        producer: Option<ProducerIdentity>,
        atomic_group: Option<AtomicGroupIdentity>,
        payload_bytes: u64,
        payload_digest: [u8; 16],
    ) -> EngineResult<ReserveOutcome> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::ReserveReplica {
                topic_partition,
                reservation,
                producer,
                atomic_group,
                payload_bytes,
                payload_digest,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn query_lineage_source(
        &self,
        topic_partition: TopicPartition,
    ) -> EngineResult<Arc<crate::query_lineage::Source>> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::QueryLineageSource {
                topic_partition,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn observe_replica_leader_epoch(
        &self,
        topic_partition: TopicPartition,
        leader_epoch: LeaderEpoch,
    ) -> EngineResult<Option<crate::query_lineage::Mutation>> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::ObserveLeaderEpoch {
                topic_partition,
                leader_epoch,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn record_durable_replicas(
        &self,
        topic_partition: TopicPartition,
        reservation: Reservation,
        durable_replicas: u32,
    ) -> EngineResult<()> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::ReplicaCountDurable {
                topic_partition,
                reservation,
                durable_replicas,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn complete(
        &self,
        topic_partition: TopicPartition,
        completion: CompleteAppend,
    ) -> EngineResult<AppendResponse> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::Complete {
                topic_partition,
                completion,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn fail(
        &self,
        topic_partition: TopicPartition,
        reservation: Reservation,
        producer: Option<ProducerIdentity>,
        definitely_not_written: bool,
    ) -> EngineResult<()> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::Fail {
                topic_partition,
                reservation,
                producer,
                definitely_not_written,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn fetch_snapshot(
        &self,
        topic_partition: TopicPartition,
        start_offset: LogicalOffset,
    ) -> EngineResult<FetchBounds> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::FetchSnapshot {
                topic_partition,
                start_offset,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn committed_candidates(
        &self,
        topic_partition: TopicPartition,
        candidates: Vec<BatchId>,
        visibility: FetchVisibility,
    ) -> EngineResult<CommittedBatchSet> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::CommittedCandidates {
                topic_partition,
                candidates,
                visibility,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn watermarks(
        &self,
        topic_partition: TopicPartition,
    ) -> EngineResult<PartitionWatermarks> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::Watermarks {
                topic_partition,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn replication_policy(
        &self,
        topic_partition: TopicPartition,
    ) -> EngineResult<PartitionReplicationPolicy> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::ReplicationPolicy {
                topic_partition,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn producer_progress(
        &self,
        topic_partition: TopicPartition,
        producer_id: u128,
    ) -> EngineResult<Option<ProducerProgress>> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::ProducerProgress {
                topic_partition,
                producer_id,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn idempotent_receipt(
        &self,
        topic_partition: TopicPartition,
        producer: ProducerIdentity,
    ) -> EngineResult<Option<AppendResponse>> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::IdempotentReceipt {
                topic_partition,
                producer,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn partition_epochs(
        &self,
        topic_partition: TopicPartition,
    ) -> EngineResult<PartitionEpochs> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::PartitionEpochs {
                topic_partition,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn inspect_atomic_group(
        &self,
        topic_partition: TopicPartition,
        transaction_id: u128,
    ) -> EngineResult<AtomicGroupInspection> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::InspectAtomicGroup {
                topic_partition,
                transaction_id,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn finalize_atomic_group(
        &self,
        topic_partition: TopicPartition,
        transaction_id: u128,
        outcome: AtomicGroupState,
    ) -> EngineResult<AtomicGroupInspection> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::FinalizeAtomicGroup {
                topic_partition,
                transaction_id,
                outcome,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn wait_until_visible(
        &self,
        topic_partition: TopicPartition,
        through: LogicalOffset,
        mode: VisibilityMode,
    ) -> EngineResult<()> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::WaitUntilVisible {
                topic_partition,
                through,
                mode,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn replica_next_batch(
        &self,
        topic_partition: TopicPartition,
    ) -> EngineResult<BatchId> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::ReplicaNextBatch {
                topic_partition,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn reconfigure(
        &self,
        topic_partition: TopicPartition,
        ring_epoch: RingEpoch,
        shards: Vec<ShardId>,
    ) -> EngineResult<()> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::Reconfigure {
                topic_partition,
                ring_epoch,
                shards,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn update_replication_policy(
        &self,
        topic_partition: TopicPartition,
        expected_policy_generation: u64,
        replication_policy: PartitionReplicationPolicy,
    ) -> EngineResult<()> {
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::UpdateReplicationPolicy {
                topic_partition,
                expected_policy_generation,
                replication_policy,
                response,
            },
        )?;
        receive(receiver)
    }

    pub(crate) fn truncate(
        &self,
        topic_partition: TopicPartition,
        log_start: LogicalOffset,
    ) -> EngineResult<PartitionWatermarks> {
        #[cfg(unix)]
        if let Some(generation) = &self.generation {
            let completion = self
                .native_checkpoint(Arc::clone(generation), topic_partition, log_start)
                .map_err(CheckpointFailure::into_error)?;
            if let Some(checkpoint) = &completion.checkpoint {
                checkpoint.validate_owner(generation)?;
                if checkpoint.facts().partition != topic_partition
                    || checkpoint.facts().log_start != completion.watermarks.log_start
                {
                    return Err(EngineError::CorruptState(
                        "native checkpoint completion scope differs".into(),
                    ));
                }
            } else if completion.watermarks.log_start.get() > 0 {
                return Err(EngineError::CorruptState(
                    "native positive floor lacks checkpoint provenance".into(),
                ));
            }
            return Ok(completion.watermarks);
        }
        let (response, receiver) = sync_channel(1);
        self.send(
            topic_partition,
            CoordinatorCommand::Truncate {
                topic_partition,
                log_start,
                response,
            },
        )?;
        receive(receiver)
    }

    /// Private canonical completion, deliberately not a public retention entry.
    #[cfg(unix)]
    pub(crate) fn native_checkpoint(
        &self,
        generation: Arc<crate::generation::Generation>,
        topic_partition: TopicPartition,
        log_start: LogicalOffset,
    ) -> Result<TruncateCompletion, CheckpointFailure> {
        self.native_checkpoint_with_limit(generation, topic_partition, log_start, None)
    }

    /// Applies the same canonical truncate decision within the supplied bound.
    /// The actual partition state is checked after the shard workers are parked.
    #[cfg(unix)]
    pub(crate) fn native_checkpoint_with_limit(
        &self,
        generation: Arc<crate::generation::Generation>,
        topic_partition: TopicPartition,
        log_start: LogicalOffset,
        max_partition_slots: Option<usize>,
    ) -> Result<TruncateCompletion, CheckpointFailure> {
        let (response, receiver) = sync_channel(1);
        if let Err(cause) = self.send(
            topic_partition,
            CoordinatorCommand::NativeCheckpoint {
                topic_partition,
                log_start,
                generation: Arc::clone(&generation),
                max_partition_slots,
                response,
            },
        ) {
            return Err(CheckpointFailure::new(cause, false, generation));
        }
        receiver.recv().map_err(|_| {
            generation.refuse_unknown_checkpoint();
            CheckpointFailure::new(
                coordinator_stopped("native checkpoint coordinator outcome is unknown"),
                true,
                generation,
            )
        })?
    }

    /// Returns a bounded set of real earlier checkpoints for mixed native packs.
    /// Only the coordinator that originally owns each partition can supply one.
    #[cfg(unix)]
    pub(crate) fn native_retained_checkpoints(
        &self,
        exclude: TopicPartition,
        max_floors: usize,
        max_scan_slots: usize,
    ) -> EngineResult<Vec<Checkpoint>> {
        let mut checkpoints = Vec::new();
        checkpoints.try_reserve_exact(max_floors).map_err(|_| {
            EngineError::InvalidConfig("native retained checkpoint allocation failed".into())
        })?;
        for worker in &self.workers {
            let (response, receiver) = sync_channel(1);
            worker
                .sender
                .as_ref()
                .ok_or_else(|| coordinator_stopped("partition coordinator"))?
                .send(CoordinatorCommand::NativeRetainedCheckpoints {
                    remaining: checkpoints,
                    exclude,
                    max_floors,
                    max_scan_slots,
                    response,
                })
                .map_err(|_| coordinator_stopped("partition coordinator"))?;
            checkpoints = receive(receiver)?;
        }
        checkpoints.sort_unstable_by_key(|checkpoint| checkpoint.facts().partition);
        Ok(checkpoints)
    }

    pub(crate) fn topic_partitions(&self, topic_id: TopicId) -> Vec<LogicalPartitionId> {
        let mut partitions = Vec::new();
        for worker in &self.workers {
            let (response, receiver) = sync_channel(1);
            let Some(sender) = &worker.sender else {
                continue;
            };
            if sender
                .send(CoordinatorCommand::TopicPartitions { topic_id, response })
                .is_ok()
                && let Ok(mut worker_partitions) = receiver.recv()
            {
                partitions.append(&mut worker_partitions);
            }
        }
        partitions.sort_unstable();
        partitions
    }

    pub(crate) fn all_partitions(&self) -> Vec<TopicPartition> {
        let mut partitions = Vec::new();
        for worker in &self.workers {
            let (response, receiver) = sync_channel(1);
            let Some(sender) = &worker.sender else {
                continue;
            };
            if sender
                .send(CoordinatorCommand::AllPartitions { response })
                .is_ok()
                && let Ok(mut worker_partitions) = receiver.recv()
            {
                partitions.append(&mut worker_partitions);
            }
        }
        partitions.sort_unstable();
        partitions
    }

    fn send(
        &self,
        topic_partition: TopicPartition,
        command: CoordinatorCommand,
    ) -> EngineResult<()> {
        let index = coordinator_index(topic_partition, self.workers.len());
        self.workers[index]
            .sender
            .as_ref()
            .ok_or_else(|| coordinator_stopped("partition coordinator"))?
            .send(command)
            .map_err(|_| coordinator_stopped("partition coordinator"))
    }
}

fn run_coordinator(
    mut states: HashMap<TopicPartition, PartitionState>,
    receiver: Receiver<CoordinatorCommand>,
    journal: ControlJournalHandle,
) {
    while let Ok(command) = receiver.recv() {
        match command {
            CoordinatorCommand::QueryLineageSource {
                topic_partition,
                response,
            } => {
                let actual = state(&states, topic_partition)
                    .map(|partition| Arc::clone(&partition.query_lineage));
                let _ = response.send(actual);
            }
            CoordinatorCommand::BoundedFetch(command) => bounded_fetch::execute(&states, command),
            CoordinatorCommand::BoundedResume(command) => bounded_resume::execute(&states, command),
            CoordinatorCommand::BoundedOriginProgress(command) => {
                bounded_origin_progress::execute(&states, command)
            }
            CoordinatorCommand::Create {
                topic_partition,
                shards,
                replication_policy,
                response,
            } => {
                let result = create_partition(
                    &mut states,
                    &journal,
                    topic_partition,
                    shards,
                    replication_policy,
                );
                let _ = response.send(result);
            }
            CoordinatorCommand::Prepare { intent, response } => {
                let result = state(&states, intent.topic_partition)
                    .and_then(|state| proposal::prepare(state, intent));
                let _ = response.send(result);
            }
            CoordinatorCommand::CommitPrepared {
                prepared,
                control,
                response,
            } => {
                let result = state_mut(&mut states, prepared.intent.topic_partition)
                    .and_then(|state| proposal::commit(state, prepared, Some(&control)));
                let _ = response.send(result);
            }
            CoordinatorCommand::PrepareReplica { intent, response } => {
                let result = state(&states, intent.topic_partition())
                    .and_then(|state| replica::prepare(state, intent));
                let _ = response.send(result);
            }
            CoordinatorCommand::CommitPreparedReplica {
                prepared,
                control,
                response,
            } => {
                let result = state_mut(&mut states, prepared.intent().topic_partition())
                    .and_then(|state| replica::commit(state, prepared, &control));
                let _ = response.send(result);
            }
            CoordinatorCommand::ReplicaCountDurable {
                topic_partition,
                reservation,
                durable_replicas,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition).and_then(|state| {
                    set_durable_replica_count(state, reservation, durable_replicas)
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::ReplicaCountDurableAsync {
                topic_partition,
                reservation,
                durable_replicas,
            } => {
                let _ = state_mut(&mut states, topic_partition).and_then(|state| {
                    set_durable_replica_count(state, reservation, durable_replicas)
                });
            }
            CoordinatorCommand::Reserve {
                topic_partition,
                request_id,
                producer,
                atomic_group,
                record_count,
                payload_bytes,
                payload_digest,
                durability,
                admitted_leader_epoch,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition).and_then(|state| {
                    reserve(
                        state,
                        request_id,
                        producer,
                        atomic_group,
                        record_count,
                        payload_bytes,
                        payload_digest,
                        durability,
                        admitted_leader_epoch,
                    )
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::ReserveReplica {
                topic_partition,
                reservation,
                producer,
                atomic_group,
                payload_bytes,
                payload_digest,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition).and_then(|state| {
                    reserve_replica(
                        state,
                        reservation,
                        producer,
                        atomic_group,
                        payload_bytes,
                        payload_digest,
                    )
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::ObserveLeaderEpoch {
                topic_partition,
                leader_epoch,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition).and_then(|state| {
                    let activity = (leader_epoch > state.sequencer.leader_epoch())
                        .then(|| state.query_lineage.begin());
                    state.sequencer.observe_leader_epoch(leader_epoch)?;
                    Ok(activity)
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::Complete {
                topic_partition,
                completion,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition)
                    .and_then(|state| complete(state, completion));
                let _ = response.send(result);
            }
            CoordinatorCommand::Fail {
                topic_partition,
                reservation,
                producer,
                definitely_not_written,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition)
                    .and_then(|state| fail(state, reservation, producer, definitely_not_written));
                let _ = response.send(result);
            }
            CoordinatorCommand::FetchSnapshot {
                topic_partition,
                start_offset,
                response,
            } => {
                let result = state(&states, topic_partition)
                    .and_then(|state| state.fetch_bounds(start_offset));
                let _ = response.send(result);
            }
            CoordinatorCommand::CommittedCandidates {
                topic_partition,
                candidates,
                visibility,
                response,
            } => {
                let result = state(&states, topic_partition)
                    .and_then(|state| state.committed_candidates(&candidates, visibility));
                let _ = response.send(result);
            }
            CoordinatorCommand::Watermarks {
                topic_partition,
                response,
            } => {
                let result = state(&states, topic_partition).map(PartitionState::watermarks);
                let _ = response.send(result);
            }
            CoordinatorCommand::ReplicationPolicy {
                topic_partition,
                response,
            } => {
                let result = state(&states, topic_partition).map(|state| state.replication_policy);
                let _ = response.send(result);
            }
            CoordinatorCommand::ProducerProgress {
                topic_partition,
                producer_id,
                response,
            } => {
                let result = state(&states, topic_partition).map(|state| {
                    state
                        .producers
                        .get(&producer_id)
                        .map(|cursor| ProducerProgress {
                            epoch: cursor.epoch,
                            next_sequence: cursor.next_sequence,
                            requires_new_epoch: cursor.failed,
                        })
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::IdempotentReceipt {
                topic_partition,
                producer,
                response,
            } => {
                let result = state(&states, topic_partition)
                    .and_then(|state| idempotent_receipt(state, producer));
                let _ = response.send(result);
            }
            CoordinatorCommand::PartitionEpochs {
                topic_partition,
                response,
            } => {
                let result = state(&states, topic_partition).map(|state| {
                    let sequencer = state.sequencer.state();
                    PartitionEpochs {
                        ring_epoch: sequencer.ring_epoch,
                        leader_epoch: sequencer.leader_epoch,
                    }
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::InspectAtomicGroup {
                topic_partition,
                transaction_id,
                response,
            } => {
                let result = state(&states, topic_partition)
                    .and_then(|state| inspect_atomic_group(state, transaction_id));
                let _ = response.send(result);
            }
            CoordinatorCommand::FinalizeAtomicGroup {
                topic_partition,
                transaction_id,
                outcome,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition).and_then(|state| {
                    finalize_atomic_group(state, &journal, topic_partition, transaction_id, outcome)
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::WaitUntilVisible {
                topic_partition,
                through,
                mode,
                response,
            } => match state_mut(&mut states, topic_partition) {
                Ok(state) => state.wait_until_visible(through, mode, response),
                Err(error) => {
                    let _ = response.send(Err(error));
                }
            },
            CoordinatorCommand::ReplicaNextBatch {
                topic_partition,
                response,
            } => {
                let result = states
                    .get(&topic_partition)
                    .map(|state| BatchId::new(state.sequencer.state().next_batch_id))
                    .ok_or(EngineError::UnknownPartition {
                        topic_id: topic_partition.topic_id,
                        partition_id: topic_partition.partition_id,
                    });
                let _ = response.send(result);
            }
            CoordinatorCommand::Reconfigure {
                topic_partition,
                ring_epoch,
                shards,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition).and_then(|state| {
                    let mut candidate = TopicSequencer::restore(state.sequencer.state())?;
                    candidate.reconfigure(ring_epoch, shards.clone())?;
                    let activity = state.query_lineage.begin();
                    journal.append(JournalEvent::Configure {
                        topic_partition,
                        ring_epoch,
                        shards,
                    })?;
                    state.sequencer = candidate;
                    activity.settle();
                    Ok(())
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::UpdateReplicationPolicy {
                topic_partition,
                expected_policy_generation,
                replication_policy,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition).and_then(|state| {
                    update_replication_policy(
                        state,
                        &journal,
                        topic_partition,
                        expected_policy_generation,
                        replication_policy,
                    )
                });
                let _ = response.send(result);
            }
            CoordinatorCommand::Truncate {
                topic_partition,
                log_start,
                response,
            } => {
                let result = state_mut(&mut states, topic_partition)
                    .and_then(|state| truncate(state, &journal, topic_partition, log_start));
                let _ = response.send(result);
            }
            #[cfg(unix)]
            CoordinatorCommand::NativeCheckpoint {
                topic_partition,
                log_start,
                generation,
                max_partition_slots,
                response,
            } => {
                let mut entered = false;
                let result = (|| {
                    if !journal
                        .profile
                        .generation
                        .as_ref()
                        .is_some_and(|actual| Arc::ptr_eq(actual, &generation))
                    {
                        return Err(EngineError::InvalidConfig(
                            "checkpoint request belongs to another native owner".into(),
                        ));
                    }
                    state_mut(&mut states, topic_partition).and_then(|state| {
                        if max_partition_slots.is_some_and(|maximum| {
                            state
                                .batches
                                .len()
                                .checked_add(state.atomic_groups.capacity())
                                .is_none_or(|slots| slots > maximum)
                        }) {
                            return Err(EngineError::InvalidConfig(
                                "native retention partition work exceeds its admission".into(),
                            ));
                        }
                        truncate_complete(state, &journal, topic_partition, log_start, &mut entered)
                    })
                })()
                .map_err(|cause| CheckpointFailure::new(cause, entered, Arc::clone(&generation)));
                if response.send(result).is_err() && entered {
                    generation.refuse_unknown_checkpoint();
                }
            }
            #[cfg(unix)]
            CoordinatorCommand::NativeRetainedCheckpoints {
                mut remaining,
                exclude,
                max_floors,
                max_scan_slots,
                response,
            } => {
                let result = (|| {
                    if states.capacity() > max_scan_slots {
                        return Err(EngineError::InvalidConfig(
                            "native retention coordinator scan exceeds its admission".into(),
                        ));
                    }
                    for checkpoint in states.iter().filter_map(|(partition, state)| {
                        (*partition != exclude)
                            .then_some(state.checkpoint.as_ref())
                            .flatten()
                    }) {
                        if remaining.len() == max_floors {
                            return Err(EngineError::InvalidConfig(
                                "native retention checkpoint count exceeds its admission".into(),
                            ));
                        }
                        remaining.push(checkpoint.retain());
                    }
                    Ok(remaining)
                })();
                let _ = response.send(result);
            }
            CoordinatorCommand::TopicPartitions { topic_id, response } => {
                let partitions = states
                    .keys()
                    .filter(|topic_partition| topic_partition.topic_id == topic_id)
                    .map(|topic_partition| topic_partition.partition_id)
                    .collect();
                let _ = response.send(partitions);
            }
            CoordinatorCommand::AllPartitions { response } => {
                let partitions = states.keys().copied().collect();
                let _ = response.send(partitions);
            }
        }
    }
}

fn create_partition(
    states: &mut HashMap<TopicPartition, PartitionState>,
    journal: &ControlJournalHandle,
    topic_partition: TopicPartition,
    shards: Vec<ShardId>,
    replication_policy: PartitionReplicationPolicy,
) -> EngineResult<()> {
    if let Some(existing) = states.get(&topic_partition) {
        let existing = existing.sequencer.state();
        if existing.ring_epoch == RingEpoch::new(1)
            && existing.virtual_lanes == shards
            && states
                .get(&topic_partition)
                .is_some_and(|state| state.replication_policy == replication_policy)
        {
            return Ok(());
        }
        return Err(EngineError::TopicAlreadyExists(topic_partition.topic_id));
    }
    let sequencer = TopicSequencer::new(
        topic_partition.topic_id,
        topic_partition.partition_id,
        RingEpoch::new(1),
        shards.clone(),
    )?;
    journal.append(JournalEvent::CreatePartition {
        topic_partition,
        ring_epoch: RingEpoch::new(1),
        shards,
        policy_generation: replication_policy.policy_generation,
        replication_factor: replication_policy.replication_factor,
        min_in_sync_replicas: replication_policy.min_in_sync_replicas,
    })?;
    states.insert(
        topic_partition,
        PartitionState::empty(sequencer, replication_policy),
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn reserve(
    state: &mut PartitionState,
    request_id: u128,
    producer: Option<ProducerIdentity>,
    atomic_group: Option<AtomicGroupIdentity>,
    record_count: NonZeroU32,
    payload_bytes: u64,
    payload_digest: [u8; 16],
    durability: Durability,
    admitted_leader_epoch: Option<LeaderEpoch>,
) -> EngineResult<ReserveOutcome> {
    let intent = AppendIntent {
        topic_partition: state.sequencer.topic_partition(),
        request_id,
        producer,
        atomic_group,
        record_count,
        payload_bytes,
        payload_digest,
        durability,
        admitted_leader_epoch,
    };
    match proposal::prepare(state, intent)? {
        PrepareOutcome::Duplicate(outcome) => Ok(outcome),
        PrepareOutcome::New(prepared) => proposal::commit(state, *prepared, None),
    }
}

fn complete(
    state: &mut PartitionState,
    mut completion: CompleteAppend,
) -> EngineResult<AppendResponse> {
    let status = state
        .batches
        .get(completion.reservation.batch_id.get())
        .and_then(|batch| batch.atomic_group)
        .map_or(BatchStatus::Committed, |_| BatchStatus::Unresolved);
    let durable_replicas = mark_batch(
        state,
        completion.reservation,
        status,
        completion.durable_replicas,
    )?;
    if let Some(batch) = state.batches.get_mut(completion.reservation.batch_id.get()) {
        batch.object_durable = completion.object_durable;
    }
    completion.response.visible_through = state.last_stable_offset;
    if let Some(producer) = completion.producer {
        state.dedup.insert(
            (
                producer.producer_id,
                producer.epoch,
                producer.first_sequence,
            ),
            DedupRecord {
                digest_algorithm: DIGEST_XXH3_128,
                payload_digest: completion.payload_digest,
                event_id: producer.event_id,
                record_count: completion.reservation.record_count.get(),
                durable_replicas,
                object_durable: completion.object_durable,
                response: completion.response,
            },
        );
    }
    finish_query_lineage_batch(state, completion.reservation);
    Ok(completion.response)
}

fn check_atomic_group(
    state: &PartitionState,
    request_id: u128,
    identity: AtomicGroupIdentity,
    record_count: NonZeroU32,
    payload_bytes: u64,
    payload_digest: [u8; 16],
) -> EngineResult<Option<ReserveOutcome>> {
    if state
        .finalized_groups
        .contains_key(&identity.transaction_id)
    {
        return Err(EngineError::AtomicGroupFinalized(identity.transaction_id));
    }
    let Some(group) = state.atomic_groups.get(&identity.transaction_id) else {
        if identity.chunk_sequence == 0 {
            return Ok(None);
        }
        return Err(EngineError::AtomicGroupSequenceOutOfOrder {
            transaction_id: identity.transaction_id,
            expected: 0,
            received: identity.chunk_sequence,
        });
    };
    if group.state != AtomicGroupState::Unresolved {
        return Err(EngineError::AtomicGroupFinalized(identity.transaction_id));
    }
    if identity.chunk_sequence > group.next_sequence {
        return Err(EngineError::AtomicGroupSequenceOutOfOrder {
            transaction_id: identity.transaction_id,
            expected: group.next_sequence,
            received: identity.chunk_sequence,
        });
    }
    if identity.chunk_sequence == group.next_sequence {
        return Ok(None);
    }
    let batch_id = *group
        .batch_ids
        .get(identity.chunk_sequence as usize)
        .ok_or_else(|| {
            EngineError::CorruptState(format!(
                "atomic group {} is missing chunk {}",
                identity.transaction_id, identity.chunk_sequence
            ))
        })?;
    let batch = state.batches.get(batch_id).ok_or_else(|| {
        EngineError::CorruptState(format!(
            "atomic group {} references missing batch {batch_id}",
            identity.transaction_id
        ))
    })?;
    if batch.atomic_group != Some(identity)
        || batch.reservation.record_count != record_count
        || batch.payload_bytes != payload_bytes
        || batch.payload_digest != Some(payload_digest)
    {
        return Err(EngineError::AtomicGroupChunkMismatch(
            identity.transaction_id,
        ));
    }
    match batch.status {
        BatchStatus::Pending => Err(EngineError::ReplicaInFlight(batch.reservation.batch_id)),
        BatchStatus::Committed | BatchStatus::Unresolved => Ok(Some(ReserveOutcome::Duplicate {
            response: append_response(request_id, batch.reservation),
            durable_replicas: batch.durable_replicas,
            object_durable: batch.object_durable,
            replication_policy: state.replication_policy,
        })),
        BatchStatus::Aborted => Err(EngineError::CorruptState(format!(
            "atomic group {} retains aborted batch {}",
            identity.transaction_id, batch.reservation.batch_id
        ))),
    }
}

fn register_atomic_chunk(
    state: &mut PartitionState,
    identity: AtomicGroupIdentity,
    reservation: Reservation,
    payload_bytes: u64,
) -> EngineResult<()> {
    let group = state
        .atomic_groups
        .entry(identity.transaction_id)
        .or_insert_with(|| AtomicGroupRuntime {
            state: AtomicGroupState::Unresolved,
            batch_ids: Vec::new(),
            next_sequence: 0,
            payload_bytes: 0,
            record_count: 0,
        });
    if group.state != AtomicGroupState::Unresolved {
        return Err(EngineError::AtomicGroupFinalized(identity.transaction_id));
    }
    if identity.chunk_sequence != group.next_sequence {
        return Err(EngineError::AtomicGroupSequenceOutOfOrder {
            transaction_id: identity.transaction_id,
            expected: group.next_sequence,
            received: identity.chunk_sequence,
        });
    }
    group.payload_bytes = group
        .payload_bytes
        .checked_add(payload_bytes)
        .ok_or_else(|| EngineError::InvalidConfig("atomic group byte count overflow".into()))?;
    group.record_count = group
        .record_count
        .checked_add(u64::from(reservation.record_count.get()))
        .ok_or_else(|| EngineError::InvalidConfig("atomic group record count overflow".into()))?;
    group.batch_ids.push(reservation.batch_id.get());
    group.next_sequence = group
        .next_sequence
        .checked_add(1)
        .ok_or_else(|| EngineError::InvalidConfig("atomic group sequence exhausted".into()))?;
    Ok(())
}

fn reserve_replica(
    state: &mut PartitionState,
    reservation: Reservation,
    producer: Option<ProducerIdentity>,
    atomic_group: Option<AtomicGroupIdentity>,
    payload_bytes: u64,
    payload_digest: [u8; 16],
) -> EngineResult<ReserveOutcome> {
    let source = Arc::clone(&state.query_lineage);
    let lineage_activity;
    if let Some(existing) = state.batches.get_mut(reservation.batch_id.get()) {
        let identity_matches = existing.reservation == reservation
            && existing.producer == producer
            && existing.atomic_group == atomic_group
            && existing.payload_bytes == payload_bytes
            && existing
                .payload_digest
                .is_none_or(|existing| existing == payload_digest);
        if !identity_matches {
            return Err(EngineError::CorruptState(format!(
                "replica reservation conflicts with batch {}",
                reservation.batch_id
            )));
        }
        match existing.status {
            BatchStatus::Committed | BatchStatus::Unresolved => {
                return Ok(ReserveOutcome::Duplicate {
                    response: append_response(0, reservation),
                    durable_replicas: existing.durable_replicas,
                    object_durable: existing.object_durable,
                    replication_policy: state.replication_policy,
                });
            }
            BatchStatus::Pending => {
                return Err(EngineError::ReplicaInFlight(reservation.batch_id));
            }
            BatchStatus::Aborted => {
                lineage_activity = Some(source.begin());
                existing.query_lineage_active = true;
                existing.status = BatchStatus::Pending;
                existing.producer = producer;
                existing.atomic_group = atomic_group;
                existing.payload_digest = Some(payload_digest);
                existing.payload_bytes = payload_bytes;
            }
        }
        if let Some(producer) = producer
            && let Some(cursor) = state.producers.get_mut(&producer.producer_id)
            && cursor.epoch == producer.epoch
        {
            cursor.failed = false;
        }
        if let Some(group) = atomic_group {
            register_atomic_chunk(state, group, reservation, payload_bytes)?;
        }
        state.reset_cached_watermarks_after_truncate();
        if let Some(activity) = lineage_activity {
            activity.transfer_to_batch();
        }
        return Ok(ReserveOutcome::Reserved {
            reservation,
            producer: producer.map(|identity| ProducerSequence {
                producer_id: identity.producer_id,
                epoch: identity.epoch,
                first_sequence: identity.first_sequence,
                event_id: identity.event_id,
                digest_algorithm: DIGEST_XXH3_128,
                payload_digest,
            }),
            replication_policy: state.replication_policy,
        });
    }
    if let Some(group) = atomic_group
        && check_atomic_group(
            state,
            0,
            group,
            reservation.record_count,
            payload_bytes,
            payload_digest,
        )?
        .is_some()
    {
        return Err(EngineError::Fenced(format!(
            "replica reservation {} reuses atomic group {} chunk {} with a different batch",
            reservation.batch_id, group.transaction_id, group.chunk_sequence
        )));
    }
    let previous = state.sequencer.state();
    let activity = source.begin();
    let expected = state.sequencer.reserve(reservation.record_count)?;
    if expected != reservation {
        state.sequencer =
            TopicSequencer::restore(previous).expect("previous follower sequencer state was valid");
        return Err(EngineError::Fenced(format!(
            "replica reservation {} is not the exact next fenced placement",
            reservation.batch_id
        )));
    }
    if let Some(identity) = producer
        && let Err(error) = advance_producer(state, identity, reservation.record_count)
    {
        state.sequencer =
            TopicSequencer::restore(previous).expect("previous follower sequencer state was valid");
        return Err(error);
    }
    append_batch_runtime(
        state,
        BatchRuntime {
            reservation,
            status: BatchStatus::Pending,
            durable_replicas: 0,
            replica_acks: 0,
            producer,
            atomic_group,
            payload_digest: Some(payload_digest),
            payload_bytes,
            query_lineage_active: true,
            object_durable: false,
        },
    )?;
    if let Some(group) = atomic_group {
        register_atomic_chunk(state, group, reservation, payload_bytes)?;
    }
    activity.transfer_to_batch();
    Ok(ReserveOutcome::Reserved {
        reservation,
        producer: producer.map(|identity| ProducerSequence {
            producer_id: identity.producer_id,
            epoch: identity.epoch,
            first_sequence: identity.first_sequence,
            event_id: identity.event_id,
            digest_algorithm: DIGEST_XXH3_128,
            payload_digest,
        }),
        replication_policy: state.replication_policy,
    })
}

fn set_durable_replica_count(
    state: &mut PartitionState,
    reservation: Reservation,
    durable_replicas: u32,
) -> EngineResult<()> {
    let batch = state
        .batches
        .get_mut(reservation.batch_id.get())
        .ok_or_else(|| {
            EngineError::CorruptState(format!(
                "replica progress references missing batch {}",
                reservation.batch_id
            ))
        })?;
    if batch.reservation != reservation
        || !matches!(
            batch.status,
            BatchStatus::Committed | BatchStatus::Unresolved
        )
    {
        return Err(EngineError::CorruptState(format!(
            "invalid replica count for batch {}",
            reservation.batch_id
        )));
    }
    batch.durable_replicas = batch.durable_replicas.max(durable_replicas);
    state.advance_cached_watermarks();
    for record in state.dedup.values_mut() {
        if record.response.batch_id == reservation.batch_id {
            record.durable_replicas = record.durable_replicas.max(durable_replicas);
        }
    }
    Ok(())
}

fn fail(
    state: &mut PartitionState,
    reservation: Reservation,
    producer: Option<ProducerIdentity>,
    definitely_not_written: bool,
) -> EngineResult<()> {
    if let Some(producer) = producer
        && let Some(cursor) = state.producers.get_mut(&producer.producer_id)
    {
        cursor.failed = true;
    }
    if definitely_not_written {
        mark_batch(state, reservation, BatchStatus::Aborted, 0)?;
        rollback_atomic_chunk(state, reservation)?;
        finish_query_lineage_batch(state, reservation);
    } else {
        state.append_outcome_unknown = true;
        if state
            .batches
            .get(reservation.batch_id.get())
            .is_some_and(|batch| batch.query_lineage_active)
        {
            // The actual worker did not prove no-write. No rollback/renewal fact.
            state.query_lineage.deny();
        }
    }
    Ok(())
}

fn finish_query_lineage_batch(state: &mut PartitionState, reservation: Reservation) {
    if let Some(batch) = state.batches.get_mut(reservation.batch_id.get())
        && batch.query_lineage_active
    {
        batch.query_lineage_active = false;
        state.query_lineage.finish();
    }
}

fn rollback_atomic_chunk(state: &mut PartitionState, reservation: Reservation) -> EngineResult<()> {
    let Some(identity) = state
        .batches
        .get(reservation.batch_id.get())
        .and_then(|batch| batch.atomic_group)
    else {
        return Ok(());
    };
    let payload_bytes = state
        .batches
        .get(reservation.batch_id.get())
        .map_or(0, |batch| batch.payload_bytes);
    let group = state
        .atomic_groups
        .get_mut(&identity.transaction_id)
        .ok_or(EngineError::UnknownAtomicGroup(identity.transaction_id))?;
    if group.batch_ids.last().copied() != Some(reservation.batch_id.get())
        || group.next_sequence != identity.chunk_sequence.saturating_add(1)
    {
        return Err(EngineError::CorruptState(format!(
            "cannot roll back non-tail chunk {} from atomic group {}",
            identity.chunk_sequence, identity.transaction_id
        )));
    }
    group.batch_ids.pop();
    group.next_sequence = identity.chunk_sequence;
    group.payload_bytes = group
        .payload_bytes
        .checked_sub(payload_bytes)
        .ok_or_else(|| EngineError::CorruptState("atomic group byte count underflow".into()))?;
    group.record_count = group
        .record_count
        .checked_sub(u64::from(reservation.record_count.get()))
        .ok_or_else(|| EngineError::CorruptState("atomic group record count underflow".into()))?;
    if group.batch_ids.is_empty() {
        state.atomic_groups.remove(&identity.transaction_id);
    }
    Ok(())
}

fn inspect_atomic_group(
    state: &PartitionState,
    transaction_id: u128,
) -> EngineResult<AtomicGroupInspection> {
    let group = state
        .atomic_groups
        .get(&transaction_id)
        .ok_or(EngineError::UnknownAtomicGroup(transaction_id))?;
    let first = group
        .batch_ids
        .first()
        .and_then(|batch_id| state.batches.get(*batch_id))
        .ok_or_else(|| {
            EngineError::CorruptState(format!("atomic group {transaction_id} has no chunks"))
        })?;
    let last = group
        .batch_ids
        .last()
        .and_then(|batch_id| state.batches.get(*batch_id))
        .ok_or_else(|| {
            EngineError::CorruptState(format!("atomic group {transaction_id} has no chunks"))
        })?;
    Ok(AtomicGroupInspection {
        transaction_id,
        state: group.state,
        chunk_count: group.next_sequence,
        record_count: group.record_count,
        payload_bytes: group.payload_bytes,
        first_offset: first.reservation.first_offset,
        last_offset: last.reservation.last_offset,
    })
}

fn finalize_atomic_group(
    state: &mut PartitionState,
    journal: &ControlJournalHandle,
    topic_partition: TopicPartition,
    transaction_id: u128,
    outcome: AtomicGroupState,
) -> EngineResult<AtomicGroupInspection> {
    if outcome == AtomicGroupState::Unresolved {
        return Err(EngineError::InvalidConfig(
            "an atomic group can only commit or abort".into(),
        ));
    }
    let group = state
        .atomic_groups
        .get(&transaction_id)
        .ok_or(EngineError::UnknownAtomicGroup(transaction_id))?;
    if group.state == outcome {
        return inspect_atomic_group(state, transaction_id);
    }
    if group.state != AtomicGroupState::Unresolved {
        return Err(EngineError::AtomicGroupFinalized(transaction_id));
    }
    for batch_id in &group.batch_ids {
        let batch = state.batches.get(*batch_id).ok_or_else(|| {
            EngineError::CorruptState(format!(
                "atomic group {transaction_id} references missing batch {batch_id}"
            ))
        })?;
        if batch.status != BatchStatus::Unresolved {
            return Err(EngineError::ReplicaInFlight(batch.reservation.batch_id));
        }
        if outcome == AtomicGroupState::Committed
            && batch.durable_replicas < state.replication_policy.min_in_sync_replicas
        {
            return Err(EngineError::DurabilityUnavailable {
                required_replicas: state.replication_policy.min_in_sync_replicas,
                durable_replicas: batch.durable_replicas,
            });
        }
    }
    let marker = match outcome {
        AtomicGroupState::Committed => JournalEvent::GroupCommit {
            topic_partition,
            transaction_id,
        },
        AtomicGroupState::Aborted => JournalEvent::GroupAbort {
            topic_partition,
            transaction_id,
        },
        AtomicGroupState::Unresolved => unreachable!(),
    };
    journal.append(marker)?;
    let batch_ids = group.batch_ids.clone();
    for batch_id in batch_ids {
        let batch = state
            .batches
            .get_mut(batch_id)
            .expect("validated atomic group batch exists");
        batch.status = match outcome {
            AtomicGroupState::Committed => BatchStatus::Committed,
            AtomicGroupState::Aborted => BatchStatus::Aborted,
            AtomicGroupState::Unresolved => unreachable!(),
        };
    }
    state
        .atomic_groups
        .get_mut(&transaction_id)
        .expect("validated atomic group exists")
        .state = outcome;
    state.finalized_groups.insert(transaction_id, outcome);
    state.advance_cached_watermarks();
    inspect_atomic_group(state, transaction_id)
}

fn update_replication_policy(
    state: &mut PartitionState,
    journal: &ControlJournalHandle,
    topic_partition: TopicPartition,
    expected_policy_generation: u64,
    replication_policy: PartitionReplicationPolicy,
) -> EngineResult<()> {
    if state.replication_policy == replication_policy {
        return Ok(());
    }
    if state.replication_policy.policy_generation != expected_policy_generation {
        return Err(EngineError::Fenced(format!(
            "replication policy generation changed from expected {expected_policy_generation} to {}",
            state.replication_policy.policy_generation
        )));
    }
    if replication_policy.policy_generation <= expected_policy_generation {
        return Err(EngineError::InvalidConfig(
            "replication policy generation must advance".into(),
        ));
    }
    let target_replicated = state
        .compute_replicated_high_watermark(replication_policy.min_in_sync_replicas)
        .min(state.last_stable_offset);
    if target_replicated < state.last_stable_offset {
        return Err(EngineError::DurabilityUnavailable {
            required_replicas: replication_policy.min_in_sync_replicas,
            durable_replicas: state
                .batches
                .values_from(state.first_batch_with_last_at_or_after(target_replicated))
                .find(|batch| {
                    batch.status != BatchStatus::Aborted
                        && batch.durable_replicas < replication_policy.min_in_sync_replicas
                })
                .map_or(0, |batch| batch.durable_replicas),
        });
    }
    let activity = state.query_lineage.begin();
    journal.append(JournalEvent::UpdateReplicationPolicy {
        topic_partition,
        expected_policy_generation,
        policy_generation: replication_policy.policy_generation,
        replication_factor: replication_policy.replication_factor,
        min_in_sync_replicas: replication_policy.min_in_sync_replicas,
    })?;
    state.replication_policy = replication_policy;
    state.reset_cached_watermarks_after_truncate();
    activity.settle();
    Ok(())
}

/// Canonical result includes private provenance only for an installed owner.
#[derive(Debug)]
pub(crate) struct TruncateCompletion {
    pub(crate) watermarks: PartitionWatermarks,
    #[cfg(unix)]
    pub(crate) checkpoint: Option<Checkpoint>,
}

fn truncate(
    state: &mut PartitionState,
    journal: &ControlJournalHandle,
    topic_partition: TopicPartition,
    log_start: LogicalOffset,
) -> EngineResult<PartitionWatermarks> {
    truncate_complete(state, journal, topic_partition, log_start, &mut false)
        .map(|complete| complete.watermarks)
}

fn truncate_complete(
    state: &mut PartitionState,
    journal: &ControlJournalHandle,
    topic_partition: TopicPartition,
    log_start: LogicalOffset,
    entered: &mut bool,
) -> EngineResult<TruncateCompletion> {
    let watermarks = state.watermarks();
    if log_start < state.log_start {
        return Err(EngineError::InvalidConfig(format!(
            "log start cannot move backward from {} to {log_start}",
            state.log_start
        )));
    }
    if log_start > watermarks.last_stable_offset {
        return Err(EngineError::InvalidConfig(format!(
            "log start {log_start} exceeds last stable offset {}",
            watermarks.last_stable_offset
        )));
    }
    let first_retained = if log_start == watermarks.last_stable_offset {
        state.batches.next_key()
    } else {
        state.batch_key_at_first_offset(log_start).ok_or_else(|| {
            EngineError::InvalidConfig("log start must align to a batch boundary".into())
        })?
    };
    if let Some(first) = state.batches.get(first_retained)
        && let Some(group) = first.atomic_group
        && group.chunk_sequence != 0
    {
        return Err(EngineError::InvalidConfig(
            "retention cannot split an atomic group".into(),
        ));
    }
    if log_start == state.log_start {
        return Ok(TruncateCompletion {
            watermarks,
            #[cfg(unix)]
            checkpoint: state.checkpoint.as_ref().map(Checkpoint::retain),
        });
    }
    let sequencer = state.sequencer.state();
    let (next_batch_id, next_offset, next_placement_sequence) =
        state.batches.get(first_retained).map_or_else(
            || {
                (
                    BatchId::new(sequencer.next_batch_id),
                    LogicalOffset::new(sequencer.next_offset),
                    PlacementSequence::new(sequencer.next_placement_sequence),
                )
            },
            |first| {
                (
                    first.reservation.batch_id,
                    first.reservation.first_offset,
                    first.reservation.placement.sequence,
                )
            },
        );
    if next_offset != log_start {
        // At the stable frontier the checkpoint would use the sequencer end.
        // Refuse before any journal effect while an append owns that interval.
        if log_start == watermarks.last_stable_offset
            && !state.append_outcome_unknown
            && state
                .batches
                .get(state.next_stable_batch)
                .is_some_and(|batch| {
                    batch.status == BatchStatus::Pending
                        && batch.reservation.first_offset == log_start
                        && batch.reservation.last_offset < next_offset
                })
        {
            return Err(EngineError::OperationBusy(
                "retention reached an in-flight append",
            ));
        }
        return Err(EngineError::InvalidConfig(
            "retention cannot discard an unresolved sequencer tail".into(),
        ));
    }
    let activity = state.query_lineage.begin();
    let event = JournalEvent::TruncateCheckpoint {
        topic_partition,
        log_start,
        next_batch_id,
        next_offset,
        next_placement_sequence,
    };
    *entered = true;
    #[cfg(unix)]
    let checkpoint = if journal.profile.generation.is_some() {
        Some(journal.checkpoint(CheckpointFacts {
            partition: topic_partition,
            log_start,
            next_batch_id,
            next_offset,
            next_placement_sequence,
        })?)
    } else {
        journal.append(event)?;
        None
    };
    #[cfg(not(unix))]
    journal.append(event)?;
    state.log_start = log_start;
    state.batches.truncate_before(first_retained);
    state.atomic_groups.retain(|_, group| {
        group
            .batch_ids
            .last()
            .is_some_and(|batch_id| *batch_id >= first_retained)
    });
    state.reset_cached_watermarks_after_truncate();
    activity.settle();
    #[cfg(unix)]
    {
        state.checkpoint = checkpoint;
    }
    Ok(TruncateCompletion {
        watermarks: state.watermarks(),
        #[cfg(unix)]
        checkpoint: state.checkpoint.as_ref().map(Checkpoint::retain),
    })
}

fn check_producer(
    state: &PartitionState,
    request_id: u128,
    producer: Option<ProducerIdentity>,
    record_count: NonZeroU32,
    payload_digest: [u8; 16],
    durability: Durability,
) -> EngineResult<Option<(AppendResponse, u32, bool)>> {
    let Some(producer) = producer else {
        return Ok(None);
    };
    if let Some(cursor) = state.producers.get(&producer.producer_id) {
        if producer.epoch < cursor.epoch {
            return Err(EngineError::StaleProducerEpoch {
                producer_id: producer.producer_id,
                current: cursor.epoch,
                received: producer.epoch,
            });
        }
        if producer.epoch == cursor.epoch {
            if let Some(record) = state.dedup.get(&(
                producer.producer_id,
                producer.epoch,
                producer.first_sequence,
            )) {
                let digest_matches = record.digest_algorithm == DIGEST_XXH3_128
                    && record.payload_digest == payload_digest
                    && record.event_id == producer.event_id;
                if !digest_matches || record.record_count != record_count.get() {
                    return Err(EngineError::DuplicateSequenceMismatch(producer.producer_id));
                }
                let _ = durability;
                return Ok(Some((
                    AppendResponse {
                        request_id,
                        ..record.response
                    },
                    record.durable_replicas,
                    record.object_durable,
                )));
            }
            if cursor.failed {
                return Err(EngineError::ProducerRequiresNewEpoch(producer.producer_id));
            }
            if producer.first_sequence != cursor.next_sequence {
                return Err(EngineError::ProducerSequenceOutOfOrder {
                    producer_id: producer.producer_id,
                    expected: cursor.next_sequence,
                    received: producer.first_sequence,
                });
            }
            return Ok(None);
        }
        if producer.first_sequence != cursor.next_sequence {
            return Err(EngineError::ProducerSequenceOutOfOrder {
                producer_id: producer.producer_id,
                expected: cursor.next_sequence,
                received: producer.first_sequence,
            });
        }
        return Ok(None);
    }
    if producer.first_sequence != 0 {
        return Err(EngineError::ProducerSequenceOutOfOrder {
            producer_id: producer.producer_id,
            expected: 0,
            received: producer.first_sequence,
        });
    }
    Ok(None)
}

fn idempotent_receipt(
    state: &PartitionState,
    producer: ProducerIdentity,
) -> EngineResult<Option<AppendResponse>> {
    let Some(record) = state.dedup.get(&(
        producer.producer_id,
        producer.epoch,
        producer.first_sequence,
    )) else {
        return Ok(None);
    };
    if record.event_id != producer.event_id {
        return Err(EngineError::DuplicateSequenceMismatch(producer.producer_id));
    }
    Ok(Some(record.response))
}

fn advance_producer(
    state: &mut PartitionState,
    producer: ProducerIdentity,
    record_count: NonZeroU32,
) -> EngineResult<()> {
    let next_sequence = producer
        .first_sequence
        .checked_add(u64::from(record_count.get()))
        .ok_or_else(|| EngineError::InvalidConfig("producer sequence overflow".into()))?;
    match state.producers.get_mut(&producer.producer_id) {
        Some(cursor) if producer.epoch > cursor.epoch => {
            *cursor = ProducerCursor {
                epoch: producer.epoch,
                next_sequence,
                failed: false,
            };
        }
        Some(cursor) => cursor.next_sequence = next_sequence,
        None => {
            state.producers.insert(
                producer.producer_id,
                ProducerCursor {
                    epoch: producer.epoch,
                    next_sequence,
                    failed: false,
                },
            );
        }
    }
    Ok(())
}

fn append_batch_runtime(state: &mut PartitionState, batch: BatchRuntime) -> EngineResult<()> {
    let batch_id = batch.reservation.batch_id;
    state.batches.push(batch_id.get(), batch).map_err(|error| {
        EngineError::CorruptState(format!(
            "batch {batch_id} violates dense index ordering: {error}"
        ))
    })?;
    state.advance_cached_watermarks();
    Ok(())
}

fn mark_batch(
    state: &mut PartitionState,
    reservation: Reservation,
    status: BatchStatus,
    durable_replicas: u32,
) -> EngineResult<u32> {
    let durable_replicas = {
        let batch = state
            .batches
            .get_mut(reservation.batch_id.get())
            .ok_or_else(|| {
                EngineError::CorruptState(format!(
                    "batch {} is missing from runtime state",
                    reservation.batch_id
                ))
            })?;
        if batch.reservation != reservation || batch.status != BatchStatus::Pending {
            return Err(EngineError::CorruptState(format!(
                "invalid lifecycle transition for batch {}",
                reservation.batch_id
            )));
        }
        batch.status = status;
        if matches!(status, BatchStatus::Committed | BatchStatus::Unresolved) {
            batch.replica_acks |= 1;
            batch.durable_replicas = batch
                .durable_replicas
                .max(durable_replicas)
                .max(batch.replica_acks.count_ones());
        } else {
            batch.durable_replicas = 0;
            batch.replica_acks = 0;
        }
        batch.durable_replicas
    };
    state.advance_cached_watermarks();
    Ok(durable_replicas)
}

pub(crate) fn retention_hints(events: &[JournalEvent]) -> HashMap<TopicPartition, LogicalOffset> {
    let mut hints = HashMap::new();
    for event in events {
        match event {
            JournalEvent::Truncate {
                topic_partition,
                log_start,
            }
            | JournalEvent::TruncateCheckpoint {
                topic_partition,
                log_start,
                ..
            } => {
                hints
                    .entry(*topic_partition)
                    .and_modify(|current: &mut LogicalOffset| *current = (*current).max(*log_start))
                    .or_insert(*log_start);
            }
            _ => {}
        }
    }
    hints
}

#[cfg(unix)]
pub(crate) fn retention_hints_until(
    events: &[JournalEvent],
    expiry: std::time::Instant,
) -> EngineResult<HashMap<TopicPartition, LogicalOffset>> {
    recovery_reduce_clock(Some(expiry))?;
    let mut hints = HashMap::new();
    for event in events {
        recovery_reduce_clock(Some(expiry))?;
        match event {
            JournalEvent::Truncate {
                topic_partition,
                log_start,
            }
            | JournalEvent::TruncateCheckpoint {
                topic_partition,
                log_start,
                ..
            } => {
                hints
                    .entry(*topic_partition)
                    .and_modify(|current: &mut LogicalOffset| *current = (*current).max(*log_start))
                    .or_insert(*log_start);
            }
            _ => {}
        }
    }
    recovery_reduce_clock(Some(expiry))?;
    Ok(hints)
}

#[derive(Debug, Clone, Copy)]
struct RecoveredTruncation {
    log_start: LogicalOffset,
    sequencer_floor: Option<(u128, u64, u64)>,
    #[cfg(unix)]
    checkpoint: Option<CheckpointFacts>,
}

fn record_recovered_group_outcome(
    rings: &HashMap<TopicPartition, BTreeMap<RingEpoch, Vec<ShardId>>>,
    outcomes: &mut HashMap<(TopicPartition, u128), AtomicGroupState>,
    topic_partition: TopicPartition,
    transaction_id: u128,
    outcome: AtomicGroupState,
) -> EngineResult<()> {
    if !rings.contains_key(&topic_partition) {
        return Err(EngineError::CorruptState(format!(
            "atomic group marker for unconfigured partition {}/{}",
            topic_partition.topic_id, topic_partition.partition_id
        )));
    }
    match outcomes.insert((topic_partition, transaction_id), outcome) {
        Some(previous) if previous != outcome => Err(EngineError::CorruptState(format!(
            "atomic group {transaction_id} has conflicting commit and abort markers"
        ))),
        _ => Ok(()),
    }
}

/// Source-derived logical native queue/map/dense-segment capacity, not RSS.
#[cfg(unix)]
pub(crate) fn recovery_coordinator_bytes(
    workers: usize,
    partitions: usize,
    batches: usize,
) -> Option<usize> {
    use std::mem::size_of;
    let queues = workers
        .checked_mul(COORDINATOR_QUEUE_SLOTS.checked_mul(size_of::<CoordinatorCommand>())?)?
        .checked_add(CONTROL_QUEUE_SLOTS.checked_mul(size_of::<ControlCommand>())?)?;
    let dense = partitions
        .checked_mul(ordered_segment_map::DEFAULT_SEGMENT_CAPACITY)?
        .checked_add(batches)?;
    let batch_values = dense.checked_mul(size_of::<BatchRuntime>() + size_of::<u128>())?;
    let secondary = batches.checked_mul(
        size_of::<AtomicGroupRuntime>()
            + size_of::<u128>() * 4
            + size_of::<ProducerCursor>()
            + size_of::<DedupRecord>()
            + size_of::<ExtentCatalogEntry>() * 4,
    )?;
    let maps = partitions.checked_mul(
        crate::query_lineage::allocation_bytes()
            + size_of::<PartitionState>() * 4
            + size_of::<TopicSequencer>() * 2
            + size_of::<HashMap<TopicPartition, PartitionState>>() * 8
            + 1024,
    )?;
    queues
        .checked_add(batch_values)?
        .checked_add(secondary)?
        .checked_add(maps)
}

#[cfg(unix)]
fn recovery_start_clock(expiry: std::time::Instant) -> EngineResult<()> {
    if std::time::Instant::now() >= expiry {
        return Err(EngineError::InvalidConfig(
            "native recovery original expiry elapsed".into(),
        ));
    }
    Ok(())
}

/// Bounds actual synthetic abort slots using borrowed retained native facts.
///
/// The caller prepays every quadratic visit before entry and admits the returned
/// slots before real recovery. This is sizing, not a new acceptance policy.
#[cfg(unix)]
pub(crate) fn recovery_batch_slots(
    events: &[JournalEvent],
    catalog: &HashMap<(TopicPartition, BatchId), ExtentCatalogEntry>,
    expiry: std::time::Instant,
) -> EngineResult<usize> {
    let mut count = catalog.len();
    for (&(tp, _), entry) in catalog {
        if std::time::Instant::now() >= expiry {
            return Err(EngineError::InvalidConfig(
                "native recovery original expiry elapsed".into(),
            ));
        }
        let previous = catalog
            .iter()
            .filter(|((other, _), old)| {
                *other == tp && old.reservation.first_offset < entry.reservation.first_offset
            })
            .max_by_key(|(_, old)| old.reservation.first_offset)
            .and_then(|(_, old)| old.reservation.batch_id.get().checked_add(1))
            .unwrap_or(0);
        // Native recovery replaces the complete truncation state in event
        // order. A later legacy Truncate clears an earlier sequencer floor.
        let mut floor = 0;
        for event in events {
            if std::time::Instant::now() >= expiry {
                return Err(EngineError::InvalidConfig(
                    "native recovery original expiry elapsed".into(),
                ));
            }
            match event {
                JournalEvent::TruncateCheckpoint {
                    topic_partition,
                    next_batch_id,
                    ..
                } if *topic_partition == tp => floor = next_batch_id.get(),
                JournalEvent::Truncate {
                    topic_partition, ..
                } if *topic_partition == tp => {
                    floor = 0;
                }
                _ => {}
            }
        }
        let gap = entry
            .reservation
            .batch_id
            .get()
            .saturating_sub(previous.max(floor))
            .min(MAX_RECOVERED_GAP_BATCHES);
        count = count
            .checked_add(
                usize::try_from(gap).map_err(|_| {
                    EngineError::InvalidConfig("native recovery slot overflow".into())
                })?,
            )
            .ok_or_else(|| EngineError::InvalidConfig("native recovery slot overflow".into()))?;
    }
    Ok(count)
}

pub(crate) fn recover_partition_states(
    config: &EngineConfig,
    events: &[JournalEvent],
    catalog: &HashMap<(TopicPartition, BatchId), ExtentCatalogEntry>,
    recovered_durable_replicas: u32,
) -> EngineResult<HashMap<TopicPartition, PartitionState>> {
    recover_partition_states_inner(config, events, catalog, recovered_durable_replicas, None)
}
/// Same native reducer and policy with an existing owned recovery Instant.
#[cfg(unix)]
pub(crate) fn recover_partition_states_until(
    config: &EngineConfig,
    events: &[JournalEvent],
    catalog: &HashMap<(TopicPartition, BatchId), ExtentCatalogEntry>,
    recovered_durable_replicas: u32,
    expiry: std::time::Instant,
) -> EngineResult<HashMap<TopicPartition, PartitionState>> {
    recover_partition_states_inner(
        config,
        events,
        catalog,
        recovered_durable_replicas,
        Some(expiry),
    )
}

#[cfg(all(unix, test))]
type RecoveryReduceHook = Box<dyn FnMut(&str)>;

#[cfg(all(unix, test))]
thread_local! {
    pub(crate) static RECOVERY_REDUCE_STEP: std::cell::RefCell<Option<RecoveryReduceHook>> =
        const { std::cell::RefCell::new(None) };
}

// None has the ordinary reducer's original error order and no clock access.
fn recovery_reduce_clock(expiry: Option<std::time::Instant>) -> EngineResult<()> {
    if expiry.is_some_and(|end| std::time::Instant::now() >= end) {
        return Err(EngineError::InvalidConfig(
            "native recovery original expiry elapsed".into(),
        ));
    }
    Ok(())
}

fn recover_partition_states_inner(
    config: &EngineConfig,
    events: &[JournalEvent],
    catalog: &HashMap<(TopicPartition, BatchId), ExtentCatalogEntry>,
    recovered_durable_replicas: u32,
    expiry: Option<std::time::Instant>,
) -> EngineResult<HashMap<TopicPartition, PartitionState>> {
    recovery_reduce_clock(expiry)?;
    if recovered_durable_replicas == 0 || recovered_durable_replicas > config.replication_factor {
        return Err(EngineError::InvalidConfig(
            "recovered durable replica count must be within the configured replication factor"
                .into(),
        ));
    }
    let mut rings: HashMap<TopicPartition, BTreeMap<RingEpoch, Vec<ShardId>>> = HashMap::new();
    let mut replication_policies = HashMap::new();
    let mut truncations: HashMap<TopicPartition, RecoveredTruncation> = HashMap::new();
    let mut group_outcomes = HashMap::new();
    for event in events {
        recovery_reduce_clock(expiry)?;
        match event {
            JournalEvent::Configure { .. }
            | JournalEvent::CreatePartition { .. }
            | JournalEvent::UpdateReplicationPolicy { .. } => {
                apply_recovered_catalog_event(
                    config,
                    event,
                    &mut rings,
                    &mut replication_policies,
                )?;
            }
            JournalEvent::Truncate {
                topic_partition,
                log_start,
            } => {
                if !rings.contains_key(topic_partition) {
                    return Err(EngineError::CorruptState(format!(
                        "retention event for unconfigured partition {}/{}",
                        topic_partition.topic_id, topic_partition.partition_id
                    )));
                }
                let previous = truncations
                    .get(topic_partition)
                    .map(|checkpoint| checkpoint.log_start)
                    .unwrap_or(LogicalOffset::new(0));
                if *log_start < previous {
                    return Err(EngineError::CorruptState(format!(
                        "log start moved backward for {}/{}",
                        topic_partition.topic_id, topic_partition.partition_id
                    )));
                }
                truncations.insert(
                    *topic_partition,
                    RecoveredTruncation {
                        log_start: *log_start,
                        sequencer_floor: None,
                        #[cfg(unix)]
                        checkpoint: None,
                    },
                );
            }
            JournalEvent::TruncateCheckpoint {
                topic_partition,
                log_start,
                next_batch_id,
                next_offset,
                next_placement_sequence,
            } => {
                if !rings.contains_key(topic_partition) {
                    return Err(EngineError::CorruptState(format!(
                        "retention checkpoint for unconfigured partition {}/{}",
                        topic_partition.topic_id, topic_partition.partition_id
                    )));
                }
                let previous = truncations
                    .get(topic_partition)
                    .map(|checkpoint| checkpoint.log_start)
                    .unwrap_or(LogicalOffset::new(0));
                if *log_start < previous
                    || next_offset < log_start
                    || next_batch_id.get() != u128::from(next_placement_sequence.get())
                {
                    return Err(EngineError::CorruptState(format!(
                        "invalid retention checkpoint for {}/{}",
                        topic_partition.topic_id, topic_partition.partition_id
                    )));
                }
                truncations.insert(
                    *topic_partition,
                    RecoveredTruncation {
                        log_start: *log_start,
                        sequencer_floor: Some((
                            next_batch_id.get(),
                            next_offset.get(),
                            next_placement_sequence.get(),
                        )),
                        #[cfg(unix)]
                        checkpoint: Some(CheckpointFacts {
                            partition: *topic_partition,
                            log_start: *log_start,
                            next_batch_id: *next_batch_id,
                            next_offset: *next_offset,
                            next_placement_sequence: *next_placement_sequence,
                        }),
                    },
                );
            }
            JournalEvent::GroupCommit {
                topic_partition,
                transaction_id,
            } => {
                record_recovered_group_outcome(
                    &rings,
                    &mut group_outcomes,
                    *topic_partition,
                    *transaction_id,
                    AtomicGroupState::Committed,
                )?;
            }
            JournalEvent::GroupAbort {
                topic_partition,
                transaction_id,
            } => {
                record_recovered_group_outcome(
                    &rings,
                    &mut group_outcomes,
                    *topic_partition,
                    *transaction_id,
                    AtomicGroupState::Aborted,
                )?;
            }
        }
    }

    let mut by_partition: HashMap<TopicPartition, Vec<ExtentCatalogEntry>> = HashMap::new();
    for (&(topic_partition, _), entry) in catalog {
        recovery_reduce_clock(expiry)?;
        if !rings.contains_key(&topic_partition) {
            return Err(EngineError::CorruptState(format!(
                "extent for unconfigured partition {}/{}",
                topic_partition.topic_id, topic_partition.partition_id
            )));
        }
        by_partition
            .entry(topic_partition)
            .or_default()
            .push(*entry);
    }

    let mut result = HashMap::new();
    for (topic_partition, history) in rings {
        recovery_reduce_clock(expiry)?;
        let (&ring_epoch, shards) = history
            .last_key_value()
            .expect("configured partition has a ring");
        let mut entries = by_partition.remove(&topic_partition).unwrap_or_default();
        entries.sort_by_key(|entry| entry.reservation.first_offset);
        let replication_policy = replication_policies
            .remove(&topic_partition)
            .unwrap_or_else(|| config.default_replication_policy());
        replication_policy.validate(config.replication_factor)?;
        let partition_recovered_durable_replicas =
            recovered_durable_replicas.min(replication_policy.replication_factor);
        let truncation = truncations
            .remove(&topic_partition)
            .unwrap_or(RecoveredTruncation {
                log_start: LogicalOffset::new(0),
                sequencer_floor: None,
                #[cfg(unix)]
                checkpoint: None,
            });
        let recovered_log_start = truncation.log_start;
        let (mut next_batch_id, mut next_offset, mut next_placement_sequence) =
            truncation.sequencer_floor.unwrap_or((0, 0, 0));
        if next_offset > recovered_log_start.get()
            && entries
                .first()
                .is_none_or(|entry| entry.reservation.first_offset.get() != next_offset)
        {
            return Err(EngineError::CorruptState(format!(
                "retention checkpoint has no retained boundary for {}/{}",
                topic_partition.topic_id, topic_partition.partition_id
            )));
        }
        recovery_reduce_clock(expiry)?;
        let mut state = PartitionState::empty(
            TopicSequencer::new(
                topic_partition.topic_id,
                topic_partition.partition_id,
                ring_epoch,
                shards.clone(),
            )?,
            replication_policy,
        );
        #[cfg(unix)]
        {
            state.replayed_checkpoint = truncation.checkpoint;
        }
        if truncation.sequencer_floor.is_some() {
            state.batches = DenseOrderedMap::new(next_batch_id);
            state.log_start = recovered_log_start;
            state.next_contiguous_batch = next_batch_id;
            state.contiguous_log_end = recovered_log_start;
            state.next_stable_batch = next_batch_id;
            state.last_stable_offset = recovered_log_start;
            state.next_replicated_batch = next_batch_id;
            state.replicated_high_watermark = recovered_log_start;
        }

        for entry in entries {
            recovery_reduce_clock(expiry)?;
            let reservation = entry.reservation;
            let atomic_group = entry.atomic_group.map(|group| AtomicGroupIdentity {
                transaction_id: group.transaction_id,
                chunk_sequence: group.chunk_sequence,
            });
            let status = atomic_group.map_or(BatchStatus::Committed, |group| match group_outcomes
                .get(&(topic_partition, group.transaction_id))
            {
                Some(AtomicGroupState::Committed) => BatchStatus::Committed,
                Some(AtomicGroupState::Aborted) => BatchStatus::Aborted,
                Some(AtomicGroupState::Unresolved) | None => BatchStatus::Unresolved,
            });
            validate_recovered_extent(&history, topic_partition, reservation)?;
            if reservation.first_offset.get() < next_offset
                || reservation.batch_id.get() < next_batch_id
                || reservation.placement.sequence.get() < next_placement_sequence
            {
                return Err(EngineError::CorruptState(format!(
                    "extent overlap or sequence regression at batch {}",
                    reservation.batch_id
                )));
            }
            let missing_batches = reservation.batch_id.get() - next_batch_id;
            let missing_sequences = reservation.placement.sequence.get() - next_placement_sequence;
            let missing_records = reservation.first_offset.get() - next_offset;
            if missing_batches != u128::from(missing_sequences) {
                return Err(EngineError::CorruptState(format!(
                    "batch and placement gaps disagree before batch {}",
                    reservation.batch_id
                )));
            }
            if let Some(expiry) = expiry {
                append_recovered_aborts_until(
                    &mut state,
                    &history,
                    topic_partition,
                    next_batch_id,
                    next_offset,
                    next_placement_sequence,
                    missing_batches,
                    missing_records,
                    reservation.placement.ring_epoch,
                    expiry,
                )?;
            } else {
                append_recovered_aborts(
                    &mut state,
                    &history,
                    topic_partition,
                    next_batch_id,
                    next_offset,
                    next_placement_sequence,
                    missing_batches,
                    missing_records,
                    reservation.placement.ring_epoch,
                )?;
            }
            recovery_reduce_clock(expiry)?;
            append_batch_runtime(
                &mut state,
                BatchRuntime {
                    reservation,
                    status,
                    durable_replicas: if status == BatchStatus::Aborted {
                        0
                    } else {
                        partition_recovered_durable_replicas
                    },
                    replica_acks: if status == BatchStatus::Aborted {
                        0
                    } else {
                        replica_mask(partition_recovered_durable_replicas)
                    },
                    producer: entry.producer.map(|producer| ProducerIdentity {
                        producer_id: producer.producer_id,
                        epoch: producer.epoch,
                        first_sequence: producer.first_sequence,
                        event_id: producer.event_id,
                    }),
                    atomic_group,
                    payload_digest: entry
                        .producer
                        .map(|producer| producer.payload_digest)
                        .or_else(|| entry.atomic_group.map(|group| group.payload_digest)),
                    payload_bytes: entry.payload_bytes,
                    query_lineage_active: false,
                    object_durable: entry.object_durable,
                },
            )?;
            if let Some(group) = atomic_group {
                register_atomic_chunk(&mut state, group, reservation, entry.payload_bytes)?;
            }
            restore_producer(
                &mut state,
                reservation,
                entry.producer,
                partition_recovered_durable_replicas,
                entry.object_durable,
            )?;
            next_offset = reservation
                .last_offset
                .get()
                .checked_add(1)
                .ok_or_else(|| EngineError::CorruptState("offset space exhausted".into()))?;
            next_batch_id = reservation
                .batch_id
                .get()
                .checked_add(1)
                .ok_or_else(|| EngineError::CorruptState("batch ID space exhausted".into()))?;
            next_placement_sequence = reservation
                .placement
                .sequence
                .get()
                .checked_add(1)
                .ok_or_else(|| EngineError::CorruptState("placement sequence exhausted".into()))?;
        }
        for (&transaction_id, group) in &mut state.atomic_groups {
            recovery_reduce_clock(expiry)?;
            group.state = group_outcomes
                .get(&(topic_partition, transaction_id))
                .copied()
                .unwrap_or(AtomicGroupState::Unresolved);
        }
        if expiry.is_some() {
            for ((partition, transaction_id), outcome) in &group_outcomes {
                recovery_reduce_clock(expiry)?;
                if *partition == topic_partition {
                    state.finalized_groups.insert(*transaction_id, *outcome);
                }
            }
        } else {
            state.finalized_groups.extend(
                group_outcomes
                    .iter()
                    .filter(|((partition, _), _)| *partition == topic_partition)
                    .map(|((_, transaction_id), outcome)| (*transaction_id, *outcome)),
            );
        }
        recovery_reduce_clock(expiry)?;
        state.sequencer = TopicSequencer::restore(SequencerState {
            topic_id: topic_partition.topic_id,
            partition_id: topic_partition.partition_id,
            ring_epoch,
            leader_epoch: entries_leader_epoch(&state),
            virtual_lanes: shards.clone(),
            next_batch_id,
            next_offset,
            next_placement_sequence,
        })?;
        // Retained packs may begin above offset zero, so contiguity cannot be
        // calculated correctly until the durable log start has been applied.
        // Use the recovered sequencer extent to locate the retained boundary,
        // then rebuild all watermarks from that boundary below.
        let allocated_end = state.sequencer.next_offset();
        let first_retained = if recovered_log_start == allocated_end {
            Some(state.batches.next_key())
        } else {
            state.batch_key_at_first_offset(recovered_log_start)
        };
        if recovered_log_start > allocated_end || first_retained.is_none() {
            return Err(EngineError::CorruptState(format!(
                "invalid recovered log start {recovered_log_start} for {}/{}",
                topic_partition.topic_id, topic_partition.partition_id
            )));
        }
        state.log_start = recovered_log_start;
        state
            .batches
            .truncate_before(first_retained.expect("validated retained batch key"));
        state.reset_cached_watermarks_after_truncate();
        recovery_reduce_clock(expiry)?;
        result.insert(topic_partition, state);
    }
    recovery_reduce_clock(expiry)?;
    Ok(result)
}

fn validate_recovered_extent(
    rings: &BTreeMap<RingEpoch, Vec<ShardId>>,
    topic_partition: TopicPartition,
    reservation: Reservation,
) -> EngineResult<()> {
    if reservation.topic_id != topic_partition.topic_id
        || reservation.partition_id != topic_partition.partition_id
        || reservation.batch_id.get() != u128::from(reservation.placement.sequence.get())
    {
        return Err(EngineError::CorruptState(format!(
            "extent identity is inconsistent at batch {}",
            reservation.batch_id
        )));
    }
    let shards = rings
        .get(&reservation.placement.ring_epoch)
        .ok_or_else(|| {
            EngineError::CorruptState(format!(
                "batch {} references unknown ring epoch {}",
                reservation.batch_id, reservation.placement.ring_epoch
            ))
        })?;
    let index = reservation.placement.sequence.get() as usize % shards.len();
    if shards[index] != reservation.placement.virtual_lane_id {
        return Err(EngineError::CorruptState(format!(
            "batch {} violates round-robin placement",
            reservation.batch_id
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn append_recovered_aborts(
    state: &mut PartitionState,
    rings: &BTreeMap<RingEpoch, Vec<ShardId>>,
    topic_partition: TopicPartition,
    first_batch_id: u128,
    first_offset: u64,
    first_sequence: u64,
    missing_batches: u128,
    missing_records: u64,
    ring_epoch: RingEpoch,
) -> EngineResult<()> {
    if missing_batches == 0 {
        if missing_records == 0 {
            return Ok(());
        }
        return Err(EngineError::CorruptState(
            "logical offset gap has no missing reservations".into(),
        ));
    }
    let missing_batches_u64 = u64::try_from(missing_batches)
        .map_err(|_| EngineError::CorruptState("recovered batch gap exceeds u64".into()))?;
    if missing_batches > MAX_RECOVERED_GAP_BATCHES
        || missing_records < missing_batches_u64
        || missing_records > missing_batches_u64.saturating_mul(u64::from(u32::MAX))
    {
        return Err(EngineError::CorruptState(
            "recovered reservation gap exceeds safety bounds".into(),
        ));
    }
    let shards = rings.get(&ring_epoch).ok_or_else(|| {
        EngineError::CorruptState("recovered gap references an unknown ring".into())
    })?;
    let base = missing_records / missing_batches_u64;
    let remainder = missing_records % missing_batches_u64;
    let mut offset = first_offset;
    for index in 0..missing_batches_u64 {
        let count = base + u64::from(index < remainder);
        let count_u32 = u32::try_from(count)
            .map_err(|_| EngineError::CorruptState("recovered abort is too large".into()))?;
        let record_count = NonZeroU32::new(count_u32)
            .ok_or_else(|| EngineError::CorruptState("zero recovered abort".into()))?;
        let batch_id = first_batch_id + u128::from(index);
        let sequence = first_sequence + index;
        let shard_index = sequence as usize % shards.len();
        let last_offset = offset
            .checked_add(count - 1)
            .ok_or_else(|| EngineError::CorruptState("abort offset overflow".into()))?;
        let reservation = Reservation {
            topic_id: topic_partition.topic_id,
            partition_id: topic_partition.partition_id,
            batch_id: BatchId::new(batch_id),
            first_offset: LogicalOffset::new(offset),
            last_offset: LogicalOffset::new(last_offset),
            record_count,
            placement: Placement {
                virtual_lane_id: shards[shard_index],
                ring_epoch,
                leader_epoch: state.sequencer.state().leader_epoch,
                sequence: PlacementSequence::new(sequence),
            },
        };
        append_batch_runtime(
            state,
            BatchRuntime {
                reservation,
                status: BatchStatus::Aborted,
                durable_replicas: 0,
                replica_acks: 0,
                producer: None,
                atomic_group: None,
                payload_digest: None,
                payload_bytes: 0,
                query_lineage_active: false,
                object_durable: false,
            },
        )?;
        offset = last_offset + 1;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn append_recovered_aborts_until(
    state: &mut PartitionState,
    rings: &BTreeMap<RingEpoch, Vec<ShardId>>,
    topic_partition: TopicPartition,
    first_batch_id: u128,
    first_offset: u64,
    first_sequence: u64,
    missing_batches: u128,
    missing_records: u64,
    ring_epoch: RingEpoch,
    expiry: std::time::Instant,
) -> EngineResult<()> {
    recovery_reduce_clock(Some(expiry))?;
    if missing_batches == 0 {
        if missing_records == 0 {
            return Ok(());
        }
        return Err(EngineError::CorruptState(
            "logical offset gap has no missing reservations".into(),
        ));
    }
    let missing_batches_u64 = u64::try_from(missing_batches)
        .map_err(|_| EngineError::CorruptState("recovered batch gap exceeds u64".into()))?;
    if missing_batches > MAX_RECOVERED_GAP_BATCHES
        || missing_records < missing_batches_u64
        || missing_records > missing_batches_u64.saturating_mul(u64::from(u32::MAX))
    {
        return Err(EngineError::CorruptState(
            "recovered reservation gap exceeds safety bounds".into(),
        ));
    }
    let shards = rings.get(&ring_epoch).ok_or_else(|| {
        EngineError::CorruptState("recovered gap references an unknown ring".into())
    })?;
    let base = missing_records / missing_batches_u64;
    let remainder = missing_records % missing_batches_u64;
    let mut offset = first_offset;
    for index in 0..missing_batches_u64 {
        recovery_reduce_clock(Some(expiry))?;
        let count = base + u64::from(index < remainder);
        let count_u32 = u32::try_from(count)
            .map_err(|_| EngineError::CorruptState("recovered abort is too large".into()))?;
        let record_count = NonZeroU32::new(count_u32)
            .ok_or_else(|| EngineError::CorruptState("zero recovered abort".into()))?;
        let batch_id = first_batch_id + u128::from(index);
        let sequence = first_sequence + index;
        let shard_index = sequence as usize % shards.len();
        let last_offset = offset
            .checked_add(count - 1)
            .ok_or_else(|| EngineError::CorruptState("abort offset overflow".into()))?;
        let reservation = Reservation {
            topic_id: topic_partition.topic_id,
            partition_id: topic_partition.partition_id,
            batch_id: BatchId::new(batch_id),
            first_offset: LogicalOffset::new(offset),
            last_offset: LogicalOffset::new(last_offset),
            record_count,
            placement: Placement {
                virtual_lane_id: shards[shard_index],
                ring_epoch,
                leader_epoch: state.sequencer.state().leader_epoch,
                sequence: PlacementSequence::new(sequence),
            },
        };
        append_batch_runtime(
            state,
            BatchRuntime {
                reservation,
                status: BatchStatus::Aborted,
                durable_replicas: 0,
                replica_acks: 0,
                producer: None,
                atomic_group: None,
                payload_digest: None,
                payload_bytes: 0,
                query_lineage_active: false,
                object_durable: false,
            },
        )?;
        #[cfg(all(unix, test))]
        RECOVERY_REDUCE_STEP.with(|hook| {
            if let Some(hook) = hook.borrow_mut().as_mut() {
                hook("abort-appended");
            }
        });
        offset = last_offset + 1;
    }
    recovery_reduce_clock(Some(expiry))?;
    Ok(())
}

fn entries_leader_epoch(state: &PartitionState) -> shard_stream_core::LeaderEpoch {
    state
        .batches
        .values_from(state.batches.first_key())
        .last()
        .map_or(shard_stream_core::LeaderEpoch::new(0), |batch| {
            batch.reservation.placement.leader_epoch
        })
}

const fn replica_mask(replication_factor: u32) -> u64 {
    if replication_factor >= 64 {
        u64::MAX
    } else {
        (1u64 << replication_factor) - 1
    }
}

fn restore_producer(
    state: &mut PartitionState,
    reservation: Reservation,
    producer: Option<ProducerSequence>,
    durable_replicas: u32,
    object_durable: bool,
) -> EngineResult<()> {
    let Some(producer) = producer else {
        return Ok(());
    };
    let response = append_response(0, reservation);
    state.dedup.insert(
        (
            producer.producer_id,
            producer.epoch,
            producer.first_sequence,
        ),
        DedupRecord {
            digest_algorithm: producer.digest_algorithm,
            payload_digest: producer.payload_digest,
            event_id: producer.event_id,
            record_count: reservation.record_count.get(),
            durable_replicas,
            object_durable,
            response,
        },
    );
    let next_sequence = producer
        .first_sequence
        .checked_add(u64::from(reservation.record_count.get()))
        .ok_or_else(|| EngineError::CorruptState("producer sequence overflow".into()))?;
    let cursor = state
        .producers
        .entry(producer.producer_id)
        .or_insert(ProducerCursor {
            epoch: producer.epoch,
            next_sequence,
            failed: false,
        });
    if producer.epoch > cursor.epoch {
        *cursor = ProducerCursor {
            epoch: producer.epoch,
            next_sequence,
            failed: false,
        };
    } else if producer.epoch == cursor.epoch {
        cursor.next_sequence = cursor.next_sequence.max(next_sequence);
    }
    Ok(())
}

fn state(
    states: &HashMap<TopicPartition, PartitionState>,
    topic_partition: TopicPartition,
) -> EngineResult<&PartitionState> {
    states
        .get(&topic_partition)
        .ok_or(EngineError::UnknownPartition {
            topic_id: topic_partition.topic_id,
            partition_id: topic_partition.partition_id,
        })
}

fn state_mut(
    states: &mut HashMap<TopicPartition, PartitionState>,
    topic_partition: TopicPartition,
) -> EngineResult<&mut PartitionState> {
    states
        .get_mut(&topic_partition)
        .ok_or(EngineError::UnknownPartition {
            topic_id: topic_partition.topic_id,
            partition_id: topic_partition.partition_id,
        })
}

fn validate_ring(config: &EngineConfig, shards: &[ShardId]) -> EngineResult<()> {
    if shards.is_empty() {
        return Err(EngineError::InvalidConfig(
            "placement ring cannot be empty".into(),
        ));
    }
    let mut unique = HashSet::with_capacity(shards.len());
    for shard in shards {
        if shard.get() >= config.virtual_lane_count {
            return Err(EngineError::UnknownShard(*shard));
        }
        if !unique.insert(*shard) {
            return Err(EngineError::InvalidConfig(format!(
                "duplicate shard {shard} in placement ring"
            )));
        }
    }
    Ok(())
}

fn coordinator_index(topic_partition: TopicPartition, worker_count: usize) -> usize {
    let topic = topic_partition.topic_id.get();
    let folded =
        (topic as u64) ^ ((topic >> 64) as u64) ^ u64::from(topic_partition.partition_id.get());
    splitmix64(folded) as usize % worker_count
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn append_response(request_id: u128, reservation: Reservation) -> AppendResponse {
    AppendResponse {
        request_id,
        batch_id: reservation.batch_id,
        record_id: RecordId::for_batch(
            reservation.topic_id,
            reservation.partition_id,
            reservation.batch_id,
        ),
        first_offset: reservation.first_offset,
        last_offset: reservation.last_offset,
        visible_through: reservation.first_offset,
        placement: reservation.placement,
    }
}

fn receive<T>(receiver: Receiver<EngineResult<T>>) -> EngineResult<T> {
    receiver
        .recv()
        .map_err(|_| coordinator_stopped("partition coordinator"))?
}

fn receive_control(receiver: Receiver<Result<(), String>>) -> EngineResult<()> {
    receiver
        .recv()
        .map_err(|_| coordinator_stopped("control journal"))?
        .map_err(|message| {
            EngineError::Storage(StorageError::Io(io::Error::other(format!(
                "control journal failed: {message}"
            ))))
        })
}

fn coordinator_stopped(component: &str) -> EngineError {
    EngineError::CorruptState(format!("{component} stopped"))
}
