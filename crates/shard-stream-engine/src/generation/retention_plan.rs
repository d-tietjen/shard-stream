//! Bounded original-worker preparation for one generation retention operation.

use std::ffi::{OsStr, OsString};
use std::os::unix::fs::MetadataExt;
use std::sync::{MutexGuard, TryLockError};

use shard_stream_core::{
    BatchId, LogicalOffset, OwnedFileAccess, OwnedFileHandle, PlacementSequence, ShardId,
    TopicPartition,
};
use shardlog::{NativePrefixDigest, ShardStore, StorageError};

use crate::{
    DurableSinkConfig, EngineConfig, RetentionGuard,
    coordinator::{Checkpoint, CheckpointFacts},
};

use super::{
    retention_reopen::inspect_original_pack,
    retention_wire::{PendingPack, RemovalIntent, prefix_for},
    storage::{ReadWork, custody},
    *,
};

/// Explicit limits for regular truncation with physical WAL retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeRetentionLimits {
    /// Total packs that one operation can retire across the physical shards.
    pub max_packs: usize,
    /// Previously committed partition floors inspected before workers park.
    pub max_prior_checkpoints: usize,
    /// Physical worker map and vector slots scanned on each participating shard.
    pub max_index_slots_per_shard: usize,
    /// Protocol coordinator map slots per worker and target partition.
    pub max_coordinator_slots: usize,
}

/// Opt-in retirement policy for the local RF1 generation constructors.
#[derive(Clone)]
pub struct NativeRetentionConfig {
    /// Finite work settings for exact native retirement.
    pub limits: NativeRetentionLimits,
    /// Existing external retention guard, evaluated before parking any worker.
    pub guard: Option<Arc<dyn RetentionGuard>>,
    /// Existing append sink, whose real checkpoint can pin native data.
    pub sink: Option<DurableSinkConfig>,
}

impl NativeRetentionLimits {
    /// Refuses configurations that cannot fit their generation metadata or
    /// divide the original total scan allowance across the physical workers.
    pub(crate) fn validate(
        self,
        generation: NativeGenerationLimits,
        shards: u32,
    ) -> EngineResult<()> {
        if self.max_packs == 0
            || self.max_packs > generation.max_files
            || self.max_prior_checkpoints >= generation.max_files
            || self.max_index_slots_per_shard == 0
            || self.max_coordinator_slots == 0
            || generation.max_recovery_bytes < u64::from(shards)
            || generation.max_read_calls < shards as usize
        {
            return Err(invalid(
                "native retention limits exceed the original generation",
            ));
        }
        Ok(())
    }
}

/// Read-only planning inputs shared by the actual participating shard workers.
pub(crate) struct ShardPlanInput {
    pub(crate) config: EngineConfig,
    pub(crate) requested_partition: TopicPartition,
    pub(crate) requested_start: LogicalOffset,
    pub(crate) prior: Vec<CheckpointFacts>,
    pub(crate) limits: NativeRetentionLimits,
}

/// Observations copied to the controller. This supplies no physical permission.
pub(crate) struct ReadyShard {
    packs: Vec<PendingPack>,
    active_to_seal: Option<(u32, u64)>,
    max_target_batch: Option<BatchId>,
    max_target_sequence: Option<PlacementSequence>,
}

impl ReadyShard {
    /// Checks the actual coordinator result against every selected target frame.
    pub(crate) fn validate(&self, checkpoint: &Checkpoint) -> EngineResult<()> {
        let floor = checkpoint.facts();
        if self
            .max_target_batch
            .is_some_and(|batch| batch >= floor.next_batch_id)
            || self
                .max_target_sequence
                .is_some_and(|sequence| sequence >= floor.next_placement_sequence)
        {
            return Err(corrupt(
                "native retirement preparation differs from the committed boundary",
            ));
        }
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        self.packs.len()
    }
}

struct SelectedPack {
    identity: PendingPack,
    file: OwnedFileHandle,
    tombstone: OsString,
    frames: usize,
}

/// Original handles held on their worker through closure and index removal.
pub(crate) struct PreparedShard {
    active: Option<u64>,
    packs: Vec<SelectedPack>,
}

impl PreparedShard {
    /// Installs the next active pack if the old nonempty one was selected.
    pub(crate) fn seal(&mut self, store: &mut ShardStore) -> EngineResult<()> {
        if let Some(active) = self.active.take() {
            store.rotate_native_retention(active)?;
        }
        Ok(())
    }

    /// Completes authorized native removal. Only the original worker ever
    /// holds these file and store owners. No logical floor is computed here.
    pub(crate) fn remove(
        self,
        store: &mut ShardStore,
        generation: &Generation,
    ) -> EngineResult<()> {
        if self.active.is_some() {
            return Err(corrupt("native retention active pack was not sealed"));
        }
        {
            let state = generation.lock()?;
            Generation::available(&state)?;
            for pack in &self.packs {
                let recorded = state
                    .snapshot
                    .retention
                    .as_ref()
                    .and_then(|retention| retention.pending_pack(pack.identity.key()));
                if recorded != Some(pack.identity) {
                    return Err(corrupt(
                        "native retention worker lacks its exact durable intent",
                    ));
                }
            }
        }
        for SelectedPack {
            identity,
            mut file,
            tombstone,
            frames,
        } in self.packs
        {
            file.rename_without_replacement(tombstone)
                .map_err(custody)?;
            store.retire_native_pack_index(identity.sequence, frames)?;
            file.unlink_and_sync().map_err(custody)?;
        }
        Ok(())
    }
}

impl Generation {
    /// Holds one native retention operation through all worker outcomes.
    /// This permit is independent of the digest and metadata state lock.
    pub(crate) fn begin_retirement(&self) -> EngineResult<MutexGuard<'_, ()>> {
        match self.retirement.try_lock() {
            Ok(permit) => Ok(permit),
            Err(TryLockError::WouldBlock) => Err(EngineError::OperationBusy(
                "native retention is already running",
            )),
            Err(TryLockError::Poisoned(_)) => Err(corrupt("native retention outcome is unknown")),
        }
    }

    /// Computes the actual worker plan and frame buffers charged while parked.
    pub(crate) fn retirement_worker_bytes(&self, input: &ShardPlanInput) -> Option<usize> {
        let rows = std::mem::size_of::<SelectedPack>()
            + std::mem::size_of::<PendingPack>()
            + std::mem::size_of::<Prefix>()
            + std::mem::size_of::<u64>();
        self.limits
            .max_files
            .checked_mul(
                rows.checked_add(self.root.as_os_str().len())?
                    .checked_add(200)?,
            )?
            .checked_add(input.config.max_batch_bytes)?
            .checked_add(std::mem::size_of::<ReadyShard>() + 512)
    }

    /// Freezes and inspects exact native sources on the original worker.
    /// This prepares a bounded plan and does no namespace mutation.
    pub(crate) fn prepare_shard_retirement(
        &self,
        store: &ShardStore,
        shard: ShardId,
        input: &ShardPlanInput,
    ) -> EngineResult<(PreparedShard, ReadyShard)> {
        let (active, sequences) = store.native_retention_inventory(
            self.limits.max_files,
            input.limits.max_index_slots_per_shard,
        )?;
        let mut prefixes = Vec::new();
        prefixes
            .try_reserve_exact(sequences.len())
            .map_err(|_| invalid("native retirement prefix copy allocation failed"))?;
        {
            let state = self.lock()?;
            Self::available(&state)?;
            for sequence in sequences {
                prefixes.push(prefix_for(
                    &state.snapshot,
                    FileKey::Pack {
                        shard: shard.get(),
                        sequence,
                    },
                )?);
            }
        }
        let mut selected = Vec::new();
        let mut identities = Vec::new();
        let capacity = prefixes.len().min(input.limits.max_packs);
        selected
            .try_reserve_exact(capacity)
            .map_err(|_| invalid("native retirement plan allocation failed"))?;
        identities
            .try_reserve_exact(capacity)
            .map_err(|_| invalid("native retirement readiness allocation failed"))?;
        let parent = self
            .directory
            .open_directory(OsStr::new("shards"), false)
            .map_err(custody)?
            .open_directory(OsStr::new(&format!("shard-{shard}")), false)
            .map_err(custody)?;
        let allowances = NativeGenerationLimits {
            max_recovery_bytes: self.limits.max_recovery_bytes
                / u64::from(input.config.shard_count),
            max_read_calls: self.limits.max_read_calls / input.config.shard_count as usize,
            ..self.limits
        };
        let mut work = ReadWork::new(allowances);
        let mut scratch = Vec::new();
        let mut max_target_batch = None;
        let mut max_target_sequence = None;
        for prefix in prefixes {
            if prefix.planned || prefix.bytes == 0 {
                continue;
            }
            let FileKey::Pack { sequence, .. } = prefix.key else {
                return Err(corrupt("native retirement plan contains a non-pack prefix"));
            };
            let name = format!("pack-{sequence:020}.sse");
            let file = parent
                .open_file(OsStr::new(&name), OwnedFileAccess::ReadOnly)
                .map_err(custody)?;
            let metadata = file.file().metadata().map_err(StorageError::from)?;
            if metadata.len() != prefix.bytes {
                // A physically longer file has unsettled content and is never a
                // retirement candidate. A short prefix is a correctness error.
                if metadata.len() < prefix.bytes {
                    return Err(corrupt(
                        "native retirement pack is shorter than its settled prefix",
                    ));
                }
                continue;
            }
            let identity = PendingPack {
                shard: shard.get(),
                sequence,
                device: metadata.dev(),
                inode: metadata.ino(),
            };
            let mut last_batch = None;
            let mut last_sequence = None;
            let frames = inspect_original_pack(
                &file,
                identity,
                prefix,
                &input.config,
                &mut work,
                &mut scratch,
                |reservation| {
                    let partition =
                        TopicPartition::new(reservation.topic_id, reservation.partition_id);
                    if partition == input.requested_partition {
                        last_batch = last_batch.max(Some(reservation.batch_id));
                        last_sequence = last_sequence.max(Some(reservation.placement.sequence));
                        return reservation.last_offset < input.requested_start;
                    }
                    input
                        .prior
                        .binary_search_by_key(&partition, |floor| floor.partition)
                        .ok()
                        .is_some_and(|index| {
                            let floor = input.prior[index];
                            reservation.last_offset < floor.log_start
                                && reservation.batch_id < floor.next_batch_id
                                && reservation.placement.sequence < floor.next_placement_sequence
                        })
                },
            )?;
            let Some(frames) = frames.filter(|_| last_batch.is_some()) else {
                continue;
            };
            if selected.len() == capacity {
                return Err(invalid(
                    "native retirement selected more packs than its allowance",
                ));
            }
            store.validate_native_retirement_indexes(sequence, frames)?;
            let tombstone = OsString::from(format!("{name}.gc-pending"));
            match parent.open_file(&tombstone, OwnedFileAccess::ReadOnly) {
                Err(shard_stream_core::DirectoryOwnershipError::Io(error))
                    if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(custody(error)),
                Ok(_) => return Err(corrupt("native retirement already has a pending pack name")),
            }
            max_target_batch = max_target_batch.max(last_batch);
            max_target_sequence = max_target_sequence.max(last_sequence);
            identities.push(identity);
            selected.push(SelectedPack {
                identity,
                file,
                tombstone,
                frames,
            });
        }
        let rotate = identities
            .last()
            .is_some_and(|pack| pack.sequence == active);
        Ok((
            PreparedShard {
                active: rotate.then_some(active),
                packs: selected,
            },
            ReadyShard {
                packs: identities,
                active_to_seal: rotate.then_some((shard.get(), active)),
                max_target_batch,
                max_target_sequence,
            },
        ))
    }

    /// Checks aggregate metadata, plan and finite file slots before the real
    /// checkpoint. The retained active-pack reservation cannot be bypassed.
    pub(crate) fn check_retirement_capacity(
        &self,
        readiness: &[ReadyShard],
        floors: usize,
        max_packs: usize,
    ) -> EngineResult<()> {
        let state = self.lock()?;
        Self::available(&state)?;
        let retention = state
            .snapshot
            .retention
            .as_ref()
            .ok_or_else(|| invalid("native retirement is not installed"))?;
        if retention.pending.is_some() {
            return Err(corrupt(
                "native retirement already has an unsettled removal",
            ));
        }
        let packs = readiness
            .iter()
            .try_fold(0usize, |sum, shard| sum.checked_add(shard.len()))
            .filter(|sum| *sum <= max_packs)
            .ok_or_else(|| invalid("native retirement pack count exceeds its allowance"))?;
        let mut rotations = 0usize;
        let mut new_reservations = 0usize;
        for (shard, active) in readiness.iter().filter_map(|plan| plan.active_to_seal) {
            rotations += 1;
            let sequence = active
                .checked_add(1)
                .ok_or_else(|| invalid("native retention active sequence is exhausted"))?;
            let key = FileKey::Pack { shard, sequence };
            match state
                .snapshot
                .prefixes
                .binary_search_by_key(&key, |prefix| prefix.key)
            {
                Ok(index) if state.snapshot.prefixes[index].planned => {}
                Ok(_) => return Err(corrupt("native retention replacement pack already exists")),
                Err(_) => {
                    if retention.next_sequences.get(shard as usize) != Some(&sequence)
                        || sequence == u64::MAX
                    {
                        return Err(invalid(
                            "native retention pack sequence or reservation differs",
                        ));
                    }
                    new_reservations += 1;
                }
            }
        }
        let files = state
            .snapshot
            .prefixes
            .len()
            .checked_add(new_reservations)
            .filter(|files| *files <= self.limits.max_files)
            .ok_or_else(|| invalid("native retirement has no slot for the new active packs"))?;
        if state
            .snapshot
            .revision
            .checked_add((rotations as u64) * 2 + 3)
            .is_none()
        {
            return Err(invalid(
                "native retirement sequence or publication revision is exhausted",
            ));
        }
        let wire = super::retention_wire::maximum_wire_len(
            files,
            retention.next_sequences.len(),
            floors,
            packs,
        )
        .ok_or_else(|| invalid("native retirement metadata size overflow"))?;
        if wire > self.limits.max_encoded_snapshot_bytes / 2
            || wire as u64 > self.limits.max_recovery_bytes
        {
            return Err(invalid("native retirement metadata exceeds its allowance"));
        }
        Ok(())
    }

    /// Persists exact pending removals after the real checkpoint and rotations.
    /// Neither a readiness observation nor a requested offset can mint an intent.
    pub(crate) fn install_retirement(
        self: &Arc<Self>,
        checkpoint: &Checkpoint,
        prior: Vec<Checkpoint>,
        readiness: Vec<ReadyShard>,
    ) -> EngineResult<bool> {
        checkpoint.validate_owner(self)?;
        let target = checkpoint.facts();
        let mut floors = Vec::new();
        floors
            .try_reserve_exact(prior.len() + 1)
            .map_err(|_| invalid("native retirement floor publication allocation failed"))?;
        for previous in prior {
            previous.validate_owner(self)?;
            let facts = previous.facts();
            if facts.partition != target.partition {
                floors.push(facts);
            }
        }
        floors.push(target);
        floors.sort_unstable_by_key(|floor| floor.partition);
        let count = readiness
            .iter()
            .try_fold(0usize, |sum, shard| sum.checked_add(shard.len()))
            .ok_or_else(|| invalid("native retirement publication pack count overflow"))?;
        if count == 0 {
            return Ok(false);
        }
        let mut packs = Vec::new();
        packs
            .try_reserve_exact(count)
            .map_err(|_| invalid("native retirement pack publication allocation failed"))?;
        for shard in readiness {
            shard.validate(checkpoint)?;
            packs.extend(shard.packs);
        }
        packs.sort_unstable_by_key(|pack| pack.key());
        let mut state = self.lock()?;
        Self::available(&state)?;
        let mut candidate = state.snapshot.copy_with_capacity(0, self.limits)?;
        let control = prefix_for(&candidate, FileKey::Coordinator)?;
        let retention = candidate
            .retention
            .as_mut()
            .ok_or_else(|| invalid("native retirement is not installed"))?;
        if retention.pending.is_some() {
            return Err(corrupt(
                "native retirement already has an unsettled removal",
            ));
        }
        retention.pending = Some(RemovalIntent {
            control: NativePrefixDigest {
                bytes: control.bytes,
                digest: control.digest,
            },
            floors,
            packs,
        });
        self.publish(&mut state, candidate)?;
        Ok(true)
    }
}
