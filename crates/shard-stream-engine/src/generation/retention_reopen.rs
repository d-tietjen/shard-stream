//! Verifies a recorded removal before any recovery path can change native files.

use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use shard_stream_core::{DirectoryOwnershipError, OwnedFileAccess, OwnedFileHandle};
use shardlog::{
    JournalEvent, RECOVERY_EXTENT_PREFIX_BYTES, ShardId, TopicPartition,
    inspect_recovery_checkpoint, inspect_recovery_extent, recovery_extent_frame_bytes,
    recovery_journal_frame_bytes,
};

use crate::{EngineConfig, coordinator::CheckpointFacts};

use super::{
    retention_wire::{PendingPack, RemovalIntent, prefix_for},
    storage::{ReadWork, custody},
    *,
};

/// Holds one exact file and its original parent until the recorded removal settles.
pub(super) struct RecoveryRemoval {
    parent: OwnedDirectoryHandle,
    file: Option<OwnedFileHandle>,
    rename_to: Option<OsString>,
}

impl RecoveryRemoval {
    fn settle(self) -> EngineResult<()> {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            let Some(mut file) = self.file else {
                // An authorized unlink may already be durable. Settle the observed
                // absence through the identical parent before releasing the intent.
                return self.parent.sync().map_err(custody);
            };
            if let Some(name) = self.rename_to {
                file.rename_without_replacement(name).map_err(custody)?;
            } else {
                self.parent.sync().map_err(custody)?;
            }
            file.unlink_and_sync().map_err(custody)
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        {
            let _ = (self.parent, self.file, self.rename_to);
            Err(invalid(
                "native retention requires atomic no-replace rename",
            ))
        }
    }
}

impl Generation {
    /// Validates the entire intent and prepays native recovery before completing
    /// an interrupted removal. Normal reopen never sees an unknown tombstone.
    pub(super) fn reconcile_retirement(&self, config: &EngineConfig) -> EngineResult<()> {
        let removals = {
            let mut state = self.lock()?;
            Self::available(&state)?;
            let mut work = ReadWork {
                limits: self.limits,
                bytes: state.recovery_bytes,
                calls: state.read_calls,
            };
            let result = self.validate_removals(&state.snapshot, config, &mut work);
            state.recovery_bytes = work.bytes;
            state.read_calls = work.calls;
            match result {
                Ok(removals) => removals,
                Err(error) => {
                    state.poisoned = true;
                    return Err(error);
                }
            }
        };
        // Admit the kept native files while the original plan and every held
        // file still exist unchanged. No removal runs on an incomplete census.
        self.pre_admit_recovery()?;
        if let Some(removals) = removals {
            for removal in removals {
                removal.settle()?;
            }
            self.finish_removals()?;
        }
        Ok(())
    }

    /// Publishes release of the selected prefixes only after original removals
    /// and same-directory synchronization have actually settled.
    pub(crate) fn finish_removals(&self) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        let mut candidate = state.snapshot.copy_with_capacity(0, self.limits)?;
        let intent = candidate
            .retention
            .as_mut()
            .and_then(|retention| retention.pending.take())
            .ok_or_else(|| corrupt("native retention has no recorded removal to finish"))?;
        candidate.prefixes.retain(|prefix| {
            intent
                .packs
                .binary_search_by_key(&prefix.key, |pack| pack.key())
                .is_err()
        });
        self.publish(&mut state, candidate)
    }

    fn validate_removals(
        &self,
        snapshot: &Snapshot,
        config: &EngineConfig,
        work: &mut ReadWork,
    ) -> EngineResult<Option<Vec<RecoveryRemoval>>> {
        let Some(intent) = snapshot
            .retention
            .as_ref()
            .and_then(|retention| retention.pending.as_ref())
        else {
            return Ok(None);
        };
        let mut scratch = Vec::new();
        self.validate_control(intent, work, &mut scratch)?;
        let mut removals = Vec::new();
        removals
            .try_reserve_exact(intent.packs.len())
            .map_err(|_| invalid("native retention recovered pack allocation failed"))?;
        let root = self
            .directory
            .open_directory(OsStr::new("shards"), false)
            .map_err(custody)?;
        let mut current: Option<(u32, OwnedDirectoryHandle)> = None;
        for &pack in &intent.packs {
            if current
                .as_ref()
                .is_none_or(|(shard, _)| *shard != pack.shard)
            {
                let parent = root
                    .open_directory(OsStr::new(&format!("shard-{}", pack.shard)), false)
                    .map_err(custody)?;
                current = Some((pack.shard, parent));
            }
            let (_, parent) = current
                .as_ref()
                .ok_or_else(|| corrupt("native retention lacks its shard directory"))?;
            let live_name = format!("pack-{:020}.sse", pack.sequence);
            let tombstone = OsString::from(format!("{live_name}.gc-pending"));
            let live = open_if_present(parent, OsStr::new(&live_name))?;
            let pending = open_if_present(parent, &tombstone)?;
            let (file, rename_to) = match (live, pending) {
                (Some(_), Some(_)) => {
                    return Err(corrupt(
                        "native retention pack has both original and pending names",
                    ));
                }
                (Some(file), None) => (Some(file), Some(tombstone)),
                (None, pending) => (pending, None),
            };
            if let Some(handle) = &file {
                validate_pack(
                    handle,
                    pack,
                    prefix_for(snapshot, pack.key())?,
                    &intent.floors,
                    config,
                    work,
                    &mut scratch,
                )?;
            }
            removals.push(RecoveryRemoval {
                parent: parent.retain(),
                file,
                rename_to,
            });
        }
        Ok(Some(removals))
    }

    fn validate_control(
        &self,
        intent: &RemovalIntent,
        work: &mut ReadWork,
        scratch: &mut Vec<u8>,
    ) -> EngineResult<()> {
        let handle = self.native_file(FileKey::Coordinator)?;
        let path = handle.path();
        let mut found = Vec::new();
        found
            .try_reserve_exact(intent.floors.len())
            .map_err(|_| invalid("native retention checkpoint validation allocation failed"))?;
        found.resize(intent.floors.len(), false);
        let mut offset = 0;
        let mut digest = blake3::Hasher::new();
        while offset < intent.control.bytes {
            let length = read_frame(
                &handle,
                &path,
                offset,
                intent.control.bytes,
                work,
                scratch,
                recovery_journal_frame_bytes,
            )?;
            if let Some(JournalEvent::TruncateCheckpoint {
                topic_partition,
                log_start,
                next_batch_id,
                next_offset,
                next_placement_sequence,
            }) = inspect_recovery_checkpoint(&path, offset, scratch)?
            {
                let actual = CheckpointFacts {
                    partition: topic_partition,
                    log_start,
                    next_batch_id,
                    next_offset,
                    next_placement_sequence,
                };
                if let Ok(index) = intent
                    .floors
                    .binary_search_by_key(&actual.partition, |floor| floor.partition)
                    && intent.floors[index] == actual
                {
                    found[index] = true;
                }
            }
            digest.update(scratch);
            offset += length;
        }
        handle.validate().map_err(custody)?;
        if !found.into_iter().all(|matched| matched)
            || digest.finalize().as_bytes() != &intent.control.digest
        {
            return Err(corrupt(
                "native retention checkpoint proof differs from the journal",
            ));
        }
        Ok(())
    }
}

fn open_if_present(
    parent: &OwnedDirectoryHandle,
    name: &OsStr,
) -> EngineResult<Option<OwnedFileHandle>> {
    match parent.open_file(name, OwnedFileAccess::ReadOnly) {
        Ok(file) => Ok(Some(file)),
        Err(DirectoryOwnershipError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            Ok(None)
        }
        Err(error) => Err(custody(error)),
    }
}

fn validate_pack(
    handle: &OwnedFileHandle,
    pack: PendingPack,
    prefix: Prefix,
    floors: &[CheckpointFacts],
    config: &EngineConfig,
    work: &mut ReadWork,
    scratch: &mut Vec<u8>,
) -> EngineResult<()> {
    if inspect_original_pack(handle, pack, prefix, config, work, scratch, |reservation| {
        let partition = TopicPartition::new(reservation.topic_id, reservation.partition_id);
        let Ok(index) = floors.binary_search_by_key(&partition, |floor| floor.partition) else {
            return false;
        };
        let floor = floors[index];
        reservation.last_offset < floor.log_start
            && reservation.batch_id < floor.next_batch_id
            && reservation.placement.sequence < floor.next_placement_sequence
    })?
    .is_none()
    {
        return Err(corrupt(
            "native retirement would discard retained extent data",
        ));
    }
    Ok(())
}

/// Visits every original native frame until one requires keeping the pack.
/// Only a fully validated, exact byte-for-byte pack yields a physical count.
pub(super) fn inspect_original_pack(
    handle: &OwnedFileHandle,
    pack: PendingPack,
    prefix: Prefix,
    config: &EngineConfig,
    work: &mut ReadWork,
    scratch: &mut Vec<u8>,
    mut selected: impl FnMut(shard_stream_core::Reservation) -> bool,
) -> EngineResult<Option<usize>> {
    let metadata = handle
        .file()
        .metadata()
        .map_err(shardlog::StorageError::from)?;
    if !metadata.is_file()
        || metadata.nlink() != 1
        || metadata.len() != prefix.bytes
        || metadata.dev() != pack.device
        || metadata.ino() != pack.inode
    {
        return Err(corrupt(
            "native retirement source identity or length differs",
        ));
    }
    let path = handle.path();
    let mut offset = 0;
    let mut frames = 0usize;
    let mut digest = blake3::Hasher::new();
    while offset < prefix.bytes {
        let length = read_frame(
            handle,
            &path,
            offset,
            prefix.bytes,
            work,
            scratch,
            |path, offset, header: &[u8; RECOVERY_EXTENT_PREFIX_BYTES]| {
                recovery_extent_frame_bytes(path, offset, header, config.max_batch_bytes)
            },
        )?;
        let reservation = inspect_recovery_extent(
            &path,
            offset,
            scratch,
            config.max_batch_bytes,
            pack.sequence,
        )?
        .reservation;
        if config.physical_shard_for_lane(reservation.placement.virtual_lane_id)
            != ShardId::new(pack.shard)
        {
            return Err(corrupt("native retirement extent belongs to another shard"));
        }
        if !selected(reservation) {
            return Ok(None);
        }
        frames = frames
            .checked_add(1)
            .ok_or_else(|| invalid("native retirement frame count overflow"))?;
        digest.update(scratch);
        offset += length;
    }
    handle.validate().map_err(custody)?;
    if digest.finalize().as_bytes() != &prefix.digest {
        return Err(corrupt("native retirement pack checksum differs"));
    }
    Ok(Some(frames))
}

fn read_frame<const N: usize>(
    handle: &OwnedFileHandle,
    path: &Path,
    offset: u64,
    limit: u64,
    work: &mut ReadWork,
    scratch: &mut Vec<u8>,
    frame_bytes: impl FnOnce(&Path, u64, &[u8; N]) -> shardlog::StorageResult<usize>,
) -> EngineResult<u64> {
    if limit - offset < N as u64 {
        return Err(corrupt("native retirement proof ends in a partial frame"));
    }
    let mut header = [0; N];
    work.read_exact_at(handle.file(), &mut header, offset)?;
    let length = frame_bytes(path, offset, &header)?;
    let length_u64 =
        u64::try_from(length).map_err(|_| corrupt("native retirement frame length exceeds u64"))?;
    if length_u64 > limit - offset
        || work
            .bytes
            .checked_add(length_u64 - N as u64)
            .is_none_or(|end| end > work.limits.max_recovery_bytes)
    {
        return Err(invalid(
            "native retirement frame exceeds its proof or read allowance",
        ));
    }
    if length > scratch.len() {
        scratch
            .try_reserve_exact(length - scratch.len())
            .map_err(|_| invalid("native retention frame buffer allocation failed"))?;
    }
    scratch.resize(length, 0);
    scratch[..N].copy_from_slice(&header);
    work.read_exact_at(handle.file(), &mut scratch[N..], offset + N as u64)?;
    Ok(length_u64)
}
