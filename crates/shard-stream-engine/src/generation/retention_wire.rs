//! Durable retention intent stored with the generation's native prefixes.

use shard_stream_core::{
    BatchId, LogicalOffset, LogicalPartitionId, PlacementSequence, TopicId, TopicPartition,
};
use shardlog::NativePrefixDigest;

use crate::coordinator::CheckpointFacts;

use super::{snapshot::Reader, *};

const INTENT_HEADER_BYTES: usize = 8 + 32 + 4 + 4;
const FLOOR_BYTES: usize = 16 + 4 + 8 + 16 + 8 + 8;
const PACK_BYTES: usize = 4 + 8 + 8 + 8;

/// Original identity of a sealed, single-linked native pack named by its prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PendingPack {
    pub(super) shard: u32,
    pub(super) sequence: u64,
    /// Device of the original opened file, including across an interrupted rename.
    pub(super) device: u64,
    /// Inode of the original opened file.
    pub(super) inode: u64,
}

impl PendingPack {
    /// Returns the exact prefix obligation retained until deletion settles.
    pub(super) fn key(self) -> FileKey {
        FileKey::Pack {
            shard: self.shard,
            sequence: self.sequence,
        }
    }
}

/// One durable authorization for a bounded set of sealed packs.
/// A pending row records authorization, including when both names are absent
/// after an interrupted unlink. It does not claim that a syscall completed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RemovalIntent {
    /// Settled coordinator prefix containing every named checkpoint.
    pub(super) control: NativePrefixDigest,
    /// Actual committed checkpoint facts in strict partition order.
    pub(super) floors: Vec<CheckpointFacts>,
    /// Original selected pack identities in strict FileKey order.
    pub(super) packs: Vec<PendingPack>,
}

/// SSG2 adds independent sequence continuity and the current removal intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RetentionState {
    /// First never-reserved pack sequence for each physical shard.
    pub(super) next_sequences: Vec<u64>,
    /// At most one authorized removal set can be active in a generation.
    pub(super) pending: Option<RemovalIntent>,
}

fn copy_rows<T: Copy>(source: &[T]) -> EngineResult<Vec<T>> {
    let mut target = Vec::new();
    target
        .try_reserve_exact(source.len())
        .map_err(|_| invalid("native retention row allocation failed"))?;
    target.extend_from_slice(source);
    Ok(target)
}

impl RetentionState {
    /// Returns the durable pending entry for this exact original pack.
    pub(super) fn pending_pack(&self, key: FileKey) -> Option<PendingPack> {
        let intent = self.pending.as_ref()?;
        let index = intent
            .packs
            .binary_search_by_key(&key, |pack| pack.key())
            .ok()?;
        Some(intent.packs[index])
    }

    /// Copies only the bounded rows present in the committed snapshot.
    pub(super) fn copy(&self) -> EngineResult<Self> {
        let pending = if let Some(intent) = &self.pending {
            Some(RemovalIntent {
                control: intent.control,
                floors: copy_rows(&intent.floors)?,
                packs: copy_rows(&intent.packs)?,
            })
        } else {
            None
        };
        Ok(Self {
            next_sequences: copy_rows(&self.next_sequences)?,
            pending,
        })
    }

    /// Counts every optional encoded field before snapshot allocation.
    pub(super) fn wire_len(&self) -> EngineResult<usize> {
        let pending = self
            .pending
            .as_ref()
            .map_or(Some(0), |intent| {
                intent_len(intent.floors.len(), intent.packs.len())
            })
            .ok_or_else(|| invalid("native retirement intent length overflow"))?;
        self.next_sequences
            .len()
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(1))
            .and_then(|bytes| bytes.checked_add(pending))
            .ok_or_else(|| invalid("native retention state length overflow"))
    }

    /// Appends the canonical retention extension after the original prefix rows.
    pub(super) fn encode(&self, bytes: &mut Vec<u8>) -> EngineResult<()> {
        for next in &self.next_sequences {
            bytes.extend_from_slice(&next.to_le_bytes());
        }
        let Some(intent) = &self.pending else {
            bytes.push(0);
            return Ok(());
        };
        bytes.push(1);
        bytes.extend_from_slice(&intent.control.bytes.to_le_bytes());
        bytes.extend_from_slice(&intent.control.digest);
        for count in [intent.floors.len(), intent.packs.len()] {
            let count = u32::try_from(count)
                .map_err(|_| invalid("native retention row count exceeds u32"))?;
            bytes.extend_from_slice(&count.to_le_bytes());
        }
        for floor in &intent.floors {
            bytes.extend_from_slice(&floor.partition.topic_id.get().to_le_bytes());
            bytes.extend_from_slice(&floor.partition.partition_id.get().to_le_bytes());
            bytes.extend_from_slice(&floor.log_start.get().to_le_bytes());
            bytes.extend_from_slice(&floor.next_batch_id.get().to_le_bytes());
            bytes.extend_from_slice(&floor.next_offset.get().to_le_bytes());
            bytes.extend_from_slice(&floor.next_placement_sequence.get().to_le_bytes());
        }
        for pack in &intent.packs {
            bytes.extend_from_slice(&pack.shard.to_le_bytes());
            bytes.extend_from_slice(&pack.sequence.to_le_bytes());
            bytes.extend_from_slice(&pack.device.to_le_bytes());
            bytes.extend_from_slice(&pack.inode.to_le_bytes());
        }
        Ok(())
    }

    /// Decodes only full canonical rows within the caller's file and wire limits.
    pub(super) fn decode(
        reader: &mut Reader<'_>,
        shards: u32,
        limits: NativeGenerationLimits,
    ) -> EngineResult<Self> {
        let shards =
            usize::try_from(shards).map_err(|_| corrupt("native retention shards exceed usize"))?;
        if shards == 0
            || shards >= limits.max_files
            || shards
                .checked_mul(8)
                .is_none_or(|n| n >= reader.remaining())
        {
            return Err(corrupt(
                "native retention sequence table has an invalid size",
            ));
        }
        let mut next_sequences = Vec::new();
        next_sequences
            .try_reserve_exact(shards)
            .map_err(|_| invalid("native retention sequence table allocation failed"))?;
        for _ in 0..shards {
            next_sequences.push(u64::from_le_bytes(reader.take()?));
        }
        let pending = match reader.take::<1>()?[0] {
            0 => None,
            1 => Some(RemovalIntent::decode(reader, limits)?),
            _ => return Err(corrupt("invalid native retention state tag")),
        };
        Ok(Self {
            next_sequences,
            pending,
        })
    }

    /// Rejects gaps in sequence ownership and an intent without matching live
    /// prefix obligations and a distinct newer active pack for every removal.
    pub(super) fn validate(
        &self,
        snapshot: &Snapshot,
        limits: NativeGenerationLimits,
    ) -> EngineResult<()> {
        if self.next_sequences.len() != snapshot.shards as usize
            || self.next_sequences.len() >= limits.max_files
        {
            return Err(corrupt("native retention sequence table shape differs"));
        }
        let mut packs = snapshot
            .prefixes
            .iter()
            .filter(|prefix| prefix.key != FileKey::Coordinator)
            .peekable();
        for (shard, &next) in self.next_sequences.iter().enumerate() {
            let mut maximum = None;
            let mut planned_suffix = false;
            while let Some(prefix) = packs.peek() {
                let FileKey::Pack {
                    shard: owner,
                    sequence,
                } = prefix.key
                else {
                    return Err(corrupt("native retention sequence has invalid file kind"));
                };
                if owner as usize != shard {
                    break;
                }
                if planned_suffix && !prefix.planned {
                    return Err(corrupt(
                        "native retention created a pack beyond a planned reservation",
                    ));
                }
                planned_suffix = prefix.planned;
                maximum = Some(sequence);
                let _ = packs.next();
            }
            let actual = maximum.map_or(Some(0), |sequence| sequence.checked_add(1));
            if actual != Some(next) {
                return Err(corrupt(
                    "native retention sequence has no current reservation",
                ));
            }
        }
        if let Some(intent) = &self.pending {
            intent.validate(snapshot, limits)?;
        }
        Ok(())
    }

    /// Returns the newest actually created pack in a shard. A missing planned
    /// suffix never makes a retained live pack eligible for retirement.
    pub(super) fn latest_created(snapshot: &Snapshot, shard: u32) -> Option<u64> {
        let lower = snapshot
            .prefixes
            .partition_point(|prefix| prefix.key < FileKey::Pack { shard, sequence: 0 });
        let upper = snapshot.prefixes.partition_point(|prefix| {
            prefix.key
                <= FileKey::Pack {
                    shard,
                    sequence: u64::MAX,
                }
        });
        snapshot.prefixes[lower..upper]
            .iter()
            .rev()
            .find_map(|prefix| match prefix.key {
                FileKey::Pack { sequence, .. } if !prefix.planned => Some(sequence),
                _ => None,
            })
    }
}

fn intent_len(floors: usize, packs: usize) -> Option<usize> {
    INTENT_HEADER_BYTES
        .checked_add(floors.checked_mul(FLOOR_BYTES)?)?
        .checked_add(packs.checked_mul(PACK_BYTES)?)
}

/// Returns the exact encoded upper bound for an admitted retention publication.
pub(super) fn maximum_wire_len(
    files: usize,
    shards: usize,
    floors: usize,
    packs: usize,
) -> Option<usize> {
    let intent = if packs == 0 {
        0
    } else {
        intent_len(floors, packs)?
    };
    (HEADER_BYTES + DIGEST_BYTES + 1)
        .checked_add(files.checked_mul(ENTRY_BYTES)?)?
        .checked_add(shards.checked_mul(8)?)?
        .checked_add(intent)
}

impl RemovalIntent {
    fn decode(reader: &mut Reader<'_>, limits: NativeGenerationLimits) -> EngineResult<Self> {
        let control = NativePrefixDigest {
            bytes: u64::from_le_bytes(reader.take()?),
            digest: reader.take()?,
        };
        let floor_count = u32::from_le_bytes(reader.take()?) as usize;
        let pack_count = u32::from_le_bytes(reader.take()?) as usize;
        if floor_count == 0
            || floor_count > limits.max_files
            || pack_count == 0
            || pack_count > limits.max_files
            || intent_len(floor_count, pack_count).and_then(|n| n.checked_sub(INTENT_HEADER_BYTES))
                != Some(reader.remaining())
        {
            return Err(corrupt(
                "native retention intent row counts or length differ",
            ));
        }
        let mut floors = Vec::new();
        let mut packs = Vec::new();
        floors
            .try_reserve_exact(floor_count)
            .map_err(|_| invalid("native retention floor allocation failed"))?;
        packs
            .try_reserve_exact(pack_count)
            .map_err(|_| invalid("native retention pack allocation failed"))?;
        for _ in 0..floor_count {
            floors.push(CheckpointFacts {
                partition: TopicPartition::new(
                    TopicId::new(u128::from_le_bytes(reader.take()?)),
                    LogicalPartitionId::new(u32::from_le_bytes(reader.take()?)),
                ),
                log_start: LogicalOffset::new(u64::from_le_bytes(reader.take()?)),
                next_batch_id: BatchId::new(u128::from_le_bytes(reader.take()?)),
                next_offset: LogicalOffset::new(u64::from_le_bytes(reader.take()?)),
                next_placement_sequence: PlacementSequence::new(u64::from_le_bytes(reader.take()?)),
            });
        }
        for _ in 0..pack_count {
            packs.push(PendingPack {
                shard: u32::from_le_bytes(reader.take()?),
                sequence: u64::from_le_bytes(reader.take()?),
                device: u64::from_le_bytes(reader.take()?),
                inode: u64::from_le_bytes(reader.take()?),
            });
        }
        Ok(Self {
            control,
            floors,
            packs,
        })
    }

    fn validate(&self, snapshot: &Snapshot, limits: NativeGenerationLimits) -> EngineResult<()> {
        let coordinator = prefix_for(snapshot, FileKey::Coordinator)?;
        if coordinator.planned
            || self.control.bytes == 0
            || self.control.bytes > coordinator.bytes
            || (self.control.bytes == coordinator.bytes
                && self.control.digest != coordinator.digest)
            || self.floors.is_empty()
            || self.packs.is_empty()
            || self.floors.len() > limits.max_files
            || self.packs.len() > limits.max_files
            || self
                .floors
                .windows(2)
                .any(|pair| pair[0].partition >= pair[1].partition)
            || self
                .packs
                .windows(2)
                .any(|pair| pair[0].key() >= pair[1].key())
        {
            return Err(corrupt(
                "native retention intent has inconsistent proof or rows",
            ));
        }
        for floor in &self.floors {
            if floor.log_start.get() == 0
                || floor.next_offset != floor.log_start
                || floor.next_batch_id.get() != u128::from(floor.next_placement_sequence.get())
            {
                return Err(corrupt(
                    "native retention intent has an invalid checkpoint floor",
                ));
            }
        }
        for pack in &self.packs {
            let prefix = prefix_for(snapshot, pack.key())?;
            if RetentionState::latest_created(snapshot, pack.shard)
                .is_none_or(|active| active <= pack.sequence)
            {
                return Err(corrupt("native retention cannot remove the active pack"));
            }
            if prefix.planned || prefix.bytes == 0 {
                return Err(corrupt(
                    "native retention pack or newer active pack is not settled",
                ));
            }
        }
        Ok(())
    }
}

/// Joins a physical key to its exact bounded committed prefix row.
pub(super) fn prefix_for(snapshot: &Snapshot, key: FileKey) -> EngineResult<Prefix> {
    snapshot
        .prefixes
        .binary_search_by_key(&key, |prefix| prefix.key)
        .map(|index| snapshot.prefixes[index])
        .map_err(|_| corrupt("native retirement lacks its original prefix"))
}
