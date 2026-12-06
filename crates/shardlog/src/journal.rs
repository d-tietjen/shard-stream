use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};

use crate::{
    BatchId, LogicalOffset, LogicalPartitionId, PlacementSequence, RecordId, RingEpoch, ShardId,
    TopicId, TopicPartition,
};

use crate::codec::{Decoder, push_u8, push_u32, push_u64, push_u128};
use crate::{StorageError, StorageResult};

const JOURNAL_MAGIC: &[u8; 4] = b"SSJ3";
const JOURNAL_VERSION: u8 = 3;
const PREFIX_LEN: usize = 4 + 1 + 1 + 2 + 4;
const CRC_LEN: usize = 4;
const MAX_EVENT_BYTES: usize = 1024 * 1024;

pub(crate) fn recovery_frame_length(path: &Path, offset: u64, body: usize) -> StorageResult<usize> {
    if body > MAX_EVENT_BYTES {
        return Err(StorageError::corrupt(
            path,
            offset,
            "journal event exceeds maximum size",
        ));
    }
    PREFIX_LEN
        .checked_add(body)
        .and_then(|n| n.checked_add(CRC_LEN))
        .ok_or_else(|| StorageError::corrupt(path, offset, "journal frame length overflow"))
}

const CONFIGURE_KIND: u8 = 1;
const TRUNCATE_KIND: u8 = 6;
const GROUP_COMMIT_KIND: u8 = 7;
const GROUP_ABORT_KIND: u8 = 8;
const CREATE_PARTITION_KIND: u8 = 9;
const UPDATE_REPLICATION_POLICY_KIND: u8 = 10;
pub(crate) const TRUNCATE_CHECKPOINT_KIND: u8 = 11;

pub const DIGEST_XXH3_128: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerSequence {
    pub producer_id: u128,
    pub epoch: u32,
    pub first_sequence: u64,
    pub event_id: Option<RecordId>,
    pub digest_algorithm: u8,
    pub payload_digest: [u8; 16],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AtomicGroupSequence {
    pub transaction_id: u128,
    pub chunk_sequence: u64,
    pub payload_digest: [u8; 16],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalEvent {
    /// Legacy partition configuration record. New partitions use
    /// `CreatePartition`, which atomically persists their durability policy.
    Configure {
        topic_partition: TopicPartition,
        ring_epoch: RingEpoch,
        shards: Vec<ShardId>,
    },
    CreatePartition {
        topic_partition: TopicPartition,
        ring_epoch: RingEpoch,
        shards: Vec<ShardId>,
        policy_generation: u64,
        replication_factor: u32,
        min_in_sync_replicas: u32,
    },
    UpdateReplicationPolicy {
        topic_partition: TopicPartition,
        expected_policy_generation: u64,
        policy_generation: u64,
        replication_factor: u32,
        min_in_sync_replicas: u32,
    },
    Truncate {
        topic_partition: TopicPartition,
        log_start: LogicalOffset,
    },
    TruncateCheckpoint {
        topic_partition: TopicPartition,
        log_start: LogicalOffset,
        next_batch_id: BatchId,
        next_offset: LogicalOffset,
        next_placement_sequence: PlacementSequence,
    },
    GroupCommit {
        topic_partition: TopicPartition,
        transaction_id: u128,
    },
    GroupAbort {
        topic_partition: TopicPartition,
        transaction_id: u128,
    },
}

#[derive(Debug, Clone, Default)]
pub struct RecoveredJournal {
    pub events: Vec<JournalEvent>,
    pub repaired_partial_tail: bool,
}

#[derive(Debug)]
pub struct CoordinatorJournal {
    path: PathBuf,
    file: File,
    prefix: Option<crate::NativePrefixWriter>,
    pending_prefixes: Vec<Box<dyn crate::NativePrefixTicket>>,
}

impl CoordinatorJournal {
    pub fn open(path: impl AsRef<Path>) -> StorageResult<(Self, RecoveredJournal)> {
        Self::open_inner(path.as_ref(), None)
    }

    /// Open only after the composing owner has nonrepairingly validated all
    /// committed native prefixes under its original directory and shard leases.
    pub fn open_with_prefix(
        path: impl AsRef<Path>,
        observer: std::sync::Arc<dyn crate::NativePrefixObserver>,
    ) -> StorageResult<(Self, RecoveredJournal)> {
        Self::open_inner(path.as_ref(), Some(observer))
    }

    fn open_inner(
        path: &Path,
        observer: Option<std::sync::Arc<dyn crate::NativePrefixObserver>>,
    ) -> StorageResult<(Self, RecoveredJournal)> {
        let path = path.to_path_buf();
        if observer.is_none()
            && let Some(parent) = path.parent()
        {
            crate::prefix::refuse_unobserved_root(parent)?;
        }
        if let Some(observer) = &observer {
            observer.before_create(crate::NativePrefixFile::Coordinator)?;
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        let scanner = observer
            .as_ref()
            .map(|observer| observer.open_recovery(crate::NativePrefixFile::Coordinator, &file))
            .transpose()?;
        let recovered = scan_and_repair_observed(&path, &mut file, scanner)?;
        file.seek(SeekFrom::End(0))?;
        if let Some(parent) = path.parent()
            && observer.is_some()
        {
            File::open(parent)?.sync_all()?;
        }
        let mut prefix = observer
            .map(|observer| {
                crate::NativePrefixWriter::open(
                    crate::NativePrefixFile::Coordinator,
                    &file,
                    observer,
                )
            })
            .transpose()?;
        if let Some(prefix) = &mut prefix {
            prefix.settle_recovered(&file)?;
        }
        Ok((
            Self {
                path,
                file,
                prefix,
                pending_prefixes: Vec::new(),
            },
            recovered,
        ))
    }

    /// Continues the native journal with a caller-retained writable descriptor.
    ///
    /// This ordinary storage operation infers no directory ownership. An owned
    /// caller must retain its actual anchored handle through worker destruction
    /// and admit the existing native repair/decode work before this call.
    pub fn open_existing_file(
        path: PathBuf,
        mut file: File,
    ) -> StorageResult<(Self, RecoveredJournal)> {
        if let Some(parent) = path.parent() {
            crate::prefix::refuse_unobserved_root(parent)?;
        }
        let recovered = scan_and_repair(&path, &mut file)?;
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                path,
                file,
                prefix: None,
                pending_prefixes: Vec::new(),
            },
            recovered,
        ))
    }

    /// Continues an admitted writable descriptor using the original absolute E.
    /// Native decoding and tail repair remain unchanged; no owner is inferred.
    #[cfg(unix)]
    pub fn open_existing_file_until(
        path: PathBuf,
        file: File,
        expiry: std::time::Instant,
    ) -> StorageResult<(Self, RecoveredJournal)> {
        Self::open_existing_with_namespace_admission_until(path, file, expiry, |_| Ok(()))
    }

    /// Continues the retained journal under the same expiry and work allowance.
    /// Every namespace operation is admitted before native repair. The marker
    /// checks remain mandatory, even when the caller grants all requested work.
    #[cfg(unix)]
    #[doc(hidden)]
    pub fn open_existing_with_namespace_admission_until(
        path: PathBuf,
        file: File,
        expiry: std::time::Instant,
        admit: impl FnMut(crate::NativeNamespaceProbe<'_>) -> StorageResult<()>,
    ) -> StorageResult<(Self, RecoveredJournal)> {
        if let Some(parent) = path.parent() {
            crate::prefix::refuse_unobserved_root_admitted(
                parent,
                || recovery_journal_clock(expiry),
                admit,
            )?;
        }
        Self::scan_existing_file_until(path, file, expiry)
    }

    #[cfg(unix)]
    fn scan_existing_file_until(
        path: PathBuf,
        mut file: File,
        expiry: std::time::Instant,
    ) -> StorageResult<(Self, RecoveredJournal)> {
        recovery_journal_clock(expiry)?;
        let recovered = scan_and_repair_until(&path, &mut file, expiry)?;
        recovery_journal_clock(expiry)?;
        file.seek(SeekFrom::End(0))?;
        recovery_journal_clock(expiry)?;
        Ok((
            Self {
                path,
                file,
                prefix: None,
                pending_prefixes: Vec::new(),
            },
            recovered,
        ))
    }

    pub fn append(&mut self, event: &JournalEvent, sync: bool) -> StorageResult<()> {
        self.append_inner(event, sync, false)
    }

    /// Observe the actual encoded coordinator prefix only after this exact
    /// checkpoint's forced native sync and original observer settlement.
    /// This neutral observation supplies no engine/canonical retention authority.
    pub fn append_checkpoint_with_prefix(
        &mut self,
        event: &JournalEvent,
    ) -> StorageResult<crate::NativePrefixDigest> {
        if self.prefix.is_none() || !matches!(event, JournalEvent::TruncateCheckpoint { .. }) {
            return Err(StorageError::InvalidInput(
                "observed checkpoint requires its actual native writer".into(),
            ));
        }
        self.append_inner(event, true, true)?;
        self.prefix
            .as_ref()
            .map(crate::NativePrefixWriter::observed_prefix)
            .ok_or_else(|| {
                StorageError::InvalidInput("observed checkpoint writer disappeared".into())
            })
    }

    fn append_inner(
        &mut self,
        event: &JournalEvent,
        sync: bool,
        observed_checkpoint: bool,
    ) -> StorageResult<()> {
        if self.prefix.is_some()
            && !observed_checkpoint
            && matches!(
                event,
                JournalEvent::Truncate { .. } | JournalEvent::TruncateCheckpoint { .. }
            )
        {
            return Err(StorageError::InvalidInput(
                "native generation retention is not installed".into(),
            ));
        }
        let encoded = encode_event(event)?;
        let mut prefix_write =
            if let Some(prefix) = &self.prefix {
                self.pending_prefixes.try_reserve(1).map_err(|_| {
                    StorageError::LimitExceeded("journal prefix ticket allocation failed".into())
                })?;
                Some(prefix.reserve(u64::try_from(encoded.len()).map_err(|_| {
                    StorageError::LimitExceeded("journal frame exceeds u64".into())
                })?)?)
            } else {
                None
            };
        let start = self.file.seek(SeekFrom::End(0))?;
        if let Some(write) = &mut prefix_write {
            write.enter()?;
        }
        if let Err(error) = self.file.write_all(&encoded) {
            let _ = self.file.set_len(start);
            return Err(error.into());
        }
        self.file.flush()?;
        if let (Some(prefix), Some(write)) = (&mut self.prefix, prefix_write) {
            self.pending_prefixes
                .push(prefix.written(write, &[&encoded])?);
        }
        if sync {
            self.sync()?;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> StorageResult<()> {
        let result = (|| {
            self.file.flush()?;
            self.file.sync_data()?;
            for ticket in &mut self.pending_prefixes {
                ticket.settle_after_sync()?;
            }
            self.pending_prefixes.clear();
            Ok(())
        })();
        if result.is_err()
            && let Some(prefix) = &self.prefix
        {
            prefix.failed();
        }
        result
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn scan_and_repair(path: &Path, file: &mut File) -> StorageResult<RecoveredJournal> {
    scan_and_repair_observed(path, file, None)
}

fn scan_and_repair_observed(
    path: &Path,
    file: &mut File,
    mut scanner: Option<Box<dyn crate::NativePrefixRecovery>>,
) -> StorageResult<RecoveredJournal> {
    let file_len = match &scanner {
        Some(scanner) => scanner.source_bytes(),
        None => file.metadata()?.len(),
    };
    let mut offset = 0u64;
    let mut events = Vec::new();
    if let Some(scanner) = &mut scanner {
        scanner.admit_retained_capacity()?;
        events
            .try_reserve_exact(scanner.frame_limit())
            .map_err(|_| {
                StorageError::LimitExceeded(
                    "native admitted journal events allocation failed".into(),
                )
            })?;
    }
    let mut repaired_partial_tail = false;
    while offset < file_len {
        if file_len - offset < PREFIX_LEN as u64 {
            if let Some(scanner) = &mut scanner {
                scanner.before_repair(offset)?;
            }
            file.set_len(offset)?;
            repaired_partial_tail = true;
            break;
        }
        if scanner.is_none() {
            file.seek(SeekFrom::Start(offset))?;
        }
        let mut prefix = [0u8; PREFIX_LEN];
        crate::prefix::recovery_read(file, &mut scanner, &mut prefix, offset)?;
        validate_prefix(path, offset, &prefix)?;
        let body_len = u32::from_le_bytes(prefix[8..12].try_into().expect("body length")) as usize;
        if body_len > MAX_EVENT_BYTES {
            return Err(StorageError::corrupt(
                path,
                offset,
                "journal event exceeds maximum size",
            ));
        }
        let frame_len = PREFIX_LEN
            .checked_add(body_len)
            .and_then(|value| value.checked_add(CRC_LEN))
            .ok_or_else(|| StorageError::corrupt(path, offset, "journal length overflow"))?;
        if offset
            .checked_add(frame_len as u64)
            .is_none_or(|end| end > file_len)
        {
            if let Some(scanner) = &mut scanner {
                scanner.before_repair(offset)?;
            }
            file.set_len(offset)?;
            repaired_partial_tail = true;
            break;
        }
        let mut frame = crate::prefix::recovery_frame(&mut scanner, frame_len)?;
        frame[..PREFIX_LEN].copy_from_slice(&prefix);
        crate::prefix::recovery_read(
            file,
            &mut scanner,
            &mut frame[PREFIX_LEN..],
            offset.checked_add(PREFIX_LEN as u64).ok_or_else(|| {
                StorageError::LimitExceeded("native recovery body offset overflow".into())
            })?,
        )?;
        let expected_crc =
            u32::from_le_bytes(frame[frame_len - CRC_LEN..].try_into().expect("CRC width"));
        if crc32fast::hash(&frame[..frame_len - CRC_LEN]) != expected_crc {
            return Err(StorageError::corrupt(
                path,
                offset,
                "journal checksum mismatch",
            ));
        }
        let kind = prefix[5];
        events.push(decode_event(
            path,
            offset,
            kind,
            &frame[PREFIX_LEN..frame_len - CRC_LEN],
        )?);
        offset += frame_len as u64;
    }
    if let Some(scanner) = &mut scanner {
        scanner.finish(file)?;
    }
    Ok(RecoveredJournal {
        events,
        repaired_partial_tail,
    })
}

#[cfg(unix)]
fn recovery_journal_clock(expiry: std::time::Instant) -> StorageResult<()> {
    if std::time::Instant::now() >= expiry {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "native recovery original expiry elapsed",
        )
        .into());
    }
    Ok(())
}

#[cfg(unix)]
fn scan_and_repair_until(
    path: &Path,
    file: &mut File,
    expiry: std::time::Instant,
) -> StorageResult<RecoveredJournal> {
    recovery_journal_clock(expiry)?;
    let file_len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut events = Vec::new();
    let mut repaired_partial_tail = false;
    while offset < file_len {
        recovery_journal_clock(expiry)?;
        if file_len - offset < PREFIX_LEN as u64 {
            recovery_journal_clock(expiry)?;
            file.set_len(offset)?;
            recovery_journal_clock(expiry)?;
            repaired_partial_tail = true;
            break;
        }
        recovery_journal_clock(expiry)?;
        file.seek(SeekFrom::Start(offset))?;
        recovery_journal_clock(expiry)?;
        let mut prefix = [0u8; PREFIX_LEN];
        file.read_exact(&mut prefix)?;
        recovery_journal_clock(expiry)?;
        validate_prefix(path, offset, &prefix)?;
        let body_len = u32::from_le_bytes(prefix[8..12].try_into().expect("body length")) as usize;
        if body_len > MAX_EVENT_BYTES {
            return Err(StorageError::corrupt(
                path,
                offset,
                "journal event exceeds maximum size",
            ));
        }
        let frame_len = PREFIX_LEN
            .checked_add(body_len)
            .and_then(|value| value.checked_add(CRC_LEN))
            .ok_or_else(|| StorageError::corrupt(path, offset, "journal length overflow"))?;
        if offset
            .checked_add(frame_len as u64)
            .is_none_or(|end| end > file_len)
        {
            recovery_journal_clock(expiry)?;
            file.set_len(offset)?;
            recovery_journal_clock(expiry)?;
            repaired_partial_tail = true;
            break;
        }
        recovery_journal_clock(expiry)?;
        let mut frame = vec![0u8; frame_len];
        frame[..PREFIX_LEN].copy_from_slice(&prefix);
        file.read_exact(&mut frame[PREFIX_LEN..])?;
        recovery_journal_clock(expiry)?;
        let expected_crc =
            u32::from_le_bytes(frame[frame_len - CRC_LEN..].try_into().expect("CRC width"));
        if crc32fast::hash(&frame[..frame_len - CRC_LEN]) != expected_crc {
            return Err(StorageError::corrupt(
                path,
                offset,
                "journal checksum mismatch",
            ));
        }
        recovery_journal_clock(expiry)?;
        let kind = prefix[5];
        let event = decode_event(path, offset, kind, &frame[PREFIX_LEN..frame_len - CRC_LEN])?;
        recovery_journal_clock(expiry)?;
        events.push(event);
        offset += frame_len as u64;
    }
    recovery_journal_clock(expiry)?;
    Ok(RecoveredJournal {
        events,
        repaired_partial_tail,
    })
}
fn encode_event(event: &JournalEvent) -> StorageResult<Vec<u8>> {
    let (kind, body) = match event {
        JournalEvent::Configure {
            topic_partition,
            ring_epoch,
            shards,
        } => {
            if shards.is_empty() {
                return Err(StorageError::InvalidInput(
                    "configured shard ring cannot be empty".into(),
                ));
            }
            let shard_count = u32::try_from(shards.len())
                .map_err(|_| StorageError::LimitExceeded("too many shards".into()))?;
            let mut body = Vec::with_capacity(16 + 4 + 8 + 4 + shards.len() * 4);
            push_topic_partition(&mut body, *topic_partition);
            push_u64(&mut body, ring_epoch.get());
            push_u32(&mut body, shard_count);
            for shard in shards {
                push_u32(&mut body, shard.get());
            }
            (CONFIGURE_KIND, body)
        }
        JournalEvent::CreatePartition {
            topic_partition,
            ring_epoch,
            shards,
            policy_generation,
            replication_factor,
            min_in_sync_replicas,
        } => {
            validate_replication_policy(
                *policy_generation,
                *replication_factor,
                *min_in_sync_replicas,
            )?;
            if shards.is_empty() {
                return Err(StorageError::InvalidInput(
                    "configured shard ring cannot be empty".into(),
                ));
            }
            let shard_count = u32::try_from(shards.len())
                .map_err(|_| StorageError::LimitExceeded("too many shards".into()))?;
            let mut body = Vec::with_capacity(16 + 4 + 8 + 4 + shards.len() * 4 + 8 + 4 + 4);
            push_topic_partition(&mut body, *topic_partition);
            push_u64(&mut body, ring_epoch.get());
            push_u32(&mut body, shard_count);
            for shard in shards {
                push_u32(&mut body, shard.get());
            }
            push_u64(&mut body, *policy_generation);
            push_u32(&mut body, *replication_factor);
            push_u32(&mut body, *min_in_sync_replicas);
            (CREATE_PARTITION_KIND, body)
        }
        JournalEvent::UpdateReplicationPolicy {
            topic_partition,
            expected_policy_generation,
            policy_generation,
            replication_factor,
            min_in_sync_replicas,
        } => {
            validate_replication_policy(
                *policy_generation,
                *replication_factor,
                *min_in_sync_replicas,
            )?;
            if *expected_policy_generation == 0 || *policy_generation <= *expected_policy_generation
            {
                return Err(StorageError::InvalidInput(
                    "replication policy generation must advance".into(),
                ));
            }
            let mut body = Vec::with_capacity(16 + 4 + 8 + 8 + 4 + 4);
            push_topic_partition(&mut body, *topic_partition);
            push_u64(&mut body, *expected_policy_generation);
            push_u64(&mut body, *policy_generation);
            push_u32(&mut body, *replication_factor);
            push_u32(&mut body, *min_in_sync_replicas);
            (UPDATE_REPLICATION_POLICY_KIND, body)
        }
        JournalEvent::Truncate {
            topic_partition,
            log_start,
        } => {
            let mut body = Vec::with_capacity(28);
            push_topic_partition(&mut body, *topic_partition);
            push_u64(&mut body, log_start.get());
            (TRUNCATE_KIND, body)
        }
        JournalEvent::TruncateCheckpoint {
            topic_partition,
            log_start,
            next_batch_id,
            next_offset,
            next_placement_sequence,
        } => {
            if next_offset < log_start
                || next_batch_id.get() != u128::from(next_placement_sequence.get())
            {
                return Err(StorageError::InvalidInput(
                    "truncate checkpoint sequencer boundary is invalid".into(),
                ));
            }
            let mut body = Vec::with_capacity(60);
            push_topic_partition(&mut body, *topic_partition);
            push_u64(&mut body, log_start.get());
            push_u128(&mut body, next_batch_id.get());
            push_u64(&mut body, next_offset.get());
            push_u64(&mut body, next_placement_sequence.get());
            (TRUNCATE_CHECKPOINT_KIND, body)
        }
        JournalEvent::GroupCommit {
            topic_partition,
            transaction_id,
        } => (
            GROUP_COMMIT_KIND,
            encode_group_marker(*topic_partition, *transaction_id),
        ),
        JournalEvent::GroupAbort {
            topic_partition,
            transaction_id,
        } => (
            GROUP_ABORT_KIND,
            encode_group_marker(*topic_partition, *transaction_id),
        ),
    };
    if body.len() > MAX_EVENT_BYTES {
        return Err(StorageError::LimitExceeded(
            "journal event exceeds maximum size".into(),
        ));
    }
    let body_len = u32::try_from(body.len())
        .map_err(|_| StorageError::LimitExceeded("journal body exceeds u32".into()))?;
    let mut frame = Vec::with_capacity(PREFIX_LEN + body.len() + CRC_LEN);
    frame.extend_from_slice(JOURNAL_MAGIC);
    push_u8(&mut frame, JOURNAL_VERSION);
    push_u8(&mut frame, kind);
    frame.extend_from_slice(&0u16.to_le_bytes());
    push_u32(&mut frame, body_len);
    frame.extend_from_slice(&body);
    let checksum = crc32fast::hash(&frame);
    push_u32(&mut frame, checksum);
    Ok(frame)
}

pub(crate) fn decode_event(
    path: &Path,
    offset: u64,
    kind: u8,
    body: &[u8],
) -> StorageResult<JournalEvent> {
    let mut decoder = Decoder::new(body);
    let event = match kind {
        CONFIGURE_KIND => {
            let topic_partition = decode_topic_partition(&mut decoder)?;
            let ring_epoch = RingEpoch::new(decoder.u64()?);
            let shards = decode_shards(path, offset, &mut decoder)?;
            JournalEvent::Configure {
                topic_partition,
                ring_epoch,
                shards,
            }
        }
        CREATE_PARTITION_KIND => {
            let topic_partition = decode_topic_partition(&mut decoder)?;
            let ring_epoch = RingEpoch::new(decoder.u64()?);
            let shards = decode_shards(path, offset, &mut decoder)?;
            let policy_generation = decoder.u64()?;
            let replication_factor = decoder.u32()?;
            let min_in_sync_replicas = decoder.u32()?;
            validate_decoded_replication_policy(
                path,
                offset,
                policy_generation,
                replication_factor,
                min_in_sync_replicas,
            )?;
            JournalEvent::CreatePartition {
                topic_partition,
                ring_epoch,
                shards,
                policy_generation,
                replication_factor,
                min_in_sync_replicas,
            }
        }
        UPDATE_REPLICATION_POLICY_KIND => {
            let topic_partition = decode_topic_partition(&mut decoder)?;
            let expected_policy_generation = decoder.u64()?;
            let policy_generation = decoder.u64()?;
            let replication_factor = decoder.u32()?;
            let min_in_sync_replicas = decoder.u32()?;
            validate_decoded_replication_policy(
                path,
                offset,
                policy_generation,
                replication_factor,
                min_in_sync_replicas,
            )?;
            if expected_policy_generation == 0 || policy_generation <= expected_policy_generation {
                return Err(StorageError::corrupt(
                    path,
                    offset,
                    "replication policy generation does not advance",
                ));
            }
            JournalEvent::UpdateReplicationPolicy {
                topic_partition,
                expected_policy_generation,
                policy_generation,
                replication_factor,
                min_in_sync_replicas,
            }
        }
        TRUNCATE_KIND => JournalEvent::Truncate {
            topic_partition: decode_topic_partition(&mut decoder)?,
            log_start: LogicalOffset::new(decoder.u64()?),
        },
        TRUNCATE_CHECKPOINT_KIND => {
            let topic_partition = decode_topic_partition(&mut decoder)?;
            let log_start = LogicalOffset::new(decoder.u64()?);
            let next_batch_id = BatchId::new(decoder.u128()?);
            let next_offset = LogicalOffset::new(decoder.u64()?);
            let next_placement_sequence = PlacementSequence::new(decoder.u64()?);
            if next_offset < log_start
                || next_batch_id.get() != u128::from(next_placement_sequence.get())
            {
                return Err(StorageError::corrupt(
                    path,
                    offset,
                    "truncate checkpoint sequencer boundary is invalid",
                ));
            }
            JournalEvent::TruncateCheckpoint {
                topic_partition,
                log_start,
                next_batch_id,
                next_offset,
                next_placement_sequence,
            }
        }
        GROUP_COMMIT_KIND => JournalEvent::GroupCommit {
            topic_partition: decode_topic_partition(&mut decoder)?,
            transaction_id: decoder.u128()?,
        },
        GROUP_ABORT_KIND => JournalEvent::GroupAbort {
            topic_partition: decode_topic_partition(&mut decoder)?,
            transaction_id: decoder.u128()?,
        },
        _ => {
            return Err(StorageError::corrupt(
                path,
                offset,
                format!("unknown journal event kind {kind}"),
            ));
        }
    };
    if !decoder.is_empty() {
        return Err(StorageError::corrupt(
            path,
            offset,
            "journal event has trailing bytes",
        ));
    }
    Ok(event)
}

fn encode_group_marker(topic_partition: TopicPartition, transaction_id: u128) -> Vec<u8> {
    let mut body = Vec::with_capacity(36);
    push_topic_partition(&mut body, topic_partition);
    push_u128(&mut body, transaction_id);
    body
}

fn push_topic_partition(bytes: &mut Vec<u8>, topic_partition: TopicPartition) {
    push_u128(bytes, topic_partition.topic_id.get());
    push_u32(bytes, topic_partition.partition_id.get());
}

fn decode_topic_partition(decoder: &mut Decoder<'_>) -> StorageResult<TopicPartition> {
    Ok(TopicPartition::new(
        TopicId::new(decoder.u128()?),
        LogicalPartitionId::new(decoder.u32()?),
    ))
}

fn decode_shards(
    path: &Path,
    offset: u64,
    decoder: &mut Decoder<'_>,
) -> StorageResult<Vec<ShardId>> {
    let shard_count = usize::try_from(decoder.u32()?)
        .map_err(|_| StorageError::corrupt(path, offset, "shard count overflow"))?;
    if shard_count == 0 {
        return Err(StorageError::corrupt(
            path,
            offset,
            "empty configured shard ring",
        ));
    }
    if shard_count > decoder.remaining() / size_of::<u32>() {
        return Err(StorageError::corrupt(
            path,
            offset,
            "configured shard count exceeds encoded body",
        ));
    }
    let mut shards = Vec::with_capacity(shard_count);
    let mut unique = HashSet::with_capacity(shard_count);
    for _ in 0..shard_count {
        let shard = ShardId::new(decoder.u32()?);
        if !unique.insert(shard) {
            return Err(StorageError::corrupt(
                path,
                offset,
                "duplicate configured shard",
            ));
        }
        shards.push(shard);
    }
    Ok(shards)
}

fn validate_replication_policy(
    policy_generation: u64,
    replication_factor: u32,
    min_in_sync_replicas: u32,
) -> StorageResult<()> {
    if policy_generation == 0 {
        return Err(StorageError::InvalidInput(
            "policy generation must be nonzero".into(),
        ));
    }
    if replication_factor == 0
        || replication_factor > 64
        || min_in_sync_replicas == 0
        || min_in_sync_replicas > replication_factor
    {
        return Err(StorageError::InvalidInput(
            "invalid replication policy".into(),
        ));
    }
    Ok(())
}

fn validate_decoded_replication_policy(
    path: &Path,
    offset: u64,
    policy_generation: u64,
    replication_factor: u32,
    min_in_sync_replicas: u32,
) -> StorageResult<()> {
    validate_replication_policy(policy_generation, replication_factor, min_in_sync_replicas)
        .map_err(|_| StorageError::corrupt(path, offset, "invalid replication policy"))
}

pub(crate) fn validate_prefix(
    path: &Path,
    offset: u64,
    prefix: &[u8; PREFIX_LEN],
) -> StorageResult<()> {
    if &prefix[..4] != JOURNAL_MAGIC {
        return Err(StorageError::corrupt(path, offset, "invalid journal magic"));
    }
    if prefix[4] != JOURNAL_VERSION {
        return Err(StorageError::corrupt(
            path,
            offset,
            format!("unsupported journal version {}", prefix[4]),
        ));
    }
    if prefix[6..8] != [0, 0] {
        return Err(StorageError::corrupt(
            path,
            offset,
            "journal reserved bytes are nonzero",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    struct TempFile(PathBuf);

    impl TempFile {
        fn new(name: &str) -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            Self(std::env::temp_dir().join(format!(
                "shard-stream-journal-{name}-{}-{nonce}.ssj",
                std::process::id()
            )))
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    #[test]
    fn round_trips_every_event_and_repairs_partial_tail() {
        let temp = TempFile::new("roundtrip");
        let events = vec![
            JournalEvent::CreatePartition {
                topic_partition: TopicPartition::new(TopicId::new(8), LogicalPartitionId::new(1)),
                ring_epoch: RingEpoch::new(1),
                shards: vec![ShardId::new(0)],
                policy_generation: 3,
                replication_factor: 3,
                min_in_sync_replicas: 2,
            },
            JournalEvent::Configure {
                topic_partition: TopicPartition::new(TopicId::new(9), LogicalPartitionId::new(2)),
                ring_epoch: RingEpoch::new(7),
                shards: vec![ShardId::new(1), ShardId::new(2)],
            },
            JournalEvent::UpdateReplicationPolicy {
                topic_partition: TopicPartition::new(TopicId::new(8), LogicalPartitionId::new(1)),
                expected_policy_generation: 3,
                policy_generation: 4,
                replication_factor: 2,
                min_in_sync_replicas: 2,
            },
            JournalEvent::Truncate {
                topic_partition: TopicPartition::new(TopicId::new(9), LogicalPartitionId::new(2)),
                log_start: LogicalOffset::new(13),
            },
            JournalEvent::TruncateCheckpoint {
                topic_partition: TopicPartition::new(TopicId::new(9), LogicalPartitionId::new(2)),
                log_start: LogicalOffset::new(13),
                next_batch_id: BatchId::new(7),
                next_offset: LogicalOffset::new(13),
                next_placement_sequence: PlacementSequence::new(7),
            },
            JournalEvent::GroupCommit {
                topic_partition: TopicPartition::new(TopicId::new(9), LogicalPartitionId::new(2)),
                transaction_id: 14,
            },
            JournalEvent::GroupAbort {
                topic_partition: TopicPartition::new(TopicId::new(9), LogicalPartitionId::new(2)),
                transaction_id: 15,
            },
        ];
        {
            let (mut journal, recovered) = CoordinatorJournal::open(&temp.0).expect("open journal");
            assert!(recovered.events.is_empty());
            for event in &events {
                journal.append(event, true).expect("append");
            }
        }
        OpenOptions::new()
            .append(true)
            .open(&temp.0)
            .expect("open tail")
            .write_all(b"SS")
            .expect("partial tail");

        let (_, recovered) = CoordinatorJournal::open(&temp.0).expect("recover");
        assert_eq!(recovered.events, events);
        assert!(recovered.repaired_partial_tail);
    }

    #[test]
    fn checksum_corruption_is_an_error() {
        let temp = TempFile::new("crc");
        {
            let (mut journal, _) = CoordinatorJournal::open(&temp.0).expect("open");
            journal
                .append(
                    &JournalEvent::Configure {
                        topic_partition: TopicPartition::new(
                            TopicId::new(9),
                            LogicalPartitionId::new(2),
                        ),
                        ring_epoch: RingEpoch::new(7),
                        shards: vec![ShardId::new(1), ShardId::new(2)],
                    },
                    true,
                )
                .expect("append");
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&temp.0)
            .expect("open corrupt");
        file.seek(SeekFrom::Start(PREFIX_LEN as u64 + 1))
            .expect("seek");
        file.write_all(b"X").expect("corrupt");
        file.sync_data().expect("sync");

        assert!(matches!(
            CoordinatorJournal::open(&temp.0),
            Err(StorageError::Corrupt { .. })
        ));
    }
}
