//! Opt-in native generation ownership and retained-content obligations.
//!
//! The generation is qualified by exact native committed prefixes, never by a
//! directory UUID alone. Legacy SSE8 and SSJ3 encoders remain unchanged.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use shard_stream_core::{DirectoryOwnership, OwnedDirectoryHandle};

use crate::{EngineError, EngineResult};

mod opening;
mod snapshot;
mod storage;
pub(crate) use opening::{Opening, refuse_legacy};
#[cfg(test)]
mod native_tests;
mod recovery;
mod retention;
#[cfg(any(target_os = "linux", target_os = "android"))]
mod retention_plan;
mod retention_reopen;
mod retention_wire;
#[cfg(test)]
mod tests;
mod tickets;
#[cfg(any(target_os = "linux", target_os = "android"))]
pub use retention_plan::{NativeRetentionConfig, NativeRetentionLimits};
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) use retention_plan::{PreparedShard, ReadyShard, ShardPlanInput};

const SNAPSHOT_NAME: &str = "NATIVE-GENERATION-v1";
const TEMPORARY_NAME: &str = "NATIVE-GENERATION-v1.pending";
/// Root names charged when legacy recovery rules out native generation ownership.
pub(crate) const ROOT_MARKERS: [&str; 2] = [SNAPSHOT_NAME, TEMPORARY_NAME];
const HEADER_BYTES: usize = 40;
const ENTRY_BYTES: usize = 54;
const DIGEST_BYTES: usize = 32;

/// Finite source-visible capacity for an explicitly installed native generation.
///
/// These bounds cover encoded snapshots, tickets and recovery reads, not whole
/// process RSS, filesystem quota or physical I/O elapsed time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeGenerationLimits {
    /// Coordinator plus retained native pack obligations, including planned files.
    /// Also bounds installed writers' fixed Hasher heap payloads and one
    /// allocation slot per writer, separately from encoded snapshot/read bytes.
    pub max_files: usize,
    /// Aggregate old and candidate encoded wire buffers, both counted together.
    /// Decoded prefix vectors are bounded separately by max_files, not this axis.
    pub max_encoded_snapshot_bytes: usize,
    /// Outstanding native file-prefix tickets through actual physical settlement.
    pub max_pending_tickets: usize,
    /// Cumulative metadata/prefix/scanner/hash bytes in one validation/open.
    /// Also caps a separate metadata comparison for each live publication;
    /// construction requires that cap to fit the largest allowed old snapshot.
    pub max_recovery_bytes: u64,
    /// Cumulative actual positioned read attempts, including interrupted calls.
    pub max_read_calls: usize,
    /// Fixed streaming hash buffer; excludes kernel and allocator overhead.
    pub read_buffer_bytes: usize,
}

/// Immutable identity of an actual initialized native generation.
///
/// The bytes are provenance only. They do not authorize an operation or prove
/// retained data without the installed owner's complete prefix validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeGenerationId([u8; 16]);

impl NativeGenerationId {
    /// Reconstructs a previously retained expected identity, refusing nil.
    /// Parsing proves no content or permission; reopening validates actual WAL.
    pub fn from_bytes(bytes: [u8; 16]) -> EngineResult<Self> {
        if bytes == [0; 16] {
            return Err(invalid("native generation expected identity is nil"));
        }
        Ok(Self(bytes))
    }
    /// Returns the non-nil ID retained by this actual generation.
    #[must_use]
    pub const fn bytes(self) -> [u8; 16] {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FileKey {
    Coordinator,
    Pack { shard: u32, sequence: u64 },
}

impl FileKey {
    #[cfg(test)]
    fn path(self, root: &Path) -> PathBuf {
        match self {
            Self::Coordinator => root.join("coordinator.ssj"),
            Self::Pack { shard, sequence } => root
                .join("shards")
                .join(format!("shard-{shard}"))
                .join(format!("pack-{sequence:020}.sse")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Prefix {
    key: FileKey,
    planned: bool,
    bytes: u64,
    digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Snapshot {
    generation: NativeGenerationId,
    revision: u64,
    shards: u32,
    lanes: u32,
    prefixes: Vec<Prefix>,
    /// Present only in the explicitly installed retention profile.
    retention: Option<retention_wire::RetentionState>,
}

impl Snapshot {
    /// Returns whether this exact original pack is in the committed intent.
    fn pending_removal(&self, key: FileKey) -> bool {
        self.retention
            .as_ref()
            .and_then(|state| state.pending_pack(key))
            .is_some()
    }
}

#[derive(Debug)]
struct State {
    snapshot: Snapshot,
    poisoned: bool,
    pending: Vec<tickets::Pending>,
    next_ticket: u64,
    recovery_bytes: u64,
    read_calls: usize,
    recovery: recovery::RecoveryPlan,
}

/// Concrete engine owner for one bounded native-content generation.
///
/// Every writer and entered sync ticket retains this same allocation and actual
/// directory custody. This is not a provider for caller-supplied admission facts.
pub(crate) struct Generation {
    root: PathBuf,
    owner: Arc<DirectoryOwnership>,
    directory: OwnedDirectoryHandle,
    limits: NativeGenerationLimits,
    state: Mutex<State>,
    /// An operation permit shared by every native-retention caller.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    retirement: Mutex<()>,
}

impl std::fmt::Debug for Generation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Generation")
            .field("root", &self.root)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

fn invalid(message: &'static str) -> EngineError {
    EngineError::InvalidConfig(message.into())
}

fn corrupt(message: &'static str) -> EngineError {
    EngineError::CorruptState(message.into())
}

impl NativeGenerationLimits {
    fn validate(self) -> EngineResult<()> {
        if self.max_files == 0
            || u32::try_from(self.max_files).is_err()
            || self.max_pending_tickets == 0
            || self.max_recovery_bytes == 0
            || self.max_read_calls == 0
            || self.read_buffer_bytes == 0
        {
            return Err(invalid(
                "native generation limits must be finite and nonzero",
            ));
        }
        let one_snapshot = self
            .max_files
            .checked_mul(ENTRY_BYTES)
            .and_then(|n| n.checked_add(HEADER_BYTES + DIGEST_BYTES))
            .ok_or_else(|| invalid("native generation metadata size overflow"))?;
        let maximum = one_snapshot
            .checked_mul(2)
            .ok_or_else(|| invalid("native generation metadata size overflow"))?;
        let settlement_bytes = u64::try_from(one_snapshot)
            .map_err(|_| invalid("native generation settlement size exceeds u64"))?;
        if settlement_bytes > self.max_recovery_bytes {
            return Err(invalid(
                "native generation settlement snapshot exceeds read limit",
            ));
        }
        if maximum > self.max_encoded_snapshot_bytes {
            return Err(invalid(
                "native generation old/candidate snapshots exceed metadata limit",
            ));
        }
        self.max_pending_tickets
            .checked_mul(std::mem::size_of::<tickets::Pending>())
            .and_then(|_| {
                self.max_pending_tickets
                    .checked_mul(self.max_pending_tickets)
            })
            .ok_or_else(|| {
                invalid("native generation ticket size or bounded scan cost overflow")
            })?;
        self.max_files
            .checked_mul(std::mem::size_of::<blake3::Hasher>())
            .and_then(|payload| {
                self.max_files
                    .checked_mul(std::mem::size_of::<Box<blake3::Hasher>>())
                    .and_then(|slots| payload.checked_add(slots))
            })
            .ok_or_else(|| invalid("native generation writer heap size or slot cost overflow"))?;
        Ok(())
    }
}
