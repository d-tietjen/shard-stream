//! Neutral native writer hooks; the composing engine owns generation integrity.
//!
//! These values retain the actual observer through physical sync. They do not
//! grant source identity, serving permission, or authority to write a file.

use std::fmt::Debug;
use std::fs::File;
use std::sync::Arc;

use crate::{StorageError, StorageResult};

/// One native namespace operation, admitted before the filesystem call.
pub struct NativeNamespaceProbe<'a> {
    /// The actual path whose marker is checked or whose directory is visited.
    pub path: &'a std::path::Path,
    /// The exact operation about to enter the filesystem.
    pub operation: NativeNamespaceOperation,
}

/// The filesystem resource consumed by one native namespace operation.
pub enum NativeNamespaceOperation {
    /// Starts a directory stream and allocates its enumeration buffer.
    OpenDirectory,
    /// Advances the existing stream by up to one entry.
    NextEntry,
    /// Checks the metadata for one concrete native generation marker.
    LookupMarker,
}

/// Refuses a legacy opener when any surviving native generation marker exists.
pub fn refuse_unobserved_root(root: &std::path::Path) -> StorageResult<()> {
    refuse_unobserved_root_checked(root, || Ok(()))
}

pub(crate) fn refuse_unobserved_root_checked(
    root: &std::path::Path,
    checkpoint: impl FnMut() -> StorageResult<()>,
) -> StorageResult<()> {
    refuse_unobserved_root_admitted(root, checkpoint, |_| Ok(()))
}

/// Checks every native generation marker through the caller's admission.
/// A successful admission never substitutes an assertion for a real lookup.
pub(crate) fn refuse_unobserved_root_admitted(
    root: &std::path::Path,
    mut checkpoint: impl FnMut() -> StorageResult<()>,
    mut admit: impl FnMut(NativeNamespaceProbe<'_>) -> StorageResult<()>,
) -> StorageResult<()> {
    for name in ["NATIVE-GENERATION-v1", "NATIVE-GENERATION-v1.pending"] {
        refuse_marker(&root.join(name), &mut checkpoint, &mut admit)?;
    }
    let shard_path = root.join("shards");
    checkpoint()?;
    admit(NativeNamespaceProbe {
        path: &shard_path,
        operation: NativeNamespaceOperation::OpenDirectory,
    })?;
    let shards = std::fs::read_dir(&shard_path);
    checkpoint()?;
    let mut shards = match shards {
        Ok(shards) => shards,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let mut entries = 0u32;
    loop {
        checkpoint()?;
        admit(NativeNamespaceProbe {
            path: &shard_path,
            operation: NativeNamespaceOperation::NextEntry,
        })?;
        let next = shards.next();
        checkpoint()?;
        let Some(entry) = next else {
            break;
        };
        entries = entries.checked_add(1).ok_or_else(|| {
            StorageError::LimitExceeded(
                "legacy shard namespace exceeds its physical entry limit".into(),
            )
        })?;
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(|name| name.strip_prefix("shard-")) else {
            continue;
        };
        if id.parse::<u32>().is_ok()
            && id.bytes().all(|byte| byte.is_ascii_digit())
            && (!id.starts_with('0') || id == "0")
        {
            refuse_marker(
                &entry.path().join(".native-generation-required-v1"),
                &mut checkpoint,
                &mut admit,
            )?;
        }
    }
    Ok(())
}

pub(super) fn refuse_marker(
    path: &std::path::Path,
    checkpoint: &mut impl FnMut() -> StorageResult<()>,
    admit: &mut impl FnMut(NativeNamespaceProbe<'_>) -> StorageResult<()>,
) -> StorageResult<()> {
    checkpoint()?;
    admit(NativeNamespaceProbe {
        path,
        operation: NativeNamespaceOperation::LookupMarker,
    })?;
    let observed = std::fs::symlink_metadata(path);
    checkpoint()?;
    match observed {
        Ok(_) => Err(StorageError::InvalidInput(
            "native generation requires its original integrity owner".into(),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Exact ordinary native file kind; there are no caller-selected path strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum NativePrefixFile {
    /// Native coordinator SSJ3 file.
    Coordinator,
    /// One physical shard's append-only SSE8 pack.
    Pack {
        /// Actual physical storage owner, not a logical lane or tenant partition.
        shard: u32,
        /// Exact native pack sequence.
        sequence: u64,
    },
}

/// Plain length/hash observation, without authority or a successful I/O claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativePrefixDigest {
    /// Exact prefix length in the actual native file.
    pub bytes: u64,
    /// BLAKE3 of those exact native bytes.
    pub digest: [u8; 32],
}

/// An actual writer's ordered transition, constructed only by its byte tracker.
#[derive(Debug, Clone, Copy)]
pub struct NativePrefixTransition {
    file: NativePrefixFile,
    previous: NativePrefixDigest,
    next: NativePrefixDigest,
}

impl NativePrefixTransition {
    /// Exact native file retained by this transition.
    pub fn file(self) -> NativePrefixFile {
        self.file
    }
    /// Previous staged or committed prefix in this same writer's chain.
    pub fn previous(self) -> NativePrefixDigest {
        self.previous
    }
    /// Prefix after the actual successfully written encoded bytes.
    pub fn next(self) -> NativePrefixDigest {
        self.next
    }
}

/// Bounded observer startup state obtained from the actual native file.
///
/// Extra valid unacknowledged tail bytes may already extend the Hasher. They
/// remain separate from the previous committed obligation until real sync.
pub struct NativePrefixStart {
    /// Hasher over the exact currently recovered native file bytes.
    pub hasher: blake3::Hasher,
    /// Exact recovered file length corresponding to the Hasher.
    pub current_bytes: u64,
    /// Original durable obligation that the next transition must extend.
    pub committed: NativePrefixDigest,
}

/// A prepaid observer slot, reserved before native file write effects.
pub trait NativePrefixReservation: Send + Debug {
    /// Mark possible physical entry BEFORE invoking the native file write.
    fn enter(&mut self) -> StorageResult<()>;
    /// Records exact bytes after native write; no durability is inferred yet.
    /// The concrete reservation is moved into the returned physical sync ticket.
    fn stage(
        self: Box<Self>,
        transition: NativePrefixTransition,
    ) -> StorageResult<Box<dyn NativePrefixTicket>>;
}

/// Original observer/capacity owner retained until physical sync and settlement.
pub trait NativePrefixTicket: Send + Debug {
    /// Settle this exact transition AFTER its real file data sync completes.
    /// A real error or uncertainty must remain an error and retain refusal.
    fn settle_after_sync(&mut self) -> StorageResult<()>;
}

/// One original engine-admitted scanner context, not a source or serving grant.
///
/// The concrete manager prepays the complete physical file before any scanner
/// starts. This same context charges real reads, decoded frame/index slots and
/// permitted repair, retaining the original owner through completion or error.
pub trait NativePrefixRecovery: Send + Debug {
    /// Exact full physical input admitted before the first native scanner.
    fn source_bytes(&self) -> u64;
    /// Conservative complete native frame/retained-value bound for this input.
    fn frame_limit(&self) -> usize;
    /// Consume the prepaid retained-value/index capacity before reserving it.
    fn admit_retained_capacity(&mut self) -> StorageResult<()>;
    /// Charge each actual read attempt against the original finite operation.
    fn read_exact_at(&mut self, actual: &File, bytes: &mut [u8], offset: u64) -> StorageResult<()>;
    /// Admit a complete frame buffer and native decoder projections before use.
    fn admit_frame(&mut self, bytes: usize) -> StorageResult<()>;
    /// Admit one actual native extent's retained index values before insertion.
    fn admit_index(&mut self) -> StorageResult<()>;
    /// Retain possible tail-repair entry before invoking the native truncation.
    fn before_repair(&mut self, bytes: u64) -> StorageResult<()>;
    /// Check the same original file and the actual recovered/repair length.
    fn finish(&mut self, actual: &File) -> StorageResult<()>;
}

/// Neutral lower-storage callbacks for an installed concrete engine owner.
///
/// Implementing this trait does not mint a qualified generation. The engine's
/// explicit constructor installs its actual integrity manager and keeps it alive
/// through all source writers, queued tickets and physical cleanup.
pub trait NativePrefixObserver: Send + Sync + Debug {
    /// Persist a zero-prefix plan BEFORE a previously absent file is created.
    fn before_create(&self, file: NativePrefixFile) -> StorageResult<()>;
    /// Observe the original empty pack after its creation and parent sync.
    /// The default retains the existing observer's zero-prefix behavior.
    fn after_pack_create(&self, _file: NativePrefixFile, _actual: &File) -> StorageResult<()> {
        Ok(())
    }
    /// Continue a globally admitted original source before mutable native scan.
    fn open_recovery(
        &self,
        file: NativePrefixFile,
        actual: &File,
    ) -> StorageResult<Box<dyn NativePrefixRecovery>>;
    /// Charge the real retained native index sort before its allocation/work.
    fn before_recovery_sort(&self, entries: usize) -> StorageResult<()>;
    /// Validate/read exact recovered bytes within the original finite allowance.
    fn open_writer(
        &self,
        file: NativePrefixFile,
        actual: &File,
    ) -> StorageResult<NativePrefixStart>;
    /// Reserve actual bounded ticket storage before the native write begins.
    fn reserve(&self, file: NativePrefixFile) -> StorageResult<Box<dyn NativePrefixReservation>>;
    /// Latch a failed or ambiguous physical operation, without claiming no effect.
    fn failed(&self);
}

/// Per-file byte tracker owned by the original native writer.
pub struct NativePrefixWriter {
    file: NativePrefixFile,
    observer: Arc<dyn NativePrefixObserver>,
    hasher: Box<blake3::Hasher>,
    current_bytes: u64,
    previous: NativePrefixDigest,
}

impl Debug for NativePrefixWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativePrefixWriter")
            .field("file", &self.file)
            .field("current_bytes", &self.current_bytes)
            .finish_non_exhaustive()
    }
}

/// Prepaid pending write; its observer reservation remains owned across I/O.
pub struct NativePrefixWrite {
    reservation: Box<dyn NativePrefixReservation>,
    expected_growth: u64,
    entered: bool,
}

impl NativePrefixWrite {
    /// Reserve one exact file extension before a group begins any physical I/O.
    /// The composing writer checks its cumulative length before admitting work.
    pub fn reserve(
        observer: &Arc<dyn NativePrefixObserver>,
        file: NativePrefixFile,
        growth: u64,
    ) -> StorageResult<Self> {
        Ok(Self {
            reservation: observer.reserve(file)?,
            expected_growth: growth,
            entered: false,
        })
    }

    /// Retain possible effect before entering the actual native write operation.
    pub fn enter(&mut self) -> StorageResult<()> {
        if self.entered {
            return Err(StorageError::InvalidInput(
                "native prefix write entered twice".into(),
            ));
        }
        self.reservation.enter()?;
        self.entered = true;
        Ok(())
    }
}

impl NativePrefixWriter {
    /// Anchors valid bytes admitted by the actual native recovery scanner before
    /// they can become a cached success without another append. This syncs the
    /// original file and settles its original observer; it never appends bytes.
    pub fn settle_recovered(&mut self, actual: &File) -> StorageResult<()> {
        if self.current_bytes == self.previous.bytes {
            return Ok(());
        }
        let mut write = self.reserve(0)?;
        write.enter()?;
        if let Err(error) = actual.sync_data() {
            self.observer.failed();
            return Err(error.into());
        }
        let mut ticket = self.written(write, &[])?;
        if let Err(error) = ticket.settle_after_sync() {
            self.observer.failed();
            return Err(error);
        }
        Ok(())
    }

    /// Opens the tracker from real recovered bytes using the installed owner.
    pub fn open(
        file: NativePrefixFile,
        actual: &File,
        observer: Arc<dyn NativePrefixObserver>,
    ) -> StorageResult<Self> {
        let hasher = Box::<blake3::Hasher>::new_uninit();
        let start = observer.open_writer(file, actual)?;
        if start.current_bytes < start.committed.bytes {
            observer.failed();
            return Err(StorageError::InvalidInput(
                "native writer precedes committed prefix".into(),
            ));
        }
        Ok(Self {
            file,
            observer,
            hasher: Box::write(hasher, start.hasher),
            current_bytes: start.current_bytes,
            previous: start.committed,
        })
    }

    /// Reserve a checked prefix extension BEFORE the corresponding native write.
    pub fn reserve(&self, growth: u64) -> StorageResult<NativePrefixWrite> {
        self.current_bytes
            .checked_add(growth)
            .ok_or_else(|| StorageError::LimitExceeded("native prefix length overflow".into()))?;
        Ok(NativePrefixWrite {
            reservation: self.observer.reserve(self.file)?,
            expected_growth: growth,
            entered: false,
        })
    }

    /// Retain the exact encoded slices AFTER a complete native write succeeded.
    /// The returned ticket must travel through the actual file sync and ACK path.
    pub fn written(
        &mut self,
        write: NativePrefixWrite,
        encoded: &[&[u8]],
    ) -> StorageResult<Box<dyn NativePrefixTicket>> {
        let growth = encoded.iter().try_fold(0u64, |sum, bytes| {
            let length = u64::try_from(bytes.len()).ok()?;
            sum.checked_add(length)
        });
        if !write.entered || growth != Some(write.expected_growth) {
            self.observer.failed();
            return Err(StorageError::InvalidInput(
                "native encoded prefix length differs".into(),
            ));
        }
        let next_bytes = self
            .current_bytes
            .checked_add(write.expected_growth)
            .ok_or_else(|| StorageError::LimitExceeded("native prefix length overflow".into()))?;
        for bytes in encoded {
            self.hasher.update(bytes);
        }
        let next = NativePrefixDigest {
            bytes: next_bytes,
            digest: *self.hasher.finalize().as_bytes(),
        };
        let transition = NativePrefixTransition {
            file: self.file,
            previous: self.previous,
            next,
        };
        self.current_bytes = next_bytes;
        self.previous = next;
        match write.reservation.stage(transition) {
            Ok(ticket) => Ok(ticket),
            Err(error) => {
                self.observer.failed();
                Err(error)
            }
        }
    }

    /// Plain staged byte observation. The actual journal may use it as a sync
    /// result only after its same forced-sync call and ticket drain succeed.
    pub(crate) fn observed_prefix(&self) -> NativePrefixDigest {
        self.previous
    }

    /// Preserve uncertainty after failed native write, flush or synchronization.
    pub fn failed(&self) {
        self.observer.failed();
    }
}

/// Uses the original manager for observed reads; legacy cursor reads stay native.
pub(crate) fn recovery_read(
    file: &mut File,
    scanner: &mut Option<Box<dyn NativePrefixRecovery>>,
    bytes: &mut [u8],
    offset: u64,
) -> StorageResult<()> {
    match scanner {
        Some(scanner) => scanner.read_exact_at(file, bytes, offset),
        None => {
            use std::io::Read;
            file.read_exact(bytes)?;
            Ok(())
        }
    }
}

pub(crate) fn recovery_frame(
    scanner: &mut Option<Box<dyn NativePrefixRecovery>>,
    bytes: usize,
) -> StorageResult<Vec<u8>> {
    if let Some(scanner) = scanner {
        scanner.admit_frame(bytes)?;
        let mut frame = Vec::new();
        frame.try_reserve_exact(bytes).map_err(|_| {
            StorageError::LimitExceeded("native admitted frame allocation failed".into())
        })?;
        frame.resize(bytes, 0);
        Ok(frame)
    } else {
        Ok(vec![0; bytes])
    }
}

/// Checked logical native decoder/index values for an admitted scan input.
///
/// Includes encoded frame copies, retained native values and a stable-sort
/// temporary value ceiling. Excludes allocator/hash-table/kernel/RSS overhead.
/// The caller retains the actual finite source and read allowance separately.
pub fn native_prefix_recovery_frame_cost(
    file: NativePrefixFile,
    frames: usize,
    encoded_bytes: usize,
) -> Option<usize> {
    use std::mem::size_of;
    let fixed = match file {
        NativePrefixFile::Coordinator => size_of::<crate::JournalEvent>(),
        NativePrefixFile::Pack { .. } => {
            3 * size_of::<crate::extent::ExtentLocation>()
                + size_of::<(crate::TopicPartition, crate::BatchId)>()
                + size_of::<crate::TopicPartition>()
                + size_of::<Vec<crate::extent::ExtentLocation>>()
        }
    };
    let dynamic = if matches!(file, NativePrefixFile::Coordinator) {
        (encoded_bytes / size_of::<u32>()).checked_mul(2 * size_of::<crate::ShardId>())?
    } else {
        0
    };
    frames
        .checked_mul(fixed)?
        .checked_add(encoded_bytes)?
        .checked_add(dynamic)
}

/// Checked comparison and temporary-value work before the native stable sort.
pub fn native_prefix_recovery_sort_cost(entries: usize) -> Option<usize> {
    entries
        .checked_mul(entries)?
        .checked_add(entries.checked_mul(std::mem::size_of::<crate::extent::ExtentLocation>())?)
}
