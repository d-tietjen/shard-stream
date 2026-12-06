//! Original finite native scanner admission, before repair or index growth.

use std::fs::{File, Metadata};
use std::io;
use std::os::unix::fs::MetadataExt;

use shardlog::{
    NativePrefixFile, NativePrefixRecovery, RECOVERY_EXTENT_HEADER_BYTES,
    RECOVERY_JOURNAL_PREFIX_BYTES, StorageError, StorageResult,
};

use super::*;

#[derive(Debug)]
struct Source {
    key: FileKey,
    device: u64,
    inode: u64,
    bytes: u64,
    recovered_bytes: u64,
    started: bool,
    finished: bool,
}

#[derive(Debug)]
pub(super) struct RecoveryPlan {
    sources: Vec<Source>,
    ready: bool,
    max_extents: usize,
    indexed: usize,
    sorted: usize,
    sort_work: usize,
    declared_remaining: usize,
}

impl RecoveryPlan {
    pub(super) fn new(limits: NativeGenerationLimits) -> EngineResult<Self> {
        let mut sources = Vec::new();
        sources
            .try_reserve_exact(limits.max_files)
            .map_err(|_| invalid("native recovery source admission allocation failed"))?;
        Ok(Self {
            sources,
            ready: false,
            max_extents: 0,
            indexed: 0,
            sorted: 0,
            sort_work: 0,
            declared_remaining: 0,
        })
    }
}

fn frame_minimum(key: FileKey) -> usize {
    match key {
        FileKey::Coordinator => RECOVERY_JOURNAL_PREFIX_BYTES + std::mem::size_of::<u32>(),
        FileKey::Pack { .. } => RECOVERY_EXTENT_HEADER_BYTES + std::mem::size_of::<u64>(),
    }
}

fn frames(key: FileKey, bytes: u64) -> EngineResult<usize> {
    usize::try_from(bytes / frame_minimum(key) as u64)
        .map_err(|_| invalid("native recovery frame count exceeds usize"))
}

fn native_key(key: FileKey) -> NativePrefixFile {
    match key {
        FileKey::Coordinator => NativePrefixFile::Coordinator,
        FileKey::Pack { shard, sequence } => NativePrefixFile::Pack { shard, sequence },
    }
}

fn frame_cost(key: FileKey, count: usize, bytes: usize) -> EngineResult<usize> {
    shardlog::native_prefix_recovery_frame_cost(native_key(key), count, bytes)
        .ok_or_else(|| invalid("native recovery declared frame projection overflow"))
}

fn metadata_matches(actual: &Metadata, original: &Metadata) -> bool {
    actual.is_file()
        && actual.nlink() == 1
        && actual.dev() == original.dev()
        && actual.ino() == original.ino()
}

impl Generation {
    /// Admit ALL full physical lengths before the first mutable native scanner.
    pub(super) fn pre_admit_recovery(&self) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        let mut plan = RecoveryPlan::new(self.limits)?;
        let mut bytes = state.recovery_bytes;
        let mut calls = state.read_calls;
        for prefix in &state.snapshot.prefixes {
            if state.snapshot.pending_removal(prefix.key) {
                continue;
            }
            let handle = match self.native_file(prefix.key) {
                Ok(file) => file,
                Err(EngineError::Storage(StorageError::Io(error)))
                    if prefix.planned && error.kind() == io::ErrorKind::NotFound =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            let metadata = handle.file().metadata().map_err(StorageError::from)?;
            if !metadata.is_file() || metadata.nlink() != 1 || metadata.len() < prefix.bytes {
                return Err(corrupt(
                    "native recovery source is not the original complete file",
                ));
            }
            let length = metadata.len();
            let count = frames(prefix.key, length)?;
            // One native scan plus the later recovered writer hash. Prefix
            // verification and the initial metadata read are already charged.
            bytes = bytes
                .checked_add(
                    length
                        .checked_mul(2)
                        .ok_or_else(|| invalid("native recovery full-length cost overflow"))?,
                )
                .ok_or_else(|| invalid("native recovery aggregate read cost overflow"))?;
            let scan_calls = if length == 0 {
                0
            } else {
                count
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(2))
                    .ok_or_else(|| invalid("native recovery scanner call cost overflow"))?
            };
            let hash_calls = usize::try_from(length.div_ceil(self.limits.read_buffer_bytes as u64))
                .ok()
                .and_then(|n| n.checked_add(usize::from(length > 0)))
                .ok_or_else(|| invalid("native recovery hash call cost overflow"))?;
            calls = calls
                .checked_add(scan_calls)
                .and_then(|n| n.checked_add(hash_calls))
                .ok_or_else(|| invalid("native recovery aggregate call cost overflow"))?;
            if bytes > self.limits.max_recovery_bytes || calls > self.limits.max_read_calls {
                return Err(invalid(
                    "native recovery full input exceeds original allowance",
                ));
            }
            let length_usize = usize::try_from(length)
                .map_err(|_| invalid("native recovery physical input exceeds usize"))?;
            plan.declared_remaining = plan
                .declared_remaining
                .checked_add(frame_cost(prefix.key, count, length_usize)?)
                .ok_or_else(|| invalid("native recovery aggregate declared cost overflow"))?;
            if matches!(prefix.key, FileKey::Pack { .. }) {
                plan.max_extents = plan
                    .max_extents
                    .checked_add(count)
                    .ok_or_else(|| invalid("native recovery index projection overflow"))?;
            }
            plan.sources.push(Source {
                key: prefix.key,
                device: metadata.dev(),
                inode: metadata.ino(),
                bytes: length,
                recovered_bytes: length,
                started: false,
                finished: false,
            });
            handle
                .validate()
                .map_err(|_| corrupt("native recovery source custody changed"))?;
        }
        plan.sort_work = shardlog::native_prefix_recovery_sort_cost(plan.max_extents)
            .ok_or_else(|| invalid("native recovery sort projection overflow"))?;
        plan.ready = true;
        state.recovery = plan;
        Ok(())
    }

    pub(super) fn start_recovery(
        self: &Arc<Self>,
        file: FileKey,
        actual: &File,
    ) -> EngineResult<Box<dyn NativePrefixRecovery>> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        if !state.recovery.ready {
            return Err(invalid("native recovery was not globally admitted"));
        }
        let expected = self.native_file(file)?;
        let actual_metadata = actual.metadata().map_err(StorageError::from)?;
        let expected_metadata = expected.file().metadata().map_err(StorageError::from)?;
        if !metadata_matches(&actual_metadata, &expected_metadata) {
            return Err(corrupt(
                "native recovery descriptor differs from original source",
            ));
        }
        let position = match state
            .recovery
            .sources
            .iter()
            .position(|source| source.key == file)
        {
            Some(position) => position,
            None => {
                let planned = state
                    .snapshot
                    .prefixes
                    .iter()
                    .any(|prefix| prefix.key == file && prefix.planned && prefix.bytes == 0);
                if !planned
                    || actual_metadata.len() != 0
                    || state.recovery.sources.len() >= self.limits.max_files
                {
                    return Err(corrupt(
                        "native recovery source lacks a full-file admission",
                    ));
                }
                // A just-created zero file has no decoder/read/index cost.
                state.recovery.sources.push(Source {
                    key: file,
                    device: actual_metadata.dev(),
                    inode: actual_metadata.ino(),
                    bytes: 0,
                    recovered_bytes: 0,
                    started: false,
                    finished: false,
                });
                state.recovery.sources.len() - 1
            }
        };
        let source = &mut state.recovery.sources[position];
        if source.started
            || source.device != actual_metadata.dev()
            || source.inode != actual_metadata.ino()
            || source.bytes != actual_metadata.len()
        {
            return Err(corrupt(
                "native recovery input changed after global admission",
            ));
        }
        source.started = true;
        let length = source.bytes;
        let max_frames = frames(file, length)?;
        expected
            .validate()
            .map_err(|_| corrupt("native recovery source custody changed"))?;
        Ok(Box::new(Scanner {
            generation: Arc::clone(self),
            file,
            length,
            max_frames,
            frames: 0,
            frame_bytes: 0,
            indexed: 0,
            declared_remaining: frame_cost(
                file,
                max_frames,
                usize::try_from(length)
                    .map_err(|_| invalid("native recovery source exceeds usize"))?,
            )?,
            capacity_admitted: false,
            repair: None,
            finished: false,
        }))
    }

    pub(super) fn before_recovery_sort(&self, count: usize) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        let cost = shardlog::native_prefix_recovery_sort_cost(count)
            .ok_or_else(|| invalid("native recovery actual sort cost overflow"))?;
        let plan = &mut state.recovery;
        plan.sorted = plan
            .sorted
            .checked_add(count)
            .filter(|n| *n <= plan.indexed)
            .ok_or_else(|| invalid("native recovery sort slots exceed admitted index"))?;
        plan.sort_work = plan
            .sort_work
            .checked_sub(cost)
            .ok_or_else(|| invalid("native recovery sort work exceeds original admission"))?;
        Ok(())
    }

    pub(super) fn validate_recovered_writer(
        &self,
        state: &State,
        file: FileKey,
        metadata: &Metadata,
    ) -> EngineResult<()> {
        if let Some(source) = state
            .recovery
            .sources
            .iter()
            .find(|source| source.key == file)
        {
            if !source.finished
                || source.device != metadata.dev()
                || source.inode != metadata.ino()
                || source.recovered_bytes != metadata.len()
            {
                return Err(corrupt(
                    "native recovered writer differs from admitted scanner",
                ));
            }
        } else if metadata.len() != 0 {
            return Err(corrupt("native writer has an unadmitted nonempty source"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Scanner {
    generation: Arc<Generation>,
    file: FileKey,
    length: u64,
    max_frames: usize,
    frames: usize,
    frame_bytes: u64,
    indexed: usize,
    declared_remaining: usize,
    capacity_admitted: bool,
    repair: Option<u64>,
    finished: bool,
}

impl Scanner {
    fn lower(&self, error: EngineError) -> StorageError {
        super::tickets::lower(error, &self.generation.root)
    }

    fn debit_declared(&mut self, cost: usize) -> StorageResult<()> {
        let local = self
            .declared_remaining
            .checked_sub(cost)
            .ok_or_else(|| self.lower(invalid("native scanner declared cost exhausted")))?;
        let mut state = self.generation.lock().map_err(|e| self.lower(e))?;
        Generation::available(&state).map_err(|e| self.lower(e))?;
        state.recovery.declared_remaining = state
            .recovery
            .declared_remaining
            .checked_sub(cost)
            .ok_or_else(|| {
                self.lower(invalid("native scanner aggregate declared cost exhausted"))
            })?;
        self.declared_remaining = local;
        Ok(())
    }
}

impl NativePrefixRecovery for Scanner {
    fn source_bytes(&self) -> u64 {
        self.length
    }
    fn frame_limit(&self) -> usize {
        self.max_frames
    }

    fn admit_retained_capacity(&mut self) -> StorageResult<()> {
        if self.capacity_admitted {
            return Err(self.lower(invalid("native scanner retained slots admitted twice")));
        }
        let cost = frame_cost(self.file, self.max_frames, 0).map_err(|e| self.lower(e))?;
        self.debit_declared(cost)?;
        self.capacity_admitted = true;
        Ok(())
    }

    fn read_exact_at(&mut self, actual: &File, bytes: &mut [u8], offset: u64) -> StorageResult<()> {
        if !self.capacity_admitted {
            return Err(self.lower(invalid("native scanner retained slots not admitted")));
        }
        let length = u64::try_from(bytes.len())
            .map_err(|_| self.lower(invalid("native scanner read length overflow")))?;
        if offset
            .checked_add(length)
            .is_none_or(|end| end > self.length)
        {
            return Err(self.lower(invalid("native scanner read exceeds original source")));
        }
        let mut state = self.generation.lock().map_err(|e| self.lower(e))?;
        Generation::available(&state).map_err(|e| self.lower(e))?;
        let mut work = storage::ReadWork {
            limits: self.generation.limits,
            bytes: state.recovery_bytes,
            calls: state.read_calls,
        };
        let result = work.read_exact_at(actual, bytes, offset);
        state.recovery_bytes = work.bytes;
        state.read_calls = work.calls;
        if result.is_err() {
            state.poisoned = true;
        }
        result.map_err(|e| self.lower(e))
    }

    fn admit_frame(&mut self, bytes: usize) -> StorageResult<()> {
        let next_count = self
            .frames
            .checked_add(1)
            .filter(|n| *n <= self.max_frames)
            .ok_or_else(|| self.lower(invalid("native scanner frame slots exhausted")))?;
        let next_bytes = self
            .frame_bytes
            .checked_add(bytes as u64)
            .filter(|n| *n <= self.length)
            .ok_or_else(|| self.lower(invalid("native scanner frame bytes exhausted")))?;
        if !self.capacity_admitted {
            return Err(self.lower(invalid("native scanner frame precedes retained admission")));
        }
        let cost = frame_cost(self.file, 0, bytes).map_err(|e| self.lower(e))?;
        self.debit_declared(cost)?;
        self.frames = next_count;
        self.frame_bytes = next_bytes;
        Ok(())
    }

    fn admit_index(&mut self) -> StorageResult<()> {
        if !matches!(self.file, FileKey::Pack { .. }) || self.indexed >= self.frames {
            return Err(self.lower(invalid("native scanner index precedes admitted frame")));
        }
        let mut state = self.generation.lock().map_err(|e| self.lower(e))?;
        Generation::available(&state).map_err(|e| self.lower(e))?;
        state.recovery.indexed = state
            .recovery
            .indexed
            .checked_add(1)
            .filter(|n| *n <= state.recovery.max_extents)
            .ok_or_else(|| self.lower(invalid("native scanner index slots exhausted")))?;
        self.indexed += 1;
        Ok(())
    }

    fn before_repair(&mut self, bytes: u64) -> StorageResult<()> {
        let state = self.generation.lock().map_err(|e| self.lower(e))?;
        Generation::available(&state).map_err(|e| self.lower(e))?;
        let prefix = state
            .snapshot
            .prefixes
            .iter()
            .find(|p| p.key == self.file)
            .ok_or_else(|| self.lower(corrupt("native repair lost its committed obligation")))?;
        if self.repair.is_some() || bytes < prefix.bytes || bytes > self.length {
            return Err(self.lower(corrupt("native repair crosses committed prefix")));
        }
        self.repair = Some(bytes);
        Ok(())
    }

    fn finish(&mut self, actual: &File) -> StorageResult<()> {
        let mut state = self.generation.lock().map_err(|e| self.lower(e))?;
        Generation::available(&state).map_err(|e| self.lower(e))?;
        let expected = self
            .generation
            .native_file(self.file)
            .map_err(|e| self.lower(e))?;
        let metadata = actual.metadata()?;
        let original = expected.file().metadata()?;
        let source = state
            .recovery
            .sources
            .iter_mut()
            .find(|s| s.key == self.file)
            .ok_or_else(|| self.lower(corrupt("native scanner lost original admission")))?;
        let expected_bytes = self.repair.unwrap_or(self.length);
        if !metadata_matches(&metadata, &original)
            || metadata.dev() != source.device
            || metadata.ino() != source.inode
            || metadata.len() != expected_bytes
        {
            return Err(self.lower(corrupt("native scanner source changed during recovery")));
        }
        expected
            .validate()
            .map_err(|_| self.lower(corrupt("native scanner source custody changed")))?;
        source.recovered_bytes = expected_bytes;
        source.finished = true;
        self.finished = true;
        Ok(())
    }
}

impl Drop for Scanner {
    fn drop(&mut self) {
        if !self.finished
            && let Ok(mut state) = self.generation.state.lock()
        {
            state.poisoned = true;
        }
    }
}
