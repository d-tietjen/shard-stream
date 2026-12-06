//! Actual bounded metadata publication and nonrepairing native prefix reads.

use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::os::unix::fs::MetadataExt;

use shard_stream_core::{DirectoryOwnershipError, OwnedFileAccess, OwnedFileHandle};
use shardlog::StorageError;

use super::*;

pub(super) fn custody(error: DirectoryOwnershipError) -> EngineError {
    match error {
        DirectoryOwnershipError::Io(error) => StorageError::Io(error).into(),
        _ => invalid("native generation directory custody changed"),
    }
}

fn io_error(error: io::Error) -> EngineError {
    StorageError::Io(error).into()
}

impl Generation {
    pub(super) fn initialize(
        root: &Path,
        owner: Arc<DirectoryOwnership>,
        limits: NativeGenerationLimits,
        shards: u32,
        lanes: u32,
        retention_enabled: bool,
    ) -> EngineResult<Arc<Self>> {
        limits.validate()?;
        owner.validate_directory(root).map_err(custody)?;
        // No legacy WAL, incomplete initializer or existing candidate is adopted.
        for entry in std::fs::read_dir(root).map_err(io_error)? {
            if entry.map_err(io_error)?.file_name() != ".shard-stream.directory.lock" {
                return Err(invalid(
                    "native generation initialization requires fresh storage",
                ));
            }
        }
        let root = std::fs::canonicalize(root).map_err(io_error)?;
        let mut identity = [0; 16];
        getrandom::fill(&mut identity)
            .map_err(|_| invalid("native generation entropy unavailable"))?;
        if identity == [0; 16] {
            return Err(invalid("native generation entropy returned a nil identity"));
        }
        let retention = if retention_enabled {
            let mut next_sequences = Vec::new();
            next_sequences
                .try_reserve_exact(shards as usize)
                .map_err(|_| invalid("native retention sequence table allocation failed"))?;
            next_sequences.resize(shards as usize, 0);
            Some(retention_wire::RetentionState {
                next_sequences,
                pending: None,
            })
        } else {
            None
        };
        let snapshot = Snapshot {
            generation: NativeGenerationId(identity),
            revision: 0,
            shards,
            lanes,
            prefixes: Vec::new(),
            retention,
        };
        let encoded = snapshot.encode(limits)?;
        let pending = tickets::pending_storage(limits)?;
        let directory = owner.root_handle().map_err(custody)?;
        let temporary = directory
            .open_file(OsStr::new(TEMPORARY_NAME), OwnedFileAccess::CreateNew)
            .map_err(custody)?;
        write_body(&temporary, &encoded)?;
        directory
            .publish_new_file(&temporary, OsStr::new(SNAPSHOT_NAME))
            .map_err(custody)?;
        // DirectoryOwnership can create ancestors; settle their actual entries
        // before exposing a successful initialized identity.
        for parent in root.ancestors() {
            File::open(parent)
                .and_then(|file| file.sync_all())
                .map_err(io_error)?;
        }
        Ok(Arc::new(Self {
            root,
            owner,
            directory,
            limits,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            retirement: Mutex::new(()),
            state: Mutex::new(State {
                snapshot,
                poisoned: false,
                pending,
                next_ticket: 1,
                recovery_bytes: 0,
                read_calls: 0,
                recovery: recovery::RecoveryPlan::new(limits)?,
            }),
        }))
    }

    pub(super) fn reopen(
        root: &Path,
        owner: Arc<DirectoryOwnership>,
        limits: NativeGenerationLimits,
        expected: NativeGenerationId,
        shards: u32,
        lanes: u32,
        retention_enabled: bool,
    ) -> EngineResult<Arc<Self>> {
        limits.validate()?;
        owner.validate_directory(root).map_err(custody)?;
        let directory = owner.root_handle().map_err(custody)?;
        match directory.open_file(OsStr::new(TEMPORARY_NAME), OwnedFileAccess::ReadOnly) {
            Err(DirectoryOwnershipError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
            Ok(_) => {
                return Err(corrupt(
                    "native generation has an unsettled metadata candidate",
                ));
            }
            Err(error) => return Err(custody(error)),
        }
        let file = directory
            .open_file(OsStr::new(SNAPSHOT_NAME), OwnedFileAccess::ReadOnly)
            .map_err(custody)?;
        let mut work = ReadWork::new(limits);
        let bytes = read_snapshot(&file, limits, &mut work)?;
        let snapshot = Snapshot::decode(&bytes, limits)?;
        if snapshot.generation != expected || snapshot.shards != shards || snapshot.lanes != lanes {
            return Err(corrupt(
                "native generation identity or physical mapping differs",
            ));
        }
        if snapshot.retention.is_some() != retention_enabled {
            return Err(invalid(
                "native generation retention opener differs from its stored profile",
            ));
        }
        if snapshot.retention.is_some()
            && ((0..shards).any(|shard| {
                retention_wire::RetentionState::latest_created(&snapshot, shard).is_none()
            }) || snapshot
                .prefixes
                .first()
                .is_none_or(|prefix| prefix.key != FileKey::Coordinator))
        {
            return Err(corrupt(
                "native retention generation initialization was incomplete",
            ));
        }
        let generation = Arc::new(Self {
            root: std::fs::canonicalize(root).map_err(io_error)?,
            owner,
            directory,
            limits,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            retirement: Mutex::new(()),
            state: Mutex::new(State {
                snapshot,
                poisoned: false,
                pending: tickets::pending_storage(limits)?,
                next_ticket: 1,
                recovery_bytes: work.bytes,
                read_calls: work.calls,
                recovery: recovery::RecoveryPlan::new(limits)?,
            }),
        });
        generation.validate_prefixes()?;
        Ok(generation)
    }

    pub(crate) fn identity(&self) -> EngineResult<NativeGenerationId> {
        let state = self.lock()?;
        Self::available(&state)?;
        Ok(state.snapshot.generation)
    }

    pub(super) fn lock(&self) -> EngineResult<std::sync::MutexGuard<'_, State>> {
        self.owner.validate_directory(&self.root).map_err(custody)?;
        self.state
            .lock()
            .map_err(|_| corrupt("native generation mutex poisoned"))
    }

    pub(super) fn available(state: &State) -> EngineResult<()> {
        if state.poisoned {
            return Err(corrupt(
                "native generation has an unsettled physical operation",
            ));
        }
        Ok(())
    }

    pub(super) fn publish(&self, state: &mut State, candidate: Snapshot) -> EngineResult<()> {
        Self::available(state)?;
        if candidate.generation != state.snapshot.generation
            || state.snapshot.revision.checked_add(1) != Some(candidate.revision)
        {
            return Err(corrupt("native generation snapshot transition differs"));
        }
        let encoded = candidate.encode(self.limits)?;
        self.owner.validate_directory(&self.root).map_err(custody)?;
        let old = self
            .directory
            .open_file(OsStr::new(SNAPSHOT_NAME), OwnedFileAccess::ReadOnly)
            .map_err(custody)?;
        // A distinct publication comparison, not a refreshed reopen allowance.
        // Construction guarantees every allowed old snapshot fits this byte cap.
        // Real partial/Interrupted reads still consume the finite actual call cap.
        let mut work = ReadWork::new(self.limits);
        let old_bytes = read_snapshot(&old, self.limits, &mut work)?;
        if Snapshot::decode(&old_bytes, self.limits)? != state.snapshot {
            state.poisoned = true;
            return Err(corrupt("native generation committed metadata changed"));
        }
        // Creating the candidate can itself have a possible effect. All later
        // failures retain the original error and sticky refusal, including a
        // completed rename followed by an unsuccessful directory sync.
        state.poisoned = true;
        let temporary = self
            .directory
            .open_file(OsStr::new(TEMPORARY_NAME), OwnedFileAccess::CreateNew)
            .map_err(custody)?;
        write_body(&temporary, &encoded)?;
        self.directory
            .replace_file(&temporary, &old)
            .map_err(custody)?;
        state.snapshot = candidate;
        state.poisoned = false;
        Ok(())
    }

    /// Persist the zero-prefix plan before native file creation is permitted.
    pub(super) fn plan_file(&self, key: FileKey) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        match state
            .snapshot
            .prefixes
            .binary_search_by_key(&key, |prefix| prefix.key)
        {
            Ok(_) => Ok(()),
            Err(position) => {
                if state.snapshot.prefixes.len() >= self.limits.max_files {
                    return Err(invalid(
                        "native generation retained-file capacity exhausted",
                    ));
                }
                let mut candidate = state.snapshot.copy_with_capacity(1, self.limits)?;
                if let FileKey::Pack { shard, sequence } = key
                    && let Some(retention) = &mut candidate.retention
                {
                    let next = retention
                        .next_sequences
                        .get_mut(shard as usize)
                        .ok_or_else(|| invalid("native retention pack has an unknown shard"))?;
                    if sequence != *next {
                        return Err(corrupt(
                            "native retention pack sequence would be reused or skipped",
                        ));
                    }
                    *next = next
                        .checked_add(1)
                        .ok_or_else(|| invalid("native retention pack sequence is exhausted"))?;
                }
                candidate.prefixes.insert(
                    position,
                    Prefix {
                        key,
                        planned: true,
                        bytes: 0,
                        digest: *blake3::hash(&[]).as_bytes(),
                    },
                );
                self.publish(&mut state, candidate)
            }
        }
    }

    /// Anchors a just-created empty pack after the original directory sync.
    /// This distinguishes a live empty active pack from a reservation whose
    /// creation outcome was never settled.
    pub(super) fn pack_created(&self, key: FileKey, actual: &File) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        if state.snapshot.retention.is_none() {
            return Ok(());
        }
        let position = state
            .snapshot
            .prefixes
            .binary_search_by_key(&key, |prefix| prefix.key)
            .map_err(|_| corrupt("native retention creation has no pack reservation"))?;
        let actual_meta = actual.metadata().map_err(io_error)?;
        let file = self.native_file(key)?;
        let named_meta = file.file().metadata().map_err(io_error)?;
        if !matches!(key, FileKey::Pack { .. })
            || !state.snapshot.prefixes[position].planned
            || actual_meta.len() != 0
            || actual_meta.nlink() != 1
            || named_meta.dev() != actual_meta.dev()
            || named_meta.ino() != actual_meta.ino()
        {
            state.poisoned = true;
            return Err(corrupt(
                "native retention created pack differs from its reservation",
            ));
        }
        file.validate().map_err(custody)?;
        let mut candidate = state.snapshot.copy_with_capacity(0, self.limits)?;
        candidate.prefixes[position].planned = false;
        self.publish(&mut state, candidate)
    }

    /// The native writer calls this only after its actual data sync settles.
    /// Both prefixes originate from that same retained writer's ordered chain.
    #[cfg(test)]
    pub(super) fn settle_prefix(&self, previous: Prefix, next: Prefix) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        let position = state
            .snapshot
            .prefixes
            .binary_search_by_key(&previous.key, |prefix| prefix.key)
            .map_err(|_| corrupt("native generation settlement lacks its durable file plan"))?;
        let current = state.snapshot.prefixes[position];
        if current == next {
            return Ok(());
        }
        if current != previous
            || next.key != previous.key
            || next.planned
            || next.bytes < previous.bytes
        {
            state.poisoned = true;
            return Err(corrupt("native generation prefix transition conflicts"));
        }
        let mut candidate = state.snapshot.copy_with_capacity(0, self.limits)?;
        candidate.prefixes[position] = next;
        self.publish(&mut state, candidate)
    }

    pub(super) fn validate_prefixes(&self) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        self.owner.validate_directory(&self.root).map_err(custody)?;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(self.limits.read_buffer_bytes)
            .map_err(|_| invalid("native generation hash buffer allocation failed"))?;
        buffer.resize(self.limits.read_buffer_bytes, 0);
        let mut work = ReadWork {
            limits: self.limits,
            bytes: state.recovery_bytes,
            calls: state.read_calls,
        };
        let result = (|| {
            for prefix in &state.snapshot.prefixes {
                if state.snapshot.pending_removal(prefix.key) {
                    continue;
                }
                let handle = match self.native_file(prefix.key) {
                    Ok(file) => file,
                    Err(EngineError::Storage(StorageError::Io(error)))
                        if prefix.planned
                            && error.kind() == io::ErrorKind::NotFound
                            && (state.snapshot.retention.is_none()
                                || matches!(prefix.key, FileKey::Pack { .. })) =>
                    {
                        // SSG2 may keep an unused reservation after a known
                        // pre-I/O refusal. Its shard already has a live anchor;
                        // the original sequence is completed only on rotation.
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                if state.snapshot.retention.is_some()
                    && prefix.planned
                    && matches!(prefix.key, FileKey::Pack { .. })
                {
                    return Err(corrupt("native retention pack creation was not settled"));
                }
                let metadata = handle.file().metadata().map_err(io_error)?;
                if !metadata.is_file() || metadata.nlink() != 1 || metadata.len() < prefix.bytes {
                    return Err(corrupt("native committed file prefix is truncated"));
                }
                let mut hasher = blake3::Hasher::new();
                let mut position = 0;
                while position < prefix.bytes {
                    let count = usize::try_from((prefix.bytes - position).min(buffer.len() as u64))
                        .map_err(|_| invalid("native generation hash read exceeds usize"))?;
                    work.read_exact_at(handle.file(), &mut buffer[..count], position)?;
                    hasher.update(&buffer[..count]);
                    position = position
                        .checked_add(count as u64)
                        .ok_or_else(|| invalid("native generation hash offset overflow"))?;
                }
                handle.validate().map_err(custody)?;
                if hasher.finalize().as_bytes() != &prefix.digest {
                    return Err(corrupt("native committed file prefix checksum mismatch"));
                }
            }
            Ok(())
        })();
        state.recovery_bytes = work.bytes;
        state.read_calls = work.calls;
        if result.is_err() {
            state.poisoned = true;
        }
        result
    }

    pub(super) fn native_file(&self, key: FileKey) -> EngineResult<OwnedFileHandle> {
        match key {
            FileKey::Coordinator => self
                .directory
                .open_file(OsStr::new("coordinator.ssj"), OwnedFileAccess::ReadOnly)
                .map_err(custody),
            FileKey::Pack { shard, sequence } => self
                .directory
                .open_directory(OsStr::new("shards"), false)
                .map_err(custody)?
                .open_directory(OsStr::new(&format!("shard-{shard}")), false)
                .map_err(custody)?
                .open_file(
                    OsStr::new(&format!("pack-{sequence:020}.sse")),
                    OwnedFileAccess::ReadOnly,
                )
                .map_err(custody),
        }
    }
}

fn write_body(handle: &OwnedFileHandle, bytes: &[u8]) -> EngineResult<()> {
    handle.validate().map_err(custody)?;
    let mut file = handle.file();
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(io_error)?;
    handle.validate().map_err(custody)
}

fn read_snapshot(
    handle: &OwnedFileHandle,
    limits: NativeGenerationLimits,
    work: &mut ReadWork,
) -> EngineResult<Vec<u8>> {
    let metadata = handle.file().metadata().map_err(io_error)?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(corrupt("native generation metadata is not single-linked"));
    }
    let length = usize::try_from(metadata.len())
        .map_err(|_| corrupt("native generation metadata length exceeds usize"))?;
    if length > limits.max_encoded_snapshot_bytes / 2 {
        return Err(corrupt("native generation metadata exceeds its byte limit"));
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| invalid("native generation metadata read allocation failed"))?;
    bytes.resize(length, 0);
    work.read_exact_at(handle.file(), &mut bytes, 0)?;
    handle.validate().map_err(custody)?;
    Ok(bytes)
}

pub(super) struct ReadWork {
    pub(super) limits: NativeGenerationLimits,
    pub(super) bytes: u64,
    pub(super) calls: usize,
}

impl ReadWork {
    pub(super) fn new(limits: NativeGenerationLimits) -> Self {
        Self {
            limits,
            bytes: 0,
            calls: 0,
        }
    }

    pub(super) fn read_exact_at(
        &mut self,
        file: &File,
        bytes: &mut [u8],
        offset: u64,
    ) -> EngineResult<()> {
        self.read_exact_using(bytes, offset, |buffer, position| {
            file.read_at(buffer, position)
        })
    }

    pub(super) fn read_exact_using(
        &mut self,
        mut bytes: &mut [u8],
        mut offset: u64,
        mut read: impl FnMut(&mut [u8], u64) -> io::Result<usize>,
    ) -> EngineResult<()> {
        while !bytes.is_empty() {
            let next_call = self
                .calls
                .checked_add(1)
                .ok_or_else(|| invalid("native generation read-call count overflow"))?;
            let requested = u64::try_from(bytes.len())
                .map_err(|_| invalid("native generation read exceeds u64"))?;
            if next_call > self.limits.max_read_calls
                || self
                    .bytes
                    .checked_add(requested)
                    .is_none_or(|n| n > self.limits.max_recovery_bytes)
            {
                return Err(invalid("native generation read capacity exhausted"));
            }
            self.calls = next_call;
            match read(bytes, offset) {
                Ok(0) => return Err(corrupt("native source ended during generation prefix read")),
                Ok(count) => {
                    self.bytes = self
                        .bytes
                        .checked_add(count as u64)
                        .ok_or_else(|| invalid("native generation read-byte count overflow"))?;
                    offset = offset
                        .checked_add(count as u64)
                        .ok_or_else(|| invalid("native generation read offset overflow"))?;
                    bytes = &mut bytes[count..];
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(io_error(error)),
            }
        }
        Ok(())
    }
}
