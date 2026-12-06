//! Prepaid original writer reservations retained through physical synchronization.

use std::fs::File;
use std::os::unix::fs::MetadataExt;

use shardlog::{
    NativePrefixDigest, NativePrefixFile, NativePrefixObserver, NativePrefixReservation,
    NativePrefixStart, NativePrefixTicket, NativePrefixTransition, StorageError, StorageResult,
};

use super::*;

#[derive(Debug)]
pub(super) struct Pending {
    id: u64,
    file: FileKey,
    entered: bool,
    transition: Option<NativePrefixTransition>,
    covered: bool,
}

impl Pending {
    #[cfg(test)]
    pub(super) fn covered_for_test(&self) -> bool {
        self.covered
    }

    pub(super) fn entered_for_shard(&self, shard: u32) -> bool {
        self.entered && matches!(self.file, FileKey::Pack { shard: actual, .. } if actual == shard)
    }
}

pub(super) fn pending_storage(limits: NativeGenerationLimits) -> EngineResult<Vec<Pending>> {
    let mut pending = Vec::new();
    pending
        .try_reserve_exact(limits.max_pending_tickets)
        .map_err(|_| invalid("native generation ticket storage allocation failed"))?;
    Ok(pending)
}

pub(super) fn key(file: NativePrefixFile) -> FileKey {
    match file {
        NativePrefixFile::Coordinator => FileKey::Coordinator,
        NativePrefixFile::Pack { shard, sequence } => FileKey::Pack { shard, sequence },
    }
}

fn digest(prefix: Prefix) -> NativePrefixDigest {
    NativePrefixDigest {
        bytes: prefix.bytes,
        digest: prefix.digest,
    }
}

pub(super) fn lower(error: EngineError, root: &Path) -> StorageError {
    match error {
        EngineError::Storage(error) => error,
        EngineError::InvalidConfig(reason) => StorageError::InvalidInput(reason),
        error => StorageError::Corrupt {
            path: root.join(SNAPSHOT_NAME).display().to_string(),
            offset: 0,
            reason: error.to_string(),
        },
    }
}

#[derive(Debug)]
struct Observer(Arc<Generation>);

#[derive(Debug)]
struct Reservation {
    generation: Arc<Generation>,
    id: u64,
}

impl Generation {
    pub(crate) fn observer(self: &Arc<Self>) -> Arc<dyn NativePrefixObserver> {
        Arc::new(Observer(Arc::clone(self)))
    }

    fn reserve_ticket(self: &Arc<Self>, file: FileKey) -> EngineResult<Box<Reservation>> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        if state.pending.len() >= self.limits.max_pending_tickets {
            return Err(invalid(
                "native generation pending ticket capacity exhausted",
            ));
        }
        if state
            .snapshot
            .prefixes
            .binary_search_by_key(&file, |prefix| prefix.key)
            .is_err()
        {
            return Err(corrupt("native writer has no durable file plan"));
        }
        let id = state.next_ticket;
        state.next_ticket = id
            .checked_add(1)
            .ok_or_else(|| invalid("native generation ticket identity exhausted"))?;
        state.pending.push(Pending {
            id,
            file,
            entered: false,
            transition: None,
            covered: false,
        });
        Ok(Box::new(Reservation {
            generation: Arc::clone(self),
            id,
        }))
    }

    fn writer_start(&self, file: FileKey, actual: &File) -> EngineResult<NativePrefixStart> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        if state
            .pending
            .iter()
            .any(|pending| pending.file == file && pending.entered)
        {
            return Err(invalid("native file already has a pending writer chain"));
        }
        let index = state
            .snapshot
            .prefixes
            .binary_search_by_key(&file, |prefix| prefix.key)
            .map_err(|_| corrupt("native writer lacks its durable pre-creation plan"))?;
        let committed = state.snapshot.prefixes[index];
        let expected = self.native_file(file)?;
        let native = actual.metadata().map_err(StorageError::from)?;
        let retained = expected.file().metadata().map_err(StorageError::from)?;
        if !native.is_file()
            || native.nlink() != 1
            || native.dev() != retained.dev()
            || native.ino() != retained.ino()
            || native.len() < committed.bytes
        {
            return Err(corrupt("native writer is not the retained original file"));
        }
        self.validate_recovered_writer(&state, file, &native)?;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(self.limits.read_buffer_bytes)
            .map_err(|_| invalid("native generation writer hash buffer allocation failed"))?;
        buffer.resize(self.limits.read_buffer_bytes, 0);
        let mut work = storage::ReadWork {
            limits: self.limits,
            bytes: state.recovery_bytes,
            calls: state.read_calls,
        };
        let mut hasher = blake3::Hasher::new();
        let result = (|| {
            let mut position = 0u64;
            while position < native.len() {
                let boundary = if position < committed.bytes {
                    committed.bytes
                } else {
                    native.len()
                };
                let length = usize::try_from((boundary - position).min(buffer.len() as u64))
                    .map_err(|_| invalid("native writer hash read exceeds usize"))?;
                work.read_exact_at(actual, &mut buffer[..length], position)?;
                hasher.update(&buffer[..length]);
                position = position
                    .checked_add(length as u64)
                    .ok_or_else(|| invalid("native writer hash position overflow"))?;
                if position == committed.bytes && hasher.finalize().as_bytes() != &committed.digest
                {
                    return Err(corrupt("native writer original committed prefix differs"));
                }
            }
            expected
                .validate()
                .map_err(|_| corrupt("native writer source custody changed"))?;
            Ok(())
        })();
        state.recovery_bytes = work.bytes;
        state.read_calls = work.calls;
        if let Err(error) = result {
            state.poisoned = true;
            return Err(error);
        }
        Ok(NativePrefixStart {
            hasher,
            current_bytes: native.len(),
            committed: digest(committed),
        })
    }
}

impl NativePrefixObserver for Observer {
    fn before_create(&self, file: NativePrefixFile) -> StorageResult<()> {
        self.0
            .plan_file(key(file))
            .map_err(|error| lower(error, &self.0.root))
    }

    fn after_pack_create(&self, file: NativePrefixFile, actual: &File) -> StorageResult<()> {
        let result = self.0.pack_created(key(file), actual);
        if result.is_err() {
            self.failed();
        }
        result.map_err(|error| lower(error, &self.0.root))
    }

    fn open_recovery(
        &self,
        file: NativePrefixFile,
        actual: &File,
    ) -> StorageResult<Box<dyn shardlog::NativePrefixRecovery>> {
        let result = self.0.start_recovery(key(file), actual);
        if result.is_err() {
            self.failed();
        }
        result.map_err(|error| lower(error, &self.0.root))
    }

    fn before_recovery_sort(&self, entries: usize) -> StorageResult<()> {
        let result = self.0.before_recovery_sort(entries);
        if result.is_err() {
            self.failed();
        }
        result.map_err(|error| lower(error, &self.0.root))
    }

    fn open_writer(
        &self,
        file: NativePrefixFile,
        actual: &File,
    ) -> StorageResult<NativePrefixStart> {
        self.0
            .writer_start(key(file), actual)
            .map_err(|error| lower(error, &self.0.root))
    }

    fn reserve(&self, file: NativePrefixFile) -> StorageResult<Box<dyn NativePrefixReservation>> {
        self.0
            .reserve_ticket(key(file))
            .map(|reservation| reservation as Box<dyn NativePrefixReservation>)
            .map_err(|error| lower(error, &self.0.root))
    }

    fn failed(&self) {
        if let Ok(mut state) = self.0.state.lock() {
            state.poisoned = true;
        }
    }
}

impl NativePrefixReservation for Reservation {
    fn enter(&mut self) -> StorageResult<()> {
        let mut state = self
            .generation
            .lock()
            .map_err(|error| lower(error, &self.generation.root))?;
        Generation::available(&state).map_err(|error| lower(error, &self.generation.root))?;
        let pending = state
            .pending
            .iter_mut()
            .find(|pending| pending.id == self.id)
            .ok_or_else(|| {
                StorageError::InvalidInput("native generation reservation disappeared".into())
            })?;
        if pending.entered {
            return Err(StorageError::InvalidInput(
                "native generation reservation entered twice".into(),
            ));
        }
        pending.entered = true;
        Ok(())
    }

    fn stage(
        self: Box<Self>,
        transition: NativePrefixTransition,
    ) -> StorageResult<Box<dyn NativePrefixTicket>> {
        {
            let mut state = self
                .generation
                .lock()
                .map_err(|error| lower(error, &self.generation.root))?;
            Generation::available(&state).map_err(|error| lower(error, &self.generation.root))?;
            let index = state
                .pending
                .iter()
                .position(|pending| pending.id == self.id)
                .ok_or_else(|| {
                    StorageError::InvalidInput("native generation reservation disappeared".into())
                })?;
            let file = state.pending[index].file;
            let original = state
                .snapshot
                .prefixes
                .iter()
                .find(|prefix| prefix.key == file)
                .copied()
                .ok_or_else(|| StorageError::InvalidInput("native file plan disappeared".into()))?;
            let previous = state
                .pending
                .iter()
                .filter(|pending| pending.file == file && pending.id < self.id && !pending.covered)
                .filter_map(|pending| {
                    pending
                        .transition
                        .map(|transition| (pending.id, transition.next()))
                })
                .max_by_key(|(id, _)| *id)
                .map_or_else(|| digest(original), |(_, prefix)| prefix);
            if !state.pending[index].entered
                || state.pending[index].transition.is_some()
                || key(transition.file()) != file
                || transition.previous() != previous
                || transition.next().bytes < previous.bytes
            {
                state.poisoned = true;
                return Err(StorageError::InvalidInput(
                    "native generation writer chain conflicts".into(),
                ));
            }
            state.pending[index].transition = Some(transition);
        }
        Ok(self)
    }
}

impl NativePrefixTicket for Reservation {
    fn settle_after_sync(&mut self) -> StorageResult<()> {
        let mut state = self
            .generation
            .lock()
            .map_err(|error| lower(error, &self.generation.root))?;
        Generation::available(&state).map_err(|error| lower(error, &self.generation.root))?;
        let current = state
            .pending
            .iter()
            .find(|pending| pending.id == self.id)
            .ok_or_else(|| StorageError::InvalidInput("native sync ticket disappeared".into()))?;
        if current.covered {
            return Ok(());
        }
        let file = current.file;
        let target = current.transition.ok_or_else(|| {
            StorageError::InvalidInput("native sync preceded complete write".into())
        })?;
        let index = state
            .snapshot
            .prefixes
            .binary_search_by_key(&file, |prefix| prefix.key)
            .map_err(|_| StorageError::InvalidInput("native sync file plan disappeared".into()))?;
        let mut previous = digest(state.snapshot.prefixes[index]);
        let mut last_id = 0;
        // At most max_pending_tickets iterations; no post-I/O scratch allocation.
        // Each bounded scan finds the next same-file transition in write order.
        loop {
            let next = state
                .pending
                .iter()
                .filter(|pending| {
                    pending.file == file
                        && pending.id > last_id
                        && pending.id <= self.id
                        && !pending.covered
                })
                .min_by_key(|pending| pending.id);
            let Some(next) = next else {
                break;
            };
            let transition = next.transition.ok_or_else(|| {
                StorageError::InvalidInput("native sync has an unresolved predecessor".into())
            })?;
            if transition.previous() != previous {
                state.poisoned = true;
                return Err(StorageError::InvalidInput(
                    "native sync prefix chain regressed".into(),
                ));
            }
            previous = transition.next();
            last_id = next.id;
        }
        if previous != target.next() {
            state.poisoned = true;
            return Err(StorageError::InvalidInput(
                "native sync target is not its complete prefix chain".into(),
            ));
        }
        let mut candidate = state
            .snapshot
            .copy_with_capacity(0, self.generation.limits)
            .map_err(|error| lower(error, &self.generation.root))?;
        candidate.prefixes[index] = Prefix {
            key: file,
            planned: false,
            bytes: previous.bytes,
            digest: previous.digest,
        };
        self.generation
            .publish(&mut state, candidate)
            .map_err(|error| lower(error, &self.generation.root))?;
        for pending in &mut state.pending {
            if pending.file == file && pending.id <= self.id {
                pending.covered = true;
            }
        }
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut state) = self.generation.state.lock()
            && let Some(index) = state
                .pending
                .iter()
                .position(|pending| pending.id == self.id)
        {
            let pending = state.pending.swap_remove(index);
            if pending.entered && !pending.covered {
                state.poisoned = true;
            }
        }
    }
}
