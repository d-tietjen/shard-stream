//! Original native pack writer obligations carried through physical sync.

use super::*;
use crate::{NativeNamespaceProbe, NativePrefixFile};

pub(super) fn file_key(shard: ShardId, sequence: u64) -> NativePrefixFile {
    NativePrefixFile::Pack {
        shard: shard.get(),
        sequence,
    }
}

/// A recognizable engine profile must not enter an unobserved legacy repair.
/// This filename is a refusal signal only; it grants no generation authority.
pub(crate) fn check_open(
    directory: &Path,
    observed: bool,
    admit: impl FnMut(NativeNamespaceProbe<'_>) -> StorageResult<()>,
) -> StorageResult<()> {
    if !observed {
        check_legacy_namespace(directory, || Ok(()), admit)?;
    }
    Ok(())
}

pub(super) fn check_open_until(
    directory: &Path,
    expiry: Instant,
    admit: impl FnMut(NativeNamespaceProbe<'_>) -> StorageResult<()>,
) -> StorageResult<()> {
    check_legacy_namespace(directory, || recovery_gc_clock(expiry), admit)
}

fn check_legacy_namespace(
    directory: &Path,
    mut check: impl FnMut() -> StorageResult<()>,
    mut admit: impl FnMut(NativeNamespaceProbe<'_>) -> StorageResult<()>,
) -> StorageResult<()> {
    crate::prefix::refuse_marker(
        &directory.join(".native-generation-required-v1"),
        &mut check,
        &mut admit,
    )?;
    if let Some(root) = directory.parent().and_then(Path::parent) {
        crate::prefix::refuse_unobserved_root_admitted(root, &mut check, &mut admit)?;
    }
    Ok(())
}

impl ShardStore {
    /// Returns physical pack sequences and the active sequence for an observed
    /// store held by its original worker. The index scan is admitted first.
    pub fn native_retention_inventory(
        &self,
        max_packs: usize,
        max_index_slots: usize,
    ) -> StorageResult<(u64, Vec<u64>)> {
        if self.prefix_observer.is_none() {
            return Err(StorageError::InvalidInput(
                "native retention requires an observed store".into(),
            ));
        }
        let exceeds_bound = || {
            StorageError::LimitExceeded("native retention store index exceeds its admission".into())
        };
        let slots = self
            .by_batch
            .capacity()
            .checked_add(self.index.capacity())
            .ok_or_else(exceeds_bound)?;
        if self.pack_paths.len() > max_packs || slots > max_index_slots {
            return Err(exceeds_bound());
        }
        let slots = self.index.values().try_fold(slots, |total, entries| {
            total
                .checked_add(entries.capacity())
                .ok_or_else(exceeds_bound)
        })?;
        if slots > max_index_slots || self.plan_epoch.checked_add(max_packs as u64).is_none() {
            return Err(exceeds_bound());
        }
        let mut sequences = Vec::new();
        sequences
            .try_reserve_exact(self.pack_paths.len())
            .map_err(|_| exceeds_bound())?;
        sequences.extend(self.pack_paths.keys().copied());
        Ok((self.active.sequence, sequences))
    }

    /// Confirms that this pack's physical frame count matches both native
    /// indexes while the composing worker still owns the same store.
    pub fn validate_native_retirement_indexes(
        &self,
        sequence: u64,
        frames: usize,
    ) -> StorageResult<()> {
        let by_batch = self
            .by_batch
            .values()
            .filter(|location| location.pack_sequence == sequence)
            .count();
        let by_partition = self
            .index
            .values()
            .flatten()
            .filter(|location| location.pack_sequence == sequence)
            .count();
        if self.prefix_observer.is_none()
            || !self.pack_paths.contains_key(&sequence)
            || frames == 0
            || by_batch != frames
            || by_partition != frames
        {
            return Err(StorageError::InvalidInput(
                "native retirement index differs from physical pack".into(),
            ));
        }
        Ok(())
    }

    /// Closes the prepared nonempty active pack by installing a newer observed
    /// active file through the ordinary rotation and prefix settlement path.
    pub fn rotate_native_retention(&mut self, active: u64) -> StorageResult<()> {
        if self.prefix_observer.is_none()
            || self.active.sequence != active
            || self.active.bytes == 0
        {
            return Err(StorageError::InvalidInput(
                "native retirement active pack changed".into(),
            ));
        }
        self.rotate()
    }

    /// Releases exact native index entries after the composing owner settles
    /// the retired sealed file's rename. This makes no filesystem change.
    pub fn retire_native_pack_index(&mut self, sequence: u64, frames: usize) -> StorageResult<()> {
        if sequence >= self.active.sequence {
            return Err(StorageError::InvalidInput(
                "native retirement cannot remove the active pack".into(),
            ));
        }
        self.validate_native_retirement_indexes(sequence, frames)?;
        let next = self
            .plan_epoch
            .checked_add(1)
            .ok_or_else(|| StorageError::LimitExceeded("fetch plan epoch exhausted".into()))?;
        self.pack_paths.remove(&sequence);
        self.by_batch
            .retain(|_, location| location.pack_sequence != sequence);
        self.index.retain(|_, locations| {
            locations.retain(|location| location.pack_sequence != sequence);
            !locations.is_empty()
        });
        self.plan_epoch = next;
        Ok(())
    }

    /// Continues the SAME prevalidated native lease with an original observer.
    /// The composing engine must validate its complete file obligations before
    /// calling this repair-capable storage operation; this callback is neutral.
    #[cfg(unix)]
    pub fn open_under_census_with_prefix(
        config: ShardStoreConfig,
        guard: &ShardRecoveryGuard,
        observer: Arc<dyn NativePrefixObserver>,
    ) -> StorageResult<Self> {
        guard.validate(&config.directory)?;
        Self::open_inner(
            config,
            Some(guard.file.try_clone()?),
            Some(observer),
            |_| Ok(()),
        )
    }

    /// Moves the original prepaid obligations into the actual sync request.
    /// Dropping an entered unsettled ticket retains the observer's refusal.
    pub fn take_prefix_tickets(&mut self) -> Vec<Box<dyn NativePrefixTicket>> {
        std::mem::take(&mut self.pending_prefixes)
    }

    pub(super) fn settle_prefixes(&mut self) -> StorageResult<()> {
        for ticket in &mut self.pending_prefixes {
            ticket.settle_after_sync()?;
        }
        self.pending_prefixes.clear();
        Ok(())
    }

    pub(super) fn fail_prefixes(&self) {
        if let Some(observer) = &self.prefix_observer {
            observer.failed();
        }
    }

    pub(super) fn refuse_prefix_retirement(&self) -> StorageResult<()> {
        if self.prefix_observer.is_some() {
            return Err(StorageError::InvalidInput(
                "native generation retention is not installed".into(),
            ));
        }
        Ok(())
    }

    fn reserve_pending_prefixes(&mut self, count: usize) -> StorageResult<()> {
        self.pending_prefixes.try_reserve(count).map_err(|_| {
            StorageError::LimitExceeded("native prefix ticket vector allocation failed".into())
        })
    }

    pub(super) fn reserve_prefix_encoded(
        &mut self,
        frame: usize,
    ) -> StorageResult<Option<NativePrefixWrite>> {
        let Some(observer) = self.prefix_observer.as_ref().map(Arc::clone) else {
            return Ok(None);
        };
        self.reserve_pending_prefixes(1)?;
        let length = u64::try_from(frame)
            .map_err(|_| StorageError::LimitExceeded("native frame exceeds u64".into()))?;
        let sequence = if self.active.bytes > 0
            && self
                .active
                .bytes
                .checked_add(length)
                .is_none_or(|next| next > self.config.target_pack_bytes)
        {
            self.active
                .sequence
                .checked_add(1)
                .ok_or_else(|| StorageError::LimitExceeded("pack sequence exhausted".into()))?
        } else {
            self.active.sequence
        };
        let file = file_key(self.config.shard_id, sequence);
        observer.before_create(file)?;
        NativePrefixWrite::reserve(&observer, file, length).map(Some)
    }

    pub(super) fn reserve_prefix_group(
        &mut self,
        prepared: &[&PreparedExtent],
    ) -> StorageResult<Vec<Option<NativePrefixWrite>>> {
        let mut writes = Vec::new();
        let Some(observer) = self.prefix_observer.as_ref().map(Arc::clone) else {
            return Ok(writes);
        };
        writes.try_reserve_exact(prepared.len()).map_err(|_| {
            StorageError::LimitExceeded("native group prefix allocation failed".into())
        })?;
        self.reserve_pending_prefixes(prepared.len())?;
        let mut sequence = self.active.sequence;
        let mut bytes = self.active.bytes;
        for extent in prepared {
            let length = u64::try_from(extent.encoded.frame_len)
                .map_err(|_| StorageError::LimitExceeded("native frame exceeds u64".into()))?;
            if bytes > 0
                && bytes
                    .checked_add(length)
                    .is_none_or(|next| next > self.config.target_pack_bytes)
            {
                sequence = sequence
                    .checked_add(1)
                    .ok_or_else(|| StorageError::LimitExceeded("pack sequence exhausted".into()))?;
                bytes = 0;
            }
            bytes = bytes
                .checked_add(length)
                .ok_or_else(|| StorageError::LimitExceeded("pack length overflow".into()))?;
            let file = file_key(self.config.shard_id, sequence);
            observer.before_create(file)?;
            writes.push(Some(NativePrefixWrite::reserve(&observer, file, length)?));
        }
        Ok(writes)
    }
}
