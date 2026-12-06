//! Explicit installation under original root and all native shard leases.

use shard_stream_core::{OwnedFileAccess, ShardId};
use shardlog::{ShardRecoveryGuard, StorageError};
use std::ffi::OsStr;

use super::*;

pub(crate) struct Opening {
    pub(crate) generation: Arc<Generation>,
    shards: Vec<(ShardId, ShardRecoveryGuard)>,
    pub(crate) owner: Arc<DirectoryOwnership>,
}

pub(crate) fn refuse_legacy(root: &Path) -> EngineResult<()> {
    match shardlog::refuse_unobserved_root(root) {
        Err(StorageError::InvalidInput(_)) => Err(invalid(
            "native generation requires its explicit validated opener",
        )),
        result => result.map_err(Into::into),
    }
}

impl Opening {
    pub(crate) fn prepare(
        config: &crate::EngineConfig,
        limits: NativeGenerationLimits,
        expected: Option<NativeGenerationId>,
        retention_enabled: bool,
    ) -> EngineResult<Self> {
        config.validate()?;
        limits.validate()?;
        if config.replication_factor != 1 || config.object_store_dir.is_some() {
            return Err(invalid(
                "native generation initially supports local RF1 storage only",
            ));
        }
        if retention_enabled && !cfg!(any(target_os = "linux", target_os = "android")) {
            return Err(invalid(
                "native retention requires atomic no-replace rename",
            ));
        }
        let shards = usize::try_from(config.shard_count)
            .map_err(|_| invalid("native generation shard count overflow"))?;
        if shards
            .checked_add(1)
            .is_none_or(|count| count > limits.max_files)
        {
            return Err(invalid(
                "native generation files do not cover its physical shards",
            ));
        }
        if retention_enabled {
            let wire = super::retention_wire::maximum_wire_len(limits.max_files, shards, 0, 0)
                .ok_or_else(|| invalid("native retention base snapshot size overflow"))?;
            if wire > limits.max_encoded_snapshot_bytes / 2
                || u64::try_from(wire).map_or(true, |size| size > limits.max_recovery_bytes)
            {
                return Err(invalid(
                    "native retention base snapshots exceed their limits",
                ));
            }
        }
        let owner = DirectoryOwnership::acquire(&config.data_dir)
            .map_err(|_| invalid("native generation root custody unavailable"))?;
        // A fresh profile writes its identity before creating native files.
        // Reopening NEVER initializes missing metadata or repairs native bytes.
        let initialized = if expected.is_none() {
            Some(Generation::initialize(
                &config.data_dir,
                Arc::clone(&owner),
                limits,
                config.shard_count,
                config.virtual_lane_count,
                retention_enabled,
            )?)
        } else {
            None
        };
        let directory = owner
            .root_handle()
            .map_err(|_| invalid("native generation root handle unavailable"))?;
        let shard_root = directory
            .open_directory(OsStr::new("shards"), initialized.is_some())
            .map_err(|_| corrupt("native generation shard root missing or changed"))?;
        if initialized.is_some() {
            shard_root
                .sync()
                .map_err(|_| corrupt("native generation shard-root sync failed"))?;
            directory
                .sync()
                .map_err(|_| corrupt("native generation root sync failed"))?;
        }
        let mut guards = Vec::new();
        guards
            .try_reserve_exact(shards)
            .map_err(|_| invalid("native generation shard guard allocation failed"))?;
        for shard in config.shard_ids() {
            let name = format!("shard-{shard}");
            let child = shard_root
                .open_directory(OsStr::new(&name), initialized.is_some())
                .map_err(|_| corrupt("native generation shard directory missing or changed"))?;
            let file = child
                .open_file(
                    OsStr::new(".shard-store.lock"),
                    if initialized.is_some() {
                        OwnedFileAccess::ReadWriteCreate
                    } else {
                        OwnedFileAccess::ReadWrite
                    },
                )
                .map_err(|_| corrupt("native generation shard lock missing or changed"))?;
            if initialized.is_some() {
                file.file().sync_all().map_err(StorageError::from)?;
                // This is a refusal marker for existing bounded directory
                // scanners, never a source identity or content authority.
                let marker = child
                    .open_file(
                        OsStr::new(".native-generation-required-v1"),
                        OwnedFileAccess::CreateNew,
                    )
                    .map_err(|_| corrupt("native generation refusal marker creation failed"))?;
                marker.file().sync_all().map_err(StorageError::from)?;
                child
                    .sync()
                    .map_err(|_| corrupt("native generation shard sync failed"))?;
                shard_root
                    .sync()
                    .map_err(|_| corrupt("native generation parent sync failed"))?;
            }
            let guard = ShardRecoveryGuard::try_acquire(
                file.file().try_clone().map_err(StorageError::from)?,
                child.path().to_path_buf(),
            )?;
            file.validate()
                .map_err(|_| corrupt("native generation shard lease changed"))?;
            guards.push((shard, guard));
        }
        let generation = match initialized {
            Some(generation) => generation,
            None => Generation::reopen(
                &config.data_dir,
                Arc::clone(&owner),
                limits,
                expected.ok_or_else(|| invalid("native generation expected identity absent"))?,
                config.shard_count,
                config.virtual_lane_count,
                retention_enabled,
            )?,
        };
        // This happens before ANY scanner can repair/truncate a partial tail,
        // synthesize empty packs or clean gc-pending entries.
        generation.validate_layout()?;
        generation.reconcile_retirement(config)?;
        Ok(Self {
            generation,
            shards: guards,
            owner,
        })
    }

    pub(crate) fn guard(&self, shard: ShardId) -> EngineResult<&ShardRecoveryGuard> {
        self.shards
            .iter()
            .find(|(id, _)| *id == shard)
            .map(|(_, guard)| guard)
            .ok_or_else(|| corrupt("native generation original shard lease absent"))
    }
}

impl Generation {
    fn validate_layout(&self) -> EngineResult<()> {
        let mut state = self.lock()?;
        Self::available(&state)?;
        let mut entries = 0usize;
        let maximum = (state.snapshot.shards as usize)
            .checked_mul(3)
            .and_then(|shards| self.limits.max_files.checked_add(shards))
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| invalid("native generation directory count overflow"))?;
        let mut visit = || -> EngineResult<()> {
            entries = entries
                .checked_add(1)
                .filter(|count| *count <= maximum)
                .ok_or_else(|| invalid("native generation directory entry allowance exhausted"))?;
            Ok(())
        };
        let result = (|| {
            for entry in std::fs::read_dir(&self.root).map_err(StorageError::from)? {
                visit()?;
                let name = entry.map_err(StorageError::from)?.file_name();
                if name != SNAPSHOT_NAME
                    && name != ".shard-stream.directory.lock"
                    && name != "coordinator.ssj"
                    && name != "shards"
                {
                    return Err(corrupt(
                        "native generation root contains an unrecorded entry",
                    ));
                }
                if name == "coordinator.ssj"
                    && state
                        .snapshot
                        .prefixes
                        .binary_search_by_key(&FileKey::Coordinator, |prefix| prefix.key)
                        .is_err()
                {
                    return Err(corrupt("native coordinator lacks its original file plan"));
                }
            }
            let root = self
                .directory
                .open_directory(OsStr::new("shards"), false)
                .map_err(|_| corrupt("native generation shard root changed"))?;
            for entry in std::fs::read_dir(root.path()).map_err(StorageError::from)? {
                visit()?;
                let name = entry.map_err(StorageError::from)?.file_name();
                let Some(name) = name.to_str() else {
                    return Err(corrupt("native generation shard name is not canonical"));
                };
                let id = name
                    .strip_prefix("shard-")
                    .and_then(|name| name.parse::<u32>().ok())
                    .filter(|id| *id < state.snapshot.shards)
                    .ok_or_else(|| corrupt("native generation unrecorded physical shard"))?;
                if name != format!("shard-{id}") {
                    return Err(corrupt("native generation shard name differs"));
                }
                let child = root
                    .open_directory(OsStr::new(name), false)
                    .map_err(|_| corrupt("native generation shard custody changed"))?;
                child
                    .open_file(
                        OsStr::new(".native-generation-required-v1"),
                        OwnedFileAccess::ReadOnly,
                    )
                    .map_err(|_| corrupt("native generation refusal marker missing or changed"))?;
                for entry in std::fs::read_dir(child.path()).map_err(StorageError::from)? {
                    visit()?;
                    let name = entry.map_err(StorageError::from)?.file_name();
                    if name == ".shard-store.lock" || name == ".native-generation-required-v1" {
                        continue;
                    }
                    let name = name
                        .to_str()
                        .ok_or_else(|| corrupt("native generation pack name is not canonical"))?;
                    let (live, pending) = name
                        .strip_suffix(".gc-pending")
                        .map_or((name, false), |live| (live, true));
                    let sequence = live
                        .strip_prefix("pack-")
                        .and_then(|live| live.strip_suffix(".sse"))
                        .and_then(|name| name.parse::<u64>().ok())
                        .ok_or_else(|| corrupt("native generation unknown native shard entry"))?;
                    let key = FileKey::Pack {
                        shard: id,
                        sequence,
                    };
                    if live != format!("pack-{sequence:020}.sse")
                        || (pending && !state.snapshot.pending_removal(key))
                        || state
                            .snapshot
                            .prefixes
                            .binary_search_by_key(&key, |prefix| prefix.key)
                            .is_err()
                    {
                        return Err(corrupt("native pack lacks its original file plan"));
                    }
                }
                child
                    .validate()
                    .map_err(|_| corrupt("native generation shard changed during census"))?;
            }
            self.directory
                .validate()
                .map_err(|_| corrupt("native generation root changed during census"))?;
            Ok(())
        })();
        if result.is_err() {
            state.poisoned = true;
        }
        result
    }
}
