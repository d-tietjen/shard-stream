//! Read-only joins on this actual installed owner; no obligation release or GC.

use super::*;
use shardlog::NativePrefixDigest;

impl Generation {
    pub(crate) fn control_prefix(&self) -> EngineResult<NativePrefixDigest> {
        let state = self.lock()?;
        Self::available(&state)?;
        let prefix = state
            .snapshot
            .prefixes
            .iter()
            .find(|prefix| prefix.key == FileKey::Coordinator)
            .ok_or_else(|| corrupt("native checkpoint lacks its coordinator obligation"))?;
        if prefix.planned {
            return Err(corrupt("native checkpoint coordinator is not settled"));
        }
        Ok(NativePrefixDigest {
            bytes: prefix.bytes,
            digest: prefix.digest,
        })
    }

    pub(crate) fn verify_control_prefix(&self, observed: NativePrefixDigest) -> EngineResult<()> {
        if self.control_prefix()? != observed {
            return Err(corrupt(
                "actual checkpoint completion differs from settled control prefix",
            ));
        }
        Ok(())
    }

    pub(crate) fn refuse_unknown_checkpoint(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.poisoned = true;
        }
    }

    #[cfg(test)]
    pub(crate) fn pending_shard_for_test(&self, shard: u32) -> EngineResult<(usize, usize)> {
        let state = self.lock()?;
        Self::available(&state)?;
        Ok(state
            .pending
            .iter()
            .filter(|pending| pending.entered_for_shard(shard))
            .fold((0, 0), |(entered, covered), pending| {
                (
                    entered + 1,
                    covered + usize::from(pending.covered_for_test()),
                )
            }))
    }

    /// Covered but still physically owned tickets also prevent this join.
    pub(crate) fn joined_shard(&self, shard: shard_stream_core::ShardId) -> EngineResult<()> {
        let state = self.lock()?;
        Self::available(&state)?;
        if state
            .pending
            .iter()
            .any(|pending| pending.entered_for_shard(shard.get()))
        {
            return Err(invalid(
                "native retirement still owns an entered shard ticket",
            ));
        }
        Ok(())
    }
}
