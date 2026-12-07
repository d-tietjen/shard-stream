//! Private provenance from the actual durable coordinator checkpoint producer.

use super::*;
use crate::generation::Generation;
use shardlog::NativePrefixDigest;

/// Exact canonical SSJ3 values; these plain facts grant no physical permission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CheckpointFacts {
    pub(crate) partition: TopicPartition,
    pub(crate) log_start: LogicalOffset,
    pub(crate) next_batch_id: BatchId,
    pub(crate) next_offset: LogicalOffset,
    pub(crate) next_placement_sequence: PlacementSequence,
}

impl CheckpointFacts {
    pub(super) fn event(self) -> JournalEvent {
        JournalEvent::TruncateCheckpoint {
            topic_partition: self.partition,
            log_start: self.log_start,
            next_batch_id: self.next_batch_id,
            next_offset: self.next_offset,
            next_placement_sequence: self.next_placement_sequence,
        }
    }
}

/// A real completed or validated-replayed checkpoint, not a deletion permit.
/// Only this module's closed writer/replay constructors can bind its owner.
#[derive(Debug)]
pub(crate) struct Checkpoint {
    facts: CheckpointFacts,
    generation: Arc<Generation>,
    prefix: NativePrefixDigest,
    replayed: bool,
}

impl Checkpoint {
    pub(super) fn committed(
        facts: CheckpointFacts,
        generation: Arc<Generation>,
        prefix: NativePrefixDigest,
        replayed: bool,
    ) -> EngineResult<Self> {
        generation.verify_control_prefix(prefix)?;
        Ok(Self {
            facts,
            generation,
            prefix,
            replayed,
        })
    }

    /// Retain the same immutable producer evidence and its original custody.
    /// This internal sharing never grants namespace mutation or a new I/O result.
    pub(crate) fn retain(&self) -> Self {
        Self {
            facts: self.facts,
            generation: Arc::clone(&self.generation),
            prefix: self.prefix,
            replayed: self.replayed,
        }
    }

    pub(crate) fn validate_owner(&self, generation: &Arc<Generation>) -> EngineResult<()> {
        if !Arc::ptr_eq(generation, &self.generation) {
            return Err(EngineError::InvalidConfig(
                "checkpoint belongs to another native owner".into(),
            ));
        }
        generation.identity().map(|_| ())
    }

    pub(crate) fn facts(&self) -> CheckpointFacts {
        self.facts
    }

    #[cfg(test)]
    pub(crate) fn prefix(&self) -> NativePrefixDigest {
        self.prefix
    }

    #[cfg(test)]
    pub(crate) fn replayed(&self) -> bool {
        self.replayed
    }
}

/// Failure retains the real original owner, and does not pretend a journal
/// invocation which lost completion is an uncommitted/no-effect operation.
#[derive(Debug)]
pub(crate) struct CheckpointFailure {
    pub(crate) cause: EngineError,
    pub(crate) may_have_committed: bool,
    _owner: Arc<Generation>,
}
impl CheckpointFailure {
    pub(super) fn new(
        cause: EngineError,
        may_have_committed: bool,
        owner: Arc<Generation>,
    ) -> Self {
        Self {
            cause,
            may_have_committed,
            _owner: owner,
        }
    }
    pub(super) fn into_error(self) -> EngineError {
        if self.may_have_committed {
            EngineError::CorruptState(format!(
                "native checkpoint may already be durable: {}",
                self.cause
            ))
        } else {
            self.cause
        }
    }
}

/// Bind only actual parsed checkpoint facts after real native prefix validation,
/// native replay and recovered-tail settlement, before coordinator startup.
pub(crate) fn bind_replayed(
    states: &mut HashMap<TopicPartition, PartitionState>,
    generation: &Arc<Generation>,
) -> EngineResult<()> {
    // Fresh generations may have an empty planned coordinator. Only real
    // replayed checkpoints require a settled coordinator prefix.
    let mut observed_prefix = None;
    for state in states.values_mut() {
        if let Some(facts) = state.replayed_checkpoint.take() {
            let prefix = if let Some(prefix) = observed_prefix {
                prefix
            } else {
                let actual = generation.control_prefix()?;
                observed_prefix = Some(actual);
                actual
            };
            state.checkpoint = Some(Checkpoint::committed(
                facts,
                Arc::clone(generation),
                prefix,
                true,
            )?);
        }
    }
    Ok(())
}
