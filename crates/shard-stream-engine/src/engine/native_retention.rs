//! Observed native generation retention through the original RF1 engine path.

use crate::{
    NativeGenerationId, NativeGenerationLimits, NativeRetentionConfig, NativeRetentionLimits,
    generation::{Generation, Opening, ShardPlanInput},
    worker::RetirementWorker,
};

use super::*;

/// Original failure after a native retention checkpoint entered.
/// This is carried by the existing storage I/O error and can be downcast
/// through its inner error without changing the public EngineError enum.
#[derive(Debug)]
pub struct NativeRetentionFailure {
    /// Partition boundary requested from the original coordinator.
    pub log_start: LogicalOffset,
    /// Whether the coordinator confirmed the checkpoint. A false value means
    /// the outcome was unknown, and retry requires reopening the same owner.
    pub checkpoint_committed: bool,
    cause: EngineError,
}

impl NativeRetentionFailure {
    /// Returns the first original physical or coordinator error.
    pub fn cause(&self) -> &EngineError {
        &self.cause
    }

    fn finish(mut prepared: Box<Self>, committed: bool, cause: EngineError) -> EngineError {
        prepared.checkpoint_committed = committed;
        prepared.cause = cause;
        let original: Box<dyn std::error::Error + Send + Sync> = prepared;
        shardlog::StorageError::Io(std::io::Error::other(original)).into()
    }
}

impl std::fmt::Display for NativeRetentionFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let phase = if self.checkpoint_committed {
            "committed"
        } else {
            "outcome unknown"
        };
        write!(
            formatter,
            "native retention at offset {}, checkpoint {phase}, {}",
            self.log_start, self.cause
        )
    }
}

impl std::error::Error for NativeRetentionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

impl StreamEngine {
    /// Starts a fresh local RF1 generation with explicit native retention.
    /// The supplied sink resumes only when the composing caller requests it.
    pub fn initialize_native_generation_with_retention(
        config: EngineConfig,
        generation: NativeGenerationLimits,
        retention: NativeRetentionConfig,
    ) -> EngineResult<Self> {
        Self::open_native_retention(config, generation, retention, None)
    }

    /// Reopens the exact retained generation after validating original WAL and
    /// completing any recorded authorized removal. A missing retained pack or
    /// unsettled metadata publication refuses before normal native repair.
    pub fn reopen_native_generation_with_retention(
        config: EngineConfig,
        generation: NativeGenerationLimits,
        retention: NativeRetentionConfig,
        expected: NativeGenerationId,
    ) -> EngineResult<Self> {
        Self::open_native_retention(config, generation, retention, Some(expected))
    }

    fn open_native_retention(
        config: EngineConfig,
        generation: NativeGenerationLimits,
        retention: NativeRetentionConfig,
        expected: Option<NativeGenerationId>,
    ) -> EngineResult<Self> {
        retention.limits.validate(generation, config.shard_count)?;
        let opening = Opening::prepare(&config, generation, expected, true)?;
        let owner = Arc::clone(&opening.owner);
        Self::open_inner_profile(
            Some(owner),
            config,
            None,
            None,
            retention.guard,
            retention.sink,
            EngineOpenProfile {
                auto_resume_durable_sink: false,
                generation: Some(opening),
                native_retention: Some(retention.limits),
            },
        )
    }

    /// Advances only through the coordinator's actual durable boundary. Every
    /// selected pack stays owned by its original worker until the intent and
    /// exact physical/index changes settle.
    pub(super) fn truncate_native_retention(
        &self,
        generation: &Arc<Generation>,
        limits: NativeRetentionLimits,
        partition: TopicPartition,
        start: LogicalOffset,
    ) -> EngineResult<PartitionWatermarks> {
        let _operation = generation.begin_retirement()?;
        self.check_native_generation()?;
        self.validate_retention_policy(partition, start)?;
        let mut prior = self.coordinators.native_retained_checkpoints(
            partition,
            limits.max_prior_checkpoints,
            limits.max_coordinator_slots,
        )?;
        // Optional callbacks can depend on reads from any worker. Evaluate
        // both policy sources before parking the first worker.
        prior.retain(|proof| {
            let facts = proof.facts();
            self.validate_retention_policy(facts.partition, facts.log_start)
                .is_ok()
        });
        let mut prior_facts = Vec::new();
        prior_facts.try_reserve_exact(prior.len()).map_err(|_| {
            EngineError::InvalidConfig("native retirement floor facts allocation failed".into())
        })?;
        for proof in &prior {
            proof.validate_owner(generation)?;
            prior_facts.push(proof.facts());
        }
        let input = Arc::new(ShardPlanInput {
            config: self.config.clone(),
            requested_partition: partition,
            requested_start: start,
            prior: prior_facts,
            limits,
        });
        let mut workers: Vec<RetirementWorker> = Vec::new();
        let mut readiness = Vec::new();
        for slots in [
            workers.try_reserve_exact(self.shards.len()),
            readiness.try_reserve_exact(self.shards.len()),
        ] {
            slots.map_err(|_| {
                EngineError::InvalidConfig("native retirement participant allocation failed".into())
            })?;
        }
        for shard in &self.shards {
            workers
                .push(shard.begin_native_retirement(Arc::clone(generation), Arc::clone(&input))?);
        }
        for worker in &workers {
            readiness.push(worker.ready()?);
        }
        generation.check_retirement_capacity(&readiness, prior.len() + 1, limits.max_packs)?;
        let error = Box::new(NativeRetentionFailure {
            log_start: start,
            checkpoint_committed: false,
            cause: EngineError::OperationBusy("native retention failure slot reserved"),
        });
        let completion = match self.coordinators.native_checkpoint_with_limit(
            Arc::clone(generation),
            partition,
            start,
            Some(limits.max_coordinator_slots),
        ) {
            Ok(completion) => completion,
            Err(failure) if failure.may_have_committed => {
                generation.refuse_unknown_checkpoint();
                return Err(NativeRetentionFailure::finish(error, false, failure.cause));
            }
            Err(failure) => return Err(failure.cause),
        };
        if readiness.iter().all(|shard| shard.len() == 0) {
            return Ok(completion.watermarks);
        }
        let result = (|| {
            let proof = completion.checkpoint.as_ref().ok_or_else(|| {
                EngineError::CorruptState("native retirement has no committed checkpoint".into())
            })?;
            for shard in &readiness {
                shard.validate(proof)?;
            }
            for worker in &workers {
                worker.seal(proof.retain())?;
            }
            if !generation.install_retirement(proof, prior, readiness)? {
                return Err(EngineError::CorruptState(
                    "prepared retirement lost its selected packs".into(),
                ));
            }
            for worker in &workers {
                worker.remove()?;
            }
            generation.finish_removals()?;
            Ok(completion.watermarks)
        })();
        result.map_err(|cause| {
            generation.refuse_unknown_checkpoint();
            NativeRetentionFailure::finish(error, true, cause)
        })
    }

    #[cfg(test)]
    pub(crate) fn drop_native_retention_checkpoint_reply_for_test(&self) {
        self.journal.drop_checkpoint_reply_for_test();
    }
}
