//! One bounded continuation on the original owner of a native shard store.

use crate::{
    coordinator::Checkpoint,
    generation::{Generation, PreparedShard, ReadyShard, ShardPlanInput},
};

use super::*;

/// Sole controller of this parked worker. Dropping it disconnects the
/// continuation and permits the original worker to release its preparation.
pub(crate) struct RetirementWorker {
    shard: ShardId,
    control: SyncSender<Step>,
    ready: Receiver<EngineResult<ReadyShard>>,
    result: Receiver<EngineResult<()>>,
}

pub(super) struct Command {
    generation: Arc<Generation>,
    input: Arc<ShardPlanInput>,
    control: Receiver<Step>,
    ready: SyncSender<EngineResult<ReadyShard>>,
    result: SyncSender<EngineResult<()>>,
    /// The original queue charge survives through the continuation and I/O.
    pub(super) byte_charge: Option<Budgeted<()>>,
}

enum Step {
    Seal(Checkpoint),
    Remove,
}

impl ShardHandle {
    /// Offers one prepare through the original bounded shard queue. Later
    /// continuations use an independent capacity-one channel.
    pub(crate) fn begin_native_retirement(
        &self,
        generation: Arc<Generation>,
        input: Arc<ShardPlanInput>,
    ) -> EngineResult<RetirementWorker> {
        let (send_control, control) = sync_channel(1);
        let (ready, receive_ready) = sync_channel(1);
        let (result, receive_result) = sync_channel(1);
        let bytes = generation
            .retirement_worker_bytes(&input)
            .and_then(|bytes| bytes.checked_add(COMMAND_OVERHEAD_BYTES))
            .ok_or(EngineError::AdmissionLimited {
                shard_id: self.shard_id,
                reason: "native retention worker charge overflow",
            })?;
        self.try_send(
            ShardCommand::NativeRetirement(Command {
                generation,
                input,
                control,
                ready,
                result,
                byte_charge: None,
            }),
            bytes,
        )?;
        Ok(RetirementWorker {
            shard: self.shard_id,
            control: send_control,
            ready: receive_ready,
            result: receive_result,
        })
    }
}

impl RetirementWorker {
    /// Waits for the original owner to drain and freeze its exact pack plan.
    pub(crate) fn ready(&self) -> EngineResult<ReadyShard> {
        self.ready
            .recv()
            .map_err(|_| EngineError::WorkerStopped(self.shard))?
    }

    /// Installs a new active anchor only under the real committed checkpoint.
    pub(crate) fn seal(&self, checkpoint: Checkpoint) -> EngineResult<()> {
        self.step(Step::Seal(checkpoint))
    }

    /// Completes physical removal after the controller publishes the intent.
    pub(crate) fn remove(&self) -> EngineResult<()> {
        self.step(Step::Remove)
    }

    fn step(&self, step: Step) -> EngineResult<()> {
        self.control
            .send(step)
            .map_err(|_| EngineError::WorkerStopped(self.shard))?;
        self.result
            .recv()
            .map_err(|_| EngineError::WorkerStopped(self.shard))?
    }
}

pub(super) fn run(command: Command, stores: &mut LaneStores, sync: &SyncSender<SyncRequest>) {
    let outcome = catch_unwind(AssertUnwindSafe(|| run_prepared(&command, stores, sync)));
    if outcome.is_err() {
        command.generation.refuse_unknown_checkpoint();
    }
}

fn prepare<'a>(
    stores: &'a mut LaneStores,
    sync: &SyncSender<SyncRequest>,
    command: &Command,
) -> EngineResult<(&'a mut ShardStore, PreparedShard, ReadyShard)> {
    let Some((shard, actual)) = &stores.generation else {
        return Err(EngineError::InvalidConfig(
            "native retirement worker has no original generation".into(),
        ));
    };
    if !Arc::ptr_eq(actual, &command.generation) {
        return Err(EngineError::InvalidConfig(
            "native retirement belongs to a different worker generation".into(),
        ));
    }
    let shard = *shard;
    stores.sync(sync)?;
    command.generation.joined_shard(shard)?;
    let store = stores
        .primary
        .native_mut()
        .ok_or_else(primary::unavailable)?;
    let (plan, observed) =
        command
            .generation
            .prepare_shard_retirement(store, shard, &command.input)?;
    Ok((store, plan, observed))
}

fn run_prepared(command: &Command, stores: &mut LaneStores, sync: &SyncSender<SyncRequest>) {
    let (store, mut plan, observed) = match prepare(stores, sync, command) {
        Ok(prepared) => prepared,
        Err(error) => {
            let _ = command.ready.send(Err(error));
            return;
        }
    };
    if command.ready.send(Ok(observed)).is_err() {
        return;
    }
    let Ok(Step::Seal(checkpoint)) = command.control.recv() else {
        return;
    };
    let sealed = (|| {
        checkpoint.validate_owner(&command.generation)?;
        let facts = checkpoint.facts();
        if facts.partition != command.input.requested_partition
            || facts.log_start != command.input.requested_start
        {
            return Err(EngineError::CorruptState(
                "native retirement checkpoint differs from its original request".into(),
            ));
        }
        plan.seal(store)
    })();
    if sealed.is_err() {
        command.generation.refuse_unknown_checkpoint();
        let _ = command.result.send(sealed);
        return;
    }
    if command.result.send(sealed).is_err() {
        return;
    }
    if let Ok(Step::Remove) = command.control.recv() {
        let removed = plan.remove(store, &command.generation);
        if removed.is_err() {
            command.generation.refuse_unknown_checkpoint();
        }
        if command.result.send(removed).is_ok() {
            // Stay parked and charged until the controller has settled the
            // shared metadata or dropped its continuations.
            let _ = command.control.recv();
        }
    }
}
