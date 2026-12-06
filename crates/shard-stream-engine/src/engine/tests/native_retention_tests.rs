//! Real checkpoint/control/sync queues. This foundation never reclaims a pack.

use super::*;
use crate::coordinator::Checkpoint;
use crate::worker::retention_test::Control;
use crate::{NativeGenerationId, NativeGenerationLimits};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "native-checkpoint-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).expect("unique owned fixture directory");
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn limits() -> NativeGenerationLimits {
    NativeGenerationLimits {
        max_files: 64,
        max_encoded_snapshot_bytes: 8192,
        max_pending_tickets: 128,
        max_recovery_bytes: 4 * 1024 * 1024,
        max_read_calls: 8192,
        read_buffer_bytes: 4096,
    }
}
fn config(root: &Path) -> EngineConfig {
    EngineConfig {
        data_dir: root.to_path_buf(),
        object_store_dir: None,
        shard_count: 1,
        virtual_lane_count: 2,
        replication_factor: 1,
        min_in_sync_replicas: 1,
        queue_slots_per_shard: 64,
        queue_bytes_per_shard: 2 * 1024 * 1024,
        target_pack_bytes: 1024,
        max_pack_age: Duration::from_secs(60),
        max_batch_bytes: 64 * 1024,
        max_fetch_bytes: 1024 * 1024,
        append_linger: Duration::from_millis(1),
    }
}
fn partition(n: u32) -> TopicPartition {
    TopicPartition::new(
        shard_stream_core::TopicId::new(1),
        LogicalPartitionId::new(n),
    )
}
fn request(id: u128, p: u32) -> AppendRequest {
    AppendRequest {
        request_id: id,
        topic_id: partition(p).topic_id,
        partition_id: partition(p).partition_id,
        record_count: 1,
        payload: Bytes::from(vec![u8::try_from(id).expect("fixture byte"); 64]),
        durability: Durability::Leader,
        producer: None,
        atomic_group: None,
        leader_epoch: None,
        extension_context: None,
    }
}
fn native(configuration: EngineConfig) -> (StreamEngine, NativeGenerationId) {
    let engine = StreamEngine::initialize_native_generation(configuration, limits())
        .expect("actual native generation");
    engine
        .create_topic(TopicConfig {
            topic_id: partition(0).topic_id,
            partitions: 2,
            shards: None,
        })
        .expect("real two-partition coordinator records");
    let id = engine
        .native_generation_id()
        .expect("available original owner")
        .expect("installed generation");
    (engine, id)
}
fn checkpoint(engine: &StreamEngine, p: u32, floor: u64) -> Checkpoint {
    engine
        .coordinators
        .native_checkpoint(
            Arc::clone(
                engine
                    .native_generation
                    .as_ref()
                    .expect("actual installed owner"),
            ),
            partition(p),
            LogicalOffset::new(floor),
        )
        .expect("actual canonical checkpoint completion")
        .checkpoint
        .expect("genuine positive checkpoint")
}
fn files(root: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, at: &Path, output: &mut std::collections::BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(at).expect("owned fixture enumeration") {
            let path = entry.expect("fixture entry").path();
            if path.is_dir() {
                visit(root, &path, output);
            } else {
                output.insert(
                    path.strip_prefix(root)
                        .expect("fixture relative path")
                        .to_path_buf(),
                    fs::read(path).expect("real fixture bytes"),
                );
            }
        }
    }
    let mut output = std::collections::BTreeMap::new();
    visit(root, root, &mut output);
    output
}
fn assert_record(root: &Path, proof: &Checkpoint) {
    let raw = fs::read(root.join("coordinator.ssj")).expect("real coordinator bytes");
    let end = usize::try_from(proof.prefix().bytes).expect("actual prefix fits fixture");
    assert!(end <= raw.len());
    assert_eq!(blake3::hash(&raw[..end]).as_bytes(), &proof.prefix().digest);
    let inspection = Directory::new();
    let copy = inspection.0.join("inspection.ssj");
    fs::write(&copy, &raw).expect("independent codec input");
    let (_reader, recovered) = CoordinatorJournal::open(&copy).expect("actual native SSJ3 decoder");
    let facts = proof.facts();
    assert_eq!(
        recovered.events.last(),
        Some(&shardlog::JournalEvent::TruncateCheckpoint {
            topic_partition: facts.partition,
            log_start: facts.log_start,
            next_batch_id: facts.next_batch_id,
            next_offset: facts.next_offset,
            next_placement_sequence: facts.next_placement_sequence,
        })
    );
    assert_eq!(fs::read(copy).expect("decoded input retained"), raw);
}

#[test]
fn canonical_checkpoint_same_floor_and_reopen_keep_actual_facts_without_gc() {
    for floor in [1, 2] {
        let directory = Directory::new();
        let (engine, id) = native(config(&directory.0));
        let gen_owner = Arc::clone(
            engine
                .native_generation
                .as_ref()
                .expect("actual generation"),
        );
        let before_zero = files(&directory.0);
        let zero = engine
            .coordinators
            .native_checkpoint(Arc::clone(&gen_owner), partition(0), LogicalOffset::new(0))
            .expect("same initial zero floor");
        assert!(
            zero.checkpoint.is_none(),
            "no actual checkpoint event means no invented proof"
        );
        assert_eq!(before_zero, files(&directory.0));
        engine.append(request(1, 0)).expect("first actual ACK");
        engine.append(request(2, 0)).expect("second actual ACK");
        let length = fs::metadata(directory.0.join("coordinator.ssj"))
            .expect("before checkpoint")
            .len();
        let facts = {
            let proof = checkpoint(&engine, 0, floor);
            assert!(!proof.replayed());
            assert_record(&directory.0, &proof);
            assert_eq!(
                proof.prefix().bytes,
                length + 76,
                "unchanged native checkpoint encoding"
            );
            let before = files(&directory.0);
            let same = checkpoint(&engine, 0, floor);
            assert_eq!(same.facts(), proof.facts());
            assert_eq!(same.prefix(), proof.prefix());
            assert!(!same.replayed());
            assert!(
                engine
                    .truncate_partition(partition(0), LogicalOffset::new(floor))
                    .is_err(),
                "public retirement stays refused"
            );
            let f = proof.facts();
            assert!(
                engine
                    .journal
                    .unqualified_checkpoint_for_test(shardlog::JournalEvent::TruncateCheckpoint {
                        topic_partition: f.partition,
                        log_start: f.log_start,
                        next_batch_id: f.next_batch_id,
                        next_offset: f.next_offset,
                        next_placement_sequence: f.next_placement_sequence,
                    })
                    .is_err(),
                "ordinary lower profile append still refuses"
            );
            assert_eq!(before, files(&directory.0));
            f
        };
        let old_packs = files(&directory.0)
            .into_iter()
            .filter(|(path, _)| path.extension().is_some_and(|extension| extension == "sse"))
            .collect::<std::collections::BTreeMap<_, _>>();
        drop(gen_owner);
        drop(engine);
        let reopened = StreamEngine::reopen_native_generation(config(&directory.0), limits(), id)
            .expect("actual same-content checkpoint reopen");
        for (path, bytes) in &old_packs {
            assert_eq!(
                &fs::read(directory.0.join(path)).expect("retained original pack"),
                bytes
            );
        }
        {
            let proof = checkpoint(&reopened, 0, floor);
            assert!(proof.replayed());
            assert_eq!(proof.facts(), facts);
        }
        let fetched = reopened
            .fetch(FetchRequest {
                request_id: 9,
                topic_id: partition(0).topic_id,
                partition_id: partition(0).partition_id,
                start_offset: LogicalOffset::new(floor),
                max_bytes: 1024,
                mode: FetchMode::Ordered,
            })
            .expect("real retained logical fetch");
        assert_eq!(
            fetched.len(),
            usize::try_from(2 - floor).expect("retained fixture count")
        );
        let appended = reopened
            .append(request(3, 0))
            .expect("actual append after partial or full logical reclaim");
        assert_eq!(appended.first_offset.get(), 2);
        assert_eq!(appended.batch_id.get(), 2);
        let before = files(&directory.0);
        {
            let same = checkpoint(&reopened, 0, floor);
            assert_eq!(same.facts(), facts);
        }
        assert_eq!(
            files(&directory.0),
            before,
            "same floor must not use current advanced sequencer or append a record"
        );
    }
}

#[test]
fn checkpoint_provenance_cannot_cross_partition_or_original_owner() {
    let directory = Directory::new();
    let (engine, _) = native(config(&directory.0));
    engine.append(request(1, 0)).expect("partition0 ACK");
    engine.append(request(2, 1)).expect("partition1 ACK");
    engine.append(request(3, 1)).expect("partition1 second ACK");
    let first = checkpoint(&engine, 0, 1);
    let second = checkpoint(&engine, 1, 2);
    assert_ne!(first.facts().partition, second.facts().partition);
    assert_ne!(first.facts().log_start, second.facts().log_start);
    let before = files(&directory.0);
    assert!(
        engine.shards[0]
            .checkpoint_join_for_test(partition(1), first)
            .is_err()
    );
    assert_eq!(files(&directory.0), before);
    let other_root = Directory::new();
    let (other, _) = native(config(&other_root.0));
    let other_before = files(&other_root.0);
    assert!(
        other.shards[0]
            .checkpoint_join_for_test(partition(1), second)
            .is_err()
    );
    assert_eq!(files(&other_root.0), other_before);
    assert_eq!(files(&directory.0), before);
}

struct Release(Arc<Control>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release_all();
    }
}

#[test]
fn checkpoint_join_drains_real_ticket_and_keeps_same_worker_borrow() {
    let directory = Directory::new();
    let (engine, _) = native(config(&directory.0));
    engine
        .append(request(1, 0))
        .expect("real checkpoint prefix ACK");
    let proof = checkpoint(&engine, 0, 1);
    let control = Arc::new(Control::new(true, false));
    engine.shards[0].install_retention_control_for_test(Arc::clone(&control));
    std::thread::scope(|scope| {
        let _release = Release(Arc::clone(&control));
        let append = scope.spawn(|| engine.append(request(2, 0)));
        control.wait(false);
        let owner = engine.native_generation.as_ref().expect("actual owner");
        let pending = owner
            .pending_shard_for_test(0)
            .expect("real held ticket state");
        assert!(pending.0 > 0);
        assert_eq!(pending.1, 0);
        let join = scope.spawn(|| engine.shards[0].checkpoint_join_for_test(partition(0), proof));
        assert!(
            !control.has_joined(),
            "the actual paused SyncRequest still owns its original ticket"
        );
        control.release_sync();
        control.wait(true);
        assert_eq!(
            owner
                .pending_shard_for_test(0)
                .expect("real tickets physically dropped"),
            (0, 0)
        );
        let before = files(&directory.0);
        let later = scope.spawn(|| engine.append(request(3, 0)));
        let started = Instant::now();
        while engine.shards[0].queued_bytes_for_test() == 0 {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "later real write never reached the held worker queue"
            );
            std::thread::yield_now();
        }
        assert_eq!(
            files(&directory.0),
            before,
            "later admitted write cannot enter the borrowed native store"
        );
        control.release_all();
        join.join()
            .expect("actual join caller")
            .expect("actual same-queue completion");
        append
            .join()
            .expect("actual initial append caller")
            .expect("actual initial append ACK");
        later
            .join()
            .expect("actual queued append caller")
            .expect("actual queued append ACK");
    });
}

#[test]
fn lost_checkpoint_reply_retains_durable_unknown_and_replays_without_false_ack() {
    let directory = Directory::new();
    let (engine, id) = native(config(&directory.0));
    engine.append(request(1, 0)).expect("actual stable data");
    engine.journal.drop_checkpoint_reply_for_test();
    let failure = engine
        .coordinators
        .native_checkpoint(
            Arc::clone(engine.native_generation.as_ref().expect("actual owner")),
            partition(0),
            LogicalOffset::new(1),
        )
        .expect_err("real control response is dropped after durable write");
    assert!(failure.may_have_committed);
    assert!(engine.native_generation_id().is_err());
    let inspection = Directory::new();
    let copy = inspection.0.join("control.ssj");
    fs::write(
        &copy,
        fs::read(directory.0.join("coordinator.ssj")).expect("actual control bytes"),
    )
    .expect("codec inspection copy");
    let (_journal, recovered) =
        CoordinatorJournal::open(&copy).expect("actual decoded durable event");
    assert!(
        matches!(recovered.events.last(), Some(shardlog::JournalEvent::TruncateCheckpoint { log_start, .. }) if log_start.get() == 1)
    );
    drop(failure);
    drop(engine);
    let reopened = StreamEngine::reopen_native_generation(config(&directory.0), limits(), id)
        .expect("actual checked replay of unknown caller outcome");
    let proof = checkpoint(&reopened, 0, 1);
    assert!(proof.replayed());
    assert_eq!(proof.facts().next_offset.get(), 1);
}

#[test]
fn committed_checkpoint_survives_real_publication_failure_and_sync_worker_unwind() {
    for unwind in [false, true] {
        let directory = Directory::new();
        let (engine, id) = native(config(&directory.0));
        engine
            .append(request(1, 0))
            .expect("actual checkpoint data");
        let proof = checkpoint(&engine, 0, 1);
        let control = Arc::new(Control::new(false, unwind));
        engine.shards[0].install_retention_control_for_test(Arc::clone(&control));
        std::thread::scope(|scope| {
            let _release = Release(Arc::clone(&control));
            let append = scope.spawn(|| engine.append(request(2, 0)));
            control.wait(false);
            let original_control =
                fs::read(directory.0.join("coordinator.ssj")).expect("known durable checkpoint");
            if !unwind {
                fs::write(
                    directory.0.join("NATIVE-GENERATION-v1.pending"),
                    b"owned fixture publication collision",
                )
                .expect("real create-new collision");
            }
            control.release_sync();
            assert!(append.join().expect("real append caller").is_err());
            assert!(
                engine.shards[0]
                    .checkpoint_join_for_test(partition(0), proof)
                    .is_err()
            );
            assert!(
                engine.sync().is_err(),
                "later empty barrier must retain original sticky unknown"
            );
            assert_eq!(
                fs::read(directory.0.join("coordinator.ssj")).expect("checkpoint retained"),
                original_control
            );
        });
        drop(engine);
        if !unwind {
            assert!(
                StreamEngine::reopen_native_generation(config(&directory.0), limits(), id).is_err(),
                "unsettled metadata candidate remains refused"
            );
        }
    }
}

#[test]
fn checkpoint_boundaries_and_actual_command_byte_limit_refuse_before_effects() {
    let directory = Directory::new();
    let mut configuration = config(&directory.0);
    let fee = crate::config::COMMAND_OVERHEAD_BYTES
        .checked_add(std::mem::size_of::<Checkpoint>())
        .expect("fixture exact command fee");
    configuration.queue_bytes_per_shard = fee - 1;
    configuration.max_batch_bytes = 64;
    configuration.max_fetch_bytes = 64;
    let (mut engine, _) = native(configuration);
    engine
        .append(request(1, 0))
        .expect("actual small fitting append");
    let proof = checkpoint(&engine, 0, 1);
    let before = files(&directory.0);
    assert!(
        engine.shards[0]
            .checkpoint_join_for_test(partition(0), proof)
            .is_err(),
        "one byte short of the actual private command fee"
    );
    assert_eq!(files(&directory.0), before);
    for floor in [0, 2] {
        let failure = engine
            .coordinators
            .native_checkpoint(
                Arc::clone(engine.native_generation.as_ref().expect("actual owner")),
                partition(0),
                LogicalOffset::new(floor),
            )
            .expect_err("backward or beyond-stable boundary");
        assert!(!failure.may_have_committed);
        assert_eq!(files(&directory.0), before);
    }
    let proof = checkpoint(&engine, 0, 1);
    engine.shards[0].close_append_queue_for_test();
    assert!(
        engine.shards[0]
            .checkpoint_join_for_test(partition(0), proof)
            .is_err(),
        "actual closed queue refuses without physical entry"
    );
    assert_eq!(files(&directory.0), before);
}
