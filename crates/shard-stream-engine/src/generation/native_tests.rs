//! Real native codecs, grouped writes, workers and reopen/refusal fixtures.
//! No provider, callback acknowledgement or fake filesystem supplies durability.

use std::fs::{self, OpenOptions};
use std::time::Duration;

use bytes::Bytes;
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicId, TopicPartition};
use shard_stream_protocol::{AppendRequest, Durability, FetchMode, FetchRequest};
use shardlog::{ShardStore, ShardStoreConfig};

use super::tests::Directory;
use super::*;
use crate::{EngineConfig, StreamEngine, TopicConfig};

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

fn request(id: u128) -> AppendRequest {
    AppendRequest {
        request_id: id,
        topic_id: TopicId::new(1),
        partition_id: LogicalPartitionId::new(0),
        record_count: 1,
        payload: Bytes::from(vec![u8::try_from(id).expect("fixture id"); 256]),
        durability: Durability::Leader,
        producer: None,
        atomic_group: None,
        leader_epoch: None,
        extension_context: None,
    }
}

fn native(root: &Path) -> (StreamEngine, NativeGenerationId) {
    let engine = StreamEngine::initialize_native_generation(config(root), limits())
        .expect("actual fresh native generation");
    engine
        .create_topic(TopicConfig {
            topic_id: TopicId::new(1),
            partitions: 1,
            shards: None,
        })
        .expect("actual durable coordinator event");
    let id = engine
        .native_generation_id()
        .expect("available identity")
        .expect("installed profile");
    (engine, id)
}

fn snapshot(root: &Path) -> Snapshot {
    Snapshot::decode(
        &fs::read(root.join(SNAPSHOT_NAME)).expect("actual metadata"),
        limits(),
    )
    .expect("strict ledger codec")
}

fn assert_actual_prefixes(root: &Path) {
    let saved = snapshot(root);
    let mut packs = 0;
    for prefix in saved.prefixes {
        if prefix.planned {
            continue;
        }
        let bytes = fs::read(prefix.key.path(root)).expect("original native file");
        let length = usize::try_from(prefix.bytes).expect("fixture prefix size");
        assert!(bytes.len() >= length);
        assert_eq!(blake3::hash(&bytes[..length]).as_bytes(), &prefix.digest);
        if matches!(prefix.key, FileKey::Pack { .. }) {
            packs += 1;
        }
    }
    assert!(packs > 0, "actual acknowledged SSE8 data was anchored");
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn pending_retirement_reopens_only_the_named_native_removal() {
    use std::os::unix::fs::MetadataExt;

    use shard_stream_core::{
        BatchId, LeaderEpoch, Placement, PlacementSequence, Reservation, RingEpoch,
    };
    use shardlog::{CoordinatorJournal, JournalEvent};

    use crate::coordinator::CheckpointFacts;

    use super::retention_wire::{PendingPack, RemovalIntent};

    enum Boundary {
        Authorized,
        Renamed,
        Unlinked,
        BothNames,
        SubstitutedInode,
        UnusedReservation,
        ReservedReplacementAtCapacity,
        UnsettledMetadata,
        KeptMissing,
        KeptTruncated,
        WrongCheckpoint,
    }
    for boundary in [
        Boundary::Authorized,
        Boundary::Renamed,
        Boundary::Unlinked,
        Boundary::BothNames,
        Boundary::SubstitutedInode,
        Boundary::UnusedReservation,
        Boundary::ReservedReplacementAtCapacity,
        Boundary::UnsettledMetadata,
        Boundary::KeptMissing,
        Boundary::KeptTruncated,
        Boundary::WrongCheckpoint,
    ] {
        let directory = Directory::new();
        let cfg = config(&directory.0);
        let replacement_at_capacity = matches!(boundary, Boundary::ReservedReplacementAtCapacity);
        let generation_limits = NativeGenerationLimits {
            max_files: if replacement_at_capacity {
                4
            } else {
                limits().max_files
            },
            ..limits()
        };
        let shard = ShardId::new(0);
        let topic = TopicId::new(1);
        let partition = LogicalPartitionId::new(0);
        let parent = directory.0.join("shards/shard-0");
        let original = parent.join("pack-00000000000000000000.sse");
        let kept = parent.join("pack-00000000000000000001.sse");
        let tombstone = parent.join("pack-00000000000000000000.sse.gc-pending");
        let opening =
            Opening::prepare(&cfg, generation_limits, None, true).expect("fresh SSG2 owner");
        let identity = opening.generation.identity().expect("original identity");
        let mut store = ShardStore::open_under_census_with_prefix(
            ShardStoreConfig {
                directory: parent.clone(),
                shard_id: shard,
                target_pack_bytes: 1,
                max_batch_bytes: cfg.max_batch_bytes,
            },
            opening.guard(shard).expect("original shard lease"),
            opening.generation.observer(),
        )
        .expect("actual native writer");
        for offset in 0..2 {
            store
                .append(
                    Reservation {
                        topic_id: topic,
                        partition_id: partition,
                        batch_id: BatchId::new(u128::from(offset)),
                        first_offset: LogicalOffset::new(offset),
                        last_offset: LogicalOffset::new(offset),
                        record_count: std::num::NonZeroU32::MIN,
                        placement: Placement {
                            virtual_lane_id: shard,
                            ring_epoch: RingEpoch::new(1),
                            leader_epoch: LeaderEpoch::new(1),
                            sequence: PlacementSequence::new(offset),
                        },
                    },
                    None,
                    b"actual native record",
                    true,
                )
                .expect("actual durable native record");
        }
        assert!(original.is_file() && kept.is_file());
        let (mut journal, _) = CoordinatorJournal::open_with_prefix(
            directory.0.join("coordinator.ssj"),
            opening.generation.observer(),
        )
        .expect("actual coordinator journal");
        journal
            .append(
                &JournalEvent::CreatePartition {
                    topic_partition: TopicPartition::new(topic, partition),
                    ring_epoch: RingEpoch::new(1),
                    shards: vec![shard],
                    policy_generation: 1,
                    replication_factor: 1,
                    min_in_sync_replicas: 1,
                },
                true,
            )
            .expect("actual durable partition configuration");
        let mut floor = CheckpointFacts {
            partition: TopicPartition::new(topic, partition),
            log_start: LogicalOffset::new(1),
            next_batch_id: BatchId::new(1),
            next_offset: LogicalOffset::new(1),
            next_placement_sequence: PlacementSequence::new(1),
        };
        let control = journal
            .append_checkpoint_with_prefix(&JournalEvent::TruncateCheckpoint {
                topic_partition: floor.partition,
                log_start: floor.log_start,
                next_batch_id: floor.next_batch_id,
                next_offset: floor.next_offset,
                next_placement_sequence: floor.next_placement_sequence,
            })
            .expect("actual journal force-sync and original prefix settlement");
        if matches!(boundary, Boundary::WrongCheckpoint) {
            floor.log_start = LogicalOffset::new(2);
            floor.next_offset = floor.log_start;
        }
        let meta = fs::metadata(&original).expect("exact original sealed inode");
        if matches!(
            boundary,
            Boundary::UnusedReservation | Boundary::ReservedReplacementAtCapacity
        ) {
            opening
                .generation
                .plan_file(FileKey::Pack {
                    shard: 0,
                    sequence: 2,
                })
                .expect("reserve without entering native pack creation");
        }
        if replacement_at_capacity {
            drop((journal, store, opening));
            let mut retirement = retirement_config();
            retirement.limits.max_packs = 4;
            let engine = StreamEngine::reopen_native_generation_with_retention(
                cfg,
                generation_limits,
                retirement,
                identity,
            )
            .expect("reopen with one planned replacement at the file cap");
            let end = LogicalOffset::new(2);
            assert_eq!(
                engine
                    .truncate_partition(floor.partition, end)
                    .expect("retire without charging planned pack twice")
                    .log_start,
                end
            );
            let saved = snapshot(&directory.0);
            assert_eq!(saved.prefixes.len(), 2);
            assert_eq!(saved.retention.expect("generation").next_sequences, vec![3]);
            assert!(parent.join("pack-00000000000000000002.sse").is_file());
            continue;
        }
        {
            let mut state = opening.generation.lock().expect("exclusive owner");
            let mut candidate = state
                .snapshot
                .copy_with_capacity(0, limits())
                .expect("bounded intent");
            candidate
                .retention
                .as_mut()
                .expect("retention profile")
                .pending = Some(RemovalIntent {
                control,
                floors: vec![floor],
                packs: vec![PendingPack {
                    shard: 0,
                    sequence: 0,
                    device: meta.dev(),
                    inode: meta.ino(),
                }],
            });
            opening
                .generation
                .publish(&mut state, candidate)
                .expect("durable intent");
        }
        drop((journal, store, opening));
        let retained = fs::read(&kept).expect("actual kept bytes");
        let selected = fs::read(&original).expect("original selected bytes");
        let _original_file =
            std::fs::File::open(&original).expect("retain original inode for replacement fixture");
        match boundary {
            Boundary::Renamed => fs::rename(&original, &tombstone).expect("interrupted rename"),
            Boundary::Unlinked => fs::remove_file(&original).expect("interrupted unlink"),
            Boundary::BothNames => fs::write(&tombstone, &selected).expect("both names exist"),
            Boundary::SubstitutedInode => {
                fs::remove_file(&original)
                    .expect("remove original name, keeping its opened descriptor");
                fs::write(&tombstone, &selected).expect("same bytes at a different inode");
            }
            Boundary::UnsettledMetadata => {
                fs::remove_file(&original).expect("retirement unlink previously settled");
                fs::write(directory.0.join(TEMPORARY_NAME), b"unsettled candidate")
                    .expect("ambiguous metadata publication");
            }
            Boundary::KeptMissing => fs::remove_file(&kept).expect("unexplained kept-file loss"),
            Boundary::KeptTruncated => {
                fs::write(&kept, &retained[..1]).expect("truncated kept file")
            }
            Boundary::Authorized | Boundary::WrongCheckpoint | Boundary::UnusedReservation => {}
            Boundary::ReservedReplacementAtCapacity => {
                unreachable!("handled before writing a manual intent")
            }
        }
        std::fs::File::open(&parent)
            .expect("actual parent")
            .sync_all()
            .expect("settle fixture state");
        assert!(Opening::prepare(&cfg, limits(), Some(identity), false).is_err());
        let result = StreamEngine::reopen_native_generation_with_retention(
            cfg.clone(),
            limits(),
            retirement_config(),
            identity,
        );
        match boundary {
            Boundary::Authorized
            | Boundary::Renamed
            | Boundary::Unlinked
            | Boundary::UnusedReservation => {
                let recovered = result.expect("recover recorded removal and replay real journal");
                assert_eq!(
                    recovered.native_generation_id().expect("available"),
                    Some(identity)
                );
                assert!(!original.exists() && !tombstone.exists());
                assert_eq!(fs::read(&kept).expect("kept pack"), retained);
                let persistent = snapshot(&directory.0).retention.expect("retention profile");
                assert!(persistent.pending.is_none());
                let next = if matches!(boundary, Boundary::UnusedReservation) {
                    3
                } else {
                    2
                };
                assert_eq!(persistent.next_sequences, vec![next]);
                let ack = recovered
                    .append(request(4))
                    .expect("resume actual original generation");
                assert_eq!(ack.first_offset.get(), 2);
                assert_eq!(ack.batch_id.get(), 2);
                assert_eq!(ack.placement.sequence.get(), 2);
                drop(recovered);
                assert!(
                    StreamEngine::reopen_native_generation_with_retention(
                        cfg,
                        limits(),
                        retirement_config(),
                        identity
                    )
                    .is_ok()
                );
            }
            Boundary::SubstitutedInode | Boundary::UnsettledMetadata => {
                assert!(result.is_err());
                assert!(!original.exists());
                if matches!(boundary, Boundary::SubstitutedInode) {
                    assert_eq!(
                        fs::read(&tombstone).expect("substituted file remains"),
                        selected
                    );
                } else {
                    assert!(directory.0.join(TEMPORARY_NAME).is_file());
                }
            }
            Boundary::BothNames
            | Boundary::KeptMissing
            | Boundary::KeptTruncated
            | Boundary::WrongCheckpoint => {
                assert!(
                    result.is_err(),
                    "uncertain original data must refuse before changing names"
                );
                assert_eq!(fs::read(&original).expect("no retirement ran"), selected);
                assert!(
                    snapshot(&directory.0)
                        .retention
                        .expect("retention profile")
                        .pending
                        .is_some()
                );
            }
            Boundary::ReservedReplacementAtCapacity => {
                unreachable!("handled before writing a manual intent")
            }
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn retirement_config() -> crate::NativeRetentionConfig {
    crate::NativeRetentionConfig {
        limits: crate::NativeRetentionLimits {
            max_packs: 8,
            max_prior_checkpoints: 2,
            max_index_slots_per_shard: 256,
            max_coordinator_slots: 256,
        },
        guard: None,
        sink: None,
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn lost_retention_checkpoint_reply_withholds_old_reads_until_exact_reopen() {
    let directory = Directory::new();
    let cfg = config(&directory.0);
    let topic = TopicId::new(1);
    let partition = LogicalPartitionId::new(0);
    let scope = TopicPartition::new(topic, partition);
    let engine = StreamEngine::initialize_native_generation_with_retention(
        cfg.clone(),
        limits(),
        retirement_config(),
    )
    .expect("original generation");
    engine
        .create_topic(TopicConfig {
            topic_id: topic,
            partitions: 1,
            shards: None,
        })
        .expect("durable partition");
    let identity = engine
        .native_generation_id()
        .expect("available identity")
        .expect("generation");
    let producer = shard_stream_protocol::ProducerIdentity {
        producer_id: 99,
        epoch: 0,
        first_sequence: 0,
        event_id: None,
    };
    let mut first = request(1);
    first.producer = Some(producer);
    first.atomic_group = Some(shard_stream_protocol::AtomicGroupIdentity {
        transaction_id: 10,
        chunk_sequence: 0,
    });
    engine.append(first).expect("original record");
    assert_eq!(
        engine
            .commit_atomic_group(scope, 10)
            .expect("committed first group")
            .state,
        crate::AtomicGroupState::Committed
    );
    let mut aborted = request(2);
    aborted.atomic_group = Some(shard_stream_protocol::AtomicGroupIdentity {
        transaction_id: 11,
        chunk_sequence: 0,
    });
    engine
        .append(aborted)
        .expect("original aborted-group record");
    assert_eq!(
        engine
            .abort_atomic_group(scope, 11)
            .expect("aborted second group")
            .state,
        crate::AtomicGroupState::Aborted
    );
    let mut retained = request(3);
    retained.atomic_group = Some(shard_stream_protocol::AtomicGroupIdentity {
        transaction_id: 12,
        chunk_sequence: 0,
    });
    engine
        .append(retained)
        .expect("original retained-group record");
    let retained = engine
        .commit_atomic_group(scope, 12)
        .expect("retained third group");
    let visible = LogicalOffset::new(3);
    engine
        .wait_until_visible(scope, visible, FetchMode::Ordered)
        .expect("current generation confirms the visible end");
    let old = FetchRequest {
        request_id: 91,
        topic_id: topic,
        partition_id: partition,
        start_offset: LogicalOffset::new(0),
        max_bytes: 1024,
        mode: FetchMode::Ordered,
    };
    assert_eq!(engine.fetch(old).expect("old offsets available").len(), 2);
    engine.drop_native_retention_checkpoint_reply_for_test();
    let start = LogicalOffset::new(2);
    let crate::EngineError::Storage(shardlog::StorageError::Io(error)) = engine
        .truncate_partition(scope, start)
        .expect_err("original checkpoint reply was lost")
    else {
        panic!("typed uncertainty keeps the original storage error");
    };
    let failure = error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<crate::NativeRetentionFailure>())
        .expect("retention failure");
    assert_eq!(failure.log_start, start);
    assert!(!failure.checkpoint_committed);
    assert!(engine.fetch(old).is_err());
    assert!(engine.watermarks(scope).is_err());
    assert!(engine.idempotent_receipt(scope, producer).is_err());
    assert!(engine.inspect_atomic_group(scope, 10).is_err());
    assert!(engine.commit_atomic_group(scope, 10).is_err());
    assert!(engine.abort_atomic_group(scope, 11).is_err());
    assert!(
        engine
            .wait_until_visible(scope, visible, FetchMode::Ordered)
            .is_err(),
        "unavailable generation cannot confirm cached visibility"
    );
    assert!(
        engine
            .wait_until_visible(scope, LogicalOffset::new(4), FetchMode::Ordered)
            .is_err(),
        "unavailable generation cannot enqueue a new visibility wait"
    );
    let saved = snapshot(&directory.0);
    assert!(saved.retention.expect("generation").pending.is_none());
    assert!(
        saved
            .prefixes
            .iter()
            .any(|prefix| matches!(prefix.key, FileKey::Pack { .. }) && prefix.bytes > 0)
    );
    drop(engine);
    let reopened = StreamEngine::reopen_native_generation_with_retention(
        cfg,
        limits(),
        retirement_config(),
        identity,
    )
    .expect("same original generation");
    assert_eq!(
        reopened
            .watermarks(scope)
            .expect("actual checkpoint replay")
            .log_start,
        start
    );
    assert!(matches!(
        reopened.fetch(old),
        Err(crate::EngineError::OffsetOutOfRange { .. })
    ));
    assert!(reopened.inspect_atomic_group(scope, 10).is_err());
    assert!(reopened.inspect_atomic_group(scope, 11).is_err());
    assert_eq!(
        reopened
            .inspect_atomic_group(scope, 12)
            .expect("retained group after exact reopen"),
        retained
    );
    assert_eq!(
        reopened
            .commit_atomic_group(scope, 12)
            .expect("retained idempotent group result"),
        retained
    );
    reopened
        .wait_until_visible(scope, visible, FetchMode::Ordered)
        .expect("exact reopened generation confirms the retained end");
    assert_eq!(
        reopened
            .append(request(4))
            .expect("resume after exact reopen")
            .first_offset,
        LogicalOffset::new(3)
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn missing_empty_retention_journal_refuses_before_recreating_it() {
    let directory = Directory::new();
    let cfg = config(&directory.0);
    let engine = StreamEngine::initialize_native_generation_with_retention(
        cfg.clone(),
        limits(),
        retirement_config(),
    )
    .expect("fresh published generation");
    let identity = engine
        .native_generation_id()
        .expect("available identity")
        .expect("generation");
    drop(engine);
    let journal = directory.0.join("coordinator.ssj");
    assert_eq!(
        fs::metadata(&journal)
            .expect("original empty coordinator")
            .len(),
        0
    );
    fs::remove_file(&journal).expect("lost empty original coordinator");
    assert!(
        StreamEngine::reopen_native_generation_with_retention(
            cfg,
            limits(),
            retirement_config(),
            identity,
        )
        .is_err()
    );
    assert!(!journal.exists());
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn ordinary_generation_truncate_reclaims_two_shards_and_preserves_exact_reopen() {
    let directory = Directory::new();
    let mut cfg = config(&directory.0);
    cfg.shard_count = 2;
    cfg.target_pack_bytes = 1;
    let topic = TopicId::new(1);
    let partition = LogicalPartitionId::new(0);
    let scope = TopicPartition::new(topic, partition);
    let engine = StreamEngine::initialize_native_generation_with_retention(
        cfg.clone(),
        limits(),
        retirement_config(),
    )
    .expect("real two-shard generation");
    engine
        .create_topic(TopicConfig {
            topic_id: topic,
            partitions: 1,
            shards: None,
        })
        .expect("durable partition");
    let identity = engine
        .native_generation_id()
        .expect("available identity")
        .expect("native identity");
    let mut accepted = Vec::new();
    for id in 1..=8 {
        let input = request(id);
        let payload = input.payload.clone();
        accepted.push((engine.append(input).expect("actual native ACK"), payload));
    }
    let original_files = snapshot(&directory.0).prefixes;
    let start = LogicalOffset::new(4);
    assert_eq!(
        engine
            .truncate_partition(scope, start)
            .expect("normal retention")
            .log_start,
        start
    );
    let first = snapshot(&directory.0);
    assert!(first.prefixes.len() < original_files.len());
    assert!(
        first
            .retention
            .as_ref()
            .expect("retention")
            .pending
            .is_none()
    );
    let read = |engine: &StreamEngine| {
        let actual = engine
            .fetch(FetchRequest {
                request_id: 9,
                topic_id: topic,
                partition_id: partition,
                start_offset: start,
                max_bytes: 1024 * 1024,
                mode: FetchMode::Ordered,
            })
            .expect("exact retained read");
        assert_eq!(actual.len(), 4);
        for (batch, (original, payload)) in actual.iter().zip(&accepted[4..]) {
            assert_eq!(batch.batch_id, original.batch_id);
            assert_eq!(batch.first_offset, original.first_offset);
            assert_eq!(batch.last_offset, original.last_offset);
            assert_eq!(batch.placement, original.placement);
            assert_eq!(&batch.payload, payload);
        }
    };
    read(&engine);
    drop(engine);
    let reopened = StreamEngine::reopen_native_generation_with_retention(
        cfg.clone(),
        limits(),
        retirement_config(),
        identity,
    )
    .expect("exact first reopen");
    read(&reopened);
    let end = LogicalOffset::new(8);
    assert_eq!(
        reopened
            .truncate_partition(scope, end)
            .expect("rotate and fully reclaim")
            .log_start,
        end
    );
    let complete = snapshot(&directory.0);
    assert_eq!(
        complete.prefixes.len(),
        3,
        "journal and one empty anchor per shard"
    );
    for prefix in complete
        .prefixes
        .iter()
        .filter(|prefix| prefix.key != FileKey::Coordinator)
    {
        assert!(!prefix.planned && prefix.bytes == 0);
        assert_eq!(
            fs::metadata(prefix.key.path(&directory.0))
                .expect("actual active pack")
                .len(),
            0
        );
    }
    assert_eq!(
        reopened
            .truncate_partition(scope, end)
            .expect("idempotent floor")
            .log_start,
        end
    );
    drop(reopened);
    let reopened = StreamEngine::reopen_native_generation_with_retention(
        cfg,
        limits(),
        retirement_config(),
        identity,
    )
    .expect("exact reopen after full reclaim");
    let actual = reopened
        .append(request(9))
        .expect("new append after full reclaim");
    assert_eq!(actual.first_offset, end);
    assert_eq!(actual.batch_id.get(), 8);
    assert_eq!(actual.placement.sequence.get(), 8);
    assert_eq!(
        reopened.native_generation_id().expect("still available"),
        Some(identity)
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn legacy_open_refuses_surviving_later_shard_marker_before_coordinator_repair() {
    use std::io::Write;

    let directory = Directory::new();
    let mut cfg = config(&directory.0);
    cfg.shard_count = 2;
    let engine = StreamEngine::initialize_native_generation_with_retention(
        cfg.clone(),
        limits(),
        retirement_config(),
    )
    .expect("original two-shard generation");
    engine
        .create_topic(TopicConfig {
            topic_id: TopicId::new(1),
            partitions: 1,
            shards: None,
        })
        .expect("actual native journal configuration");
    engine.append(request(1)).expect("actual acknowledged WAL");
    drop(engine);
    fs::remove_file(directory.0.join(SNAPSHOT_NAME)).expect("missing root generation metadata");
    fs::remove_file(
        directory
            .0
            .join("shards/shard-0/.native-generation-required-v1"),
    )
    .expect("missing first marker");
    let remaining = directory
        .0
        .join("shards/shard-1/.native-generation-required-v1");
    assert!(remaining.is_file());
    let journal = directory.0.join("coordinator.ssj");
    let mut tail = OpenOptions::new()
        .append(true)
        .open(&journal)
        .expect("actual journal");
    tail.write_all(&[0]).expect("unacknowledged partial tail");
    tail.sync_all().expect("fixture sync");
    drop(tail);
    let bytes = fs::read(&journal).expect("before");
    cfg.shard_count = 1;
    assert!(
        StreamEngine::open(cfg.clone()).is_err(),
        "reduced configuration cannot hide the marker"
    );
    assert!(shardlog::CoordinatorJournal::open(&journal).is_err());
    let original = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&journal)
        .expect("existing writable coordinator descriptor");
    assert!(
        shardlog::CoordinatorJournal::open_existing_file_until(
            journal.clone(),
            original,
            std::time::Instant::now() + Duration::from_secs(5),
        )
        .is_err()
    );
    let admitted = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&journal)
        .expect("existing admitted coordinator descriptor");
    assert!(matches!(
        shardlog::CoordinatorJournal::open_existing_with_namespace_admission_until(
            journal.clone(),
            admitted,
            std::time::Instant::now() + Duration::from_secs(5),
            |_| Ok(()),
        ),
        Err(shardlog::StorageError::InvalidInput(ref reason))
            if reason == "native generation requires its original integrity owner"
    ));
    assert!(matches!(
        ShardStore::open_with_namespace_admission(
            ShardStoreConfig {
                shard_id: ShardId::new(0),
                directory: directory.0.join("shards/shard-0"),
                target_pack_bytes: cfg.target_pack_bytes,
                max_batch_bytes: cfg.max_batch_bytes,
            },
            None,
            Some(std::time::Instant::now() + Duration::from_secs(5)),
            |_| Ok(()),
        ),
        Err(shardlog::StorageError::InvalidInput(ref reason))
            if reason == "native generation requires its original integrity owner"
    ));
    let bounded = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&journal)
        .expect("existing bounded coordinator descriptor");
    let mut attempted_stream = false;
    assert!(matches!(
        shardlog::CoordinatorJournal::open_existing_with_namespace_admission_until(
            journal.clone(),
            bounded,
            std::time::Instant::now() + Duration::from_secs(5),
            |probe| match probe.operation {
                shardlog::NativeNamespaceOperation::LookupMarker => Ok(()),
                shardlog::NativeNamespaceOperation::OpenDirectory => {
                    attempted_stream = true;
                    Err(shardlog::StorageError::LimitExceeded("directory buffer".into()))
                }
                shardlog::NativeNamespaceOperation::NextEntry => {
                    panic!("directory entries require admission to open its stream")
                }
            },
        ),
        Err(shardlog::StorageError::LimitExceeded(ref reason)) if reason == "directory buffer"
    ));
    assert!(attempted_stream, "directory open must request admission");
    assert_eq!(fs::read(&journal).expect("original tail"), bytes);
    fs::remove_file(&journal).expect("missing coordinator fixture");
    assert!(StreamEngine::open(cfg).is_err());
    assert!(shardlog::CoordinatorJournal::open(&journal).is_err());
    assert!(!journal.exists());
    assert!(remaining.is_file());
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn retention_base_snapshot_limits_refuse_before_creating_storage() {
    for (wire_bytes, read_bytes) in [(360, 189), (378, 180)] {
        let directory = Directory::new();
        let bounded = NativeGenerationLimits {
            max_files: 2,
            max_encoded_snapshot_bytes: wire_bytes,
            max_recovery_bytes: read_bytes,
            ..limits()
        };
        let mut retirement = retirement_config();
        retirement.limits.max_packs = 1;
        retirement.limits.max_prior_checkpoints = 1;
        assert!(matches!(
            StreamEngine::initialize_native_generation_with_retention(
                config(&directory.0),
                bounded,
                retirement
            ),
            Err(crate::EngineError::InvalidConfig(_))
        ));
        assert!(
            !directory.0.exists(),
            "reject before creating a generation directory"
        );
    }
}

#[test]
fn genuine_async_ack_rotation_and_reopen_preserve_exact_native_prefixes() {
    let directory = Directory::new();
    let (engine, identity) = native(&directory.0);
    assert!(
        StreamEngine::reopen_native_generation(config(&directory.0), limits(), identity).is_err(),
        "concurrent owner cannot enter recovery"
    );
    let engine = Arc::new(engine);
    let accepted = std::thread::scope(|scope| {
        let mut joins = Vec::new();
        for worker in 0..4u128 {
            let engine = Arc::clone(&engine);
            joins.push(scope.spawn(move || {
                let mut accepted = Vec::new();
                for index in 1..=4u128 {
                    let request = request(worker * 4 + index);
                    let payload = request.payload.clone();
                    let ack = engine.append(request).expect("actual async native ACK");
                    accepted.push((ack, payload));
                }
                accepted
            }));
        }
        joins
            .into_iter()
            .flat_map(|join| join.join().expect("actual append worker fixture joined"))
            .collect::<Vec<_>>()
    });
    assert!(
        accepted
            .iter()
            .any(|(ack, _)| ack.placement.virtual_lane_id.get() == 1)
    );
    engine.sync().expect("actual all-shard barrier");
    assert_actual_prefixes(&directory.0);
    let committed = snapshot(&directory.0);
    assert!(
        committed
            .prefixes
            .iter()
            .all(|prefix| !matches!(prefix.key, FileKey::Pack { shard, .. } if shard != 0)),
        "physical owner is shard0, independently of the two virtual lanes"
    );
    assert!(
        committed
            .prefixes
            .iter()
            .filter(|prefix| matches!(prefix.key, FileKey::Pack { .. }))
            .count()
            > 1,
        "fixture exercised real physical rotation"
    );
    drop(engine);
    let recovered =
        StreamEngine::reopen_native_generation(config(&directory.0), limits(), identity)
            .expect("same original generation, full pre-repair prefix validation");
    let fetched = recovered
        .fetch(FetchRequest {
            request_id: 1,
            topic_id: TopicId::new(1),
            partition_id: LogicalPartitionId::new(0),
            start_offset: LogicalOffset::new(0),
            max_bytes: 1024 * 1024,
            mode: FetchMode::Ordered,
        })
        .expect("actual recovered fetch");
    assert_eq!(fetched.len(), 16);
    for (index, batch) in fetched.iter().enumerate() {
        assert_eq!(
            batch.first_offset.get(),
            u64::try_from(index).expect("offset")
        );
        assert_eq!(batch.payload.len(), 256);
        let (ack, payload) = accepted
            .iter()
            .find(|(ack, _)| ack.first_offset == batch.first_offset)
            .expect("independently retained original ACK");
        assert_eq!(batch.batch_id, ack.batch_id);
        assert_eq!(batch.last_offset, ack.last_offset);
        assert_eq!(batch.placement, ack.placement);
        assert_eq!(&batch.payload, payload);
    }
    recovered
        .append(request(17))
        .expect("continue original source after reopen");
    assert_actual_prefixes(&directory.0);
}

#[test]
fn native_selective_pack_loss_reset_truncation_and_control_loss_refuse_before_repair() {
    for damage in 0..5 {
        let directory = Directory::new();
        let (engine, identity) = native(&directory.0);
        engine.append(request(1)).expect("original real ACK");
        drop(engine);
        let ledger =
            fs::read(directory.0.join(SNAPSHOT_NAME)).expect("original committed obligations");
        let key = snapshot(&directory.0)
            .prefixes
            .into_iter()
            .find(|prefix| !prefix.planned && matches!(prefix.key, FileKey::Pack { .. }))
            .expect("actual acknowledged pack")
            .key;
        let damaged = if damage == 4 {
            FileKey::Coordinator.path(&directory.0)
        } else {
            key.path(&directory.0)
        };
        match damage {
            0 | 4 => fs::remove_file(&damaged).expect("selective native file deletion"),
            1 => OpenOptions::new()
                .write(true)
                .open(&damaged)
                .expect("actual pack")
                .set_len(0)
                .expect("WAL-only reset"),
            2 => OpenOptions::new()
                .write(true)
                .open(&damaged)
                .expect("actual pack")
                .set_len(7)
                .expect("partial native frame truncation"),
            3 => {
                let mut bytes = fs::read(&damaged).expect("actual SSE8 bytes");
                bytes[0] ^= 1;
                fs::write(&damaged, bytes).expect("actual native prefix corruption");
            }
            _ => unreachable!("finite fixture cases"),
        }
        let before = fs::read(&damaged).ok();
        assert!(
            StreamEngine::reopen_native_generation(config(&directory.0), limits(), identity)
                .is_err()
        );
        assert_eq!(
            fs::read(&damaged).ok(),
            before,
            "no repair or empty-pack recreation"
        );
        assert_eq!(
            fs::read(directory.0.join(SNAPSHOT_NAME)).expect("retained ledger"),
            ledger
        );
        assert!(
            StreamEngine::open(config(&directory.0)).is_err(),
            "legacy cannot bypass recognizable profile"
        );
    }
}

#[test]
fn whole_generation_replacement_wrong_expectation_and_unknown_pack_refuse() {
    let directory = Directory::new();
    let (engine, identity) = native(&directory.0);
    engine.append(request(1)).expect("original ACK");
    drop(engine);
    let mut changed = identity.bytes();
    changed[0] ^= 1;
    let wrong = NativeGenerationId::from_bytes(changed).expect("non-nil distinct expectation");
    assert!(StreamEngine::reopen_native_generation(config(&directory.0), limits(), wrong).is_err());
    let extra = directory
        .0
        .join("shards/shard-0/pack-00000000000000009999.sse");
    fs::write(&extra, []).expect("unrecorded empty WAL pack");
    assert!(
        StreamEngine::reopen_native_generation(config(&directory.0), limits(), identity).is_err()
    );
    assert!(extra.exists(), "unknown file is not cleaned up");
    fs::remove_dir_all(&directory.0).expect("whole original generation removed");
    assert!(
        StreamEngine::reopen_native_generation(config(&directory.0), limits(), identity).is_err()
    );
    assert!(
        !directory.0.join("coordinator.ssj").exists(),
        "no new control generation minted"
    );
    let fresh = StreamEngine::initialize_native_generation(config(&directory.0), limits())
        .expect("explicit fresh initialization after whole source removal");
    let fresh_id = fresh
        .native_generation_id()
        .expect("new available source")
        .expect("installed");
    assert_ne!(
        fresh_id, identity,
        "explicit reset cannot retain old incarnation"
    );
    let independent = Directory::new();
    let other = StreamEngine::initialize_native_generation(config(&independent.0), limits())
        .expect("independent genuine native source");
    assert_ne!(
        other
            .native_generation_id()
            .expect("available")
            .expect("installed"),
        fresh_id
    );
    drop(other);
    drop(fresh);
}

#[test]
fn real_native_sync_metadata_failure_latches_unknown_without_rewriting_old_ledger() {
    let directory = Directory::new();
    let cfg = config(&directory.0);
    let opening = Opening::prepare(&cfg, limits(), None, false).expect("actual original leases");
    let mut store = ShardStore::open_under_census_with_prefix(
        ShardStoreConfig {
            directory: directory.0.join("shards/shard-0"),
            shard_id: ShardId::new(0),
            target_pack_bytes: cfg.target_pack_bytes,
            max_batch_bytes: cfg.max_batch_bytes,
        },
        opening.guard(ShardId::new(0)).expect("original lease"),
        opening.generation.observer(),
    )
    .expect("real native SSE8 store");
    let reservation = shard_stream_core::Reservation {
        topic_id: TopicId::new(1),
        partition_id: LogicalPartitionId::new(0),
        batch_id: shard_stream_core::BatchId::new(0),
        first_offset: LogicalOffset::new(0),
        last_offset: LogicalOffset::new(0),
        record_count: std::num::NonZeroU32::new(1).expect("one native record"),
        placement: shard_stream_core::Placement {
            virtual_lane_id: ShardId::new(0),
            ring_epoch: shard_stream_core::RingEpoch::new(1),
            leader_epoch: shard_stream_core::LeaderEpoch::new(1),
            sequence: shard_stream_core::PlacementSequence::new(0),
        },
    };
    store
        .append(
            reservation,
            None,
            b"actual SSE8 accepted-but-not-yet-synced",
            false,
        )
        .expect("native physical append, no durable ACK");
    let before = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("old durable plan");
    fs::write(
        directory.0.join(TEMPORARY_NAME),
        b"existing unsettled candidate",
    )
    .expect("actual metadata collision");
    assert!(
        store.sync().is_err(),
        "actual file sync cannot bypass failed metadata settlement"
    );
    assert!(
        opening.generation.identity().is_err(),
        "uncertainty is sticky"
    );
    assert!(store.append(reservation, None, b"retry", true).is_err());
    assert_eq!(
        fs::read(directory.0.join(SNAPSHOT_NAME)).expect("old committed metadata"),
        before
    );
}

#[test]
fn genuine_metadata_settlement_failure_cannot_become_cached_or_empty_barrier_success() {
    let directory = Directory::new();
    let (engine, _) = native(&directory.0);
    let mut first = request(1);
    first.producer = Some(shard_stream_protocol::ProducerIdentity {
        producer_id: 91,
        epoch: 0,
        first_sequence: 0,
        event_id: None,
    });
    engine
        .append(first.clone())
        .expect("actual original immutable producer ACK");
    let metadata = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("committed old ledger");
    fs::write(
        directory.0.join(TEMPORARY_NAME),
        b"actual unresolved publication candidate",
    )
    .expect("genuine next-metadata CreateNew conflict");
    assert!(
        engine.append(request(2)).is_err(),
        "data may persist but failed ledger cannot ACK"
    );
    assert!(
        engine.native_generation_id().is_err(),
        "source owner retains uncertainty"
    );
    assert!(
        engine.append(first).is_err(),
        "cached path cannot bypass unavailable generation"
    );
    assert!(
        engine.sync().is_err(),
        "empty sync request cannot hide unavailable ledger"
    );
    assert_eq!(
        fs::read(directory.0.join(SNAPSHOT_NAME)).expect("original obligations retained"),
        metadata
    );
}

#[test]
fn initial_profile_refuses_retention_and_excess_ticket_group_before_wal_effects() {
    let directory = Directory::new();
    let (engine, identity) = native(&directory.0);
    engine.append(request(1)).expect("real source ACK");
    let before = fs::read(directory.0.join("coordinator.ssj")).expect("actual control bytes");
    assert!(
        engine
            .truncate_partition(
                TopicPartition::new(TopicId::new(1), LogicalPartitionId::new(0)),
                LogicalOffset::new(1)
            )
            .is_err()
    );
    assert_eq!(
        fs::read(directory.0.join("coordinator.ssj")).expect("no checkpoint effect"),
        before
    );
    drop(engine);
    let mut short = limits();
    short.max_pending_tickets = 1;
    let opening =
        Opening::prepare(&config(&directory.0), short, Some(identity), false).expect("same source");
    let mut store = ShardStore::open_under_census_with_prefix(
        ShardStoreConfig {
            directory: directory.0.join("shards/shard-0"),
            shard_id: ShardId::new(0),
            target_pack_bytes: 1024,
            max_batch_bytes: 64 * 1024,
        },
        opening.guard(ShardId::new(0)).expect("same lease"),
        opening.generation.observer(),
    )
    .expect("same native source");
    let mut first = store
        .catalog()
        .into_iter()
        .next()
        .expect("actual original batch")
        .reservation;
    first.batch_id = shard_stream_core::BatchId::new(10);
    first.first_offset = LogicalOffset::new(10);
    first.last_offset = LogicalOffset::new(10);
    first.placement.sequence = shard_stream_core::PlacementSequence::new(10);
    let mut second = first;
    second.batch_id = shard_stream_core::BatchId::new(11);
    second.first_offset = LogicalOffset::new(11);
    second.last_offset = LogicalOffset::new(11);
    second.placement.sequence = shard_stream_core::PlacementSequence::new(11);
    second.placement.virtual_lane_id = ShardId::new(1);
    let one = store
        .prepare_append(first, None, Bytes::from_static(b"one"))
        .expect("native frame one");
    let two = store
        .prepare_append(second, None, Bytes::from_static(b"two"))
        .expect("native frame two");
    let packs = snapshot(&directory.0)
        .prefixes
        .into_iter()
        .filter(|prefix| matches!(prefix.key, FileKey::Pack { .. }))
        .map(|prefix| {
            let path = prefix.key.path(&directory.0);
            let bytes = fs::read(&path).expect("actual pack bytes");
            (path, bytes)
        })
        .collect::<Vec<_>>();
    assert!(store.append_prepared_group(&[&one, &two], true).is_err());
    for (path, before) in packs {
        assert_eq!(fs::read(path).expect("no WAL group effect"), before);
    }
    assert!(
        opening.generation.identity().is_ok(),
        "pre-entry capacity refusal is reusable"
    );
    drop(store);
    drop(opening);
    let opening = Opening::prepare(&config(&directory.0), limits(), Some(identity), false)
        .expect("same actual source with sufficient explicit capacity");
    let mut store = ShardStore::open_under_census_with_prefix(
        ShardStoreConfig {
            directory: directory.0.join("shards/shard-0"),
            shard_id: ShardId::new(0),
            target_pack_bytes: 1024,
            max_batch_bytes: 64 * 1024,
        },
        opening.guard(ShardId::new(0)).expect("same actual lease"),
        opening.generation.observer(),
    )
    .expect("same real native writer");
    store
        .append_prepared_group(&[&one, &two], true)
        .expect("actual multi-frame vectored write and physical sync");
    assert_eq!(store.catalog().len(), 3);
    assert_actual_prefixes(&directory.0);
    assert!(
        opening
            .generation
            .lock()
            .expect("same manager")
            .pending
            .is_empty()
    );
}

#[test]
fn ordinary_owned_census_refuses_recognizable_profile_under_original_budget_before_repair() {
    let directory = Directory::new();
    let (engine, _) = native(&directory.0);
    engine
        .append(request(1))
        .expect("actual acknowledged native content");
    drop(engine);
    let before = fs::read(directory.0.join("coordinator.ssj")).expect("real coordinator bytes");
    let owner = DirectoryOwnership::acquire(&directory.0).expect("same actual native custody");
    let limits = crate::NativeRecoveryLimits {
        max_files: 64,
        max_entries: 4096,
        max_read_bytes: 4 * 1024 * 1024,
        max_declared_bytes: 4 * 1024 * 1024,
        max_work_bytes: 16 * 1024 * 1024,
        max_frame_bytes: 64 * 1024,
        max_manifest_bytes: 4096,
        max_partial_tail_bytes: 64 * 1024,
        max_path_bytes: 8192,
    };
    let error = crate::NativeRecoveryCensus::read_for_engine(
        config(&directory.0),
        owner.clone(),
        None,
        limits,
        std::time::Instant::now() + Duration::from_secs(30),
    )
    .expect_err("initial profile has no owned restoration installation");
    assert_eq!(
        fs::read(directory.0.join("coordinator.ssj")).expect("no native repair"),
        before
    );
    drop(owner);
    assert!(
        DirectoryOwnership::acquire(&directory.0).is_err(),
        "actual failed attempt retains custody"
    );
    drop(error);
    drop(DirectoryOwnership::acquire(&directory.0).expect("released after actual refusal cleanup"));
}

#[test]
fn real_synced_unacknowledged_tail_is_anchored_before_recovered_catalog_can_ack() {
    let directory = Directory::new();
    let (engine, identity) = native(&directory.0);
    engine.append(request(1)).expect("original durable ACK");
    drop(engine);
    let cfg = config(&directory.0);
    let opening =
        Opening::prepare(&cfg, limits(), Some(identity), false).expect("same original source");
    let mut store = ShardStore::open_under_census_with_prefix(
        ShardStoreConfig {
            directory: directory.0.join("shards/shard-0"),
            shard_id: ShardId::new(0),
            target_pack_bytes: cfg.target_pack_bytes,
            max_batch_bytes: cfg.max_batch_bytes,
        },
        opening.guard(ShardId::new(0)).expect("original lease"),
        opening.generation.observer(),
    )
    .expect("same actual native writer");
    let mut next = store
        .catalog()
        .into_iter()
        .next()
        .expect("original reservation")
        .reservation;
    next.batch_id = shard_stream_core::BatchId::new(next.batch_id.get() + 1);
    next.first_offset = LogicalOffset::new(next.last_offset.get() + 1);
    next.last_offset = next.first_offset;
    next.placement.sequence =
        shard_stream_core::PlacementSequence::new(next.placement.sequence.get() + 1);
    next.placement.virtual_lane_id = ShardId::new(
        u32::try_from(next.placement.sequence.get() % u64::from(cfg.virtual_lane_count))
            .expect("actual native ring lane"),
    );
    store
        .append(
            next,
            Some(shardlog::ProducerSequence {
                producer_id: 88,
                epoch: 0,
                first_sequence: 0,
                event_id: None,
                digest_algorithm: shardlog::DIGEST_XXH3_128,
                payload_digest: xxhash_rust::xxh3::xxh3_128(
                    b"valid original native tail before ledger settlement",
                )
                .to_le_bytes(),
            }),
            b"valid original native tail before ledger settlement",
            false,
        )
        .expect("real native write without an ACK");
    // This is the actual crash window: native data sync succeeded but no
    // observer ticket has settled or exposed a durable result.
    store
        .active_file_clone()
        .expect("same actual active file")
        .sync_data()
        .expect("real data sync");
    let before = snapshot(&directory.0);
    let active = before
        .prefixes
        .iter()
        .find(|prefix| matches!(prefix.key, FileKey::Pack { .. }))
        .expect("original pack obligation");
    assert!(
        fs::metadata(active.key.path(&directory.0))
            .expect("actual longer pack")
            .len()
            > active.bytes
    );
    drop(store);
    assert!(
        opening.generation.identity().is_err(),
        "dropped entered ticket retains original unknown state"
    );
    drop(opening);
    let reopened = StreamEngine::reopen_native_generation(cfg, limits(), identity)
        .expect("real scanner validates and settles unknown complete tail");
    let after = snapshot(&directory.0);
    for prefix in after.prefixes.iter().filter(|prefix| !prefix.planned) {
        assert_eq!(
            prefix.bytes,
            fs::metadata(prefix.key.path(&directory.0))
                .expect("real source")
                .len(),
            "recovered cached success cannot precede its prefix anchor"
        );
    }
    let fetched = reopened
        .fetch(FetchRequest {
            request_id: 2,
            topic_id: TopicId::new(1),
            partition_id: LogicalPartitionId::new(0),
            start_offset: LogicalOffset::new(0),
            max_bytes: 1024 * 1024,
            mode: FetchMode::Ordered,
        })
        .expect("real recovered query");
    assert_eq!(fetched.len(), 2);
    assert_eq!(
        fetched[1].payload.as_ref(),
        b"valid original native tail before ledger settlement"
    );
    let before_cached =
        fs::read(directory.0.join(SNAPSHOT_NAME)).expect("already settled recovered tail");
    let mut retry = request(42);
    retry.payload = Bytes::from_static(b"valid original native tail before ledger settlement");
    retry.producer = Some(shard_stream_protocol::ProducerIdentity {
        producer_id: 88,
        epoch: 0,
        first_sequence: 0,
        event_id: None,
    });
    let cached = reopened
        .append(retry)
        .expect("actual recovered immutable producer success");
    assert_eq!(cached.batch_id, next.batch_id);
    assert_eq!(cached.first_offset, next.first_offset);
    assert_eq!(
        fs::read(directory.0.join(SNAPSHOT_NAME)).expect("cached path needs no append"),
        before_cached
    );
    assert_actual_prefixes(&directory.0);
}

#[test]
fn missing_middle_and_all_retained_packs_refuse_with_same_control_and_survivors_untouched() {
    for all in [false, true] {
        let directory = Directory::new();
        let (engine, identity) = native(&directory.0);
        for id in 1..=8 {
            engine
                .append(request(id))
                .expect("real acknowledged retained batch");
        }
        drop(engine);
        let packs = snapshot(&directory.0)
            .prefixes
            .into_iter()
            .filter(|prefix| !prefix.planned && matches!(prefix.key, FileKey::Pack { .. }))
            .map(|prefix| prefix.key.path(&directory.0))
            .collect::<Vec<_>>();
        assert!(packs.len() >= 3, "actual retained middle pack exists");
        let control = fs::read(directory.0.join("coordinator.ssj")).expect("same real control");
        let metadata = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("same obligations");
        if all {
            for path in &packs {
                fs::remove_file(path).expect("actual all-pack reset");
            }
        } else {
            fs::remove_file(&packs[packs.len() / 2]).expect("actual middle-pack loss");
        }
        let before = packs
            .iter()
            .map(|path| (path, fs::read(path).ok()))
            .collect::<Vec<_>>();
        assert!(
            StreamEngine::reopen_native_generation(config(&directory.0), limits(), identity)
                .is_err()
        );
        for (path, bytes) in before {
            assert_eq!(fs::read(path).ok(), bytes, "no cleanup or recreation");
        }
        assert_eq!(
            fs::read(directory.0.join("coordinator.ssj")).expect("same control retained"),
            control
        );
        assert_eq!(
            fs::read(directory.0.join(SNAPSHOT_NAME)).expect("same ledger retained"),
            metadata
        );
    }
}

#[test]
fn missing_or_corrupt_metadata_refuses_initialization_reopen_and_legacy_downgrade() {
    for missing in [false, true] {
        let directory = Directory::new();
        let (engine, identity) = native(&directory.0);
        engine.append(request(1)).expect("actual original ACK");
        drop(engine);
        let control = fs::read(directory.0.join("coordinator.ssj")).expect("real native control");
        if missing {
            fs::remove_file(directory.0.join(SNAPSHOT_NAME)).expect("metadata-only loss");
        } else {
            let mut bytes = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("real metadata");
            bytes[8] ^= 1;
            fs::write(directory.0.join(SNAPSHOT_NAME), bytes).expect("actual corruption");
        }
        let before = fs::read(directory.0.join(SNAPSHOT_NAME)).ok();
        assert!(
            StreamEngine::reopen_native_generation(config(&directory.0), limits(), identity)
                .is_err()
        );
        assert!(
            StreamEngine::initialize_native_generation(config(&directory.0), limits()).is_err()
        );
        assert!(
            StreamEngine::open(config(&directory.0)).is_err(),
            "retained shard marker forbids downgrade"
        );
        assert_eq!(fs::read(directory.0.join(SNAPSHOT_NAME)).ok(), before);
        assert_eq!(
            fs::read(directory.0.join("coordinator.ssj")).expect("no control repair"),
            control
        );
    }
}

#[test]
fn oversized_valid_and_torn_pack_tails_refuse_before_an_earlier_control_tail_is_repaired() {
    use std::io::Write;
    for torn in [false, true] {
        let directory = Directory::new();
        let (engine, identity) = native(&directory.0);
        engine
            .append(request(1))
            .expect("original acknowledged real frame");
        drop(engine);
        let cfg = config(&directory.0);
        let opening =
            Opening::prepare(&cfg, limits(), Some(identity), false).expect("same original source");
        let mut store = ShardStore::open_under_census_with_prefix(
            ShardStoreConfig {
                directory: directory.0.join("shards/shard-0"),
                shard_id: ShardId::new(0),
                target_pack_bytes: cfg.target_pack_bytes,
                max_batch_bytes: cfg.max_batch_bytes,
            },
            opening
                .guard(ShardId::new(0))
                .expect("original native lease"),
            opening.generation.observer(),
        )
        .expect("actual native writer");
        let mut next = store
            .catalog()
            .into_iter()
            .next()
            .expect("real original frame")
            .reservation;
        next.batch_id = shard_stream_core::BatchId::new(next.batch_id.get() + 1);
        next.first_offset = LogicalOffset::new(next.last_offset.get() + 1);
        next.last_offset = next.first_offset;
        next.placement.sequence =
            shard_stream_core::PlacementSequence::new(next.placement.sequence.get() + 1);
        next.placement.virtual_lane_id = ShardId::new(
            u32::try_from(next.placement.sequence.get() % u64::from(cfg.virtual_lane_count))
                .expect("real native lane"),
        );
        store
            .append(next, None, &[31; 8192], false)
            .expect("genuine complete valid native frame without acknowledgement");
        let tail = store.active_file_clone().expect("actual native descriptor");
        if torn {
            tail.set_len(tail.metadata().expect("actual full frame length").len() - 1)
                .expect("retain actual incomplete final native frame");
        }
        tail.sync_data().expect("real synced unacknowledged tail");
        drop(tail);
        drop(store);
        drop(opening);
        let control = directory.0.join("coordinator.ssj");
        let mut actual = OpenOptions::new()
            .append(true)
            .open(&control)
            .expect("actual control file");
        actual.write_all(b"SSJ").expect("actual short native tail");
        actual.sync_all().expect("real control tail sync");
        drop(actual);
        let before = snapshot(&directory.0)
            .prefixes
            .into_iter()
            .map(|prefix| {
                let path = prefix.key.path(&directory.0);
                let body = fs::read(&path).expect("every real native source");
                (path, body)
            })
            .collect::<Vec<_>>();
        let metadata =
            fs::read(directory.0.join(SNAPSHOT_NAME)).expect("original committed ledger");
        let mut short = limits();
        short.max_recovery_bytes = 4096;
        let error = match StreamEngine::reopen_native_generation(cfg.clone(), short, identity) {
            Ok(_) => panic!("oversized complete physical source must refuse"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("full input exceeds original allowance"),
            "the global input preflight is the causal refusal: {error}"
        );
        for (path, body) in &before {
            assert_eq!(fs::read(path).expect("no scanner repair effect"), *body);
        }
        assert_eq!(
            fs::read(directory.0.join(SNAPSHOT_NAME)).expect("no ledger effect"),
            metadata
        );
        let reopened = StreamEngine::reopen_native_generation(cfg, limits(), identity)
            .expect("same admitted valid/torn tails retain native recovery semantics");
        assert_eq!(
            fs::read(&control).expect("native torn tail repaired").len(),
            before
                .iter()
                .find(|(path, _)| path == &control)
                .expect("original control")
                .1
                .len()
                - 3
        );
        assert_actual_prefixes(&directory.0);
        let batches = reopened
            .fetch(FetchRequest {
                request_id: 912,
                topic_id: TopicId::new(1),
                partition_id: LogicalPartitionId::new(0),
                start_offset: LogicalOffset::new(0),
                max_bytes: 1024 * 1024,
                mode: FetchMode::Ordered,
            })
            .expect("actual recovered native query");
        assert_eq!(batches.len(), if torn { 1 } else { 2 });
        if !torn {
            assert_eq!(batches[1].payload.as_ref(), &[31; 8192]);
        }
    }
}

#[test]
fn oversized_actual_coordinator_tail_refuses_before_any_decode_or_ledger_adoption() {
    let directory = Directory::new();
    let (engine, identity) = native(&directory.0);
    engine
        .append(request(1))
        .expect("genuine original data acknowledgement");
    drop(engine);
    let cfg = config(&directory.0);
    let opening =
        Opening::prepare(&cfg, limits(), Some(identity), false).expect("actual original owner");
    let path = directory.0.join("coordinator.ssj");
    let (mut journal, _) =
        shardlog::CoordinatorJournal::open_with_prefix(&path, opening.generation.observer())
            .expect("actual original native journal");
    for epoch in 2..130 {
        journal
            .append(
                &shardlog::JournalEvent::Configure {
                    topic_partition: TopicPartition::new(
                        TopicId::new(1),
                        LogicalPartitionId::new(0),
                    ),
                    ring_epoch: shard_stream_core::RingEpoch::new(epoch),
                    shards: vec![ShardId::new(0), ShardId::new(1)],
                },
                false,
            )
            .expect("genuine complete SSJ3 frame without acknowledgement");
    }
    std::fs::File::open(&path)
        .expect("actual coordinator descriptor")
        .sync_all()
        .expect("real native tail data sync");
    let before = fs::read(&path).expect("full actual native coordinator bytes");
    let metadata = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("original source obligation");
    drop(journal);
    drop(opening);
    let mut short = limits();
    short.max_recovery_bytes = 4096;
    let error = match StreamEngine::reopen_native_generation(cfg, short, identity) {
        Ok(_) => panic!("oversized actual coordinator tail must refuse"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("full input exceeds original allowance"),
        "native codec input is refused before scanner allocation: {error}"
    );
    assert_eq!(fs::read(path).expect("no native source change"), before);
    assert_eq!(
        fs::read(directory.0.join(SNAPSHOT_NAME)).expect("no ledger adoption"),
        metadata
    );
}
