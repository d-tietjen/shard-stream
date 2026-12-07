//! Metadata/content-anchor units; full native-engine integration fixtures follow.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use super::*;

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

pub(super) struct Directory(pub(super) PathBuf);

impl Directory {
    pub(super) fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let sequence = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        Self(std::env::temp_dir().join(format!(
            "shard-stream-generation-unit-{}-{nonce}-{sequence}",
            std::process::id()
        )))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        if self.0.exists() {
            fs::remove_dir_all(&self.0).expect("remove owned fixture directory");
        }
    }
}

fn limits() -> NativeGenerationLimits {
    NativeGenerationLimits {
        max_files: 8,
        max_encoded_snapshot_bytes: 2048,
        max_pending_tickets: 16,
        max_recovery_bytes: 1024 * 1024,
        max_read_calls: 256,
        read_buffer_bytes: 64,
    }
}

fn planned(key: FileKey) -> Prefix {
    Prefix {
        key,
        planned: true,
        bytes: 0,
        digest: *blake3::hash(&[]).as_bytes(),
    }
}

fn commit_bytes(generation: &Generation, key: FileKey, bytes: &[u8]) {
    generation
        .plan_file(key)
        .expect("durable pre-creation plan");
    let path = key.path(&generation.root);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("fixture parents");
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .expect("fixture file");
    file.write_all(bytes).expect("actual fixture bytes");
    file.sync_all().expect("actual fixture data sync");
    generation
        .settle_prefix(
            planned(key),
            Prefix {
                key,
                planned: false,
                bytes: u64::try_from(bytes.len()).expect("fixture length"),
                digest: *blake3::hash(bytes).as_bytes(),
            },
        )
        .expect("actual metadata settlement after sync");
}

#[test]
fn strict_snapshot_codec_rejects_count_checksum_duplicates_and_nil_identity() {
    let snapshot = Snapshot {
        generation: NativeGenerationId([7; 16]),
        revision: 3,
        shards: 2,
        lanes: 4,
        prefixes: vec![
            planned(FileKey::Coordinator),
            planned(FileKey::Pack {
                shard: 1,
                sequence: 9,
            }),
        ],
        retention: None,
    };
    let encoded = snapshot.encode(limits()).expect("encode bounded snapshot");
    assert_eq!(
        Snapshot::decode(&encoded, limits()).expect("decode snapshot"),
        snapshot
    );
    for length in [0, HEADER_BYTES - 1, encoded.len() - 1] {
        assert!(Snapshot::decode(&encoded[..length], limits()).is_err());
    }
    let mut corrupt_bytes = encoded.clone();
    corrupt_bytes[HEADER_BYTES + 2] ^= 1;
    assert!(Snapshot::decode(&corrupt_bytes, limits()).is_err());
    let mut excessive = encoded.clone();
    excessive[36..40].copy_from_slice(&u32::MAX.to_le_bytes());
    let body = excessive.len() - DIGEST_BYTES;
    let checksum = blake3::hash(&excessive[..body]);
    excessive[body..].copy_from_slice(checksum.as_bytes());
    assert!(Snapshot::decode(&excessive, limits()).is_err());
    let mut duplicate = snapshot.clone();
    duplicate.prefixes[1] = duplicate.prefixes[0];
    assert!(duplicate.encode(limits()).is_err());
    let mut nil = snapshot;
    nil.generation = NativeGenerationId([0; 16]);
    assert!(nil.encode(limits()).is_err());
    let too_small = NativeGenerationLimits {
        max_encoded_snapshot_bytes: 1,
        ..limits()
    };
    assert!(Snapshot::decode(&encoded, too_small).is_err());
}

#[test]
fn real_snapshot_replacement_and_reopen_retain_identity_and_exact_prefixes() {
    let directory = Directory::new();
    let owner = DirectoryOwnership::acquire(&directory.0).expect("actual owner");
    let generation = Generation::initialize(&directory.0, owner.clone(), limits(), 2, 4, false)
        .expect("fresh generation");
    let identity = generation.identity().expect("identity");
    commit_bytes(&generation, FileKey::Coordinator, b"source-control-prefix");
    commit_bytes(
        &generation,
        FileKey::Pack {
            shard: 1,
            sequence: 0,
        },
        b"source-pack-prefix",
    );
    assert!(!directory.0.join(TEMPORARY_NAME).exists());
    drop(generation);
    drop(owner);
    let owner = DirectoryOwnership::acquire(&directory.0).expect("reopen owner");
    let reopened = Generation::reopen(&directory.0, owner, limits(), identity, 2, 4, false)
        .expect("actual prefix validation");
    assert_eq!(reopened.identity().expect("same identity"), identity);
    assert_eq!(
        fs::read(directory.0.join("coordinator.ssj")).expect("original bytes"),
        b"source-control-prefix"
    );
}

#[test]
fn missing_or_truncated_committed_files_refuse_without_recreation_or_repair() {
    for delete in [false, true] {
        let directory = Directory::new();
        let owner = DirectoryOwnership::acquire(&directory.0).expect("owner");
        let generation = Generation::initialize(&directory.0, owner.clone(), limits(), 1, 1, false)
            .expect("generation");
        let key = FileKey::Pack {
            shard: 0,
            sequence: 0,
        };
        commit_bytes(&generation, FileKey::Coordinator, b"control-is-retained");
        commit_bytes(&generation, key, b"complete-accepted-prefix");
        let identity = generation.identity().expect("identity");
        drop(generation);
        drop(owner);
        let pack = key.path(&directory.0);
        if delete {
            fs::remove_file(&pack).expect("actual selective deletion");
        } else {
            OpenOptions::new()
                .write(true)
                .open(&pack)
                .expect("original pack")
                .set_len(3)
                .expect("actual prefix truncation");
        }
        let before = (!delete).then(|| fs::read(&pack).expect("corrupted original"));
        let metadata = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("retained obligations");
        let owner = DirectoryOwnership::acquire(&directory.0).expect("new owner");
        assert!(Generation::reopen(&directory.0, owner, limits(), identity, 1, 1, false).is_err());
        assert_eq!(
            fs::read(directory.0.join(SNAPSHOT_NAME)).expect("unchanged metadata"),
            metadata
        );
        assert_eq!(fs::read(&pack).ok(), before);
        assert_eq!(
            fs::read(directory.0.join("coordinator.ssj")).expect("unchanged control"),
            b"control-is-retained"
        );
    }
}

#[test]
fn conflicting_prefix_transition_poison_is_sticky_and_preserves_committed_metadata() {
    let directory = Directory::new();
    let owner = DirectoryOwnership::acquire(&directory.0).expect("owner");
    let generation =
        Generation::initialize(&directory.0, owner, limits(), 1, 1, false).expect("generation");
    commit_bytes(&generation, FileKey::Coordinator, b"accepted");
    let before = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("committed snapshot");
    let stale = planned(FileKey::Coordinator);
    let wrong = Prefix {
        key: FileKey::Coordinator,
        planned: false,
        bytes: 8,
        digest: [9; 32],
    };
    assert!(generation.settle_prefix(stale, wrong).is_err());
    assert!(generation.identity().is_err());
    assert!(
        generation
            .plan_file(FileKey::Pack {
                shard: 0,
                sequence: 0
            })
            .is_err()
    );
    assert_eq!(
        fs::read(directory.0.join(SNAPSHOT_NAME)).expect("no overwrite"),
        before
    );
}

#[test]
fn capacity_and_uncertain_candidate_refuse_before_adoption() {
    let directory = Directory::new();
    let owner = DirectoryOwnership::acquire(&directory.0).expect("owner");
    let bounded = NativeGenerationLimits {
        max_files: 1,
        ..limits()
    };
    let generation = Generation::initialize(&directory.0, owner.clone(), bounded, 1, 1, false)
        .expect("generation");
    let identity = generation.identity().expect("identity");
    generation
        .plan_file(FileKey::Coordinator)
        .expect("one planned file");
    let before = fs::read(directory.0.join(SNAPSHOT_NAME)).expect("snapshot");
    assert!(
        generation
            .plan_file(FileKey::Pack {
                shard: 0,
                sequence: 0
            })
            .is_err()
    );
    assert!(
        !FileKey::Pack {
            shard: 0,
            sequence: 0
        }
        .path(&directory.0)
        .exists()
    );
    fs::write(
        directory.0.join(TEMPORARY_NAME),
        b"uncertain native candidate",
    )
    .expect("real candidate");
    drop(generation);
    drop(owner);
    let owner = DirectoryOwnership::acquire(&directory.0).expect("reopen owner");
    assert!(Generation::reopen(&directory.0, owner, bounded, identity, 1, 1, false).is_err());
    assert_eq!(
        fs::read(directory.0.join(SNAPSHOT_NAME)).expect("unchanged snapshot"),
        before
    );
    assert_eq!(
        fs::read(directory.0.join(TEMPORARY_NAME)).expect("uncertainty retained"),
        b"uncertain native candidate"
    );
}

#[test]
fn settlement_cross_limit_refuses_before_native_root_creation_and_accepts_boundary() {
    let directory = Directory::new();
    let mut short = limits();
    let bound = u64::try_from(HEADER_BYTES + DIGEST_BYTES + ENTRY_BYTES * short.max_files)
        .expect("finite fixture metadata");
    short.max_recovery_bytes = bound - 1;
    assert!(short.validate().is_err());
    assert!(
        !directory.0.exists(),
        "invalid limits caused no root effect"
    );
    short.max_recovery_bytes = bound;
    short.validate().expect("exact maximum old snapshot fits");
    let config = crate::EngineConfig {
        data_dir: directory.0.clone(),
        object_store_dir: None,
        shard_count: 1,
        virtual_lane_count: 1,
        replication_factor: 1,
        min_in_sync_replicas: 1,
        queue_slots_per_shard: 64,
        queue_bytes_per_shard: 2 * 1024 * 1024,
        target_pack_bytes: 1024,
        max_pack_age: std::time::Duration::from_secs(60),
        max_batch_bytes: 64 * 1024,
        max_fetch_bytes: 1024 * 1024,
        append_linger: std::time::Duration::from_millis(1),
    };
    let insufficient = NativeGenerationLimits {
        max_recovery_bytes: bound - 1,
        ..short
    };
    assert!(
        crate::StreamEngine::initialize_native_generation(config.clone(), insufficient).is_err()
    );
    assert!(
        !directory.0.exists(),
        "actual invalid constructor preceded root custody"
    );
    let engine = crate::StreamEngine::initialize_native_generation(config, short)
        .expect("real fresh engine at sufficient comparison boundary");
    engine
        .create_topic(crate::TopicConfig {
            topic_id: shard_stream_core::TopicId::new(1),
            partitions: 1,
            shards: None,
        })
        .expect("real native write/sync/metadata comparison");
    engine.sync().expect("actual original physical barrier");
    drop(engine);
}

#[test]
fn actual_read_loop_counts_interrupted_and_short_reads_without_renewing_allowance() {
    use std::os::unix::fs::FileExt;
    let directory = Directory::new();
    fs::create_dir_all(&directory.0).expect("owned real directory");
    let path = directory.0.join("actual-read-source");
    fs::write(&path, b"abcdef").expect("real source bytes");
    let file = std::fs::File::open(path).expect("real source descriptor");
    let mut selected = limits();
    selected.max_read_calls = 2;
    let mut work = storage::ReadWork {
        limits: selected,
        bytes: 0,
        calls: 0,
    };
    let mut entries = 0;
    let mut actual_bytes = [0; 6];
    let result = work.read_exact_using(&mut actual_bytes, 0, |buffer, position| {
        entries += 1;
        if entries == 1 {
            return Err(std::io::ErrorKind::Interrupted.into());
        }
        let count = buffer.len().min(2);
        file.read_at(&mut buffer[..count], position)
    });
    assert!(result.is_err(), "third attempt exceeds the original cap");
    assert_eq!(entries, 2, "no uncharged third physical entry");
    assert_eq!(
        work.calls, 2,
        "only actual physical read entries consume calls"
    );
    assert_eq!(work.bytes, 2, "only actual returned bytes were read");
    assert_eq!(&actual_bytes[..2], b"ab");
}
