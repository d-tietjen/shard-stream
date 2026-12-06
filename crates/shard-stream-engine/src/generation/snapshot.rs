//! Strict bounded snapshot codec; ordinary native pack/journal bytes are untouched.

use super::*;

const MAGIC: [u8; 4] = *b"SSG1";
const RETENTION_MAGIC: [u8; 4] = *b"SSG2";

impl Snapshot {
    pub(super) fn copy_with_capacity(
        &self,
        extra_files: usize,
        limits: NativeGenerationLimits,
    ) -> EngineResult<Self> {
        let capacity = self
            .prefixes
            .len()
            .checked_add(extra_files)
            .filter(|n| *n <= limits.max_files)
            .ok_or_else(|| invalid("native generation candidate file count exceeds limit"))?;
        let mut prefixes = Vec::new();
        prefixes
            .try_reserve_exact(capacity)
            .map_err(|_| invalid("native generation candidate allocation failed"))?;
        prefixes.extend_from_slice(&self.prefixes);
        Ok(Self {
            generation: self.generation,
            revision: self
                .revision
                .checked_add(1)
                .ok_or_else(|| invalid("native generation revision exhausted"))?,
            shards: self.shards,
            lanes: self.lanes,
            prefixes,
            retention: self
                .retention
                .as_ref()
                .map(|state| state.copy())
                .transpose()?,
        })
    }

    pub(super) fn encode(&self, limits: NativeGenerationLimits) -> EngineResult<Vec<u8>> {
        self.validate(limits)?;
        let retention_length = self
            .retention
            .as_ref()
            .map_or(Ok(0), retention_wire::RetentionState::wire_len)?;
        let length = self
            .prefixes
            .len()
            .checked_mul(ENTRY_BYTES)
            .and_then(|n| n.checked_add(HEADER_BYTES + DIGEST_BYTES))
            .and_then(|n| n.checked_add(retention_length))
            .ok_or_else(|| invalid("native generation encoded length overflow"))?;
        if length > limits.max_encoded_snapshot_bytes / 2
            || u64::try_from(length).map_or(true, |size| size > limits.max_recovery_bytes)
        {
            return Err(invalid(
                "native generation encoded snapshot exceeds its limits",
            ));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|_| invalid("native generation snapshot allocation failed"))?;
        bytes.extend_from_slice(if self.retention.is_some() {
            &RETENTION_MAGIC
        } else {
            &MAGIC
        });
        bytes.extend_from_slice(&self.generation.0);
        bytes.extend_from_slice(&self.revision.to_le_bytes());
        bytes.extend_from_slice(&self.shards.to_le_bytes());
        bytes.extend_from_slice(&self.lanes.to_le_bytes());
        let count = u32::try_from(self.prefixes.len())
            .map_err(|_| invalid("native generation entry count exceeds u32"))?;
        bytes.extend_from_slice(&count.to_le_bytes());
        for prefix in &self.prefixes {
            let (tag, shard, sequence) = match prefix.key {
                FileKey::Coordinator => (0, 0, 0),
                FileKey::Pack { shard, sequence } => (1, shard, sequence),
            };
            bytes.push(tag);
            bytes.extend_from_slice(&shard.to_le_bytes());
            bytes.extend_from_slice(&sequence.to_le_bytes());
            bytes.push(u8::from(prefix.planned));
            bytes.extend_from_slice(&prefix.bytes.to_le_bytes());
            bytes.extend_from_slice(&prefix.digest);
        }
        if let Some(retention) = &self.retention {
            retention.encode(&mut bytes)?;
        }
        let digest = blake3::hash(&bytes);
        bytes.extend_from_slice(digest.as_bytes());
        Ok(bytes)
    }

    pub(super) fn decode(bytes: &[u8], limits: NativeGenerationLimits) -> EngineResult<Self> {
        limits.validate()?;
        if bytes.len() < HEADER_BYTES + DIGEST_BYTES
            || bytes.len() > limits.max_encoded_snapshot_bytes / 2
        {
            return Err(corrupt(
                "native generation snapshot length is outside its limit",
            ));
        }
        let body_end = bytes.len() - DIGEST_BYTES;
        if blake3::hash(&bytes[..body_end]).as_bytes() != &bytes[body_end..] {
            return Err(corrupt("native generation snapshot checksum mismatch"));
        }
        let mut reader = Reader {
            bytes: &bytes[..body_end],
            offset: 0,
        };
        let has_retention = match reader.take::<4>()? {
            MAGIC => false,
            RETENTION_MAGIC => true,
            _ => return Err(corrupt("unsupported native generation snapshot version")),
        };
        let generation = NativeGenerationId(reader.take()?);
        let revision = u64::from_le_bytes(reader.take()?);
        let shards = u32::from_le_bytes(reader.take()?);
        let lanes = u32::from_le_bytes(reader.take()?);
        let count = usize::try_from(u32::from_le_bytes(reader.take()?))
            .map_err(|_| corrupt("native generation entry count exceeds usize"))?;
        if count > limits.max_files
            || count
                .checked_mul(ENTRY_BYTES)
                .is_none_or(|n| n > reader.remaining())
        {
            return Err(corrupt(
                "native generation entry count or trailing bytes are invalid",
            ));
        }
        let mut prefixes = Vec::new();
        prefixes
            .try_reserve_exact(count)
            .map_err(|_| invalid("native generation entry allocation failed"))?;
        for _ in 0..count {
            let tag = reader.take::<1>()?[0];
            let shard = u32::from_le_bytes(reader.take()?);
            let sequence = u64::from_le_bytes(reader.take()?);
            let key = match (tag, shard, sequence) {
                (0, 0, 0) => FileKey::Coordinator,
                (1, shard, sequence) => FileKey::Pack { shard, sequence },
                _ => return Err(corrupt("invalid native generation file key")),
            };
            let planned = match reader.take::<1>()?[0] {
                0 => false,
                1 => true,
                _ => return Err(corrupt("invalid native generation planned-file flag")),
            };
            prefixes.push(Prefix {
                key,
                planned,
                bytes: u64::from_le_bytes(reader.take()?),
                digest: reader.take()?,
            });
        }
        let retention = has_retention
            .then(|| retention_wire::RetentionState::decode(&mut reader, shards, limits))
            .transpose()?;
        if reader.remaining() != 0 {
            return Err(corrupt("native generation snapshot has trailing bytes"));
        }
        let snapshot = Self {
            generation,
            revision,
            shards,
            lanes,
            prefixes,
            retention,
        };
        snapshot.validate(limits)?;
        Ok(snapshot)
    }

    fn validate(&self, limits: NativeGenerationLimits) -> EngineResult<()> {
        limits.validate()?;
        if self.generation.0 == [0; 16]
            || self.shards == 0
            || self.lanes == 0
            || self.prefixes.len() > limits.max_files
            || self
                .prefixes
                .windows(2)
                .any(|pair| pair[0].key >= pair[1].key)
        {
            return Err(corrupt(
                "invalid native generation identity, shape or duplicate file",
            ));
        }
        for prefix in &self.prefixes {
            if matches!(prefix.key, FileKey::Pack { shard, .. } if shard >= self.shards)
                || (prefix.planned
                    && (prefix.bytes != 0 || prefix.digest != *blake3::hash(&[]).as_bytes()))
            {
                return Err(corrupt("invalid native generation shard or planned prefix"));
            }
        }
        if let Some(retention) = &self.retention {
            retention.validate(self, limits)?;
        }
        Ok(())
    }
}

/// Bounded cursor over already-read native generation metadata.
pub(super) struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl Reader<'_> {
    /// Returns the next complete fixed-width field.
    pub(super) fn take<const N: usize>(&mut self) -> EngineResult<[u8; N]> {
        let next = self
            .offset
            .checked_add(N)
            .ok_or_else(|| corrupt("native generation snapshot offset overflow"))?;
        let result = self
            .bytes
            .get(self.offset..next)
            .ok_or_else(|| corrupt("truncated native generation snapshot"))?
            .try_into()
            .map_err(|_| corrupt("native generation snapshot field length mismatch"))?;
        self.offset = next;
        Ok(result)
    }

    /// Number of encoded bytes still available for bounded decoding.
    pub(super) fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }
}
