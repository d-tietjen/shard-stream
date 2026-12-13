//! Each sealed pack has one owner. It waits on one outstanding partition
//! at a time, then moves to the next or is consumed by durable retirement.

use super::*;

#[derive(Debug)]
struct Span {
    partition: TopicPartition,
    first: LogicalOffset,
    last: LogicalOffset,
}

#[derive(Debug, Default)]
struct Pack {
    sequence: u64,
    spans: Vec<Span>,
    next: usize,
}

impl Pack {
    fn record(&mut self, partition: TopicPartition, reservation: &Reservation) {
        match self
            .spans
            .binary_search_by_key(&partition, |span| span.partition)
        {
            Ok(index) => {
                let span = &mut self.spans[index];
                span.first = span.first.min(reservation.first_offset);
                span.last = span.last.max(reservation.last_offset);
            }
            Err(index) => self.spans.insert(
                index,
                Span {
                    partition,
                    first: reservation.first_offset,
                    last: reservation.last_offset,
                },
            ),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Owners {
    floors: HashMap<TopicPartition, LogicalOffset>,
    active: Pack,
    ready: Vec<Pack>,
    waiting: BTreeMap<(TopicPartition, LogicalOffset, u64), Pack>,
    spare: Vec<Span>,
    #[cfg(test)]
    visited: usize,
}

impl Owners {
    // Lazy bootstrap for ordinary checkpointed stores only. Recover once
    // from the existing index, without cloning locations or reading payloads.
    fn from_store(store: &ShardStore) -> Self {
        let mut owners = Self::default();
        owners.active.sequence = store.active.sequence;
        let mut sealed = BTreeMap::<u64, Pack>::new();
        for (&partition, locations) in &store.index {
            for location in locations {
                let sequence = location.pack_sequence;
                let pack = if sequence == store.active.sequence {
                    &mut owners.active
                } else {
                    sealed.entry(sequence).or_insert_with(|| Pack {
                        sequence,
                        ..Pack::default()
                    })
                };
                pack.record(partition, &location.reservation);
            }
        }
        for pack in sealed.into_values() {
            owners.park(pack);
        }
        owners
    }

    pub(super) fn record(&mut self, partition: TopicPartition, reservation: &Reservation) {
        self.active.record(partition, reservation);
    }

    pub(super) fn rotate(&mut self, sequence: u64) {
        let next = Pack {
            sequence,
            spans: std::mem::take(&mut self.spare),
            next: 0,
        };
        let previous = std::mem::replace(&mut self.active, next);
        if !previous.spans.is_empty() {
            self.park(previous);
        }
    }

    // Move the only owner to its first unconfirmed span. Completed spans
    // never need another visit. No shared pointers or reference counters.
    fn park(&mut self, mut pack: Pack) {
        while let Some(span) = pack.spans.get(pack.next) {
            if self
                .floors
                .get(&span.partition)
                .is_none_or(|floor| *floor <= span.last)
            {
                self.waiting
                    .insert((span.partition, span.last, pack.sequence), pack);
                return;
            }
            pack.next += 1;
        }
        self.ready.push(pack);
    }

    #[cfg(test)]
    pub(super) fn test_counts(&self) -> (usize, usize, usize) {
        (
            self.waiting.len(),
            self.visited,
            self.waiting
                .values()
                .map(|p| p.spans.capacity() * size_of::<Span>())
                .sum(),
        )
    }

    fn advance(
        &mut self,
        store: &mut ShardStore,
        partition: TopicPartition,
        floor: LogicalOffset,
    ) -> StorageResult<GarbageCollectionStats> {
        // Checkpoint replies from concurrent callers may arrive out of order.
        let committed = self.floors.entry(partition).or_insert(floor);
        *committed = (*committed).max(floor);
        let range = (partition, LogicalOffset::new(0), 0)..(partition, *committed, 0);
        let mut stats = GarbageCollectionStats::default();
        loop {
            let mut pack = if let Some(pack) = self.ready.pop() {
                pack
            } else if let Some((&key, _)) = self.waiting.range(range.clone()).next() {
                let pack = self
                    .waiting
                    .remove(&key)
                    .expect("waiting pack just observed");
                #[cfg(test)]
                {
                    self.visited += 1;
                }
                self.park(pack);
                continue;
            } else {
                break;
            };

            if let Err(error) = store.retire_pack(&pack, &mut stats) {
                // A failed rename still has a live owner. After rename the
                // pending file is recovery's responsibility.
                if store.pack_paths.contains_key(&pack.sequence) {
                    self.ready.push(pack);
                }
                return Err(error);
            }
            pack.spans.clear();
            self.spare = pack.spans;
        }
        Ok(stats)
    }
}

impl ShardStore {
    /// Advance one durable, monotonic checkpoint for this open shard.
    ///
    /// The caller must validate the checkpoint against its durability and
    /// retention policy first, and replay all such bounds after reopen.
    /// A missing checkpoint keeps the corresponding packs live.
    pub fn release_before(
        &mut self,
        partition: TopicPartition,
        floor: LogicalOffset,
    ) -> StorageResult<GarbageCollectionStats> {
        self.refuse_prefix_retirement()?;
        let mut owners = self
            .owners
            .take()
            .unwrap_or_else(|| Box::new(Owners::from_store(self)));
        let result = owners.advance(self, partition, floor);
        self.owners = Some(owners);
        result
    }

    fn retire_pack(
        &mut self,
        pack: &Pack,
        stats: &mut GarbageCollectionStats,
    ) -> StorageResult<()> {
        let sequence = pack.sequence;
        let path = self
            .pack_paths
            .get(&sequence)
            .filter(|_| sequence < self.active.sequence)
            .ok_or_else(|| StorageError::InvalidInput("expected a sealed pack".into()))?;
        let epoch = self
            .plan_epoch
            .checked_add(1)
            .ok_or_else(|| StorageError::LimitExceeded("fetch plan epoch exhausted".into()))?;
        let bytes = path.metadata()?.len();
        let pending = pending_pack_deletion_path(path);
        fs::rename(path, &pending)?;
        self.plan_epoch = epoch;
        self.pack_paths.remove(&sequence);

        // Remove only this pack's ranges. Earlier and later packs can own
        // interleaved offsets on the same partition.
        for span in &pack.spans {
            let Some(locations) = self.index.get_mut(&span.partition) else {
                continue;
            };
            let start = locations.partition_point(|l| l.reservation.first_offset < span.first);
            let end = locations.partition_point(|l| l.reservation.first_offset <= span.last);
            for retired in locations.extract_if(start..end, |l| l.pack_sequence == sequence) {
                self.by_batch
                    .remove(&(span.partition, retired.reservation.batch_id));
                stats.extents_removed = stats.extents_removed.saturating_add(1);
            }
            if locations.is_empty() {
                self.index.remove(&span.partition);
            }
        }
        sync_directory(&self.config.directory)?;
        fs::remove_file(pending)?;
        sync_directory(&self.config.directory)?;
        stats.packs_removed = stats.packs_removed.saturating_add(1);
        stats.bytes_removed = stats.bytes_removed.saturating_add(bytes);
        Ok(())
    }
}
