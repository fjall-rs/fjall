// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{snapshot_nonce::SnapshotNonce, SeqNo};
use dashmap::DashMap;
use lsm_tree::SequenceNumberCounter;
use std::sync::{atomic::AtomicU64, Arc, RwLock};

/// Keeps track of open snapshots
pub struct SnapshotTrackerInner {
    /// Sequence number of the next snapshot.
    ///
    /// This counter is shared with the LSM-trees, which advance it whenever they
    /// install a new version (flush, compaction, ingestion). It can therefore
    /// be ahead of the writes that are fully applied: see `unpublished`.
    seqno: SequenceNumberCounter,

    /// Sequence number of the write that is being applied to the memtables, but
    /// is not published yet.
    ///
    /// Writes are serialized by the journal lock, so there is at most one.
    ///
    /// A snapshot must not be taken above it: the write's items are inserted one by
    /// one, so a snapshot that includes its sequence number would see part
    /// of the write, and would see the rest of it appear later.
    unpublished: RwLock<Option<SeqNo>>,

    gc_lock: RwLock<()>,

    // TODO: maybe use rustc_hash or ahash
    data: DashMap<SeqNo, usize, xxhash_rust::xxh3::Xxh3Builder>,

    freed_count: AtomicU64,

    pub(crate) lowest_freed_instant: AtomicU64,
}

#[derive(Clone)]
pub struct SnapshotTracker(Arc<SnapshotTrackerInner>);

impl std::ops::Deref for SnapshotTracker {
    type Target = SnapshotTrackerInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl SnapshotTracker {
    pub fn new(seqno: SequenceNumberCounter) -> Self {
        Self(Arc::new(SnapshotTrackerInner {
            data: DashMap::default(),
            freed_count: AtomicU64::default(),
            lowest_freed_instant: AtomicU64::default(),
            seqno,
            unpublished: RwLock::default(),
            gc_lock: RwLock::default(),
        }))
    }

    pub fn get_ref(&self) -> SequenceNumberCounter {
        self.seqno.clone()
    }

    /// Used in database recovery.
    ///
    /// # Caution
    ///
    /// Don't use this to get a snapshot read.
    pub fn get(&self) -> SeqNo {
        self.seqno.get()
    }

    /// Used in database recovery.
    pub fn set(&self, value: SeqNo) {
        self.seqno.fetch_max(value);
    }

    /// Returns the sequence number to take a snapshot at: the highest one that
    /// does not include a write which is not fully applied yet.
    fn snapshot_instant(&self) -> SeqNo {
        #[expect(clippy::expect_used)]
        let unpublished = self.unpublished.read().expect("lock is poisoned");

        // IMPORTANT: Read the counter while holding the lock: a write cannot
        // begin (and so cannot make the counter overtake its sequence number
        // before we see it) until we release it
        let visible = self.seqno.get();

        unpublished.map_or(visible, |seqno| visible.min(seqno))
    }

    /// Allocates the sequence number of a write.
    ///
    /// Snapshots are not taken above it until it is published (or the returned
    /// ticket is dropped, if the write failed).
    ///
    /// The caller must hold the journal lock until the ticket is published,
    /// so that writes do not overlap.
    pub fn begin_write<'a>(&'a self, allocator: &SequenceNumberCounter) -> WriteTicket<'a> {
        #[expect(clippy::expect_used)]
        let mut unpublished = self.unpublished.write().expect("lock is poisoned");

        let seqno = allocator.next();

        debug_assert!(unpublished.is_none(), "writes should not overlap");
        *unpublished = Some(seqno);

        WriteTicket {
            tracker: self,
            seqno,
            published: false,
        }
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn open_snapshots(&self) -> usize {
        self.data.iter().map(|r| *r.value()).sum()
    }

    pub fn open(&self) -> SnapshotNonce {
        #[expect(clippy::expect_used)]
        let _lock = self.gc_lock.read().expect("lock is poisoned");

        let seqno = self.snapshot_instant();

        self.data
            .entry(seqno)
            .and_modify(|x| {
                *x += 1;
            })
            .or_insert(1);

        SnapshotNonce::new(seqno, self.clone())
    }

    pub fn clone_snapshot(&self, nonce: &SnapshotNonce) -> SnapshotNonce {
        #[expect(clippy::expect_used)]
        let _lock = self.gc_lock.read().expect("lock is poisoned");

        self.data
            .entry(nonce.instant)
            .and_modify(|x| {
                *x += 1;
            })
            .or_insert(1);

        SnapshotNonce::new(nonce.instant, self.clone())
    }

    pub(crate) fn close(&self, nonce: &SnapshotNonce) {
        self.close_raw(nonce.instant);
    }

    pub(crate) fn close_raw(&self, instant: SeqNo) {
        #[expect(clippy::expect_used)]
        let lock = self.gc_lock.read().expect("lock is poisoned");

        self.data.alter(&instant, |_, v| v.saturating_sub(1));

        let freed = self
            .freed_count
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            + 1;

        drop(lock);

        if freed.is_multiple_of(10_000) {
            self.gc();
        }
    }

    /// Publish write completion
    pub fn publish(&self, batch_seqno: SeqNo) {
        self.seqno.fetch_max(batch_seqno + 1);
    }

    // TODO: after recovery, we may need to set the GC watermark once to current_seqno - 1
    // so there cannot be compactions scheduled immediately with gc_watermark=0
    pub fn get_seqno_safe_to_gc(&self) -> SeqNo {
        self.lowest_freed_instant
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn pullup(&self) {
        #[expect(clippy::expect_used)]
        let _lock = self.gc_lock.write().expect("lock is poisoned");

        if self.data.is_empty() {
            self.lowest_freed_instant.store(
                self.snapshot_instant().saturating_sub(1),
                std::sync::atomic::Ordering::Release,
            );
        }
    }

    pub(crate) fn gc(&self) {
        #[expect(clippy::expect_used)]
        let _lock = self.gc_lock.write().expect("lock is poisoned");

        // IMPORTANT: Same instant as new snapshots get, otherwise a snapshot
        // could be taken below the watermark, and the LSM-tree may have already
        // dropped the versions it needs
        let seqno_threshold = self.snapshot_instant();

        let mut lowest_retained = 0;
        let mut none_retained = true;

        self.data.retain(|&k, v| {
            let should_be_retained = *v > 0 || k >= seqno_threshold;

            if should_be_retained {
                lowest_retained = match lowest_retained {
                    0 => k,
                    lo => lo.min(k),
                };
                none_retained = false;
            }

            should_be_retained
        });

        if none_retained {
            lowest_retained = seqno_threshold;
        }

        self.lowest_freed_instant.fetch_max(
            lowest_retained.saturating_sub(1),
            std::sync::atomic::Ordering::AcqRel,
        );
    }
}

/// A write that has an allocated sequence number, but is not visible to new snapshots yet.
pub struct WriteTicket<'a> {
    tracker: &'a SnapshotTracker,
    seqno: SeqNo,
    published: bool,
}

impl WriteTicket<'_> {
    pub fn seqno(&self) -> SeqNo {
        self.seqno
    }

    /// Makes the write visible to new snapshots.
    ///
    /// All of its items must be applied.
    pub fn publish(mut self) {
        #[expect(clippy::expect_used)]
        let mut unpublished = self.tracker.unpublished.write().expect("lock is poisoned");

        // IMPORTANT: Publish and unregister in the same critical section, so
        // that a snapshot sees either the write or neither
        self.tracker.publish(self.seqno);
        *unpublished = None;

        self.published = true;
    }
}

impl Drop for WriteTicket<'_> {
    fn drop(&mut self) {
        if self.published {
            return;
        }

        // The write failed before it was applied: it must not hold back snapshots
        #[expect(clippy::expect_used)]
        let mut unpublished = self.tracker.unpublished.write().expect("lock is poisoned");

        *unpublished = None;
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn snapshot_tracker_mvcc_watermark_1() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;

        let db = crate::Database::builder(&dir).open()?;
        let tree = db.keyspace("default", Default::default)?;

        tree.insert("a", "a")?;
        tree.insert("a", "b")?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());

        tree.rotate_memtable_and_wait()?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());

        db.supervisor.snapshot_tracker.gc();
        assert_eq!(b"b", &*tree.get("a")?.unwrap());

        Ok(())
    }

    #[test]
    fn snapshot_tracker_mvcc_watermark_2() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;

        let db = crate::Database::builder(&dir).open()?;
        let tree = db.keyspace("default", Default::default)?;

        tree.insert("a", "a")?;
        tree.insert("a", "b")?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());

        db.supervisor.snapshot_tracker.gc();
        assert_eq!(b"b", &*tree.get("a")?.unwrap());

        tree.rotate_memtable_and_wait()?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());

        Ok(())
    }

    #[test]
    fn snapshot_tracker_mvcc_watermark_3() -> crate::Result<()> {
        use crate::Readable;

        let dir = tempfile::tempdir()?;

        let db = crate::Database::builder(&dir).open()?;
        let tree = db.keyspace("default", Default::default)?;

        tree.insert("a", "a")?;

        let snapshot = db.snapshot();

        tree.insert("a", "b")?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());
        assert_eq!(b"a", &*snapshot.get(&tree, "a")?.unwrap());

        db.supervisor.snapshot_tracker.gc();
        assert_eq!(b"b", &*tree.get("a")?.unwrap());
        assert_eq!(b"a", &*snapshot.get(&tree, "a")?.unwrap());

        tree.rotate_memtable_and_wait()?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());
        assert_eq!(b"a", &*snapshot.get(&tree, "a")?.unwrap());

        Ok(())
    }

    #[test]
    fn snapshot_tracker_mvcc_watermark_4() -> crate::Result<()> {
        use crate::Readable;

        let dir = tempfile::tempdir()?;

        let db = crate::Database::builder(&dir).open()?;
        let tree = db.keyspace("default", Default::default)?;

        tree.insert("a", "a")?;

        let snapshot = db.snapshot();

        tree.insert("a", "b")?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());
        assert_eq!(b"a", &*snapshot.get(&tree, "a")?.unwrap());

        tree.rotate_memtable_and_wait()?;
        assert_eq!(b"b", &*tree.get("a")?.unwrap());
        assert_eq!(b"a", &*snapshot.get(&tree, "a")?.unwrap());

        db.supervisor.snapshot_tracker.gc();
        assert_eq!(b"b", &*tree.get("a")?.unwrap());
        assert_eq!(b"a", &*snapshot.get(&tree, "a")?.unwrap());

        Ok(())
    }

    #[test]
    fn snapshot_tracker_basic() {
        let global_seqno = SequenceNumberCounter::default();

        let map = SnapshotTracker::new(global_seqno.clone());

        let nonce = map.open();
        assert_eq!(0, nonce.instant);
        drop(nonce);

        assert_eq!(map.get_seqno_safe_to_gc(), 0);

        let _ = global_seqno.next();

        let nonce = map.open();
        assert_eq!(1, nonce.instant);
        drop(nonce);
    }

    #[test]
    fn snapshot_tracker_increase_watermark() {
        let global_seqno = SequenceNumberCounter::default();

        let map = SnapshotTracker::new(global_seqno.clone());

        // Simulates some tx committing
        for _ in 0..100_000 {
            let _ = global_seqno.next();
            let nonce = map.open();
            drop(nonce);
        }

        assert!(map.get_seqno_safe_to_gc() > 0);
    }

    #[test]
    fn snapshot_tracker_prevent_watermark() {
        let global_seqno = SequenceNumberCounter::default();

        let map = SnapshotTracker::new(global_seqno.clone());

        // This nonce prevents the watermark from increasing
        let _old_nonce = map.open();

        // Simlates some inserts happening
        for _ in 0..1_000 {
            let _ = global_seqno.next();
        }

        // Simulates more read tx opening and closing
        for _ in 0..10_000 {
            let nonce = map.open();
            drop(nonce);
        }

        assert_eq!(map.get_seqno_safe_to_gc(), 0);
    }

    #[test]
    fn snapshot_tracker_close_never_opened_does_not_underflow_or_panic() {
        let global_seqno = SequenceNumberCounter::default();
        let map = SnapshotTracker::new(global_seqno);

        assert_eq!(map.len(), 0);
        map.close_raw(42);
        assert_eq!(map.get_seqno_safe_to_gc(), 0);
    }

    #[test]
    fn snapshot_tracker_concurrent_open_same_seqno_counts_correctly() {
        let global_seqno = SequenceNumberCounter::default();
        let map = SnapshotTracker::new(global_seqno);

        // make sure seqno doesn't change between two opens
        let n1 = map.open();
        let n2 = map.open();
        assert_eq!(n1.instant, n2.instant);
        assert_eq!(map.open_snapshots(), 2);

        // closing one decreases count
        map.close(&n1);
        assert_eq!(map.open_snapshots(), 1);

        // closing the other removes the last
        map.close(&n2);
        assert_eq!(map.open_snapshots(), 0);
    }

    #[test]
    fn snapshot_tracker_publish_moves_seqno_forward_and_ignores_older() {
        let global_seqno = SequenceNumberCounter::default();
        let map = SnapshotTracker::new(global_seqno);

        let big = 100u64;
        map.publish(big);
        assert!(map.get() == (big + 1));

        let before = map.get();
        map.publish(1);
        assert_eq!(map.get(), before);
    }

    #[test]
    fn snapshot_tracker_snapshot_stays_below_unpublished_write() {
        let allocator = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let map = SnapshotTracker::new(visible.clone());

        // A write that is fully applied
        map.begin_write(&allocator).publish();
        assert_eq!(1, map.get());

        // A write which is still being applied (sequence number 1)
        let ticket = map.begin_write(&allocator);
        assert_eq!(1, ticket.seqno());

        // An LSM-tree installs a new version, e.g. after a flush
        let flush_seqno = allocator.next();
        assert_eq!(2, flush_seqno);
        visible.fetch_max(flush_seqno + 1);
        assert_eq!(3, map.get());

        // A snapshot sees the first write, but not the one in progress
        let nonce = map.open();
        assert_eq!(1, nonce.instant);
        drop(nonce);

        // Once published, the write is visible
        ticket.publish();

        let nonce = map.open();
        assert_eq!(3, nonce.instant);
    }

    #[test]
    fn snapshot_tracker_failed_write_does_not_hold_back_snapshots() {
        let allocator = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let map = SnapshotTracker::new(visible.clone());

        let ticket = map.begin_write(&allocator);
        visible.fetch_max(5);

        assert_eq!(0, map.open().instant);

        // The write failed before it was applied
        drop(ticket);

        assert_eq!(5, map.open().instant);
    }

    #[test]
    fn snapshot_tracker_watermark_stays_below_unpublished_write() {
        let allocator = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let map = SnapshotTracker::new(visible.clone());

        map.begin_write(&allocator).publish();

        let _ticket = map.begin_write(&allocator);
        visible.fetch_max(5);

        // No snapshot is open. The watermark must not pass the snapshots that
        // can still be taken, or the LSM-tree could drop versions they need
        map.gc();
        assert_eq!(0, map.get_seqno_safe_to_gc());

        map.pullup();
        assert_eq!(0, map.get_seqno_safe_to_gc());
    }

    #[test]
    fn snapshot_tracker_clone_snapshot_behaves_like_second_open() {
        let global_seqno = SequenceNumberCounter::default();
        let map = SnapshotTracker::new(global_seqno);

        let orig = map.open();
        let clone = map.clone_snapshot(&orig);

        assert_eq!(orig.instant, clone.instant);
        assert_eq!(map.open_snapshots(), 2);

        // closing one leaves one
        map.close(&orig);
        assert_eq!(map.open_snapshots(), 1);

        // closing the clone removes all
        map.close(&clone);
        assert_eq!(map.open_snapshots(), 0);
    }
}
