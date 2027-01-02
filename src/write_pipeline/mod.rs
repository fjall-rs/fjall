// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

mod fifo;
mod leader;
mod record;

use crate::{
    poison::PoisonSignal,
    snapshot_tracker::SnapshotTracker,
    write_buffer_manager::WriteBufferManager,
    write_pipeline::{leader::LeaderTerm, record::WRITE_RECORD_STATE_PENDING},
    Conflict,
};
use fifo::Queue;
use lsm_tree::SequenceNumberCounter;
use record::{
    WRITE_RECORD_STATE_CONFLICTED, WRITE_RECORD_STATE_KEYSPACE_DELETED,
    WRITE_RECORD_STATE_PUBLISHED,
};
use std::sync::{
    atomic::{AtomicBool, Ordering::Acquire},
    Arc, Mutex,
};

pub use record::{OptimisticConflictCheck, Payload as WriteRecordPayload, WriteRecord};

const WRITE_PIPELINE_QUEUE_CAPACITY: usize = 2_usize.pow(9);

pub struct State {
    pub ledger: Arc<Mutex<crate::ledger::Ledger>>,
    pub write_buffer_size: WriteBufferManager,
    pub seqno: SequenceNumberCounter,
    pub snapshot_tracker: SnapshotTracker,
    pub poison_flag: PoisonSignal,
}

/// A write pipeline using flat combining to allow grouped commits
/// and better concurrent throughput
///
/// See the paper on flat combining: <https://dl.acm.org/doi/10.1145/1810479.1810540>
pub struct WritePipeline {
    /// Lockless FIFO queue
    queue: Queue<Arc<WriteRecord>>,

    leader_lease: AtomicBool,
    state: State,

    /// Maximum bytes a leader will write before abdicating
    leader_capacity: usize,
}

impl WritePipeline {
    /// Creates a new write pipeline.
    ///
    /// One database has one write pipeline.
    pub fn with_capacity(state: State, leader_capacity: usize) -> Self {
        Self {
            queue: Queue::with_capacity(WRITE_PIPELINE_QUEUE_CAPACITY),
            leader_lease: AtomicBool::new(true),
            state,
            leader_capacity,
        }
    }

    fn act_as_leader(&self, record: &WriteRecord) -> crate::Result<Result<(), Conflict>> {
        let mut term = LeaderTerm::new(&self.state)?.with_capacity(self.leader_capacity);

        // Process records
        for _ in 0.. {
            let Some(write_record) = self.queue.try_pop() else {
                // NOTE: Wait for publishing
                //
                // We may have a predecessor which may not be published just yet,
                // so we need to spin
                if record.is_pending() {
                    std::hint::spin_loop();
                    continue;
                }

                break;
            };

            term.process(&write_record)?;

            if term.should_stop(record) {
                break;
            }
        }

        term.finish(record)
    }

    /// Frees the leader lease.
    //
    // IMPORTANT: Only call this as leader!!!
    fn abdicate(&self) {
        self.leader_lease
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn try_acquire_leader_lease(&self) -> bool {
        self.leader_lease
            .compare_exchange(
                true,
                false,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_ok()
    }

    /// Tries to push a record until it is definitely enqueued.
    #[expect(clippy::collapsible_if)]
    fn push_write_record(&self, record: &Arc<WriteRecord>) -> crate::Result<()> {
        for i in 0.. {
            // The poison flag can be enabled at any time,
            // so we need to check it here and there
            if i % 1_000 == 0 {
                if self.state.poison_flag.is_poisoned() {
                    return Err(crate::Error::Poisoned);
                }
            }

            if self.queue.try_push(record.clone()).is_some() {
                return Ok(());
            }

            std::hint::spin_loop();
        }

        Ok(())
    }

    #[cfg(test)]
    fn become_follower(&self, record: &WriteRecord) -> crate::Result<Result<(), Conflict>> {
        self.commit_inner(record, false)
    }

    #[expect(clippy::collapsible_if)]
    fn commit_inner(
        &self,
        record: &WriteRecord,
        mut is_leader: bool,
    ) -> crate::Result<Result<(), Conflict>> {
        'start: loop {
            if is_leader {
                let result = self.act_as_leader(record);

                // Clear out the queue to remove Arcs
                if self.state.poison_flag.is_poisoned() {
                    while self.queue.try_pop().is_some() {}
                }

                self.abdicate();

                return result.and_then(|result| {
                    // NOTE: Not a pipeline failure, so this must not poison the database
                    if record.state() == WRITE_RECORD_STATE_KEYSPACE_DELETED {
                        Err(crate::Error::KeyspaceDeleted)
                    } else {
                        Ok(result)
                    }
                });
            }

            // Spin on record state until it is processed
            for i in 0.. {
                match record.state() {
                    WRITE_RECORD_STATE_PENDING => {
                        // NOTE: We need to do this to catch leader abdications
                        //
                        // Imagine this TOCTOU scenario:
                        //   Existing leader sees no queue head
                        //     -> We now push a write record & become follower
                        //       -> Leader frees leader lease
                        //         -> We spin on record state forever
                        if i % 1_000 == 0 {
                            if self.try_acquire_leader_lease() {
                                // Crown ourselves as leader
                                is_leader = true;
                                continue 'start;
                            }
                        }

                        std::hint::spin_loop();
                    }
                    WRITE_RECORD_STATE_PUBLISHED => break,
                    WRITE_RECORD_STATE_CONFLICTED => return Ok(Err(Conflict)),
                    WRITE_RECORD_STATE_KEYSPACE_DELETED => {
                        return Err(crate::Error::KeyspaceDeleted);
                    }
                    _ => unreachable!(),
                }

                std::hint::spin_loop();
            }

            // NOTE: Even if we had persist_mode=None, we still need to wait for the
            // record contents to be visible, otherwise our writes may not be visible
            // by a reader immediately following this commit

            let assigned_seqno = record.assigned_seqno.load(Acquire);

            // Spin on the visible seqno until our record is visible
            for i in 0.. {
                let visible_seqno = self.state.snapshot_tracker.get();

                if visible_seqno > assigned_seqno {
                    break;
                }

                // See above why we do this
                if i % 1_000 == 0 {
                    if self.try_acquire_leader_lease() {
                        // Crown ourselves as leader
                        is_leader = true;
                        continue 'start;
                    }
                }

                std::hint::spin_loop();
            }

            return Ok(Ok(()));
        }
    }

    /// Appends the write record to the write pipeline.
    ///
    /// When returning, the write record is guaranteed to be persisted matching
    /// the record's durability parameter (or stronger).
    #[expect(
        clippy::needless_pass_by_value,
        reason = "write record is never needed afterwards"
    )]
    pub fn commit(&self, record: Arc<WriteRecord>) -> crate::Result<Result<(), Conflict>> {
        self.push_write_record(&record)?;
        self.commit_inner(&record, self.try_acquire_leader_lease())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsm_tree::ValueType;
    use test_log::test;

    #[test]
    fn write_pipeline_failure_simple() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = crate::Database::builder(dir.path()).open()?;
        let keyspace = db.keyspace("items", Default::default)?;
        let write_pipeline = &db.supervisor.write_pipeline;

        write_pipeline.push_write_record(&Arc::new(
            WriteRecord::new(WriteRecordPayload::Single(crate::batch::item::Item::new(
                keyspace.clone(),
                b"a".into(),
                b"a".into(),
                ValueType::Value,
            )))
            // Inject I/O error
            .inject_error(),
        ))?;
        write_pipeline.push_write_record(&Arc::new(WriteRecord::new(
            WriteRecordPayload::Single(crate::batch::item::Item::new(
                keyspace.clone(),
                b"b".into(),
                b"b".into(),
                ValueType::Value,
            )),
        )))?;
        write_pipeline.push_write_record(&Arc::new(WriteRecord::new(
            WriteRecordPayload::Single(crate::batch::item::Item::new(
                keyspace.clone(),
                b"c".into(),
                b"c".into(),
                ValueType::Value,
            )),
        )))?;

        // We push a, b, c into the queue using a raw method
        // not the actual write pipeline
        // Then we push d, who becomes leader, this way we simulate a leader
        // being crowned and immediately encountering an error
        assert!(matches!(
            write_pipeline.commit(Arc::new(WriteRecord::new(WriteRecordPayload::Single(
                crate::batch::item::Item::new(
                    keyspace,
                    b"c".into(),
                    b"c".into(),
                    ValueType::Value,
                ),
            )))),
            Err(crate::Error::Io(_))
        ));

        Ok(())
    }

    #[test]
    fn write_pipeline_failure_simple_2() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = crate::Database::builder(dir.path()).open()?;
        let keyspace = db.keyspace("items", Default::default)?;
        let write_pipeline = &db.supervisor.write_pipeline;

        let record_a = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace.clone(),
                b"a".into(),
                b"a".into(),
                ValueType::Value,
            ),
        )));
        let record_b = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace.clone(),
                b"b".into(),
                b"b".into(),
                ValueType::Value,
            ),
        )));
        let record_c = Arc::new(
            WriteRecord::new(WriteRecordPayload::Single(crate::batch::item::Item::new(
                keyspace.clone(),
                b"c".into(),
                b"c".into(),
                ValueType::Value,
            )))
            // Inject I/O error
            .inject_error(),
        );

        write_pipeline.push_write_record(&record_a)?;
        write_pipeline.push_write_record(&record_b)?;
        write_pipeline.push_write_record(&record_c)?;

        assert!(matches!(
            write_pipeline.commit(Arc::new(WriteRecord::new(WriteRecordPayload::Single(
                crate::batch::item::Item::new(
                    keyspace,
                    b"c".into(),
                    b"c".into(),
                    ValueType::Value,
                ),
            )))),
            Err(crate::Error::Io(_))
        ));

        // Leader should still have committed the OK write records
        assert!(record_a.is_published_regular());
        assert!(record_b.is_published_regular());
        assert!(record_c.is_pending());

        Ok(())
    }

    #[test]
    fn write_pipeline_poisoned_leader_does_not_block_later_writers() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = crate::Database::builder(dir.path()).open()?;
        let keyspace = db.keyspace("items", Default::default)?;
        let write_pipeline = &db.supervisor.write_pipeline;

        db.is_poisoned.poison();

        let first_record = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace.clone(),
                b"first".into(),
                b"value".into(),
                ValueType::Value,
            ),
        )));
        assert!(matches!(
            write_pipeline.commit(first_record),
            Err(crate::Error::Poisoned),
        ));

        let later_record = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace,
                b"later".into(),
                b"value".into(),
                ValueType::Value,
            ),
        )));
        assert!(matches!(
            write_pipeline.commit(later_record),
            Err(crate::Error::Poisoned),
        ));

        Ok(())
    }

    #[test]
    fn write_pipeline_poisoned_commits_do_not_fill_queue() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = crate::Database::builder(dir.path()).open()?;
        let keyspace = db.keyspace("items", Default::default)?;
        let write_pipeline = &db.supervisor.write_pipeline;

        db.is_poisoned.poison();

        for _ in 0..WRITE_PIPELINE_QUEUE_CAPACITY {
            let record = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
                crate::batch::item::Item::new(
                    keyspace.clone(),
                    b"key".into(),
                    b"value".into(),
                    ValueType::Value,
                ),
            )));

            assert!(matches!(
                write_pipeline.commit(record),
                Err(crate::Error::Poisoned),
            ));
        }

        let later_record = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace,
                b"later".into(),
                b"value".into(),
                ValueType::Value,
            ),
        )));
        assert!(matches!(
            write_pipeline.commit(later_record),
            Err(crate::Error::Poisoned),
        ));

        Ok(())
    }

    /// Queued write records hold keyspace handles, so a record that is never popped
    /// would keep the database (and its lock file) alive
    #[test]
    fn write_pipeline_poisoned_commit_releases_database() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;

        {
            let db = crate::Database::builder(dir.path()).open()?;
            let keyspace = db.keyspace("items", Default::default)?;

            db.is_poisoned.poison();

            assert!(matches!(
                keyspace.insert("a", "a", crate::DurabilityLevel::Buffer),
                Err(crate::Error::Poisoned),
            ));
            assert!(db.supervisor.write_pipeline.queue.try_pop().is_none());
        }

        crate::Database::builder(dir.path()).open()?;

        Ok(())
    }

    /// Like above, but the database is poisoned by a leader, while more records are queued
    #[test]
    fn write_pipeline_failed_leader_releases_queued_records() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;

        {
            let db = crate::Database::builder(dir.path()).open()?;
            let keyspace = db.keyspace("items", Default::default)?;
            let write_pipeline = &db.supervisor.write_pipeline;

            let item = |key: &[u8]| {
                WriteRecordPayload::Single(crate::batch::item::Item::new(
                    keyspace.clone(),
                    key.into(),
                    b"value".into(),
                    ValueType::Value,
                ))
            };

            let failing_record = Arc::new(WriteRecord::new(item(b"a")).inject_error());
            let queued_record = Arc::new(WriteRecord::new(item(b"b")));

            write_pipeline.push_write_record(&failing_record)?;
            write_pipeline.push_write_record(&queued_record)?;

            assert!(matches!(
                write_pipeline.commit(Arc::new(WriteRecord::new(item(b"c")))),
                Err(crate::Error::Io(_)),
            ));
            assert!(write_pipeline.queue.try_pop().is_none());

            // NOTE: The writer of a released record does not wait forever
            assert!(queued_record.is_pending());
            assert!(matches!(
                write_pipeline.become_follower(&queued_record),
                Err(crate::Error::Poisoned),
            ));
        }

        crate::Database::builder(dir.path()).open()?;

        Ok(())
    }

    #[test]
    fn write_pipeline_leader_processes_own_record_after_byte_limit() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = crate::Database::builder(dir.path())
            .wal_compression(lsm_tree::CompressionType::None)
            .write_pipeline_leader_capacity(64_000)
            .open()?;
        let keyspace = db.keyspace("items", Default::default)?;

        let write_pipeline = &db.supervisor.write_pipeline;

        let preceding_record = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace.clone(),
                b"preceding".into(),
                vec![7; 64_000].into(),
                ValueType::Value,
            ),
        )));
        write_pipeline.push_write_record(&preceding_record)?;

        let leader_record = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace.clone(),
                b"leader".into(),
                b"value".into(),
                ValueType::Value,
            ),
        )));

        assert!(matches!(
            write_pipeline.commit(leader_record.clone()),
            Ok(Ok(())),
        ));
        assert!(preceding_record.is_published_regular());
        assert!(leader_record.is_published_regular());
        assert!(keyspace.contains_key(b"preceding")?);
        assert!(keyspace.contains_key(b"leader")?);

        Ok(())
    }

    #[test]
    fn write_pipeline_follower_does_not_block_when_leader_errors() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = crate::Database::builder(dir.path()).open()?;
        let keyspace = db.keyspace("items", Default::default)?;
        let write_pipeline = &db.supervisor.write_pipeline;

        let leader_record = Arc::new(
            WriteRecord::new(WriteRecordPayload::Single(crate::batch::item::Item::new(
                keyspace.clone(),
                b"leader".into(),
                b"value".into(),
                ValueType::Value,
            )))
            .inject_error(),
        );
        let follower_record = Arc::new(WriteRecord::new(WriteRecordPayload::Single(
            crate::batch::item::Item::new(
                keyspace,
                b"follower".into(),
                b"value".into(),
                ValueType::Value,
            ),
        )));

        write_pipeline.push_write_record(&leader_record)?;
        assert!(write_pipeline.try_acquire_leader_lease());
        write_pipeline.push_write_record(&follower_record)?;

        std::thread::scope(|scope| {
            let follower = scope.spawn(move || write_pipeline.become_follower(&follower_record));

            let leader_result = write_pipeline.commit_inner(&leader_record, true);
            assert!(matches!(leader_result, Err(crate::Error::Io(_))));

            let Ok(follower_result) = follower.join() else {
                panic!("follower should not panic");
            };
            assert!(matches!(follower_result, Err(crate::Error::Poisoned)));
        });

        Ok(())
    }
}
