use super::State;
use crate::{
    ledger::Ledger,
    snapshot_tracker::SnapshotTracker,
    write_buffer_manager::WriteBufferManager,
    write_pipeline::{record::WRITE_RECORD_STATE_CONFLICTED, WriteRecord, WriteRecordPayload},
    Conflict, DurabilityLevel, Keyspace,
};
use lsm_tree::{AbstractTree, SeqNo, SequenceNumberCounter, ValueType};
use std::{collections::HashSet, sync::MutexGuard};
use xxhash_rust::xxh3::Xxh3DefaultBuilder;

pub struct LeaderTerm<'a> {
    ledger_lock: MutexGuard<'a, Ledger>,
    seqno: &'a SequenceNumberCounter,
    write_buffer_size: &'a WriteBufferManager,
    snapshot_tracker: &'a SnapshotTracker,

    highest_seqno_published: Option<SeqNo>,
    collected_persist: Option<DurabilityLevel>,
    bytes_written: usize,

    capacity: usize,

    keyspaces_with_possible_stall: HashSet<Keyspace, Xxh3DefaultBuilder>,
}

impl<'a> LeaderTerm<'a> {
    pub fn new(state: &'a State) -> crate::Result<Self> {
        let ledger_lock = state.ledger.lock().map_err(|_| crate::Error::Poisoned)?;

        // IMPORTANT: Check the poisoned flag after getting ledger, otherwise TOCTOU
        if state.poison_flag.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }

        Ok(Self {
            seqno: &state.seqno,
            write_buffer_size: &state.write_buffer_size,
            snapshot_tracker: &state.snapshot_tracker,
            ledger_lock,
            bytes_written: 0,
            capacity: 1_000_000,
            collected_persist: None,
            highest_seqno_published: None,
            keyspaces_with_possible_stall: HashSet::default(),
        })
    }

    pub fn with_capacity(mut self, bytes: usize) -> Self {
        self.capacity = bytes;
        self
    }

    pub fn process(&mut self, write_record: &WriteRecord) -> crate::Result<()> {
        if let Some(occ) = &write_record.occ {
            if occ.oracle.has_conflict(
                occ.instant,
                occ.conflict_manager
                    .lock()
                    .expect("conflict manager should not be poisoned")
                    .as_ref()
                    .expect("conflict manager should exist"),
            )? {
                // Mark as conflicted
                write_record.set_conflicted();
                return Ok(());
            }
        }

        let batch_seqno = self.seqno.next();

        #[expect(
            clippy::expect_used,
            reason = "write record can only be initialized with payload, and only the leader consumes write records (exactly once)"
        )]
        let payload = write_record
            .payload
            .take()
            .expect("should get write record payload");

        #[cfg(test)]
        if write_record.error_flag {
            return Err(crate::Error::Io(std::io::Error::other("injected failure")));
        }

        self.bytes_written += match &payload {
            WriteRecordPayload::Single(item) => self.ledger_lock.wal.write(
                item.keyspace.id(),
                &item.key,
                &item.value,
                batch_seqno,
                item.value_type,
            ),
            WriteRecordPayload::Multiple(batch) => {
                self.ledger_lock.wal.write_batch(batch_seqno, batch)
            }
        }
        .inspect_err(|e| {
            log::error!(
                "WAL write failed, which is a FATAL, and possibly hardware-related, failure: {e:?}"
            );
        })?;

        let mut batch_size = 0;

        match payload {
            WriteRecordPayload::Single(item) => {
                // TODO: need a better, generic write op in lsm-tree?
                let (item_size, _) = match item.value_type {
                    ValueType::Value => {
                        item.keyspace.tree.insert(item.key, item.value, batch_seqno)
                    }
                    ValueType::Tombstone => item.keyspace.tree.remove(item.key, batch_seqno),
                    ValueType::WeakTombstone => {
                        item.keyspace.tree.remove_weak(item.key, batch_seqno)
                    }
                    ValueType::Indirection => unreachable!(),
                };

                batch_size += item_size;

                self.keyspaces_with_possible_stall.insert(item.keyspace);
            }
            WriteRecordPayload::Multiple(items) => {
                for item in items {
                    // TODO: need a better, generic write op
                    let (item_size, _) = match item.value_type {
                        ValueType::Value => {
                            item.keyspace.tree.insert(item.key, item.value, batch_seqno)
                        }
                        ValueType::Tombstone => item.keyspace.tree.remove(item.key, batch_seqno),
                        ValueType::WeakTombstone => {
                            item.keyspace.tree.remove_weak(item.key, batch_seqno)
                        }
                        ValueType::Indirection => unreachable!(),
                    };

                    batch_size += item_size;

                    // IMPORTANT: Clone the handle, because we don't want to keep the keyspaces lock open
                    self.keyspaces_with_possible_stall
                        .insert(item.keyspace.clone());
                }
            }
        }

        write_record
            .assigned_seqno
            .store(batch_seqno, std::sync::atomic::Ordering::Release);

        write_record.set_published();

        self.highest_seqno_published = Some(batch_seqno);

        if let Some(occ) = &write_record.occ {
            occ.oracle.finalize(
                batch_seqno + 1,
                occ.conflict_manager
                    .lock()
                    .expect("conflict manager should not be poisoned")
                    .take()
                    .expect("conflict manager should exist"),
            )?;
        }

        self.collected_persist = match (self.collected_persist, write_record.persist_mode) {
            (Some(prev), curr) => Some(prev.max(curr)),
            (None, curr) => Some(curr),
            _ => self.collected_persist,
        };

        self.write_buffer_size.allocate(batch_size);

        Ok(())
    }

    // Limit the bytes written per leader term to
    // avoid tail latencies growing too large for any
    // given writer
    //
    // Also, we cannot exit our term until our record is processed.
    pub fn should_stop(&self, our_record: &WriteRecord) -> bool {
        self.bytes_written >= self.capacity && !our_record.is_pending()
    }

    pub fn finish(mut self, our_record: &WriteRecord) -> crate::Result<Result<(), Conflict>> {
        self.ledger_lock.wal.persist(self.collected_persist)?;

        if let Some(seqno) = self.highest_seqno_published {
            self.snapshot_tracker.publish(seqno);
        }

        drop(self.ledger_lock);

        // Check each affected keyspace for write stall/halt
        for keyspace in &self.keyspaces_with_possible_stall {
            let memtable_size = keyspace.tree.active_memtable().size();
            keyspace.check_memtable_rotate(memtable_size);
            keyspace.local_backpressure();
        }

        if our_record.state() == WRITE_RECORD_STATE_CONFLICTED {
            return Ok(Err(Conflict));
        }

        Ok(Ok(()))
    }
}
