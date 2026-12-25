// Regression tests for https://github.com/fjall-rs/fjall/issues/333
//
// `WriteBatch::commit` is atomic, so a snapshot must see a batch entirely or
// not at all. The snapshot instant is read from a counter that the keyspaces'
// LSM-trees also advance whenever they install a new version (a flush, a
// compaction, an ingestion). That can happen while a batch is being applied to
// the memtables, which made the batch's sequence number visible before all of
// its items were in place.

use fjall::{Database, Keyspace, KeyspaceCreateOptions, Readable};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const KEYS: u32 = 1_000;
const SNAPSHOTS: usize = 20_000;
const TIME_LIMIT: Duration = Duration::from_secs(20);

fn key(i: u32) -> [u8; 4] {
    i.to_be_bytes()
}

/// Sets every key of both keyspaces to `round`, in one batch.
fn write_round(db: &Database, a: &Keyspace, b: &Keyspace, round: u64) -> fjall::Result<()> {
    let mut batch = db.batch();

    for i in 0..KEYS {
        batch.insert(a, key(i), round.to_be_bytes());
        batch.insert(b, key(i), round.to_be_bytes());
    }

    batch.commit()
}

/// Reads both keyspaces through one snapshot.
///
/// The items of a batch are applied in order, so if the first and the last one
/// are not from the same batch, the snapshot saw part of a batch. Reading them
/// is enough to see that, and does not depend on how many versions of every
/// key there are.
///
/// Returns the two different rounds it saw, if the snapshot contains parts of
/// two batches.
fn torn_rounds(db: &Database, a: &Keyspace, b: &Keyspace) -> fjall::Result<Option<(u64, u64)>> {
    let snapshot = db.snapshot();

    let mut rounds = Vec::new();

    for (keyspace, i) in [(a, 0), (a, KEYS - 1), (b, 0), (b, KEYS - 1)] {
        // Every batch sets every key, so all of them are always there
        let value = snapshot.get(keyspace, key(i))?.expect("key should exist");
        rounds.push(u64::from_be_bytes(
            value.as_ref().try_into().expect("8 bytes"),
        ));
    }

    Ok(rounds
        .iter()
        .find(|round| **round != rounds[0])
        .map(|other| (rounds[0], *other)))
}

/// Tells the threads to stop when dropped, so that a panic in the checking
/// loop fails the test instead of leaving the scope waiting for them.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Runs two writers committing batches, `background` in a third thread, and
/// takes snapshots in this one until one of them is torn.
fn run(
    db: &Database,
    background: impl Fn(&Database, &AtomicBool) -> fjall::Result<()> + Sync,
) -> fjall::Result<Option<(u64, u64)>> {
    let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
    let b = db.keyspace("b", KeyspaceCreateOptions::default)?;

    write_round(db, &a, &b, 0)?;

    let stop = AtomicBool::new(false);
    let round = AtomicU64::new(0);

    let result = std::thread::scope(|scope| {
        let stop_on_exit = StopOnDrop(&stop);
        let mut threads = Vec::new();

        for _ in 0..2 {
            threads.push(scope.spawn(|| -> fjall::Result<()> {
                while !stop.load(Ordering::Acquire) {
                    let round = round.fetch_add(1, Ordering::AcqRel) + 1;
                    write_round(db, &a, &b, round)?;
                }
                Ok(())
            }));
        }

        threads.push(scope.spawn(|| background(db, &stop)));

        let started = Instant::now();
        let mut result = Ok(None);

        for _ in 0..SNAPSHOTS {
            result = torn_rounds(db, &a, &b);

            if !matches!(result, Ok(None)) || started.elapsed() > TIME_LIMIT {
                break;
            }
        }

        drop(stop_on_exit);
        for thread in threads {
            thread.join().expect("thread should not panic")?;
        }

        result
    });

    result
}

#[test_log::test]
fn issue_333_snapshot_atomicity_across_flushes() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).open()?;

    // A third keyspace gets flushed in a loop: each flush installs a new
    // version in its LSM-tree
    let torn = run(&db, |db, stop| {
        let small = db.keyspace("small", KeyspaceCreateOptions::default)?;

        while !stop.load(Ordering::Acquire) {
            small.insert("k", "v")?;
            small.rotate_memtable_and_wait()?;
        }

        Ok(())
    })?;

    assert_eq!(None, torn, "a snapshot saw parts of two batches");
    Ok(())
}

#[test_log::test]
fn issue_333_snapshot_atomicity_across_keyspace_churn() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).open()?;

    // Creating and deleting keyspaces writes to the meta keyspace, which also
    // advances the counter
    let torn = run(&db, |db, stop| {
        let mut i = 0;

        while !stop.load(Ordering::Acquire) {
            let keyspace = db.keyspace(&format!("churn{i}"), KeyspaceCreateOptions::default)?;
            keyspace.insert("k", "v")?;
            db.delete_keyspace(keyspace)?;
            i += 1;
        }

        Ok(())
    })?;

    assert_eq!(None, torn, "a snapshot saw parts of two batches");
    Ok(())
}
