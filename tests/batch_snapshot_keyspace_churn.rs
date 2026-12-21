use fjall::{Database, KeyspaceCreateOptions, PersistMode, Readable};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use test_log::test;

/// A snapshot must see a write batch entirely or not at all, even if a keyspace is created or
/// deleted while the batch is being committed.
///
/// Creating/deleting a keyspace allocates a seqno from the shared counter and publishes it as
/// visible; if a batch has taken its seqno but not yet published it (it is writing the journal or
/// applying to the memtables), the batch becomes visible before all of its items are applied.
#[test]
fn batch_snapshot_atomic_during_keyspace_churn() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).open()?;
    let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
    let b = db.keyspace("b", KeyspaceCreateOptions::default)?;

    let stop = Arc::new(AtomicBool::new(false));

    let writer = {
        let (db, a, b, stop) = (db.clone(), a.clone(), b.clone(), stop.clone());
        std::thread::spawn(move || {
            for round in 0u64.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                // fsync widens the window between taking the seqno and publishing it
                let mut batch = db.batch().durability(Some(PersistMode::SyncData));
                for k in 0u32..500 {
                    batch.insert(&a, k.to_be_bytes(), round.to_be_bytes());
                    batch.insert(&b, k.to_be_bytes(), round.to_be_bytes());
                }
                batch.commit().unwrap();
            }
        })
    };

    let churner = {
        let (db, stop) = (db.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let ks = db
                    .keyspace(&format!("tmp{n}"), KeyspaceCreateOptions::default)
                    .unwrap();
                db.delete_keyspace(ks).unwrap();
            }
        })
    };

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut torn = None;
    let mut snapshots = 0u64;

    while Instant::now() < deadline && torn.is_none() {
        let snapshot = db.snapshot();
        let mut rounds = std::collections::BTreeSet::new();

        for ks in [&a, &b] {
            for kv in snapshot.iter(ks) {
                rounds.insert(kv.value()?.to_vec());
            }
        }

        snapshots += 1;

        if rounds.len() > 1 {
            torn = Some(rounds.len());
        }
    }

    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    churner.join().unwrap();

    assert!(
        torn.is_none(),
        "snapshot #{snapshots} saw {} different batch rounds",
        torn.unwrap_or_default(),
    );

    Ok(())
}
