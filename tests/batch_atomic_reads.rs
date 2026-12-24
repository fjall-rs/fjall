use fjall::{Database, KeyspaceCreateOptions, Slice};
use std::sync::atomic::{AtomicBool, Ordering};
use test_log::test;

fn number(value: Option<Slice>) -> u64 {
    u64::from_be_bytes((*value.expect("should exist")).try_into().expect("8 bytes"))
}

/// Keys written by one batch must become visible together.
#[test]
fn reads_never_observe_a_partially_applied_batch() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).open()?;
    let ks = db.keyspace("default", KeyspaceCreateOptions::default)?;

    let commit = |n: u64| {
        let mut batch = db.batch();
        batch.insert(&ks, "a", n.to_be_bytes());
        // Widens the time between "a" and "b" being applied
        for i in 0..100 {
            batch.insert(&ks, format!("_{i}"), n.to_be_bytes());
        }
        batch.insert(&ks, "b", n.to_be_bytes());
        batch.commit()
    };
    commit(0)?;

    let done = AtomicBool::new(false);

    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let result = (1..5_000).try_for_each(commit);
            done.store(true, Ordering::Release);
            result
        });

        // "a" is read first, so "b" may only be newer than it, never older
        while !done.load(Ordering::Acquire) {
            let a = number(ks.get("a")?);
            assert!(number(ks.get("b")?) >= a, "get");

            let a = number(ks.get("a")?);
            let b = ks.range("b"..="b").next().expect("should exist").value()?;
            assert!(number(Some(b)) >= a, "range");

            let a = number(ks.get("a")?);
            let b = ks.prefix("b").next().expect("should exist").value()?;
            assert!(number(Some(b)) >= a, "prefix");

            let a = number(ks.get("a")?);
            let b = ks.last_key_value().expect("should exist").value()?;
            assert!(number(Some(b)) >= a, "last_key_value");
        }

        writer.join().expect("writer should not panic")
    })
}
