use fjall::{Database, Readable, Slice};
use test_log::test;

#[test]
fn ingest_recovery() -> fjall::Result<()> {
    let path = tempfile::tempdir()?;

    let ks = "default";
    let key: Slice = b"abc".into();
    let value: Slice = b"zzz".into();

    {
        let db = Database::builder(&path).open()?;
        let keyspace = db.keyspace(ks, Default::default)?;
        let mut ing = keyspace.start_ingestion()?;
        ing.write(key.clone(), value.clone())?;
        ing.finish()?;
        assert_eq!(keyspace.get(key.clone())?, Some(value.clone())); // ok
    }

    {
        let db = Database::builder(&path).open()?;
        let keyspace = db.keyspace(ks, Default::default)?;
        assert_eq!(keyspace.get(key.clone())?, Some(value.clone())); // ok
    }

    {
        let db = Database::builder(&path).open()?;
        let keyspace = db.keyspace(ks, Default::default)?;
        let snapshot = db.snapshot();
        assert_eq!(snapshot.get(&keyspace, key.clone())?, Some(value.clone())); // snapshot - not ok
    }

    Ok(())
}

/// An unflushed write to the same key is older than the ingested item, so it must not shadow it,
/// neither in the memtable nor when it is replayed from the WAL after a reopen
#[test]
fn ingest_overwrites_unflushed_item() -> fjall::Result<()> {
    for kv_separation in [false, true] {
        let path = tempfile::tempdir()?;

        let open = || -> fjall::Result<(Database, fjall::Keyspace)> {
            let db = Database::builder(&path)
                .worker_threads_unchecked(0)
                .open()?;

            let keyspace = db.keyspace("default", || {
                let opts = fjall::KeyspaceCreateOptions::default();

                if kv_separation {
                    opts.with_kv_separation(Some(
                        fjall::KvSeparationOptions::default().separation_threshold(1),
                    ))
                } else {
                    opts
                }
            })?;
            Ok((db, keyspace))
        };

        {
            let (_db, keyspace) = open()?;

            keyspace.insert("a", "old", fjall::DurabilityLevel::SyncAll)?;
            keyspace.insert("b", "unflushed", fjall::DurabilityLevel::SyncAll)?;

            let mut ingestion = keyspace.start_ingestion()?;
            ingestion.write("a", "ingested")?;
            ingestion.finish()?;

            assert_eq!(Some(b"ingested".as_slice()), keyspace.get("a")?.as_deref());
            assert_eq!(Some(b"unflushed".as_slice()), keyspace.get("b")?.as_deref());
        }

        {
            let (_db, keyspace) = open()?;
            assert_eq!(Some(b"ingested".as_slice()), keyspace.get("a")?.as_deref());
            assert_eq!(Some(b"unflushed".as_slice()), keyspace.get("b")?.as_deref());
        }
    }

    Ok(())
}

// This fails in v3 before 2fa374ca39bf0f365172cb18b826c203e42bd9da
#[test]
fn ingest_after_write_recover() -> fjall::Result<()> {
    let path = tempfile::tempdir()?;

    {
        let db = Database::builder(&path).open()?;
        let keyspace = db.keyspace("default", Default::default)?;

        keyspace.insert("k", "old", fjall::DurabilityLevel::SyncAll)?;
        keyspace.flush(true)?;

        let mut ingestion = keyspace.start_ingestion()?;
        ingestion.write("k", "new")?;
        ingestion.finish()?;
    }

    let db = Database::builder(&path).open()?;
    let keyspace = db.keyspace("default", Default::default)?;
    assert_eq!(Some(b"new".as_slice()), keyspace.get("k")?.as_deref());

    Ok(())
}

#[test]
fn ingest_table_target_size() -> fjall::Result<()> {
    let path = tempfile::tempdir()?;

    let db = Database::builder(&path).open()?;

    let big = db.keyspace("big", Default::default)?;
    let small = db.keyspace("small", Default::default)?;

    let mut big_ingestion = big.start_ingestion()?;
    let mut small_ingestion = small.start_ingestion()?.with_table_target_size(16_000);

    for i in 0..10_000u32 {
        big_ingestion.write(i.to_be_bytes(), i.to_string())?;
        small_ingestion.write(i.to_be_bytes(), i.to_string())?;
    }

    big_ingestion.finish()?;
    small_ingestion.finish()?;

    assert_eq!(1, big.table_count());
    assert!(small.table_count() > 1);
    assert_eq!(10_000, small.len()?);

    Ok(())
}

#[test]
fn ingest_blob_file_target_size() -> fjall::Result<()> {
    let path = tempfile::tempdir()?;

    let db = Database::builder(&path).open()?;

    let opts = || {
        fjall::KeyspaceCreateOptions::default().with_kv_separation(Some(
            fjall::KvSeparationOptions::default().separation_threshold(1),
        ))
    };

    let big = db.keyspace("big", opts)?;
    let small = db.keyspace("small", opts)?;

    let mut big_ingestion = big.start_ingestion()?;
    let mut small_ingestion = small.start_ingestion()?.with_blob_file_target_size(16_000);

    for i in 0..10_000u32 {
        big_ingestion.write(i.to_be_bytes(), i.to_string())?;
        small_ingestion.write(i.to_be_bytes(), i.to_string())?;
    }

    big_ingestion.finish()?;
    small_ingestion.finish()?;

    assert_eq!(1, big.blob_file_count());
    assert!(small.blob_file_count() > 1);
    assert_eq!(1, small.table_count());

    for i in (0..10_000u32).step_by(997) {
        let value = small.get(i.to_be_bytes())?;
        assert_eq!(Some(i.to_string().into_bytes().into()), value);
    }

    Ok(())
}
