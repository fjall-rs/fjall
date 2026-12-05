use crate::{Database, KeyspaceCreateOptions, UserKey, UserValue};

#[test_log::test]
fn keyspace_ingest() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    // NOTE: No background workers, the compaction below runs synchronously
    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;

    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [0u8, 1, 2, 3, 4, 5]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    };
    assert_eq!(6, items.len()?);
    assert_eq!(1, items.table_count());

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [1u8, 6, 7, 8, 9]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    }
    assert_eq!(10, items.len()?);
    assert_eq!(2, items.table_count());

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [10u8, 11, 12]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    }
    assert_eq!(13, items.len()?);
    assert_eq!(3, items.table_count());

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [13u8, 14]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    }
    assert_eq!(15, items.len()?);
    assert_eq!(4, items.table_count());

    // NOTE: 4 overlapping L0 tables reach the L0 threshold of the default (leveled) strategy
    items.compact()?;
    assert_eq!(1, items.table_count());
    assert_eq!(15, items.len()?);

    Ok(())
}

#[test_log::test]
fn batch_into_deleted_keyspace_rejected() -> crate::Result<()> {
    use crate::DurabilityLevel::Buffer;

    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    items.insert("a", "a", Buffer)?;
    db.delete_keyspace(items.clone())?;
    assert_eq!(0, db.supervisor.write_buffer_size.get());

    assert!(matches!(
        items.insert("a", "a", Buffer),
        Err(crate::Error::KeyspaceDeleted),
    ));

    let mut batch = db.batch();
    batch.insert(&items, "a", vec![0u8; 10_000]);
    let result = batch.commit(Buffer);

    // Flush everything there is to flush
    db.flush_all()?;

    assert_eq!(
        db.supervisor.write_buffer_size.get(),
        0,
        "nothing is left in any memtable of a live keyspace, so the write buffer should be empty",
    );
    assert!(
        matches!(result, Err(crate::Error::KeyspaceDeleted)),
        "writing into a deleted keyspace should fail, like Keyspace::insert does",
    );

    // NOTE: A batch is atomic, so it is rejected as a whole
    let other = db.keyspace("other", KeyspaceCreateOptions::default)?;

    let mut batch = db.batch();
    batch.insert(&other, "a", "a");
    batch.insert(&items, "a", "a");
    assert!(matches!(
        batch.commit(Buffer),
        Err(crate::Error::KeyspaceDeleted),
    ));
    assert!(!other.contains_key("a")?);
    assert_eq!(0, db.supervisor.write_buffer_size.get());

    // NOTE: The rejection is not a failure of the write pipeline,
    // so the database is still writable
    other.insert("a", "a", Buffer)?;
    assert!(other.contains_key("a")?);

    Ok(())
}
