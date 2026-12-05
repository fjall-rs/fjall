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

#[test_log::test]
fn old_version_is_pruned_after_install_without_snapshots() -> crate::Result<()> {
    use crate::DurabilityLevel::Buffer;
    use lsm_tree::{AbstractTree, SuperVersionSetProvider};

    fn table_file_count(path: &std::path::Path) -> std::io::Result<usize> {
        Ok(std::fs::read_dir(path.join("tables"))?.count())
    }

    let folder = tempfile::tempdir()?;

    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;

    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    for round in 0..3u8 {
        for i in 0..100u8 {
            items.insert([i], [round; 100], Buffer)?;
        }
        items.flush(true)?;
    }
    assert_eq!(3, table_file_count(folder.path())?);

    // No snapshot is open, and no reader is running
    assert_eq!(0, db.supervisor.snapshot_tracker.open_snapshots());

    items.major_compact()?;
    assert_eq!(1, items.tree.table_count());

    assert_eq!(
        1,
        items.version_set_provider.version_history_len(),
        "no snapshot is open, so only the latest version is needed",
    );
    assert_eq!(
        1,
        table_file_count(folder.path())?,
        "the compacted tables should be deleted",
    );

    items.clear()?;
    assert_eq!(0, items.tree.table_count());
    assert_eq!(
        0,
        table_file_count(folder.path())?,
        "the cleared tables should be deleted",
    );

    Ok(())
}
