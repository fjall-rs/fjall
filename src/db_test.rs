use crate::{
    AbstractTree, Database, DurabilityLevel::Buffer, KeyspaceCreateOptions, KvSeparationOptions,
};
use test_log::test;

#[test_log::test]
fn clear_recover_sealed() -> crate::Result<()> {
    use crate::{Database, KeyspaceCreateOptions};

    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;
        assert_eq!(1, db.stats().wal_count());

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert!(tree.is_empty()?);

        tree.insert("a", "a", crate::DurabilityLevel::Buffer)?;
        assert!(tree.contains_key("a")?);

        tree.clear()?;
        assert!(tree.is_empty()?);

        tree.flush(true)?;
        assert!(tree.is_empty()?);

        db.rotate_wal()?;

        // NOTE: The recovery below replays items from two WAL fragments
        assert_eq!(2, db.stats().wal_count());

        tree.insert("b", "a", crate::DurabilityLevel::Buffer)?;
        assert!(tree.contains_key("b")?);
    }

    {
        let db = Database::builder(&folder).open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert!(!tree.contains_key("a")?);
        assert!(tree.contains_key("b")?);
    }

    Ok(())
}

/// Every database and keyspace is dropped once its last handle is gone
/// (e.g. no reference cycles between database, keyspaces and workers).
///
/// NOTE: The drop counter is global, so whitebox tests need `--test-threads=1`
#[cfg(feature = "__internal_whitebox")]
#[test]
fn whitebox_db_drop() -> crate::Result<()> {
    use crate::Database;

    {
        let folder = tempfile::tempdir()?;

        assert_eq!(0, crate::drop::load_drop_counter());
        let db = Database::builder(&folder).open()?;
        assert_eq!(1, crate::drop::load_drop_counter());

        drop(db);
        assert_eq!(0, crate::drop::load_drop_counter());
    }

    {
        let folder = tempfile::tempdir()?;

        assert_eq!(0, crate::drop::load_drop_counter());
        let db = Database::builder(&folder).open()?;
        assert_eq!(1, crate::drop::load_drop_counter());

        let tree = db.keyspace("default", Default::default)?;
        assert_eq!(2, crate::drop::load_drop_counter());

        // NOTE: The database still holds the keyspace
        drop(tree);
        assert_eq!(2, crate::drop::load_drop_counter());

        drop(db);
        assert_eq!(0, crate::drop::load_drop_counter());
    }

    {
        let folder = tempfile::tempdir()?;

        assert_eq!(0, crate::drop::load_drop_counter());
        let db = Database::builder(&folder).open()?;
        assert_eq!(1, crate::drop::load_drop_counter());

        let tree = db.keyspace("default", Default::default)?;
        assert_eq!(2, crate::drop::load_drop_counter());

        // NOTE: A keyspace handle keeps its keyspace alive, but not the database
        drop(db);
        assert_eq!(1, crate::drop::load_drop_counter());

        drop(tree);
        assert_eq!(0, crate::drop::load_drop_counter());
    }

    {
        let folder = tempfile::tempdir()?;

        assert_eq!(0, crate::drop::load_drop_counter());
        let db = Database::builder(&folder).open()?;
        assert_eq!(1, crate::drop::load_drop_counter());

        let _tree = db.keyspace("default", Default::default)?;
        assert_eq!(2, crate::drop::load_drop_counter());

        let _tree2 = db.keyspace("different", Default::default)?;
        assert_eq!(3, crate::drop::load_drop_counter());
    }

    assert_eq!(0, crate::drop::load_drop_counter());

    Ok(())
}

/// Like [`whitebox_db_drop`], but with data, a flush, and recovered keyspaces.
#[cfg(feature = "__internal_whitebox")]
#[test]
fn whitebox_db_drop_2() -> crate::Result<()> {
    use crate::{Database, DurabilityLevel, KeyspaceCreateOptions};

    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;

        let tree = db.keyspace("tree", KeyspaceCreateOptions::default)?;
        let tree2 = db.keyspace("tree1", KeyspaceCreateOptions::default)?;
        assert_eq!(3, crate::drop::load_drop_counter());

        tree.insert("a", "a", DurabilityLevel::Buffer)?;
        tree2.insert("b", "b", DurabilityLevel::Buffer)?;

        tree.flush(true)?;
    }

    assert_eq!(0, crate::drop::load_drop_counter());

    {
        let db = Database::builder(&folder).open()?;

        // NOTE: Recovered keyspaces are counted, too
        assert_eq!(3, crate::drop::load_drop_counter());

        let tree = db.keyspace("tree", KeyspaceCreateOptions::default)?;
        assert_eq!(3, crate::drop::load_drop_counter());

        assert!(tree.contains_key("a")?);
    }

    assert_eq!(0, crate::drop::load_drop_counter());

    Ok(())
}

/// Creating a database crashed right before the version marker was written
#[test]
fn bughunt_create_db_again_after_crash() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;

    {
        let _db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
    }

    // NOTE: The version marker is written last
    std::fs::remove_file(dir.path().join("version"))?;

    let result = Database::builder(&dir).worker_threads_unchecked(0).open();
    assert!(result.is_ok(), "opening again failed: {:?}", result.err());

    Ok(())
}
