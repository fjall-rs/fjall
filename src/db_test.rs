use crate::{Database, DurabilityLevel::Buffer, KeyspaceCreateOptions};
use test_log::test;

#[test_log::test]
fn clear_recover_sealed() -> crate::Result<()> {
    use crate::{Database, KeyspaceCreateOptions};

    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;
        assert_eq!(1, db.stats().wal_count());

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        let other = db.keyspace("other", KeyspaceCreateOptions::default)?;
        assert!(tree.is_empty()?);
        assert!(other.is_empty()?);

        tree.insert("a", "a", crate::DurabilityLevel::Buffer)?;
        assert!(tree.contains_key("a")?);

        tree.clear()?;
        assert!(tree.is_empty()?);

        tree.flush(true)?;
        assert!(tree.is_empty()?);

        other.insert("c", "c", crate::DurabilityLevel::Buffer)?;

        db.rotate_wal()?;
        assert_eq!(2, db.stats().wal_count());

        tree.insert("b", "a", crate::DurabilityLevel::Buffer)?;
        assert!(tree.contains_key("b")?);
    }

    {
        let db = Database::builder(&folder).open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        let other = db.keyspace("other", KeyspaceCreateOptions::default)?;

        assert!(!tree.contains_key("a")?);
        assert!(tree.contains_key("b")?);

        assert!(other.contains_key("c")?);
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

fn copy_dir(src: &std::path::Path, dst: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;

    for dirent in std::fs::read_dir(src)? {
        let dirent = dirent?;
        let to = dst.join(dirent.file_name());

        if dirent.file_type()?.is_dir() {
            copy_dir(&dirent.path(), &to)?;
        } else {
            std::fs::copy(dirent.path(), to)?;
        }
    }

    Ok(())
}

#[test]
fn db_flush_after_crash_with_orphan_table() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let crashed = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder)
            .worker_threads_unchecked(0)
            .open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        tree.insert("a", "a", crate::DurabilityLevel::SyncAll)?;

        copy_dir(folder.path(), crashed.path())?;

        tree.flush(true)?;
        assert_eq!(1, tree.table_count());

        copy_dir(
            &folder.path().join("tables"),
            &crashed.path().join("tables"),
        )?;
    }

    {
        let db = Database::builder(&crashed)
            .worker_threads_unchecked(0)
            .open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert!(tree.contains_key("a")?);

        let result = tree.flush(true);

        assert!(
            result.is_ok(),
            "flush after crash recovery failed: {result:?}"
        );
        assert_eq!(1, tree.table_count());
        assert!(tree.contains_key("a")?);
    }

    Ok(())
}

#[test]
fn db_seqno_not_reused_after_delete_keyspace() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    let seqno_before = {
        let db = Database::builder(&folder)
            .worker_threads_unchecked(0)
            .open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        tree.insert("a", "a", crate::DurabilityLevel::SyncAll)?;

        let other = db.keyspace("other", KeyspaceCreateOptions::default)?;
        db.delete_keyspace(other)?;

        db.next_seqno()
    };

    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;

    assert_eq!(seqno_before, db.next_seqno());

    Ok(())
}

/// `persist` only syncs the WAL, it does not take a seqno
///
/// Otherwise the seqno would only be found in a WAL record without items; no keyspace
/// keeps such a fragment alive, so it is pruned, and the seqno would be handed out again.
#[test]
fn db_persist_takes_no_seqno() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    let seqno_before = {
        let db = Database::builder(&folder)
            .worker_threads_unchecked(0)
            .open()?;

        let seqno_before = db.next_seqno();

        db.persist(crate::DurabilityLevel::SyncAll)?;
        assert_eq!(seqno_before, db.next_seqno());

        db.rotate_wal()?;

        seqno_before
    };

    for _ in 0..2 {
        let db = Database::builder(&folder)
            .worker_threads_unchecked(0)
            .open()?;

        assert_eq!(seqno_before, db.next_seqno());
    }

    Ok(())
}

/// A compaction or range drop that has nothing to do writes nothing to the manifest,
/// so it must not take a seqno; it would be handed out again after a restart
#[test]
fn db_noop_install_takes_no_seqno() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    let seqno_before = {
        let db = Database::builder(&folder)
            .worker_threads_unchecked(0)
            .open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        tree.insert("a", "a", crate::DurabilityLevel::SyncAll)?;

        let seqno_before = db.next_seqno();

        tree.major_compact()?;
        assert_eq!(seqno_before, db.next_seqno());

        tree.drop_range::<&str, _>("x".."y")?;
        assert_eq!(seqno_before, db.next_seqno());

        seqno_before
    };

    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;

    assert_eq!(seqno_before, db.next_seqno());

    Ok(())
}

/// A v3 migration that crashed right before its last steps is run again.
///
/// The first attempt already rotated the manifest (flushes rotate it once it is over
/// the threshold), so it left behind a manifest fragment other than `v0`.
///
/// This test uses an LZ4-compressed v3 fixture.
#[test]
#[cfg(feature = "lz4_flex_1")]
fn db_v3_migration_rerun_after_crash_with_rotated_manifest() -> crate::Result<()> {
    let fixture = std::path::Path::new("test_fixture/v3_keyspace");

    let dir = tempfile::tempdir()?;
    copy_dir(fixture, dir.path())?;

    // Migration attempt
    {
        let db = Database::builder(&dir)
            .worker_threads_unchecked(0)
            .manifest_rotation_threshold(1)
            .open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert_eq!(Some(b"avalue".as_slice()), tree.get("a")?.as_deref());
    }

    assert!(
        !dir.path().join("v0").try_exists()?,
        "manifest should have been rotated during the migration",
    );

    for file in ["version", "0.jnl"] {
        std::fs::copy(fixture.join(file), dir.path().join(file))?;
    }
    copy_dir(&fixture.join("keyspaces"), &dir.path().join("keyspaces"))?;

    // Second migration attempt
    {
        let db = Database::builder(&dir)
            .worker_threads_unchecked(0)
            .manifest_rotation_threshold(1)
            .open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert_eq!(Some(b"avalue".as_slice()), tree.get("a")?.as_deref());
    }

    Ok(())
}

/// Creating a database crashed right before the version marker was written
#[test]
fn db_create_again_after_crash() -> crate::Result<()> {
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

/// The version marker appeared between looking for it and acquiring the lock,
/// because another process created the database in the meantime
#[test]
fn db_create_new_does_not_wipe_existing_database() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;

    {
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        // NOTE: Not flushed, so it only lives in the WAL
        tree.insert("a", "a", Buffer)?;
    }

    {
        let config = Database::builder(&dir)
            .worker_threads_unchecked(0)
            .into_config();

        let db = Database::create_new(config)?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert!(tree.contains_key("a")?);
    }

    Ok(())
}

/// Values may be up to 512 MiB, larger ones are rejected before they reach the WAL
#[test]
#[should_panic = "Values can be up to 512 MiB long"]
#[expect(clippy::unwrap_used)]
fn db_value_larger_than_512_mib() {
    let dir = tempfile::tempdir().unwrap();

    let db = Database::builder(&dir)
        .worker_threads_unchecked(0)
        .open()
        .unwrap();

    let tree = db
        .keyspace("default", KeyspaceCreateOptions::default)
        .unwrap();

    let big = crate::Slice::from(vec![0u8; crate::batch::item::MAX_VALUE_LEN + 1]);

    let _ = tree.insert("big", big, Buffer);
}
