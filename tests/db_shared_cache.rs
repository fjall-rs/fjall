use fjall::{Cache, Database, DurabilityLevel::Buffer, KeyspaceCreateOptions};
use std::sync::Arc;
use test_log::test;

#[test]
fn db_shared_cache() -> fjall::Result<()> {
    let cache = Arc::new(Cache::with_capacity_bytes(1_024 * 1_024));

    let folder1 = tempfile::tempdir()?;
    let folder2 = tempfile::tempdir()?;

    let db1 = Database::builder(&folder1)
        .use_cache(cache.clone())
        .open()?;
    let db2 = Database::builder(&folder2)
        .use_cache(cache.clone())
        .open()?;

    // NOTE: Same keyspace name and key in both databases
    let tree1 = db1.keyspace("default", KeyspaceCreateOptions::default)?;
    let tree2 = db2.keyspace("default", KeyspaceCreateOptions::default)?;

    tree1.insert("a", "db1", Buffer)?;
    tree1.flush(true)?;

    tree2.insert("a", "db2", Buffer)?;
    tree2.flush(true)?;

    assert_eq!(Some(b"db1".as_slice()), tree1.get("a")?.as_deref());
    let size = cache.size();
    assert!(size > 0);

    // NOTE: Both databases fill the same cache, but never read each other's blocks
    assert_eq!(Some(b"db2".as_slice()), tree2.get("a")?.as_deref());
    assert!(cache.size() > size);

    assert_eq!(Some(b"db1".as_slice()), tree1.get("a")?.as_deref());
    assert_eq!(Some(b"db2".as_slice()), tree2.get("a")?.as_deref());

    Ok(())
}
