// Regression test for https://github.com/fjall-rs/fjall/issues/360
//
// The meta keyspace writes directly through the ingestion API and never goes
// through the journal, so its sequence numbers were not accounted for when
// the sequence number counter was restored on database open. After a reopen,
// the first meta keyspace write (a keyspace create or delete) could get a
// sequence number at or below one already present in the meta keyspace,
// letting older tombstones shadow new entries: a keyspace created after a
// reopen could then be lost, or opening the database could panic with
// "should exist".
#[test_log::test]
fn issue_360_meta_keyspace_seqno_restored() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = fjall::Database::builder(&folder).open()?;

        // Create enough keyspaces for the meta keyspace to hold several
        // older entries on disk. Its writes are ingested directly as tables,
        // so no flush is involved.
        for i in 0..20 {
            let keyspace = db.keyspace(&format!("k{i}"), fjall::KeyspaceCreateOptions::default)?;
            keyspace.insert("k", "v", fjall::DurabilityLevel::Buffer)?;
        }

        let a = db.keyspace("a", fjall::KeyspaceCreateOptions::default)?;
        db.delete_keyspace(a)?;
    }

    {
        let db = fjall::Database::builder(&folder).open()?;
        assert!(!db.keyspace_exists("a"));

        // The next meta keyspace write must get a sequence number above every
        // entry already present in the meta keyspace, including the
        // tombstone of "a".
        let b = db.keyspace("b", fjall::KeyspaceCreateOptions::default)?;
        b.insert("hello", "world", fjall::DurabilityLevel::Buffer)?;
    }

    {
        let db = fjall::Database::builder(&folder).open()?;
        assert!(db.keyspace_exists("b"));
        let b = db.keyspace("b", fjall::KeyspaceCreateOptions::default)?;
        assert_eq!(Some("world".as_bytes().into()), b.get("hello")?);
    }

    Ok(())
}
