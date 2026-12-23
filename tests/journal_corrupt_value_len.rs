use fjall::{Database, KeyspaceCreateOptions, PersistMode};

// https://github.com/fjall-rs/fjall/issues/365
#[test_log::test]
fn recover_journal_with_corrupt_value_len() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        tree.insert("damaged", [7u8; 8])?;
        tree.insert("later", [9u8; 8])?;
        db.persist(PersistMode::SyncAll)?;
    }

    // The item header ends with u32 value len and u32 on-disk value len, followed by the key
    let path = folder.path().join("0.jnl");
    let mut bytes = std::fs::read(&path)?;
    let pattern = [&8u32.to_le_bytes()[..], &8u32.to_le_bytes(), b"damaged"].concat();
    let value_len_pos = bytes
        .windows(pattern.len())
        .position(|w| w == pattern)
        .expect("item should be in journal");
    bytes[value_len_pos] ^= 1 << 6;
    std::fs::write(&path, bytes)?;

    let db = Database::builder(&folder).open()?;
    let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
    assert_eq!(Some([7u8; 8].into()), tree.get("damaged")?);
    assert_eq!(Some([9u8; 8].into()), tree.get("later")?);

    Ok(())
}
