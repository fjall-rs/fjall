// A corrupt value length in a journal must not make recovery allocate it:
// one flipped bit made `open` try to allocate 2 GiB before the read failed.
use fjall::{KeyspaceCreateOptions, PersistMode, Readable, SingleWriterTxDatabase};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Largest;

static LARGEST: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Largest {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static A: Largest = Largest;

#[test]
fn corrupt_value_len_is_not_allocated() -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = SingleWriterTxDatabase::builder(dir.path()).open()?;
        let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;
        let mut tx = db.write_tx().durability(Some(PersistMode::SyncData));
        tx.insert(&ks, "key", [7u8; 8]);
        tx.commit()?;
    }
    let path = dir.path().join("0.jnl");
    let mut b = std::fs::read(&path)?;
    // The item header ends with u32 value len and u32 on-disk value len, then the key.
    let key_at = b
        .windows(3)
        .position(|w| w == b"key")
        .expect("key in journal");
    assert_eq!(&b[key_at - 4..key_at], &8u32.to_le_bytes());
    // Both lengths 8 -> 2^31 + 8, kept equal so the length check in debug builds doesn't fire first.
    b[key_at - 5] ^= 0x80;
    b[key_at - 1] ^= 0x80;
    std::fs::write(&path, b)?;

    LARGEST.store(0, Ordering::Relaxed);
    let db = SingleWriterTxDatabase::builder(dir.path()).open()?;
    let largest = LARGEST.load(Ordering::Relaxed);
    assert!(
        largest < 1 << 30,
        "recovery allocated {largest} bytes for a corrupt length"
    );

    // The damaged batch is dropped, as with any truncated journal.
    let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;
    assert!(db.read_tx().get(&ks, "key")?.is_none());
    Ok(())
}
