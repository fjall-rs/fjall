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

/// Writes `value`, flips the high bit of the length fields that end `back` bytes before the key,
/// and reopens: nothing huge is allocated, and the damaged batch is dropped as with any truncated journal.
fn check(value: &[u8], back: &[usize]) -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = SingleWriterTxDatabase::builder(dir.path()).open()?;
        let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;
        let mut tx = db.write_tx().durability(Some(PersistMode::SyncData));
        tx.insert(&ks, "key", value);
        tx.commit()?;
    }
    let path = dir.path().join("0.jnl");
    let mut b = std::fs::read(&path)?;
    // The item header ends with u32 value len and u32 on-disk value len, then the key.
    let len = u32::try_from(value.len()).expect("fits").to_le_bytes();
    let key_at = b
        .windows(3)
        .enumerate()
        .position(|(i, w)| w == b"key" && i >= 8 && b[i - 8..i - 4] == len)
        .expect("key in journal");
    for n in back {
        b[key_at - n] ^= 0x80;
    }
    std::fs::write(&path, b)?;

    LARGEST.store(0, Ordering::Relaxed);
    let db = SingleWriterTxDatabase::builder(dir.path()).open()?;
    let largest = LARGEST.load(Ordering::Relaxed);
    assert!(
        largest < 1 << 30,
        "recovery allocated {largest} bytes for a corrupt length"
    );

    let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;
    assert!(db.read_tx().get(&ks, "key")?.is_none());
    Ok(())
}

// One test, because `LARGEST` is the process's.
#[test]
fn corrupt_value_len_is_not_allocated() -> fjall::Result<()> {
    // Both lengths, kept equal so the length check in debug builds doesn't fire first.
    check(&[7; 8], &[5, 1])?;

    // Only the decompressed length, on a block so large that 2 GiB more is a possible LZ4 ratio.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let noise: Vec<u8> = std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()[0]
    })
    .take(16 << 20)
    .collect();
    check(&noise, &[5])
}
