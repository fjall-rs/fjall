//! Random input generators shared by the harnesses.

use rand::{rngs::StdRng, RngExt};

pub const KEYSPACE_NAMES: &[&str] = &["ks0", "ks1", "ks2", "ks3"];
pub const KEY_SPACE: u32 = 64;
pub const MAX_OPS: usize = 1_000;

/// Values above this size are separated into blob files (if the keyspace uses KV separation)
pub const SEPARATION_THRESHOLD: u32 = 128;

pub fn format_key(idx: u32) -> Vec<u8> {
    format!("key{idx:03}").into_bytes()
}

pub fn random_key(rng: &mut StdRng) -> Vec<u8> {
    format_key(rng.random_range(0..KEY_SPACE))
}

/// Every key ops can touch
pub fn all_keys() -> impl Iterator<Item = Vec<u8>> {
    (0..KEY_SPACE).map(format_key)
}

/// Values from this size are compressed in the v4 WAL (if compression is enabled)
///
/// NOTE: v3 has no setting for this, it always uses 4 KiB
pub const WAL_COMPRESSION_THRESHOLD: u32 = 8;

/// NOTE: Mostly tiny values (for performance), sometimes above the separation threshold;
/// `large_values` also allows values of 1 KiB and more (e.g. above the v3 journal compression
/// threshold)
pub fn random_value(rng: &mut StdRng, large_values: bool) -> Vec<u8> {
    let len = match rng.random_range(0..20) {
        0 if large_values => rng.random_range(1_024..8_192),
        0..=3 => rng.random_range(16..512),
        _ => rng.random_range(0..16),
    };

    // NOTE: Sometimes compressible, so compressed WAL values are actually smaller
    if rng.random() {
        let byte: u8 = rng.random();
        (0..len)
            .map(|i| byte.wrapping_add((i % 16) as u8))
            .collect()
    } else {
        (0..len).map(|_| rng.random()).collect()
    }
}

/// An item to ingest; `None` = tombstone
pub type IngestItem = (Vec<u8>, Option<Vec<u8>>);

/// Random items to ingest, sorted by key without duplicates (as ingestion requires)
/// See [`random_value`] for `large_values`
pub fn random_ingest_items(rng: &mut StdRng, large_values: bool) -> Vec<IngestItem> {
    let chance = rng.random_range(1..=4);
    let mut items = Vec::new();

    for key in all_keys() {
        if rng.random_range(0..4) >= chance {
            continue;
        }

        let value = if rng.random_range(0..4) == 0 {
            None
        } else {
            Some(random_value(rng, large_values))
        };

        items.push((key, value));
    }

    items
}

/// Picks a random keyspace name that is not opened yet, if any
pub fn random_unopened_keyspace(
    rng: &mut StdRng,
    is_open: impl Fn(&str) -> bool,
) -> Option<String> {
    let unopened: Vec<_> = KEYSPACE_NAMES
        .iter()
        .filter(|name| !is_open(name))
        .collect();

    if unopened.is_empty() {
        return None;
    }

    let idx = rng.random_range(0..unopened.len());
    Some((*unopened[idx]).to_string())
}

/// Random keyspace configuration, so compactions and blob files are covered
#[derive(Debug, Clone)]
pub struct KeyspaceConfig {
    pub kv_separation: bool,
    pub l0_threshold: u8,
}

pub fn random_keyspace_config(rng: &mut StdRng) -> KeyspaceConfig {
    KeyspaceConfig {
        kv_separation: rng.random_range(0..3) == 0,
        l0_threshold: rng.random_range(2..=4),
    }
}

/// Random half-open key range; `None` = unbounded
pub fn random_key_range(rng: &mut StdRng) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    // NOTE: Sometimes cover everything, so trees without any tables are covered
    if rng.random_range(0..5) == 0 {
        return (None, None);
    }

    let a = rng.random_range(0..=KEY_SPACE);
    let b = rng.random_range(0..=KEY_SPACE);

    (Some(format_key(a.min(b))), Some(format_key(a.max(b))))
}
