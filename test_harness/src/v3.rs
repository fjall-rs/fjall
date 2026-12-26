//! Random operations on a v3 database.
//!
//! NOTE: v3 has no per-write durability and no `drop_range`.
//!
//! NOTE: No weak tombstones (`remove_weak`): the feature was unstable in v3, so it is not
//! supported. E.g. a flush can cancel a weak tombstone with the value it removes, and v3
//! recovery then replays the weak tombstone alone, which hides older values.

use crate::{
    r#gen::{
        random_ingest_items, random_key, random_keyspace_config, random_unopened_keyspace,
        random_value, IngestItem, KeyspaceConfig, SEPARATION_THRESHOLD,
    },
    v4::BatchOp,
};
use fjall3::{
    CompressionType, Database, Keyspace, KeyspaceCreateOptions, KvSeparationOptions, PersistMode,
};
use rand::{rngs::StdRng, RngExt};
use std::{collections::BTreeMap, sync::Arc};

/// No background workers (flushes and compactions are driven by ops, for determinism),
/// and no write stalls (nothing would ever relieve them)
///
/// NOTE: v3 can't change the journal compression threshold (4 KiB)
pub fn open_db(path: &std::path::Path, journal_compression: bool) -> fjall3::Result<Database> {
    Database::builder(path)
        .worker_threads_unchecked(0)
        .disable_write_stalls(true)
        .journal_compression(if journal_compression {
            CompressionType::Lz4
        } else {
            CompressionType::None
        })
        .open()
}

/// NOTE: Large values, so some are above the journal compression threshold (4 KiB)
const LARGE_VALUES: bool = true;

pub type OpenKeyspaces = BTreeMap<String, Keyspace>;

#[derive(Debug, Clone)]
pub enum Op {
    OpenKeyspace {
        name: String,
        config: KeyspaceConfig,
    },
    Insert {
        ks: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Remove {
        ks: String,
        key: Vec<u8>,
    },
    /// NOTE: Never contains `BatchOp::RemoveWeak` (see module docs)
    Batch(Vec<BatchOp>),
    Clear {
        ks: String,
    },
    Flush {
        ks: String,
        rotate: bool,
    },
    /// Seals the active memtable, without flushing it
    ///
    /// NOTE: Without background workers, the queued flush task never runs,
    /// so the memtable stays sealed until the next `Flush`
    Rotate {
        ks: String,
    },
    /// Compaction with the configured strategy
    Compact {
        ks: String,
    },
    MajorCompact {
        ks: String,
    },
    Persist(PersistMode),
    /// Sorted by key, without duplicates
    Ingest {
        ks: String,
        items: Vec<IngestItem>,
    },
}

impl Op {
    /// `true` if the op writes items (so the database has data at some seqno)
    pub fn is_write(&self) -> bool {
        match self {
            Self::Insert { .. } | Self::Remove { .. } => true,
            Self::Batch(ops) => !ops.is_empty(),
            Self::Ingest { items, .. } => !items.is_empty(),
            _ => false,
        }
    }
}

pub fn random_persist_mode(rng: &mut StdRng) -> PersistMode {
    match rng.random_range(0..3) {
        0 => PersistMode::Buffer,
        1 => PersistMode::SyncData,
        _ => PersistMode::SyncAll,
    }
}

fn pick_keyspace(rng: &mut StdRng, open: &OpenKeyspaces) -> String {
    let idx = rng.random_range(0..open.len());
    open.keys().nth(idx).expect("index is in range").clone()
}

fn random_batch_op(rng: &mut StdRng, open: &OpenKeyspaces) -> BatchOp {
    let ks = pick_keyspace(rng, open);
    let key = random_key(rng);

    match rng.random_range(0..10) {
        0..=5 => BatchOp::Insert {
            ks,
            key,
            value: random_value(rng, LARGE_VALUES),
        },
        _ => BatchOp::Remove { ks, key },
    }
}

pub fn random_op(rng: &mut StdRng, open: &OpenKeyspaces) -> Op {
    if open.is_empty() || rng.random_range(0..50) == 0 {
        if let Some(name) = random_unopened_keyspace(rng, |name| open.contains_key(name)) {
            return Op::OpenKeyspace {
                name,
                config: random_keyspace_config(rng),
            };
        }
    }

    match rng.random_range(0..100) {
        0..=47 => Op::Insert {
            ks: pick_keyspace(rng, open),
            key: random_key(rng),
            value: random_value(rng, LARGE_VALUES),
        },
        48..=66 => Op::Remove {
            ks: pick_keyspace(rng, open),
            key: random_key(rng),
        },
        67..=81 => {
            let len = rng.random_range(0..20);
            Op::Batch((0..len).map(|_| random_batch_op(rng, open)).collect())
        }
        82..=85 => Op::Clear {
            ks: pick_keyspace(rng, open),
        },
        86..=91 => Op::Flush {
            ks: pick_keyspace(rng, open),
            rotate: rng.random_range(0..4) != 0,
        },
        92..=93 => Op::Rotate {
            ks: pick_keyspace(rng, open),
        },
        94..=95 => Op::Compact {
            ks: pick_keyspace(rng, open),
        },
        96..=97 => Op::MajorCompact {
            ks: pick_keyspace(rng, open),
        },
        98 => Op::Ingest {
            ks: pick_keyspace(rng, open),
            items: random_ingest_items(rng, LARGE_VALUES),
        },
        _ => Op::Persist(random_persist_mode(rng)),
    }
}

fn create_options(config: &KeyspaceConfig) -> KeyspaceCreateOptions {
    let opts = KeyspaceCreateOptions::default().compaction_strategy(Arc::new(
        fjall3::compaction::Leveled::default().with_l0_threshold(config.l0_threshold),
    ));

    if config.kv_separation {
        opts.with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(SEPARATION_THRESHOLD),
        ))
    } else {
        opts
    }
}

pub fn apply(db: &Database, open: &mut OpenKeyspaces, op: Op) -> fjall3::Result<()> {
    match op {
        Op::OpenKeyspace { name, config } => {
            let ks = db.keyspace(&name, || create_options(&config))?;
            open.insert(name, ks);
        }
        Op::Insert { ks, key, value } => open[&ks].insert(key, value)?,
        Op::Remove { ks, key } => open[&ks].remove(key)?,
        Op::Batch(ops) => {
            let mut batch = db.batch();

            for op in ops {
                match op {
                    BatchOp::Insert { ks, key, value } => batch.insert(&open[&ks], key, value),
                    BatchOp::Remove { ks, key } => batch.remove(&open[&ks], key),
                    BatchOp::RemoveWeak { .. } => {
                        unreachable!("weak tombstones are not supported in v3 (see module docs)")
                    }
                }
            }

            batch.commit()?;
        }
        Op::Clear { ks } => open[&ks].clear()?,
        Op::Flush { ks, rotate } => open[&ks].flush(rotate)?,
        Op::Rotate { ks } => {
            open[&ks].rotate_memtable()?;
        }
        Op::Compact { ks } => open[&ks].compact()?,
        Op::MajorCompact { ks } => open[&ks].major_compact()?,
        Op::Persist(mode) => db.persist(mode)?,
        Op::Ingest { ks, items } => ingest(&open[&ks], items)?,
    }

    Ok(())
}

fn ingest(keyspace: &Keyspace, items: Vec<IngestItem>) -> fjall3::Result<()> {
    let mut ingestion = keyspace.start_ingestion()?;

    for (key, value) in items {
        match value {
            Some(value) => ingestion.write(key, value)?,
            None => ingestion.write_tombstone(key)?,
        }
    }

    ingestion.finish()
}
