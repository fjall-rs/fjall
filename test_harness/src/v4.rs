//! Random operations on a v4 database.

use crate::r#gen::{
    all_keys, random_ingest_items, random_key, random_key_range, random_keyspace_config,
    random_unopened_keyspace, random_value, IngestItem, KeyspaceConfig, SEPARATION_THRESHOLD,
    WAL_COMPRESSION_THRESHOLD,
};
use fjall::{
    CompressionType, Database, DurabilityLevel, Keyspace, KeyspaceCreateOptions,
    KvSeparationOptions,
};
use rand::{rngs::StdRng, RngExt};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// No background workers (flushes and compactions are driven by ops, for determinism),
/// and no write stalls (nothing would ever relieve them)
///
/// NOTE: Tiny manifest rotation threshold, so the manifest is rotated automatically, too
///
/// NOTE: WAL compression is only a write setting (every WAL item stores its compression type),
/// so a database can be reopened with a different one
pub fn open_db(path: &std::path::Path, wal_compression: bool) -> fjall::Result<Database> {
    Database::builder(path)
        .worker_threads_unchecked(0)
        .disable_write_stalls(true)
        .manifest_rotation_threshold(4 * 1_024)
        .wal_compression(if wal_compression {
            CompressionType::Lz4
        } else {
            CompressionType::None
        })
        .wal_compression_threshold(WAL_COMPRESSION_THRESHOLD)
        .open()
}

/// NOTE: No values of 1 KiB or more (for performance)
const LARGE_VALUES: bool = false;

pub type OpenKeyspaces = BTreeMap<String, Keyspace>;

/// Opens all existing keyspaces of a database (e.g. after a migration)
pub fn open_existing_keyspaces(db: &Database) -> fjall::Result<OpenKeyspaces> {
    db.list_keyspace_names()
        .iter()
        .map(|name| {
            let ks = db.keyspace(name, KeyspaceCreateOptions::default)?;
            Ok((String::from(&**name), ks))
        })
        .collect()
}

#[derive(Debug, Clone)]
pub enum BatchOp {
    Insert {
        ks: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Remove {
        ks: String,
        key: Vec<u8>,
    },
    RemoveWeak {
        ks: String,
        key: Vec<u8>,
    },
}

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
        durability: DurabilityLevel,
    },
    Remove {
        ks: String,
        key: Vec<u8>,
        durability: DurabilityLevel,
    },
    RemoveWeak {
        ks: String,
        key: Vec<u8>,
        durability: DurabilityLevel,
    },
    Batch {
        ops: Vec<BatchOp>,
        durability: DurabilityLevel,
    },
    Clear {
        ks: String,
    },
    FlushAll,
    Flush {
        ks: String,
        rotate: bool,
    },
    /// Seals the active memtable, without flushing it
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
    /// `None` = unbounded
    DropRange {
        ks: String,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    },
    Persist(DurabilityLevel),
    /// Writes a snapshot into a new DB manifest fragment
    RotateManifest,
    /// Seals the active WAL fragment (which is pruned once its items are flushed)
    RotateWal,
    /// The name can be opened again later, which creates a new (empty) keyspace
    DeleteKeyspace {
        ks: String,
    },
    /// Sorted by key, without duplicates
    Ingest {
        ks: String,
        items: Vec<IngestItem>,
    },
}

pub fn random_durability(rng: &mut StdRng) -> DurabilityLevel {
    match rng.random_range(0..10) {
        0 => DurabilityLevel::Visible,
        1 => DurabilityLevel::SyncData,
        2 => DurabilityLevel::SyncAll,
        _ => DurabilityLevel::Buffer,
    }
}

/// What the generator knows about a key, so weak removes are only generated where their
/// result is defined
///
/// A weak remove only cancels the newest version of a key. On a key written more than once,
/// the older value reappears once both are flushed (or compacted) together, so the result
/// would depend on when flushes happen.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum KeyState {
    /// Never written
    Fresh,

    /// Exactly one value since then: a weak remove is fine
    One,

    /// Written more than once, removed, or not known (e.g. after a drop range)
    ///
    /// A normal tombstone is dropped once a newer value of the key is flushed (or compacted)
    /// together with it. If that value is then weakly removed, whatever the tombstone hid in
    /// a lower level reappears, which is why `remove_weak` is documented not to be mixed
    /// with `remove`.
    ///
    /// A weakly removed key is not fresh again either: a drop range may drop the table of
    /// the weak tombstone, but keep the table of its value. A second value and weak remove
    /// then hide that value only until they are flushed (or compacted) together.
    Many,
}

/// The generator's per-key states, see [`KeyState`]
pub struct KeyStates {
    states: BTreeMap<(String, Vec<u8>), KeyState>,

    /// State of keys no generated op has touched yet
    default: KeyState,
}

impl KeyStates {
    /// For a new database: every key starts out fresh.
    #[must_use]
    pub fn new() -> Self {
        Self {
            states: BTreeMap::new(),
            default: KeyState::Fresh,
        }
    }

    /// For a database with existing data (e.g. a migrated one): nothing is known about its keys.
    #[must_use]
    pub fn unknown() -> Self {
        Self {
            states: BTreeMap::new(),
            default: KeyState::Many,
        }
    }

    fn get(&self, ks: &str, key: &[u8]) -> KeyState {
        self.states
            .get(&(ks.to_owned(), key.to_vec()))
            .copied()
            .unwrap_or(self.default)
    }

    fn set(&mut self, ks: &str, key: &[u8], state: KeyState) {
        self.states.insert((ks.to_owned(), key.to_vec()), state);
    }

    fn set_all(&mut self, ks: &str, state: KeyState) {
        for key in all_keys() {
            self.set(ks, &key, state);
        }
    }

    fn on_insert(&mut self, ks: &str, key: &[u8]) {
        let state = match self.get(ks, key) {
            KeyState::Fresh => KeyState::One,
            KeyState::One | KeyState::Many => KeyState::Many,
        };
        self.set(ks, key, state);
    }

    /// Picks a key with exactly one value (that `exclude` doesn't contain), if there is one.
    fn pick_weak_removable(
        &self,
        rng: &mut StdRng,
        ks: &str,
        exclude: &BTreeSet<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        let candidates = all_keys()
            .filter(|key| self.get(ks, key) == KeyState::One && !exclude.contains(key))
            .collect::<Vec<_>>();

        if candidates.is_empty() {
            None
        } else {
            let idx = rng.random_range(0..candidates.len());
            candidates.into_iter().nth(idx)
        }
    }

    /// Updates the states for a generated op.
    fn on_op(&mut self, op: &Op) {
        match op {
            Op::Insert { ks, key, .. } => self.on_insert(ks, key),
            Op::Remove { ks, key, .. } | Op::RemoveWeak { ks, key, .. } => {
                self.set(ks, key, KeyState::Many);
            }
            Op::Batch { ops, .. } => {
                // NOTE: All items of a batch get the same seqno, so if a key is touched more
                // than once, which of its items wins is not something to rely on
                let mut touch_counts = BTreeMap::<(&str, &[u8]), usize>::new();

                for op in ops {
                    let (BatchOp::Insert { ks, key, .. }
                    | BatchOp::Remove { ks, key }
                    | BatchOp::RemoveWeak { ks, key }) = op;

                    *touch_counts
                        .entry((ks.as_str(), key.as_slice()))
                        .or_default() += 1;
                }

                for op in ops {
                    let (BatchOp::Insert { ks, key, .. }
                    | BatchOp::Remove { ks, key }
                    | BatchOp::RemoveWeak { ks, key }) = op;

                    if touch_counts[&(ks.as_str(), key.as_slice())] > 1 {
                        self.set(ks, key, KeyState::Many);
                        continue;
                    }

                    match op {
                        BatchOp::Insert { ks, key, .. } => self.on_insert(ks, key),
                        BatchOp::Remove { ks, key } | BatchOp::RemoveWeak { ks, key } => {
                            self.set(ks, key, KeyState::Many);
                        }
                    }
                }
            }
            // NOTE: A new or reopened (after deletion) keyspace is empty
            Op::OpenKeyspace { name: ks, .. } | Op::Clear { ks } | Op::DeleteKeyspace { ks } => {
                self.set_all(ks, KeyState::Fresh);
            }
            Op::DropRange { ks, start, end } => {
                // NOTE: Only whole tables are dropped, so which versions survive is not known
                for key in all_keys() {
                    let in_range = start.as_ref().is_none_or(|start| &key >= start)
                        && end.as_ref().is_none_or(|end| &key < end);

                    if in_range {
                        self.set(ks, &key, KeyState::Many);
                    }
                }
            }
            Op::Ingest { ks, items } => {
                // NOTE: Ingested items are written below the memtables, so be conservative
                for (key, _) in items {
                    self.set(ks, key, KeyState::Many);
                }
            }
            Op::FlushAll
            | Op::Flush { .. }
            | Op::Rotate { .. }
            | Op::Compact { .. }
            | Op::MajorCompact { .. }
            | Op::Persist(_)
            | Op::RotateManifest
            | Op::RotateWal => {}
        }
    }
}

impl Default for KeyStates {
    fn default() -> Self {
        Self::new()
    }
}

fn pick_keyspace(rng: &mut StdRng, open: &OpenKeyspaces) -> String {
    let idx = rng.random_range(0..open.len());
    open.keys().nth(idx).expect("index is in range").clone()
}

/// NOTE: Weak removes only pick keys that had exactly one value before the batch, and that no
/// earlier op of the same batch touched (all items of a batch get the same seqno)
fn random_batch_op(
    rng: &mut StdRng,
    open: &OpenKeyspaces,
    states: &KeyStates,
    touched: &mut BTreeMap<String, BTreeSet<Vec<u8>>>,
) -> BatchOp {
    let ks = pick_keyspace(rng, open);
    let key = random_key(rng);

    let op = match rng.random_range(0..10) {
        0..=5 => BatchOp::Insert {
            ks,
            key,
            value: random_value(rng, LARGE_VALUES),
        },
        6..=8 => BatchOp::Remove { ks, key },
        _ => match states.pick_weak_removable(rng, &ks, touched.entry(ks.clone()).or_default()) {
            Some(key) => BatchOp::RemoveWeak { ks, key },
            None => BatchOp::Remove { ks, key },
        },
    };

    let (BatchOp::Insert { ks, key, .. }
    | BatchOp::Remove { ks, key }
    | BatchOp::RemoveWeak { ks, key }) = &op;
    touched.entry(ks.clone()).or_default().insert(key.clone());

    op
}

/// Generates a random op, and updates `states` for it (see [`KeyStates`]).
pub fn random_op(rng: &mut StdRng, open: &OpenKeyspaces, states: &mut KeyStates) -> Op {
    let op = random_op_inner(rng, open, states);
    states.on_op(&op);
    op
}

fn random_op_inner(rng: &mut StdRng, open: &OpenKeyspaces, states: &KeyStates) -> Op {
    if open.is_empty() || rng.random_range(0..50) == 0 {
        if let Some(name) = random_unopened_keyspace(rng, |name| open.contains_key(name)) {
            return Op::OpenKeyspace {
                name,
                config: random_keyspace_config(rng),
            };
        }
    }

    match rng.random_range(0..100) {
        0..=45 => Op::Insert {
            ks: pick_keyspace(rng, open),
            key: random_key(rng),
            value: random_value(rng, LARGE_VALUES),
            durability: random_durability(rng),
        },
        46..=58 => Op::Remove {
            ks: pick_keyspace(rng, open),
            key: random_key(rng),
            durability: random_durability(rng),
        },
        59..=63 => {
            let ks = pick_keyspace(rng, open);
            let durability = random_durability(rng);

            match states.pick_weak_removable(rng, &ks, &BTreeSet::new()) {
                Some(key) => Op::RemoveWeak {
                    ks,
                    key,
                    durability,
                },
                None => Op::Remove {
                    ks,
                    key: random_key(rng),
                    durability,
                },
            }
        }
        64..=77 => {
            let len = rng.random_range(0..20);
            let mut touched = BTreeMap::new();
            Op::Batch {
                ops: (0..len)
                    .map(|_| random_batch_op(rng, open, states, &mut touched))
                    .collect(),
                durability: random_durability(rng),
            }
        }
        78..=81 => Op::Clear {
            ks: pick_keyspace(rng, open),
        },
        82..=83 => Op::FlushAll,
        84..=85 => Op::RotateWal,
        86..=88 => Op::Flush {
            ks: pick_keyspace(rng, open),
            rotate: rng.random(),
        },
        89..=90 => Op::Rotate {
            ks: pick_keyspace(rng, open),
        },
        91..=92 => Op::Compact {
            ks: pick_keyspace(rng, open),
        },
        93..=94 => Op::MajorCompact {
            ks: pick_keyspace(rng, open),
        },
        95..=96 => {
            let (start, end) = random_key_range(rng);
            Op::DropRange {
                ks: pick_keyspace(rng, open),
                start,
                end,
            }
        }
        97 => {
            if rng.random() {
                Op::RotateManifest
            } else {
                Op::Ingest {
                    ks: pick_keyspace(rng, open),
                    items: random_ingest_items(rng, LARGE_VALUES),
                }
            }
        }
        98 => Op::DeleteKeyspace {
            ks: pick_keyspace(rng, open),
        },
        _ => Op::Persist(random_durability(rng)),
    }
}

fn create_options(config: &KeyspaceConfig) -> KeyspaceCreateOptions {
    let opts = KeyspaceCreateOptions::default().compaction_strategy(Arc::new(
        fjall::compaction::Leveled::default().with_l0_threshold(config.l0_threshold),
    ));

    if config.kv_separation {
        opts.with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(SEPARATION_THRESHOLD),
        ))
    } else {
        opts
    }
}

pub fn apply(db: &Database, open: &mut OpenKeyspaces, op: Op) -> fjall::Result<()> {
    match op {
        Op::OpenKeyspace { name, config } => {
            let ks = db.keyspace(&name, || create_options(&config))?;
            open.insert(name, ks);
        }
        Op::Insert {
            ks,
            key,
            value,
            durability,
        } => open[&ks].insert(key, value, durability)?,
        Op::Remove {
            ks,
            key,
            durability,
        } => open[&ks].remove(key, durability)?,
        Op::RemoveWeak {
            ks,
            key,
            durability,
        } => open[&ks].remove_weak(key, durability)?,
        Op::Batch { ops, durability } => {
            let mut batch = db.batch();

            for op in ops {
                match op {
                    BatchOp::Insert { ks, key, value } => batch.insert(&open[&ks], key, value),
                    BatchOp::Remove { ks, key } => batch.remove(&open[&ks], key),
                    BatchOp::RemoveWeak { ks, key } => batch.remove_weak(&open[&ks], key),
                }
            }

            batch.commit(durability)?;
        }
        Op::Clear { ks } => open[&ks].clear()?,
        Op::FlushAll => {
            db.flush_all()?;

            // NOTE: Everything is flushed, so every sealed WAL fragment must have been pruned
            assert_eq!(
                1,
                db.stats().wal_count(),
                "WAL fragments left after flush_all",
            );
        }
        Op::Flush { ks, rotate } => open[&ks].flush(rotate)?,
        Op::Rotate { ks } => {
            open[&ks].rotate_memtable()?;
        }
        Op::Compact { ks } => open[&ks].compact()?,
        Op::MajorCompact { ks } => open[&ks].major_compact()?,
        Op::DropRange { ks, start, end } => {
            use std::ops::Bound;

            let start = start.map_or(Bound::Unbounded, Bound::Included);
            let end = end.map_or(Bound::Unbounded, Bound::Excluded);

            open[&ks].drop_range::<Vec<u8>, _>((start, end))?;
        }
        Op::Persist(level) => db.persist(level)?,
        Op::RotateManifest => db.rotate_manifest()?,
        Op::RotateWal => db.rotate_wal()?,
        Op::DeleteKeyspace { ks } => {
            if let Some(handle) = open.remove(&ks) {
                db.delete_keyspace(handle)?;
            }
        }
        Op::Ingest { ks, items } => ingest(&open[&ks], items)?,
    }

    Ok(())
}

fn ingest(keyspace: &Keyspace, items: Vec<IngestItem>) -> fjall::Result<()> {
    let mut ingestion = keyspace.start_ingestion()?;

    for (key, value) in items {
        match value {
            Some(value) => ingestion.write(key, value)?,
            None => ingestion.write_tombstone(key)?,
        }
    }

    ingestion.finish()
}
