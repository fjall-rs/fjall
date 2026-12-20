//! Read-only view of a database, implemented for v3 and v4,
//! so databases of either version can be compared with each other.

use crate::{r#gen::all_keys, TestResult};

pub type KvList = Vec<(Vec<u8>, Vec<u8>)>;

/// Errors are formatted right away, because v3 and v4 have different error types
pub type ReadResult<T> = Result<T, String>;

pub trait ReadDb {
    /// Would-be-next seqno
    fn next_seqno(&self) -> u64;

    fn visible_seqno(&self) -> u64;

    /// Sorted
    fn keyspace_names(&self) -> Vec<String>;

    fn keyspace(&self, name: &str) -> ReadResult<Box<dyn ReadKeyspace>>;
}

pub trait ReadKeyspace {
    fn scan(&self, reverse: bool) -> ReadResult<KvList>;

    fn len(&self) -> ReadResult<usize>;

    fn get(&self, key: &[u8]) -> ReadResult<Option<Vec<u8>>>;
}

fn fmt_err(e: impl std::fmt::Debug) -> String {
    format!("fjall error: {e:?}")
}

impl ReadDb for fjall::Database {
    fn next_seqno(&self) -> u64 {
        fjall::Database::next_seqno(self)
    }

    fn visible_seqno(&self) -> u64 {
        fjall::Database::visible_seqno(self)
    }

    fn keyspace_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .list_keyspace_names()
            .iter()
            .map(|name| String::from(&**name))
            .collect();
        names.sort();
        names
    }

    fn keyspace(&self, name: &str) -> ReadResult<Box<dyn ReadKeyspace>> {
        let ks = fjall::Database::keyspace(self, name, fjall::KeyspaceCreateOptions::default)
            .map_err(fmt_err)?;
        Ok(Box::new(ks))
    }
}

impl ReadKeyspace for fjall::Keyspace {
    fn scan(&self, reverse: bool) -> ReadResult<KvList> {
        let iter: Box<dyn Iterator<Item = _>> = if reverse {
            Box::new(self.iter().rev())
        } else {
            Box::new(self.iter())
        };

        iter.map(|guard| {
            let (k, v) = guard.into_inner().map_err(fmt_err)?;
            Ok((k.to_vec(), v.to_vec()))
        })
        .collect()
    }

    fn len(&self) -> ReadResult<usize> {
        fjall::Keyspace::len(self).map_err(fmt_err)
    }

    fn get(&self, key: &[u8]) -> ReadResult<Option<Vec<u8>>> {
        Ok(fjall::Keyspace::get(self, key)
            .map_err(fmt_err)?
            .map(|v| v.to_vec()))
    }
}

impl ReadDb for fjall3::Database {
    fn next_seqno(&self) -> u64 {
        self.seqno()
    }

    fn visible_seqno(&self) -> u64 {
        fjall3::Database::visible_seqno(self)
    }

    fn keyspace_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .list_keyspace_names()
            .iter()
            .map(|name| String::from(&**name))
            .collect();
        names.sort();
        names
    }

    fn keyspace(&self, name: &str) -> ReadResult<Box<dyn ReadKeyspace>> {
        let ks = fjall3::Database::keyspace(self, name, fjall3::KeyspaceCreateOptions::default)
            .map_err(fmt_err)?;
        Ok(Box::new(ks))
    }
}

impl ReadKeyspace for fjall3::Keyspace {
    fn scan(&self, reverse: bool) -> ReadResult<KvList> {
        let iter: Box<dyn Iterator<Item = _>> = if reverse {
            Box::new(self.iter().rev())
        } else {
            Box::new(self.iter())
        };

        iter.map(|guard| {
            let (k, v) = guard.into_inner().map_err(fmt_err)?;
            Ok((k.to_vec(), v.to_vec()))
        })
        .collect()
    }

    fn len(&self) -> ReadResult<usize> {
        fjall3::Keyspace::len(self).map_err(fmt_err)
    }

    fn get(&self, key: &[u8]) -> ReadResult<Option<Vec<u8>>> {
        Ok(fjall3::Keyspace::get(self, key)
            .map_err(fmt_err)?
            .map(|v| v.to_vec()))
    }
}

fn compare_kv_lists(label: &str, name: &str, a: &KvList, b: &KvList) -> TestResult {
    if a == b {
        return Ok(());
    }

    let first_diff = a.iter().zip(b.iter()).position(|(x, y)| x != y);

    let describe = |list: &KvList, idx: usize| {
        list.get(idx).map_or("<none>".to_string(), |(k, v)| {
            format!("key={:?} value_len={}", String::from_utf8_lossy(k), v.len())
        })
    };

    let idx = first_diff.unwrap_or(a.len().min(b.len()));

    // NOTE: Tells which side iterates in the wrong order (if any)
    let is_ordered = |list: &KvList| {
        list.windows(2).all(|w| {
            if label.starts_with("reverse") {
                w[0].0 > w[1].0
            } else {
                w[0].0 < w[1].0
            }
        })
    };

    Err(format!(
        "keyspace {name:?}: {label} mismatch (expected {} items, ordered: {}; actual {} items, ordered: {}); first difference at #{idx}: expected {} vs actual {}",
        a.len(),
        is_ordered(a),
        b.len(),
        is_ordered(b),
        describe(a, idx),
        describe(b, idx),
    ))
}

/// Checks that both databases contain exactly the same keyspaces and items,
/// using scans in both directions, `len` and point reads
pub fn compare_contents(expected: &dyn ReadDb, actual: &dyn ReadDb) -> TestResult {
    let names = expected.keyspace_names();
    let actual_names = actual.keyspace_names();

    if names != actual_names {
        return Err(format!(
            "keyspace names mismatch: expected {names:?} vs actual {actual_names:?}"
        ));
    }

    for name in &names {
        let a = expected.keyspace(name)?;
        let b = actual.keyspace(name)?;

        compare_kv_lists("forward scan", name, &a.scan(false)?, &b.scan(false)?)?;
        compare_kv_lists("reverse scan", name, &a.scan(true)?, &b.scan(true)?)?;

        let (len_a, len_b) = (a.len()?, b.len()?);
        if len_a != len_b {
            return Err(format!(
                "keyspace {name:?}: len mismatch: expected {len_a} vs actual {len_b}"
            ));
        }

        // NOTE: Scans merge by seqno, so they don't notice a wrong run order;
        // point reads take the first hit, so they do
        for key in all_keys() {
            let (value_a, value_b) = (a.get(&key)?, b.get(&key)?);

            if value_a != value_b {
                let describe = |v: Option<&[u8]>| {
                    v.map_or("<none>".to_string(), |v| format!("value_len={}", v.len()))
                };

                return Err(format!(
                    "keyspace {name:?}: get({:?}) mismatch: expected {} vs actual {}",
                    String::from_utf8_lossy(&key),
                    describe(value_a.as_deref()),
                    describe(value_b.as_deref()),
                ));
            }
        }
    }

    Ok(())
}

/// Checks that a recovered database matches the original exactly: seqnos and contents
pub fn compare(original: &dyn ReadDb, recovered: &dyn ReadDb) -> TestResult {
    if original.next_seqno() != recovered.next_seqno() {
        return Err(format!(
            "next_seqno mismatch: original {} vs recovered {}",
            original.next_seqno(),
            recovered.next_seqno(),
        ));
    }

    if original.visible_seqno() != recovered.visible_seqno() {
        return Err(format!(
            "visible_seqno mismatch: original {} vs recovered {}",
            original.visible_seqno(),
            recovered.visible_seqno(),
        ));
    }

    compare_contents(original, recovered)
}
