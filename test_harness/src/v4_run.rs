//! The v4 part of a run: random operations, with the database randomly replaced by a copy
//! of itself that must match it exactly (seqnos, keyspace names and all key-value pairs).
//! The run then continues on the copy:
//!
//! - **Recover:** persists, copies the database folder while the database is still open
//!   (like after a crash) and recovers the copy.
//! - **Backup:** creates a backup (randomly `BackupMode::Flush` or `BackupMode::KeepLogs`) in
//!   the run's backup folder, sometimes removes older backups, and restores the new backup into
//!   a new folder. Every database of a run is backed up into the same folder, so later backups
//!   share files with earlier ones.

use crate::{
    copy_dir_all,
    read::compare,
    v4::{apply, open_db, open_existing_keyspaces, random_op, KeyStates, Op, OpenKeyspaces},
    OpLog, TestResult,
};
use fjall::{Backup, BackupMode, Database, DurabilityLevel};
use rand::{rngs::StdRng, RngExt};
use tempfile::TempDir;

/// The database the run currently works on
pub struct Current {
    pub db: Database,
    pub open: OpenKeyspaces,

    /// Dropped after the database
    pub dir: TempDir,
}

/// Replaces the current database by a recovered copy of it.
pub fn recover(
    rng: &mut StdRng,
    log: &mut OpLog,
    current: &mut Current,
) -> Result<TestResult, fjall::Error> {
    let op = Op::Persist(DurabilityLevel::SyncAll);
    log.push(&op);
    apply(&current.db, &mut current.open, op)?;

    // Copy while the database is still open, like after a crash
    let dir = tempfile::tempdir()?;
    copy_dir_all(current.dir.path(), dir.path())?;

    let wal_compression = rng.random();
    log.push(&format!(
        "--- recover (WAL compression: {wal_compression}) ---"
    ));
    let db = open_db(dir.path(), wal_compression)?;

    if let Err(e) = compare(&current.db, &db) {
        dump_layouts(current, &db)?;
        return Ok(Err(format!("recovered vs original: {e}")));
    }

    let open = open_existing_keyspaces(&db)?;
    *current = Current { db, open, dir };

    Ok(Ok(()))
}

/// Replaces the current database by a restored backup of it.
pub fn backup(
    rng: &mut StdRng,
    log: &mut OpLog,
    current: &mut Current,
    engine: &mut Backup,
) -> Result<TestResult, fjall::Error> {
    let mode = if rng.random() {
        BackupMode::Flush
    } else {
        BackupMode::KeepLogs
    };
    log.push(&format!("--- backup (mode: {mode:?}) ---"));
    let id = engine.create_backup(&current.db, mode)?;

    // NOTE: Removing older backups must not remove files the new one still needs
    if engine.backups().len() > 1 {
        match rng.random_range(0..4) {
            0 => {
                let oldest = engine.backups()[0].id;
                log.push(&format!("--- remove backup #{oldest} ---"));
                engine.remove_backup(oldest)?;
            }
            1 => {
                log.push(&"--- prune old backups (keep 1) ---");
                engine.prune_old_backups(1)?;
            }
            _ => {}
        }
    }

    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let wal_compression = rng.random();
    log.push(&format!(
        "--- restore backup #{id} (WAL compression: {wal_compression}) ---"
    ));
    engine.restore_backup(id, path)?;
    let db = open_db(path, wal_compression)?;

    // NOTE: Compared after the backup, because `BackupMode::Flush` flushes the current database
    if let Err(e) = compare(&current.db, &db) {
        return Ok(Err(format!("restored backup #{id} vs original: {e}")));
    }

    let open = open_existing_keyspaces(&db)?;
    *current = Current { db, open, dir };

    Ok(Ok(()))
}

/// Set `HARNESS_DUMP=1` to print the version layout of both databases on failure.
fn dump_layouts(current: &Current, other: &Database) -> fjall::Result<()> {
    use fjall::AbstractTree;

    if std::env::var_os("HARNESS_DUMP").is_none() {
        return Ok(());
    }

    for (name, ks) in &current.open {
        let other_ks = other.keyspace(name, fjall::KeyspaceCreateOptions::default)?;

        eprintln!("=== {name} original ===\n{:?}", ks.tree.current_version());
        eprintln!("=== {name} copy ===\n{:?}", other_ks.tree.current_version());
    }

    Ok(())
}

/// Runs `op_count` random steps on the current database: mostly operations, sometimes
/// a recover or backup (see module docs).
///
/// Ends with a recover or backup, so every call checks at least once.
pub fn run_ops(
    rng: &mut StdRng,
    log: &mut OpLog,
    current: &mut Current,
    states: &mut KeyStates,
    engine: &mut Backup,
    op_count: usize,
) -> Result<TestResult, fjall::Error> {
    for _ in 0..op_count {
        let result = match rng.random_range(0..100) {
            0 => recover(rng, log, current)?,
            1 => backup(rng, log, current, engine)?,
            _ => {
                let op = random_op(rng, &current.open, states);
                log.push(&op);
                apply(&current.db, &mut current.open, op)?;
                Ok(())
            }
        };
        if result.is_err() {
            return Ok(result);
        }
    }

    if rng.random() {
        recover(rng, log, current)
    } else {
        backup(rng, log, current, engine)
    }
}
