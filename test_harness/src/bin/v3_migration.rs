//! v3 -> v4 migration harness
//!
//! 1. Writes a v3 database with random operations, persists it, and copies the database folder
//!    (while the v3 database is still open, like after a crash).
//! 2. Opens the copy with v4, which migrates it; its contents must match the v3 database,
//!    and its seqnos must not go backwards.
//! 3. The migration is a one-off: from here on, the run is a v4 run on the migrated database
//!    (see [`fjall_test_harness::v4_run`]). It is recovered right away, then gets random v4
//!    operations, with random recovers and backups in between; each copy must match exactly.

use fjall::Backup;
use fjall_test_harness::{
    copy_dir_all,
    r#gen::MAX_OPS,
    read::{compare_contents, ReadDb},
    run, v3, v4,
    v4_run::{recover, run_ops, Current},
    OpLog, TestResult,
};
use rand::{rngs::StdRng, RngExt, SeedableRng};

const NAME: &str = "v3_migration";

fn v3_err(e: fjall3::Error) -> String {
    format!("fjall v3 error: {e:?}")
}

fn v4_err(e: fjall::Error) -> String {
    format!("fjall v4 error: {e:?}")
}

fn io_err(e: std::io::Error) -> String {
    format!("I/O error: {e:?}")
}

/// Checks the migrated database against the v3 database
fn check_migrated(v3_db: &dyn ReadDb, migrated: &dyn ReadDb) -> TestResult {
    // NOTE: We can't compare seqnos directly because v3 handles those a bit differently.

    compare_contents(v3_db, migrated).map_err(|e| format!("after migration: {e}"))
}

/// Checks that every v3 item is visible in the migrated database, and that new writes get
/// higher seqnos than every v3 item.
///
/// NOTE: The migrated seqno may be lower than the live v3 seqno: v3 takes a seqno for every
/// new version (flush, compaction), without persisting it, so not even v3 recovers those.
fn check_migrated_seqnos(v3_db: &fjall3::Database, migrated: &fjall::Database) -> TestResult {
    use fjall3::AbstractTree as _;

    let mut highest_v3_seqno = None;

    for name in v3_db.list_keyspace_names() {
        let handle = v3_db
            .keyspace(&name, fjall3::KeyspaceCreateOptions::default)
            .map_err(v3_err)?;
        highest_v3_seqno = highest_v3_seqno.max(handle.tree.get_highest_seqno());
    }

    let Some(highest_v3_seqno) = highest_v3_seqno else {
        return Ok(());
    };

    // NOTE: Items with seqno < visible seqno are readable
    if migrated.visible_seqno() <= highest_v3_seqno {
        return Err(format!(
            "migrated visible_seqno {} does not cover the highest v3 item seqno {highest_v3_seqno}",
            migrated.visible_seqno(),
        ));
    }

    if migrated.next_seqno() <= highest_v3_seqno {
        return Err(format!(
            "migrated next_seqno {} is not above the highest v3 item seqno {highest_v3_seqno}",
            migrated.next_seqno(),
        ));
    }

    Ok(())
}

fn test(seed: u64, log: &mut OpLog) -> TestResult {
    let mut rng = StdRng::seed_from_u64(seed);

    let v3_dir = tempfile::tempdir().map_err(io_err)?;
    let migrated_dir = tempfile::tempdir().map_err(io_err)?;

    // 1. Write the v3 database
    let journal_compression = rng.random();
    log.push(&format!(
        "--- open v3 (journal compression: {journal_compression}) ---"
    ));
    let v3_db = v3::open_db(v3_dir.path(), journal_compression).map_err(v3_err)?;

    {
        let mut open = v3::OpenKeyspaces::new();
        let mut has_write = false;

        let op_count = rng.random_range(1..=MAX_OPS);
        let mut idx = 0;

        // NOTE: Keep going until there was at least one write, otherwise only metadata
        // (e.g. opening a keyspace) used seqnos, which not even v3 recovers
        while idx < op_count || !has_write {
            let op = v3::random_op(&mut rng, &open);
            has_write |= op.is_write();
            log.push(&op);
            v3::apply(&v3_db, &mut open, op).map_err(v3_err)?;
            idx += 1;
        }

        let op = v3::Op::Persist(fjall3::PersistMode::SyncAll);
        log.push(&op);
        v3::apply(&v3_db, &mut open, op).map_err(v3_err)?;
    }

    // Copy while the v3 database is still open, like after a crash
    copy_dir_all(v3_dir.path(), migrated_dir.path()).map_err(io_err)?;

    // NOTE: Second copy, to tell migration bugs apart from v3 recovery bugs (see below)
    let v3_recovered_dir = tempfile::tempdir().map_err(io_err)?;
    copy_dir_all(v3_dir.path(), v3_recovered_dir.path()).map_err(io_err)?;

    // 2. Migrate
    log.push(&"--- migrate to v4 ---");
    let wal_compression = rng.random();
    log.push(&format!("--- WAL compression: {wal_compression} ---"));
    let migrated = v4::open_db(migrated_dir.path(), wal_compression).map_err(v4_err)?;

    if let Err(e) =
        check_migrated(&v3_db, &migrated).and_then(|()| check_migrated_seqnos(&v3_db, &migrated))
    {
        // NOTE: If v3 itself recovers differently, the migration only inherits a v3 recovery bug
        let v3_recovered =
            v3::open_db(v3_recovered_dir.path(), journal_compression).map_err(v3_err)?;

        let v3_reopen = match compare_contents(&v3_db, &v3_recovered) {
            Ok(()) => "v3 reopen matches live v3".to_string(),
            Err(e) => format!("v3 reopen differs too: {e}"),
        };

        // NOTE: Set `HARNESS_TRACE=<keyspace>:<key>` to print every version of that key
        if let Some((ks, key)) = std::env::var("HARNESS_TRACE")
            .ok()
            .as_deref()
            .and_then(|s| s.split_once(':'))
        {
            use fjall::AbstractTree as _;
            use fjall3::AbstractTree as _;

            fjall_test_harness::init_stderr_logger();

            for (label, db) in [("live v3", &v3_db), ("v3 reopen", &v3_recovered)] {
                eprintln!("=== {label}: {ks}/{key} ===");
                let handle = db
                    .keyspace(ks, fjall3::KeyspaceCreateOptions::default)
                    .map_err(v3_err)?;
                // NOTE: v3's `print_trace` misses table entries,
                // unless the key is the first key of its table
                handle
                    .tree
                    .print_trace(key.as_bytes())
                    .map_err(|e| format!("{e:?}"))?;

                eprintln!(
                    "  tables: {}, sealed memtables: {}, active memtable len: {}, highest persisted seqno: {:?}",
                    handle.table_count(),
                    handle.tree.sealed_memtable_count(),
                    handle.tree.active_memtable().len(),
                    handle.tree.get_highest_persisted_seqno(),
                );

                eprintln!(
                    "  latest entry: {:?}",
                    handle
                        .tree
                        .get_internal_entry(key.as_bytes(), u64::MAX)
                        .map_err(|e| format!("{e:?}"))?,
                );
            }

            eprintln!("=== migrated: {ks}/{key} ===");
            let handle = migrated
                .keyspace(ks, fjall::KeyspaceCreateOptions::default)
                .map_err(v4_err)?;
            handle
                .tree
                .print_trace(key.as_bytes())
                .map_err(|e| format!("{e:?}"))?;
        }

        return Err(format!("{e} [{v3_reopen}]"));
    }

    // 3. From here on it is a v4 run on the migrated database (recovers, backups and all),
    // e.g. compacting or clearing migrated tables
    let run_v4 = |log: &mut OpLog| -> Result<TestResult, fjall::Error> {
        let mut current = Current {
            open: v4::open_existing_keyspaces(&migrated)?,
            db: migrated,
            dir: migrated_dir,
        };

        // NOTE: Recover right away, so every run checks the untouched migrated database
        let result = recover(&mut rng, log, &mut current)?;
        if result.is_err() {
            return Ok(result.map_err(|e| format!("right after migration: {e}")));
        }

        let backup_dir = tempfile::tempdir()?;
        let mut engine = Backup::open(backup_dir.path())?;

        // NOTE: The migrated keys have unknown histories, so no weak removes on them
        let mut states = v4::KeyStates::unknown();

        let op_count = rng.random_range(0..=MAX_OPS);

        Ok(run_ops(
            &mut rng,
            log,
            &mut current,
            &mut states,
            &mut engine,
            op_count,
        )?
        .map_err(|e| format!("after v4 ops on the migrated database: {e}")))
    };

    run_v4(log).unwrap_or_else(|e| Err(v4_err(e)))
}

fn main() {
    run(NAME, test);
}
