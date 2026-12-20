//! v4 harness
//!
//! Writes a database with random operations (possibly multiple keyspaces). Between the
//! operations, the database is randomly replaced by a recovered or restored copy of itself,
//! which must match it exactly, and the run continues on the copy
//! (see [`fjall_test_harness::v4_run`]).
//!
//! Every run ends with such a check, so each run checks at least once.

use fjall::Backup;
use fjall_test_harness::{
    r#gen::MAX_OPS,
    run,
    v4::{open_db, KeyStates, OpenKeyspaces},
    v4_run::{run_ops, Current},
    OpLog, TestResult,
};
use rand::{rngs::StdRng, RngExt, SeedableRng};

const NAME: &str = "v4";

fn test(seed: u64, log: &mut OpLog) -> TestResult {
    let inner = |log: &mut OpLog| -> Result<TestResult, fjall::Error> {
        let mut rng = StdRng::seed_from_u64(seed);

        let backup_dir = tempfile::tempdir()?;
        let mut engine = Backup::open(backup_dir.path())?;

        // NOTE: Every open picks the WAL compression, so a WAL can contain both
        let dir = tempfile::tempdir()?;
        let wal_compression = rng.random();
        log.push(&format!(
            "--- open (WAL compression: {wal_compression}) ---"
        ));
        let mut current = Current {
            db: open_db(dir.path(), wal_compression)?,
            open: OpenKeyspaces::new(),
            dir,
        };
        let mut states = KeyStates::new();

        let op_count = rng.random_range(1..=MAX_OPS);

        run_ops(
            &mut rng,
            log,
            &mut current,
            &mut states,
            &mut engine,
            op_count,
        )
    };

    match inner(log) {
        Ok(result) => result,
        Err(e) => Err(format!("fjall error: {e:?}")),
    }
}

fn main() {
    run(NAME, test);
}
