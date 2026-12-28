//! Shared runner for the randomized test harnesses.
//!
//! Each harness is a binary in `src/bin/` that calls [`run`] with a test function.
//! The test function gets a seed and an op log; it must record every operation
//! into the log *before* executing it, so the failing operation shows up in the crash file.
//!
//! Every test run is executed in a child process (the same binary), because a panic
//! inside a destructor during unwinding aborts the whole process. The child streams
//! its op log to a file, so the ops survive even an abort.

pub mod r#gen;
pub mod read;
pub mod v3;
pub mod v4;
pub mod v4_run;

use std::{
    fmt::Write as _,
    fs::File,
    io::Write as _,
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

/// The program terminates once more than this many test runs have failed (see `--max-failures`).
pub const MAX_FAILURES: usize = 10;

/// Prefix of the line a child prints to stderr when its test run fails.
const ERROR_MARKER: &str = "HARNESS_ERROR: ";

/// Number of trailing stderr lines of a failed child kept in the crash file.
const STDERR_TAIL_LINES: usize = 40;

/// Log of operations executed during a single test run.
#[derive(Default)]
pub struct OpLog {
    ops: Vec<String>,

    /// If set, every op is also written (and flushed) to this file
    sink: Option<File>,
}

impl OpLog {
    pub fn push(&mut self, op: &impl std::fmt::Debug) {
        let line = format!("{op:?}");

        if let Some(sink) = &mut self.sink {
            // NOTE: Flush every op, so the log survives an abort
            writeln!(sink, "{line}")
                .and_then(|()| sink.flush())
                .expect("should write op log");
        }

        self.ops.push(line);
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
}

/// Result of a single test run; `Err` contains a description of the failure.
pub type TestResult = Result<(), String>;

/// Runs test runs with random seeds, each in a child process.
///
/// Failed runs are written to `test_harness/crashes`.
#[derive(clap::Parser)]
struct Args {
    /// Number of test runs (default: run until stopped)
    #[arg(long, value_name = "N")]
    runs: Option<u64>,

    /// Stops starting new test runs after this many minutes (the current run still finishes)
    #[arg(long, value_name = "MINUTES")]
    timeout: Option<f64>,

    /// Terminates once more than this many test runs have failed
    #[arg(long, value_name = "N", default_value_t = MAX_FAILURES)]
    max_failures: usize,

    /// Runs a single seed in-process, e.g. to replay a crash (decimal or 0x hex)
    #[arg(long, value_parser = parse_seed, conflicts_with_all = ["runs", "timeout"])]
    seed: Option<u64>,

    /// Internal: a single test run, spawned by the parent
    #[arg(long, hide = true, value_parser = parse_seed, requires = "ops_file")]
    child: Option<u64>,

    /// Internal: the file the child streams its op log to
    #[arg(long, hide = true)]
    ops_file: Option<PathBuf>,
}

fn parse_seed(v: &str) -> Result<u64, std::num::ParseIntError> {
    match v.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => v.parse(),
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "<non-string panic payload>".to_string()
    }
}

fn run_once(
    test: &impl Fn(u64, &mut OpLog) -> TestResult,
    seed: u64,
    ops: &mut OpLog,
) -> TestResult {
    match catch_unwind(AssertUnwindSafe(|| test(seed, ops))) {
        Ok(result) => result,
        Err(payload) => Err(format!("panicked: {}", panic_message(&*payload))),
    }
}

/// Runs the harness.
///
/// Without arguments, test runs with random seeds are executed forever
/// (or until `--runs N` runs are done, or the `--timeout` in minutes is over).
/// Failed runs (errors, panics or aborts) are written to `test_harness/crashes/<name>-<ts>-<seed>`.
/// Terminates the program with exit code 1 once more than `--max-failures` runs have failed
/// (default: [`MAX_FAILURES`]).
pub fn run(name: &str, test: impl Fn(u64, &mut OpLog) -> TestResult) {
    use clap::Parser;

    let args = Args::parse();

    if let (Some(seed), Some(ops_file)) = (args.child, &args.ops_file) {
        let mut ops = OpLog {
            ops: Vec::new(),
            sink: Some(File::create(ops_file).expect("should create ops file")),
        };

        if let Err(e) = run_once(&test, seed, &mut ops) {
            // NOTE: Keep it on a single line, the parent looks for the marker
            eprintln!("{ERROR_MARKER}{}", e.replace('\n', " | "));
            std::process::exit(1);
        }

        std::process::exit(0);
    }

    if let Some(seed) = args.seed {
        let mut ops = OpLog::default();

        match run_once(&test, seed, &mut ops) {
            Ok(()) => eprintln!("[{name}] seed 0x{seed:016x} OK ({} ops)", ops.len()),
            Err(e) => {
                eprintln!(
                    "[{name}] seed 0x{seed:016x} FAILED after {} ops: {e}",
                    ops.len()
                );
                std::process::exit(1);
            }
        }

        return;
    }

    let timeout = args
        .timeout
        .map(|minutes| std::time::Duration::from_secs_f64(minutes * 60.0));

    run_parent(name, args.runs, timeout, args.max_failures);
}

struct Failure {
    error: String,
    stderr_tail: String,
    ops: Vec<String>,
}

fn run_child(seed: u64) -> std::io::Result<Option<Failure>> {
    let ops_file = tempfile::NamedTempFile::new()?;

    let output = Command::new(std::env::current_exe()?)
        .arg("--child")
        .arg(seed.to_string())
        .arg("--ops-file")
        .arg(ops_file.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()?;

    if output.status.success() {
        return Ok(None);
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    let lines: Vec<_> = stderr.lines().collect();

    // Each panic is printed as "thread '..' panicked at <location>:" followed by the message
    let panics: Vec<String> = lines
        .iter()
        .enumerate()
        .filter(|(_, line)| line.contains(" panicked at "))
        .map(|(idx, line)| {
            let location = line.split(" panicked at ").nth(1).unwrap_or_default();
            let message = lines.get(idx + 1).copied().unwrap_or_default();
            format!("{location} {message}")
        })
        .collect();

    let error = lines
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix(ERROR_MARKER))
        .map_or_else(
            || match panics.first() {
                Some(first) => format!("child process died ({}): {first}", output.status),
                None => format!("child process died: {}", output.status),
            },
            ToString::to_string,
        );

    let mut stderr_tail = String::new();

    if !panics.is_empty() {
        let _ = writeln!(stderr_tail, "panics:");
        for p in &panics {
            let _ = writeln!(stderr_tail, "  {p}");
        }
        let _ = writeln!(stderr_tail);
    }

    stderr_tail.push_str(&lines[lines.len().saturating_sub(STDERR_TAIL_LINES)..].join("\n"));

    let ops = std::fs::read_to_string(ops_file.path())?
        .lines()
        .map(ToString::to_string)
        .collect();

    Ok(Some(Failure {
        error,
        stderr_tail,
        ops,
    }))
}

fn crashes_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("crashes")
}

fn write_crash_file(name: &str, seed: u64, failure: &Failure) -> std::io::Result<PathBuf> {
    let dir = crashes_dir();
    std::fs::create_dir_all(&dir)?;

    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());

    let path = dir.join(format!("{name}-{ts}-{seed:016x}"));

    let mut content = String::new();
    let _ = writeln!(content, "harness: {name}");
    let _ = writeln!(content, "seed: 0x{seed:016x}");
    let _ = writeln!(
        content,
        "replay: cargo run --release --bin {name} -- --seed 0x{seed:016x}"
    );
    let _ = writeln!(content, "error: {}", failure.error);
    let _ = writeln!(content);
    let _ = writeln!(content, "stderr (last {STDERR_TAIL_LINES} lines):");
    let _ = writeln!(content, "{}", failure.stderr_tail);
    let _ = writeln!(content);
    let _ = writeln!(content, "ops ({}):", failure.ops.len());

    for (idx, op) in failure.ops.iter().enumerate() {
        let _ = writeln!(content, "{idx:>6}: {op}");
    }

    std::fs::write(&path, content)?;

    Ok(path)
}

fn run_parent(
    name: &str,
    runs: Option<u64>,
    timeout: Option<std::time::Duration>,
    max_failures: usize,
) {
    let mut run_count = 0u64;
    let mut failures = 0usize;

    let total_start = Instant::now();
    let mut start = total_start;

    loop {
        if runs.is_some_and(|n| run_count >= n) {
            // NOTE: Every 100th run already printed a summary
            if run_count % 100 != 0 {
                eprintln!(
                    "[{name}] {run_count} runs, {failures} failures, {:.1}s",
                    total_start.elapsed().as_secs_f64(),
                );
            }
            break;
        }

        if timeout.is_some_and(|timeout| total_start.elapsed() >= timeout) {
            eprintln!(
                "[{name}] timeout reached: {run_count} runs, {failures} failures, {:.1}s",
                total_start.elapsed().as_secs_f64(),
            );
            break;
        }

        let seed: u64 = rand::random();

        let failure = run_child(seed).unwrap_or_else(|e| {
            eprintln!("[{name}] could not run child process: {e}");
            std::process::exit(2);
        });

        run_count += 1;

        if let Some(failure) = failure {
            failures += 1;

            eprintln!(
                "[{name}] run #{run_count} (seed 0x{seed:016x}) FAILED: {}",
                failure.error,
            );

            match write_crash_file(name, seed, &failure) {
                Ok(path) => eprintln!("[{name}] wrote {}", path.display()),
                Err(e) => eprintln!("[{name}] could not write crash file: {e}"),
            }

            if failures > max_failures {
                eprintln!(
                    "[{name}] more than {max_failures} failures, terminating after {run_count} runs"
                );
                std::process::exit(1);
            }
        }

        if run_count % 100 == 0 {
            eprintln!(
                "[{name}] {run_count} runs, {failures} failures, {:.1}s",
                start.elapsed().as_secs_f64(),
            );
            start = Instant::now();
        }
    }

    if failures > 0 {
        std::process::exit(1);
    }
}

/// Prints `info` (and more severe) log messages to stderr, e.g. for `print_trace`.
struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            eprintln!("[{}] {}", record.level(), record.args());
        }
    }

    fn flush(&self) {}
}

/// Installs a logger that prints `info` messages to stderr (once per process).
pub fn init_stderr_logger() {
    static LOGGER: StderrLogger = StderrLogger;

    if log::set_logger(&LOGGER).is_ok() {
        log::set_max_level(log::LevelFilter::Info);
    }
}

/// Recursively copies a directory.
pub fn copy_dir_all(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;

    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());

        if entry.file_type()?.is_dir() {
            copy_dir_all(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }

    Ok(())
}
