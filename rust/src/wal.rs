//! Background passive WAL checkpointing for managed SQLite databases.
use crate::{
    error::{Code, Error, Result},
    protocol,
};
use rusqlite::Connection;
use std::{
    path::Path,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};
use tokio::sync::oneshot;

pub const DEFAULT_WAL_CHECKPOINT_MS: usize = 100;
pub const DEFAULT_WAL_JOURNAL_BYTES: usize = 67_108_864;
const RESET_THRESHOLD_FRAMES: i64 = 1_000;
const CONVERGE_DELTA_FRAMES: i64 = 1_000;
const MAX_CONVERGE_PASSES: usize = 8;

fn is_stopped(stop: &(Mutex<bool>, Condvar)) -> bool {
    *stop.0.lock().unwrap_or_else(|e| e.into_inner())
}

fn run_checkpoint(
    stmt: &mut rusqlite::Statement<'_>,
) -> std::result::Result<(i64, i64, i64), rusqlite::Error> {
    let mut rows = stmt.query([])?;
    match rows.next()? {
        Some(row) => Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        None => Ok((0, 0, 0)),
    }
}

pub fn wal_checkpoint_interval() -> Result<Duration> {
    let ms = protocol::env_positive_usize("FT_WAL_CHECKPOINT_MS", DEFAULT_WAL_CHECKPOINT_MS)?;
    Ok(Duration::from_millis(ms as u64))
}

pub fn wal_journal_bytes() -> Result<usize> {
    protocol::env_positive_usize("FT_WAL_JOURNAL_BYTES", DEFAULT_WAL_JOURNAL_BYTES)
}

pub fn configure_managed_wal(db: &Connection) -> Result<()> {
    let journal_bytes = wal_journal_bytes()?;
    db.execute_batch(&format!(
        "PRAGMA wal_autocheckpoint=0; PRAGMA journal_size_limit={journal_bytes};"
    ))?;
    Ok(())
}

fn format_worker_error(err: rusqlite::Error) -> Error {
    let mut error = Error::from(err);
    error.message = format!("WAL checkpointer {}", error.message);
    if error.is_corruption() {
        error.with_code(Code::RepairCorrupt)
    } else {
        error
    }
}

pub struct WalCheckpointer {
    stop: Arc<(Mutex<bool>, Condvar)>,
    reset_requested: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl WalCheckpointer {
    pub fn start(
        path: impl AsRef<Path>,
        interval: Option<Duration>,
    ) -> Result<(Self, oneshot::Receiver<Error>)> {
        let path = path.as_ref().to_owned();
        if path.as_os_str().is_empty() || path == Path::new(":memory:") {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "WAL checkpointer requires a database file",
            ));
        }
        let interval = match interval {
            Some(d) if !d.is_zero() => d,
            Some(_) => {
                return Err(Error::new(
                    Code::ArgumentIllegal,
                    "WAL checkpoint interval must be positive",
                ));
            }
            None => wal_checkpoint_interval()?,
        };
        let journal_bytes = wal_journal_bytes()?;
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let stop_bg = stop.clone();
        let reset_requested = Arc::new(AtomicBool::new(false));
        let reset_bg = reset_requested.clone();
        let (tx, rx) = oneshot::channel();
        let handle = thread::Builder::new()
            .name("ft-wal-ckpt".into())
            .spawn(move || {
                let run = || -> std::result::Result<(), rusqlite::Error> {
                    {
                        let guard = stop_bg.0.lock().unwrap_or_else(|e| e.into_inner());
                        if *guard {
                            return Ok(());
                        }
                    }
                    let db = Connection::open(&path)?;
                    db.execute_batch(&format!("PRAGMA journal_size_limit={journal_bytes};"))?;
                    let mut passive_stmt = db.prepare("PRAGMA wal_checkpoint(PASSIVE)")?;
                    loop {
                        {
                            let guard = stop_bg.0.lock().unwrap_or_else(|e| e.into_inner());
                            if *guard {
                                break;
                            }
                            let (guard, _) = stop_bg
                                .1
                                .wait_timeout(guard, interval)
                                .unwrap_or_else(|e| e.into_inner());
                            if *guard {
                                break;
                            }
                        }
                        let (busy, log, ckpt) = run_checkpoint(&mut passive_stmt)?;
                        if busy != 0 || ckpt < log {
                            reset_bg.store(false, Ordering::Release);
                        } else if log >= RESET_THRESHOLD_FRAMES {
                            let mut prev_log = log;
                            let mut converged = false;
                            for _ in 0..MAX_CONVERGE_PASSES {
                                if is_stopped(&stop_bg) {
                                    break;
                                }
                                let (b2, l2, c2) = run_checkpoint(&mut passive_stmt)?;
                                if b2 != 0 || c2 < l2 {
                                    reset_bg.store(false, Ordering::Release);
                                    break;
                                }
                                if l2 <= prev_log {
                                    break;
                                }
                                let delta = l2 - prev_log;
                                prev_log = l2;
                                if delta <= CONVERGE_DELTA_FRAMES {
                                    converged = true;
                                    break;
                                }
                            }
                            if converged && !is_stopped(&stop_bg) {
                                reset_bg.store(true, Ordering::Release);
                            }
                        }
                    }
                    drop(passive_stmt);
                    let _ = db.close();
                    Ok(())
                };
                if let Err(err) = run() {
                    let stopped = *stop_bg.0.lock().unwrap_or_else(|e| e.into_inner());
                    if !stopped {
                        let _ = tx.send(format_worker_error(err));
                    }
                }
            })
            .map_err(|err| {
                Error::new(
                    Code::SqliteError,
                    format!("WAL checkpointer thread spawn failed: {err}"),
                )
            })?;
        Ok((
            Self {
                stop,
                reset_requested,
                thread: Some(handle),
            },
            rx,
        ))
    }

    /// Finish a converged background PASSIVE pass on the sole writer connection
    /// so `nBackfill` reaches `mxFrame` and the next commit wraps `-wal` in-place.
    pub fn maybe_finish_reset(&self, db: &Connection) -> Result<()> {
        if !self.reset_requested.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let mut stmt = db.prepare_cached("PRAGMA wal_checkpoint(PASSIVE)")?;
        let _ = run_checkpoint(&mut stmt)?;
        Ok(())
    }

    pub fn close(&mut self) {
        {
            let mut stopped = self.stop.0.lock().unwrap_or_else(|e| e.into_inner());
            *stopped = true;
        }
        self.stop.1.notify_all();
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for WalCheckpointer {
    fn drop(&mut self) {
        self.close();
    }
}

pub(crate) fn unexpected_exit_error() -> Error {
    Error::new(Code::SqliteError, "WAL checkpointer exited unexpectedly")
}
