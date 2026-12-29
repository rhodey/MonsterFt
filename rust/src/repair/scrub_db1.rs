//! Local, non-consensus background DB1 scrubber (cycle-coupled to DB2 scrub settings,
//! zero new config options). Uses a dedicated read-only SQLite connection that evicts
//! clean PCache pages via `PRAGMA shrink_memory` before each short read snapshot
//! (and drops clean OS page-cache pages via Linux `posix_fadvise(POSIX_FADV_DONTNEED)`
//! at the start of each cycle) so reads check backing storage instead of stale cache.
use crate::{
    error::{Code, Error, Result},
    log::{
        Election, ZERO_HASH, compute_election_hash, row_error, stored_row, validate_election,
        verify_log_row,
    },
    protocol::Seed,
    storage,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Db1ScrubStep {
    pub done: bool,
    pub checked_rows: usize,
    pub cycle_complete: bool,
}

struct RollbackGuard<'a>(&'a Connection);
impl Drop for RollbackGuard<'_> {
    fn drop(&mut self) {
        if !self.0.is_autocommit() {
            let _ = self.0.execute_batch("ROLLBACK");
        }
    }
}

pub struct Db1Scrubber {
    db1_path: PathBuf,
    expected_generation: Option<Seed>,
    db: Option<Connection>,
    fds: storage::ScrubFds,
    cursor_seq: Option<i64>,
    expected_hash: Option<[u8; 16]>,
    pub cycle_checked_rows: u64,
    pub completed_cycles: u64,
    pub closed: bool,
}

impl Db1Scrubber {
    pub fn new(db1_path: impl Into<PathBuf>, expected_generation: Option<Seed>) -> Self {
        Self {
            db1_path: db1_path.into(),
            expected_generation,
            db: None,
            fds: storage::ScrubFds::new(),
            cursor_seq: None,
            expected_hash: None,
            cycle_checked_rows: 0,
            completed_cycles: 0,
            closed: false,
        }
    }

    fn open(&mut self) -> Result<()> {
        if self.closed {
            return Err(Error::new(Code::NodeNotOpen, "DB1 scrubber is closed"));
        }
        if self.db.is_some() {
            return Ok(());
        }
        let db = Connection::open_with_flags(
            &self.db1_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        if let Err(err) = (|| -> Result<()> {
            storage::enable_defensive(&db)?;
            db.busy_timeout(std::time::Duration::ZERO)?;
            Ok(())
        })() {
            let _ = db.close();
            return Err(err);
        }
        self.db = Some(db);
        self.fds.refresh(&self.db1_path);
        Ok(())
    }

    fn verify_election(db: &Connection) -> Result<()> {
        let mut stmt =
            db.prepare_cached("SELECT id,current_term,voted_for,row_hash FROM raft_election")?;
        let mut rows = stmt.query([])?;
        let row = rows.next()?.ok_or_else(|| {
            Error::new(
                Code::LogCorrupt,
                "DB1 scrub found missing or non-singleton raft_election row",
            )
        })?;
        let (id, election, row_hash_bytes) = (|| -> rusqlite::Result<_> {
            Ok((
                row.get::<_, i64>(0)?,
                Election {
                    term: row.get(1)?,
                    voted_for: row.get(2)?,
                },
                row.get::<_, Vec<u8>>(3)?,
            ))
        })()
        .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 scrub election"))?;
        if id != 1 || rows.next()?.is_some() {
            return Err(Error::new(
                Code::LogCorrupt,
                "DB1 scrub found missing or non-singleton raft_election row",
            ));
        }
        validate_election(&election, Code::LogCorrupt)?;
        let stored_hash: [u8; 16] = row_hash_bytes.try_into().map_err(|_| {
            Error::new(Code::LogCorrupt, "DB1 scrub raft_election row_hash illegal")
        })?;
        if compute_election_hash(election.term, election.voted_for.as_deref()) != stored_hash {
            return Err(Error::new(
                Code::LogCorrupt,
                "DB1 scrub found raft_election row_hash mismatch",
            ));
        }
        Ok(())
    }

    fn verify_uncommitted_tail(
        db: &Connection,
        applied_seq: i64,
        anchor_hash: &[u8; 16],
    ) -> Result<()> {
        let mut stmt = db.prepare_cached(
            "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq>? ORDER BY seq ASC",
        )?;
        let rows = stmt
            .query_map([applied_seq], stored_row)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 scrub uncommitted tail"))?;
        let mut exp_seq = applied_seq + 1;
        let mut exp_prev = *anchor_hash;
        for row in rows {
            verify_log_row(&row, None)?;
            if row.seq != exp_seq || row.prev_hash != exp_prev {
                return Err(Error::new(
                    Code::LogCorrupt,
                    format!("DB1 scrub found broken uncommitted tail at seq {}", row.seq),
                ));
            }
            exp_seq = row.seq + 1;
            exp_prev = row.entry_hash;
        }
        Ok(())
    }

    pub fn step(&mut self, max_rows: usize, max_bytes: usize) -> Result<Db1ScrubStep> {
        self.open()?;
        if self.cursor_seq.is_none() {
            self.fds.evict_all(&self.db1_path);
        }
        let db = self.db.as_ref().expect("opened above");
        db.execute_batch("PRAGMA shrink_memory;")?;
        db.execute_batch("BEGIN")?;
        let _guard = RollbackGuard(db);

        if let Some(expected_gen) = &self.expected_generation {
            storage::check_generation(db, "monsterft_meta", expected_gen)?;
        }

        if self.cursor_seq.is_none() {
            Self::verify_election(db)?;
            let meta = storage::read_meta(db)?;
            if meta.applied_seq < 0 {
                Self::verify_uncommitted_tail(db, -1, &ZERO_HASH)?;
                self.completed_cycles = self.completed_cycles.saturating_add(1);
                return Ok(Db1ScrubStep {
                    done: true,
                    checked_rows: 0,
                    cycle_complete: true,
                });
            }
            let start_begin: Option<i64> = db
                .prepare_cached("SELECT seq FROM raft_log ORDER BY seq ASC LIMIT 1")?
                .query_row([], |r| r.get(0))
                .optional()
                .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 scrub begin"))?;
            let Some(start_begin) = start_begin else {
                return Err(Error::new(
                    Code::LogCorrupt,
                    "DB1 scrub found empty raft_log despite applied state",
                ));
            };
            if meta.applied_seq >= start_begin {
                let applied_row = db
                    .prepare_cached(
                        "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq=?",
                    )?
                    .query_row([meta.applied_seq], stored_row)
                    .optional()
                    .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 scrub applied row"))?
                    .ok_or_else(|| {
                        Error::new(
                            Code::MonsterCorrupt,
                            "DB1 scrub missing raft_log row for applied_seq",
                        )
                    })?;
                verify_log_row(&applied_row, Some(meta.applied_seq))?;
                if applied_row.entry_hash != meta.applied_entry_hash.expect("validated hash") {
                    return Err(Error::new(
                        Code::MonsterCorrupt,
                        "DB1 scrub applied_entry_hash mismatch with raft_log",
                    ));
                }
            }
            if let Some(pending_seq) = meta.pending_cmd_seq {
                if pending_seq < start_begin {
                    return Err(Error::new(
                        Code::MonsterCorrupt,
                        "DB1 scrub pending_cmd_seq precedes log begin",
                    ));
                }
                let pending_row = db
                    .prepare_cached(
                        "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq=?",
                    )?
                    .query_row([pending_seq], stored_row)
                    .optional()
                    .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 scrub pending row"))?
                    .ok_or_else(|| {
                        Error::new(
                            Code::MonsterCorrupt,
                            "DB1 scrub missing raft_log row for pending_cmd_seq",
                        )
                    })?;
                verify_log_row(&pending_row, Some(pending_seq))?;
            }
            let anchor_hash = meta.applied_entry_hash.expect("validated hash");
            Self::verify_uncommitted_tail(db, meta.applied_seq, &anchor_hash)?;
            self.cursor_seq = Some(meta.applied_seq);
            self.expected_hash = Some(anchor_hash);
            self.cycle_checked_rows = 0;
        }

        let log_begin: Option<i64> = db
            .prepare_cached("SELECT seq FROM raft_log ORDER BY seq ASC LIMIT 1")?
            .query_row([], |r| r.get(0))
            .optional()
            .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 scrub begin"))?;
        let Some(log_begin) = log_begin else {
            return Err(Error::new(
                Code::LogCorrupt,
                "DB1 scrub found empty raft_log despite applied state",
            ));
        };
        let cursor_seq = self.cursor_seq.expect("initialized above");
        if cursor_seq < log_begin {
            self.cursor_seq = None;
            self.expected_hash = None;
            self.completed_cycles = self.completed_cycles.saturating_add(1);
            return Ok(Db1ScrubStep {
                done: true,
                checked_rows: 0,
                cycle_complete: true,
            });
        }

        let limit = max_rows.max(1).min(i64::MAX as usize) as i64;
        let rows = db
            .prepare_cached(
                "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq<=? ORDER BY seq DESC LIMIT ?",
            )?
            .query_map(params![cursor_seq, limit], stored_row)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 scrub log rows"))?;
        if rows.is_empty() {
            return Err(Error::new(
                Code::LogCorrupt,
                format!("DB1 scrub missing raft_log row at seq {cursor_seq}"),
            ));
        }

        let mut checked = 0usize;
        let mut bytes = 0usize;
        let mut exp_seq = cursor_seq;
        let mut exp_hash = self.expected_hash.expect("initialized above");
        for row in rows {
            verify_log_row(&row, Some(exp_seq)).map_err(|e| {
                Error::new(
                    Code::LogCorrupt,
                    format!("DB1 scrub found invalid log row at seq {}: {}", row.seq, e),
                )
            })?;
            if row.entry_hash != exp_hash {
                return Err(Error::new(
                    Code::LogCorrupt,
                    format!(
                        "DB1 scrub found broken raft_log hash chain at seq {}",
                        row.seq
                    ),
                ));
            }
            checked += 1;
            self.cycle_checked_rows = self.cycle_checked_rows.saturating_add(1);
            exp_seq = row.seq - 1;
            exp_hash = row.prev_hash;
            bytes = bytes.saturating_add(row.entry.len().saturating_add(128));
            if checked >= 1 && bytes >= max_bytes {
                break;
            }
        }

        if exp_seq < 0 || exp_seq < log_begin {
            self.cursor_seq = None;
            self.expected_hash = None;
            self.completed_cycles = self.completed_cycles.saturating_add(1);
            Ok(Db1ScrubStep {
                done: true,
                checked_rows: checked,
                cycle_complete: true,
            })
        } else {
            self.cursor_seq = Some(exp_seq);
            self.expected_hash = Some(exp_hash);
            Ok(Db1ScrubStep {
                done: false,
                checked_rows: checked,
                cycle_complete: false,
            })
        }
    }

    pub fn db1_path(&self) -> &Path {
        &self.db1_path
    }

    pub fn close(&mut self) {
        self.closed = true;
        self.fds.clear();
        if let Some(db) = self.db.take() {
            let _ = db.close();
        }
    }
}

impl Drop for Db1Scrubber {
    fn drop(&mut self) {
        self.close();
    }
}
