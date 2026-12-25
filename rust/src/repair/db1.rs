//! Pinned read-only logical snapshot of DB1's hash-chained raft_log at repair_begin.
//! Live DB1 pruning continues normally; this snapshot serves verified descending
//! raft_log slices backwards from boundary.seq until repair_release / timeout.
use super::types::{AttemptKey, Db1LogEntry, Db1LogSlice, RepairSession};
use crate::{
    error::{Code, Error, Result},
    log::{row_error, stored_row, valid_nonnegative, verify_log_row},
    storage::{self, Digest},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use std::{
    cell::RefCell,
    collections::BTreeSet,
    path::{Path, PathBuf},
    rc::Rc,
};

struct State {
    key: AttemptKey,
    session: RepairSession,
    db: Connection,
    begin: i64,
}

struct Inner {
    path: PathBuf,
    active: Option<State>,
    retired: BTreeSet<AttemptKey>,
}

#[derive(Clone)]
pub struct RepairDb1 {
    inner: Rc<RefCell<Inner>>,
}

impl RepairDb1 {
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            inner: Rc::new(RefCell::new(Inner {
                path: path.as_ref().to_owned(),
                active: None,
                retired: BTreeSet::new(),
            })),
        }
    }

    pub fn pin(&self, session: RepairSession, expected_generation: &Digest) -> Result<()> {
        let key = session.key();
        if self.inner.borrow().retired.contains(&key) {
            return Ok(());
        }
        self.close()?;
        let (seq, hash) = match (session.seq, session.hash) {
            (Some(seq), Some(hash)) => (seq, hash),
            _ => {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "DB1 snapshot session is missing boundary coordinates",
                ));
            }
        };
        let path = self.inner.borrow().path.clone();
        let db = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let result = (|| {
            storage::enable_defensive(&db)?;
            db.busy_timeout(std::time::Duration::ZERO)?;
            db.execute_batch("BEGIN")?;
            storage::check_generation(&db, "monsterft_meta", expected_generation)?;
            let head = db
                .prepare_cached(
                    "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq=?",
                )?
                .query_row([seq], stored_row)
                .optional()
                .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 snapshot boundary"))?;
            let Some(head) = head else {
                return Err(Error::new(
                    Code::LogCorrupt,
                    "DB1 snapshot missing repair boundary row",
                ));
            };
            verify_log_row(&head, Some(seq))?;
            if head.entry_hash != hash {
                return Err(Error::new(
                    Code::LogCorrupt,
                    "DB1 snapshot boundary entry_hash mismatch",
                ));
            }
            let begin: Option<i64> = db
                .query_row(
                    "SELECT seq FROM raft_log ORDER BY seq ASC LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 snapshot begin"))?;
            if let Some(begin) = begin {
                valid_nonnegative(begin, "DB1 snapshot begin", Code::LogCorrupt)?;
            }
            Ok(begin.unwrap_or(-1))
        })();
        match result {
            Ok(begin) => {
                self.inner.borrow_mut().active = Some(State {
                    key,
                    session,
                    db,
                    begin,
                });
                Ok(())
            }
            Err(error) => {
                let _ = db.close();
                Err(error)
            }
        }
    }

    pub fn read_log(
        &self,
        session: &RepairSession,
        to_seq: i64,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Db1LogSlice> {
        let inner = self.inner.borrow();
        let Some(state) = inner.active.as_ref() else {
            return Err(Error::new(
                Code::RepairFailed,
                "DB1 repair snapshot is unavailable",
            ));
        };
        if !state.session.same_session(session) {
            return Err(Error::new(
                Code::RepairFailed,
                "DB1 repair snapshot is unavailable",
            ));
        }
        let boundary_seq = state.session.seq.expect("validated session seq");
        if to_seq < 0 || to_seq > boundary_seq || max_entries == 0 || max_bytes == 0 {
            return Err(Error::new(
                Code::RpcIllegal,
                "DB1 logical read range is illegal",
            ));
        }
        if state.begin < 0 || to_seq < state.begin {
            return Ok(Db1LogSlice {
                entries: Vec::new(),
                done: true,
            });
        }
        let limit = i64::try_from(max_entries)
            .map_err(|_| Error::new(Code::RpcIllegal, "DB1 logical read max_entries overflow"))?;
        let mut stmt = state.db.prepare_cached(
            "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq<=? ORDER BY seq DESC LIMIT ?",
        )?;
        let rows = stmt
            .query_map(params![to_seq, limit], stored_row)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| row_error(e, Code::LogCorrupt, "DB1 donor snapshot row"))?;
        if rows.is_empty() {
            return Err(Error::new(
                Code::LogCorrupt,
                format!("DB1 donor snapshot missing retained row at seq {to_seq}"),
            ));
        }
        let mut entries = Vec::with_capacity(rows.len());
        let mut bytes = 0usize;
        for (i, row) in rows.into_iter().enumerate() {
            let expected_seq = to_seq - i as i64;
            verify_log_row(&row, Some(expected_seq))?;
            let row_bytes = row.entry.len().saturating_add(128);
            if !entries.is_empty() && bytes.saturating_add(row_bytes) > max_bytes {
                break;
            }
            entries.push(Db1LogEntry {
                seq: row.seq,
                term: row.term,
                prev_hash: row.prev_hash,
                entry: row.entry,
                entry_hash: row.entry_hash,
            });
            bytes = bytes.saturating_add(row_bytes);
        }
        let done = entries.last().is_none_or(|last| last.seq <= state.begin);
        Ok(Db1LogSlice { entries, done })
    }

    pub fn release(&self, session: &RepairSession) -> Result<()> {
        let key = session.key();
        let matching = {
            let mut inner = self.inner.borrow_mut();
            inner.retired.insert(key.clone());
            inner.active.as_ref().is_some_and(|state| state.key == key)
        };
        if matching {
            self.close()?;
        }
        Ok(())
    }

    pub fn close(&self) -> Result<()> {
        let state = self.inner.borrow_mut().active.take();
        if let Some(state) = state {
            state.db.close().map_err(|(_, error)| Error::from(error))?;
        }
        Ok(())
    }
}
