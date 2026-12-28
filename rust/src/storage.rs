//! Local database ownership, startup logical reconciliation, and Apply checkpoints.

use crate::{
    error::{Code, Error, Result},
    generation::{create_generation, read_generation},
    log::{
        Election, LogRow, SqliteLog, compute_election_hash, hash_parts, row_error, stored_row,
        valid_nonnegative, validate_election, verify_log_row,
    },
    wire::{checksum, encode_payload},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, config::DbConfig, params};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub type Digest = [u8; 16];
pub const REPAIR_NONE: i64 = 0;
pub const REPAIR_OUTSIDE: i64 = 10019;
pub const REPAIR_NO_QUORUM: i64 = 10020;
pub const REPAIR_NO_REPL: i64 = 10021;
const TABLES: [&str; 3] = ["raft_log", "raft_election", "monsterft_meta"];
const META_DOMAIN: &[u8] = b"monsterft:meta:v1\0";
const VERIFY_BATCH: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProcRole {
    #[serde(rename = "procA")]
    A,
    #[serde(rename = "procB")]
    B,
}

impl ProcRole {
    pub const ALL: [Self; 2] = [Self::A, Self::B];
    pub fn index(self) -> usize {
        match self {
            Self::A => 0,
            Self::B => 1,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::A => "procA",
            Self::B => "procB",
        }
    }
}

#[derive(Clone, Debug)]
pub struct DatabasePaths {
    pub proc_a: PathBuf,
    pub proc_b: PathBuf,
    pub apply: PathBuf,
}

impl DatabasePaths {
    pub fn proc(&self, role: ProcRole) -> &Path {
        match role {
            ProcRole::A => &self.proc_a,
            ProcRole::B => &self.proc_b,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub seq: i64,
    #[serde(with = "optional_digest")]
    pub entry_hash: Option<Digest>,
    #[serde(with = "optional_digest")]
    pub local_digest: Option<Digest>,
}

impl Receipt {
    pub fn empty() -> Self {
        Self {
            seq: -1,
            entry_hash: None,
            local_digest: None,
        }
    }
    pub fn validate(&self) -> Result<()> {
        let valid = if self.seq == -1 {
            self.entry_hash.is_none() && self.local_digest.is_none()
        } else {
            self.seq >= 0 && self.entry_hash.is_some() && self.local_digest.is_some()
        };
        if !valid {
            return Err(corrupt("apply receipt is illegal"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meta {
    pub rev: i64,
    pub applied_seq: i64,
    #[serde(with = "optional_digest")]
    pub applied_entry_hash: Option<Digest>,
    pub receipt_seq: i64,
    #[serde(with = "optional_digest")]
    pub receipt_entry_hash: Option<Digest>,
    pub repair_state: i64,
    pub pending_cmd_seq: Option<i64>,
    #[serde(with = "optional_digest")]
    pub pending_local_digest: Option<Digest>,
    #[serde(with = "optional_digest")]
    pub applied_local_digest: Option<Digest>,
    pub scrub_next_page: i64,
    pub scrub_cycle_end: i64,
    pub scrub_page_count: i64,
}

impl Meta {
    pub fn validate(&self) -> Result<()> {
        let valid = if self.applied_seq == -1 {
            self.applied_entry_hash.is_none()
                && self.receipt_seq == -1
                && self.receipt_entry_hash.is_none()
                && self.applied_local_digest.is_none()
                && [REPAIR_NONE, REPAIR_NO_REPL].contains(&self.repair_state)
        } else {
            self.applied_seq >= 0
                && self.applied_entry_hash.is_some()
                && self.receipt_seq >= 0
                && self.receipt_entry_hash.is_some()
                && self.applied_local_digest.is_some()
                && [
                    REPAIR_NONE,
                    REPAIR_NO_QUORUM,
                    REPAIR_OUTSIDE,
                    REPAIR_NO_REPL,
                ]
                .contains(&self.repair_state)
        };
        if !valid
            || self.rev < 0
            || !(1..=0xffff_fffe).contains(&self.scrub_next_page)
            || !(0..=0xffff_fffe).contains(&self.scrub_cycle_end)
            || !(0..=0xffff_fffe).contains(&self.scrub_page_count)
        {
            return Err(corrupt("DB1 meta is illegal"));
        }
        if self.applied_seq >= 0 && self.receipt_seq > self.applied_seq {
            return Err(corrupt("receipt sequence exceeds applied sequence"));
        }
        if self.pending_cmd_seq.is_some() != self.pending_local_digest.is_some() {
            return Err(corrupt("pending command metadata is incomplete"));
        }
        if self
            .pending_cmd_seq
            .is_some_and(|seq| seq < 0 || seq > self.applied_seq || self.receipt_seq > seq)
        {
            return Err(corrupt("pending command sequence is corrupt"));
        }
        if (self.scrub_cycle_end == 0 && self.scrub_next_page != 1)
            || (self.scrub_cycle_end > 0 && self.scrub_next_page > self.scrub_cycle_end)
        {
            return Err(corrupt("scrub progress is corrupt"));
        }
        Ok(())
    }
}

/// Full `monsterft_meta` row including local `generation` (used for `row_hash` computation).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetaRow {
    pub generation: Digest,
    pub rev: i64,
    pub applied_seq: i64,
    pub applied_entry_hash: Option<Digest>,
    pub receipt_seq: i64,
    pub receipt_entry_hash: Option<Digest>,
    pub repair_state: i64,
    pub pending_cmd_seq: Option<i64>,
    pub pending_local_digest: Option<Digest>,
    pub applied_local_digest: Option<Digest>,
    pub scrub_next_page: i64,
    pub scrub_cycle_end: i64,
    pub scrub_page_count: i64,
}

impl MetaRow {
    pub fn into_meta(self) -> Meta {
        Meta {
            rev: self.rev,
            applied_seq: self.applied_seq,
            applied_entry_hash: self.applied_entry_hash,
            receipt_seq: self.receipt_seq,
            receipt_entry_hash: self.receipt_entry_hash,
            repair_state: self.repair_state,
            pending_cmd_seq: self.pending_cmd_seq,
            pending_local_digest: self.pending_local_digest,
            applied_local_digest: self.applied_local_digest,
            scrub_next_page: self.scrub_next_page,
            scrub_cycle_end: self.scrub_cycle_end,
            scrub_page_count: self.scrub_page_count,
        }
    }

    pub fn from_meta(generation: Digest, meta: &Meta) -> Self {
        Self {
            generation,
            rev: meta.rev,
            applied_seq: meta.applied_seq,
            applied_entry_hash: meta.applied_entry_hash,
            receipt_seq: meta.receipt_seq,
            receipt_entry_hash: meta.receipt_entry_hash,
            repair_state: meta.repair_state,
            pending_cmd_seq: meta.pending_cmd_seq,
            pending_local_digest: meta.pending_local_digest,
            applied_local_digest: meta.applied_local_digest,
            scrub_next_page: meta.scrub_next_page,
            scrub_cycle_end: meta.scrub_cycle_end,
            scrub_page_count: meta.scrub_page_count,
        }
    }
}

pub fn compute_meta_hash(row: &MetaRow) -> Digest {
    let payload = encode_payload(&rmpv::Value::Array(vec![
        rmpv::Value::Binary(row.generation.to_vec()),
        row.rev.into(),
        row.applied_seq.into(),
        binary(row.applied_entry_hash),
        row.receipt_seq.into(),
        binary(row.receipt_entry_hash),
        row.repair_state.into(),
        row.pending_cmd_seq.map_or(rmpv::Value::Nil, Into::into),
        binary(row.pending_local_digest),
        binary(row.applied_local_digest),
        row.scrub_next_page.into(),
        row.scrub_cycle_end.into(),
        row.scrub_page_count.into(),
    ]))
    .expect("meta row hash payload encoding cannot fail");
    hash_parts(META_DOMAIN, &payload)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct State {
    pub election: Election,
    pub meta: Meta,
    pub head: Option<LogRow>,
    pub begin: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capture {
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub state: Digest,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub receipt: Digest,
    pub donor: ProcRole,
}

struct Captured {
    receipt: Receipt,
}

struct DonorSnapshot {
    db: Connection,
    digest: Digest,
}

pub struct ProtocolStore {
    pub role: ProcRole,
    pub paths: DatabasePaths,
    pub log: SqliteLog,
    pub dirty: bool,
    generation: Option<Digest>,
    captured: Option<Captured>,
    donor_snapshot: Option<DonorSnapshot>,
    adopted: bool,
}

fn corrupt(message: impl Into<String>) -> Error {
    Error::new(Code::MonsterCorrupt, message)
}

pub fn validate_generation(generation: &[u8; 16]) -> Result<()> {
    if generation.iter().all(|byte| *byte == 0) {
        return Err(Error::new(
            Code::MonsterIllegal,
            "generation must be nonzero 16-byte data",
        ));
    }
    Ok(())
}

pub fn database_paths(base: impl AsRef<Path>) -> Result<DatabasePaths> {
    let base = base.as_ref();
    if base.as_os_str().is_empty() || base == Path::new(":memory:") {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "databasePath must be a non-empty file path",
        ));
    }
    let suffix = |s| {
        let mut path = base.as_os_str().to_owned();
        path.push(s);
        PathBuf::from(path)
    };
    Ok(DatabasePaths {
        proc_a: suffix("1a"),
        proc_b: suffix("1b"),
        apply: suffix("2"),
    })
}

fn suffixed_path(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn remove_optional_file(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub fn delete_sqlite_files(path: &Path) -> Result<()> {
    for suffix in ["", "-wal", "-shm", "-journal"] {
        remove_optional_file(&suffixed_path(path, suffix))?;
    }
    Ok(())
}

pub fn file_exists(path: &Path) -> Result<bool> {
    match std::fs::metadata(path) {
        Ok(stat) if stat.is_file() => Ok(true),
        Ok(_) => Err(corrupt(format!(
            "database is not a file: {}",
            path.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn schema(db: &Connection) -> Result<Vec<(String, String)>> {
    let mut statement = db.prepare("SELECT name,type FROM sqlite_schema")?;
    Ok(statement
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

pub(crate) fn enable_defensive(db: &Connection) -> Result<()> {
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)?;
    Ok(())
}

pub fn read_database<T>(path: &Path, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    if !file_exists(path)? {
        return Err(corrupt(format!("database is missing: {}", path.display())));
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    enable_defensive(&db)?;
    db.busy_timeout(std::time::Duration::ZERO)?;
    db.execute_batch("BEGIN")?;
    let result = read(&db)?;
    db.execute_batch("COMMIT")?;
    db.close().map_err(|(_, error)| Error::from(error))?;
    Ok(result)
}

fn require_table(db: &Connection, name: &str, code: Code) -> Result<()> {
    let kind: Option<String> = db
        .prepare_cached("SELECT type FROM sqlite_schema WHERE name=?")?
        .query_row([name], |r| r.get(0))
        .optional()?;
    if kind.as_deref() != Some("table") {
        return Err(Error::new(code, format!("{name} table is missing")));
    }
    Ok(())
}

fn digest_column(value: Option<Vec<u8>>, name: &str) -> Result<Option<Digest>> {
    value
        .map(|bytes| {
            bytes
                .try_into()
                .map_err(|_| corrupt(format!("{name} is illegal")))
        })
        .transpose()
}

fn stored_generation(bytes: Vec<u8>, name: &str) -> Result<Digest> {
    let generation: Digest = bytes
        .try_into()
        .map_err(|_| corrupt(format!("{name} generation is illegal")))?;
    if generation.iter().all(|byte| *byte == 0) {
        return Err(corrupt(format!("{name} generation is illegal")));
    }
    Ok(generation)
}

pub fn read_apply(db: &Connection) -> Result<Receipt> {
    read_generation(db, "main")?;
    require_table(db, "monsterft_meta_apply", Code::MonsterCorrupt)?;
    let mut statement =
        db.prepare_cached("SELECT id,seq,entry_hash,local_digest FROM monsterft_meta_apply")?;
    let mut rows = statement.query([])?;
    let row = rows
        .next()?
        .ok_or_else(|| corrupt("apply meta row is missing or not singleton"))?;
    let fields = (|| -> rusqlite::Result<_> {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, Option<Vec<u8>>>(2)?,
            row.get::<_, Option<Vec<u8>>>(3)?,
        ))
    })()
    .map_err(|e| row_error(e, Code::MonsterCorrupt, "apply receipt"))?;
    if fields.0 != 1 || rows.next()?.is_some() {
        return Err(corrupt("apply meta row is missing or not singleton"));
    }
    let receipt = Receipt {
        seq: fields.1,
        entry_hash: digest_column(fields.2, "apply receipt entry hash")?,
        local_digest: digest_column(fields.3, "apply receipt local digest")?,
    };
    receipt.validate()?;
    Ok(receipt)
}

pub fn read_meta_raw(db: &Connection) -> Result<MetaRow> {
    require_table(db, "monsterft_meta", Code::MonsterCorrupt)?;
    let mut statement = db.prepare_cached(
        "SELECT id,generation,rev,applied_seq,applied_entry_hash,receipt_seq,receipt_entry_hash,
         repair_state,pending_cmd_seq,pending_local_digest,applied_local_digest,
         scrub_next_page,scrub_cycle_end,scrub_page_count,row_hash
         FROM monsterft_meta",
    )?;
    let mut rows = statement.query([])?;
    let row = rows
        .next()?
        .ok_or_else(|| corrupt("meta row is missing or not singleton"))?;
    let fields = (|| -> rusqlite::Result<_> {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, Vec<u8>>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<Vec<u8>>>(4)?,
            row.get::<_, i64>(5)?,
            row.get::<_, Option<Vec<u8>>>(6)?,
            row.get::<_, i64>(7)?,
            row.get::<_, Option<i64>>(8)?,
            row.get::<_, Option<Vec<u8>>>(9)?,
            row.get::<_, Option<Vec<u8>>>(10)?,
            row.get::<_, i64>(11)?,
            row.get::<_, i64>(12)?,
            row.get::<_, i64>(13)?,
            row.get::<_, Vec<u8>>(14)?,
        ))
    })()
    .map_err(|e| row_error(e, Code::MonsterCorrupt, "DB1 meta"))?;
    if fields.0 != 1 || rows.next()?.is_some() {
        return Err(corrupt("meta row is missing or not singleton"));
    }
    let generation = stored_generation(fields.1, "DB1")?;
    let stored_hash: Digest = fields
        .14
        .try_into()
        .map_err(|_| corrupt("meta row_hash is illegal"))?;
    let meta_row = MetaRow {
        generation,
        rev: fields.2,
        applied_seq: fields.3,
        applied_entry_hash: digest_column(fields.4, "applied entry hash")?,
        receipt_seq: fields.5,
        receipt_entry_hash: digest_column(fields.6, "receipt entry hash")?,
        repair_state: fields.7,
        pending_cmd_seq: fields.8,
        pending_local_digest: digest_column(fields.9, "pending local digest")?,
        applied_local_digest: digest_column(fields.10, "applied local digest")?,
        scrub_next_page: fields.11,
        scrub_cycle_end: fields.12,
        scrub_page_count: fields.13,
    };
    if compute_meta_hash(&meta_row) != stored_hash {
        return Err(corrupt("meta row_hash mismatch"));
    }
    let meta = meta_row.clone().into_meta();
    meta.validate()?;
    Ok(meta_row)
}

pub fn read_meta(db: &Connection) -> Result<Meta> {
    Ok(read_meta_raw(db)?.into_meta())
}

pub fn write_meta_row(db: &Connection, row: &MetaRow) -> Result<Digest> {
    let row_hash = compute_meta_hash(row);
    let changed = db
        .prepare_cached(
            "UPDATE monsterft_meta SET
             generation=?,rev=?,applied_seq=?,applied_entry_hash=?,
             receipt_seq=?,receipt_entry_hash=?,repair_state=?,
             pending_cmd_seq=?,pending_local_digest=?,applied_local_digest=?,
             scrub_next_page=?,scrub_cycle_end=?,scrub_page_count=?,
             row_hash=? WHERE id=1",
        )?
        .execute(params![
            row.generation.as_slice(),
            row.rev,
            row.applied_seq,
            row.applied_entry_hash.as_ref().map(|h| h.as_slice()),
            row.receipt_seq,
            row.receipt_entry_hash.as_ref().map(|h| h.as_slice()),
            row.repair_state,
            row.pending_cmd_seq,
            row.pending_local_digest.as_ref().map(|h| h.as_slice()),
            row.applied_local_digest.as_ref().map(|h| h.as_slice()),
            row.scrub_next_page,
            row.scrub_cycle_end,
            row.scrub_page_count,
            row_hash.as_slice(),
        ])?;
    if changed != 1 {
        return Err(Error::new(Code::SqliteError, "update count not one"));
    }
    Ok(row_hash)
}

pub fn update_meta(
    db: &Connection,
    mutate: impl FnOnce(&mut MetaRow) -> Result<()>,
) -> Result<MetaRow> {
    let mut row = read_meta_raw(db)?;
    mutate(&mut row)?;
    write_meta_row(db, &row)?;
    Ok(row)
}

pub fn read_state(db: &Connection) -> Result<State> {
    for name in TABLES {
        require_table(
            db,
            name,
            if name == "monsterft_meta" {
                Code::MonsterCorrupt
            } else {
                Code::LogCorrupt
            },
        )?;
    }
    let mut statement =
        db.prepare("SELECT id,current_term,voted_for,row_hash FROM raft_election")?;
    let mut rows = statement.query([])?;
    let row = rows
        .next()?
        .ok_or_else(|| Error::new(Code::LogCorrupt, "election row is missing or not singleton"))?;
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
    .map_err(|e| row_error(e, Code::LogCorrupt, "stored election"))?;
    if id != 1 || rows.next()?.is_some() {
        return Err(Error::new(
            Code::LogCorrupt,
            "election row is missing or not singleton",
        ));
    }
    validate_election(&election, Code::LogCorrupt)?;
    let stored_hash: Digest = row_hash_bytes
        .try_into()
        .map_err(|_| Error::new(Code::LogCorrupt, "stored election row_hash is illegal"))?;
    if compute_election_hash(election.term, election.voted_for.as_deref()) != stored_hash {
        return Err(Error::new(
            Code::LogCorrupt,
            "stored election row_hash mismatch",
        ));
    }
    let head = db
        .query_row(
            "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log ORDER BY seq DESC LIMIT 1",
            [],
            stored_row,
        )
        .optional()
        .map_err(|e| row_error(e, Code::LogCorrupt, "stored log head"))?;
    let mut begin = -1;
    if let Some(head) = &head {
        verify_log_row(head, None)?;
        let first: i64 = db
            .query_row("SELECT seq FROM raft_log ORDER BY seq LIMIT 1", [], |r| {
                r.get(0)
            })
            .map_err(|e| row_error(e, Code::LogCorrupt, "stored log begin"))?;
        valid_nonnegative(first, "stored log begin", Code::LogCorrupt)?;
        begin = first;
    }
    Ok(State {
        election,
        meta: read_meta(db)?,
        head,
        begin,
    })
}

/// Self-verifying logical DB1 check (no `PRAGMA integrity_check`): verifies
/// metadata row hashes, cross-table invariants, and walks the entire retained
/// `raft_log` hash chain backwards from head to begin.
pub fn verify_db1_full(db: &Connection) -> Result<State> {
    let state = read_state(db)?;
    let Some(head) = &state.head else {
        if state.meta.applied_seq != -1 || state.meta.pending_cmd_seq.is_some() {
            return Err(corrupt("applied state exists without raft_log rows"));
        }
        return Ok(state);
    };
    if state.meta.applied_seq >= 0 {
        if state.meta.applied_seq > head.seq {
            return Err(corrupt("applied_seq exceeds raft_log head"));
        }
        if state.meta.applied_seq >= state.begin {
            verify_entry(
                db,
                state.meta.applied_seq,
                &state.meta.applied_entry_hash.expect("validated hash"),
                "applied",
            )?;
        }
    }
    if let Some(pending_seq) = state.meta.pending_cmd_seq {
        if pending_seq < state.begin {
            return Err(corrupt("pending command log entry is before log begin"));
        }
        let row = db
            .prepare_cached("SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq=?")?
            .query_row([pending_seq], stored_row)
            .optional()
            .map_err(|e| row_error(e, Code::LogCorrupt, "stored log"))?
            .ok_or_else(|| corrupt("pending command log entry not found"))?;
        verify_log_row(&row, Some(pending_seq))?;
    }
    let mut stmt = db.prepare_cached(
        "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq<=? ORDER BY seq DESC LIMIT ?",
    )?;
    let mut exp_seq = head.seq;
    let mut exp_hash = head.entry_hash;
    while exp_seq >= state.begin && exp_seq >= 0 {
        let rows = stmt
            .query_map(params![exp_seq, VERIFY_BATCH as i64], stored_row)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| row_error(e, Code::LogCorrupt, "stored log"))?;
        if rows.is_empty() {
            return Err(Error::new(
                Code::LogCorrupt,
                format!("stored log gap at seq {exp_seq}"),
            ));
        }
        for row in rows {
            verify_log_row(&row, Some(exp_seq))?;
            if row.entry_hash != exp_hash {
                return Err(Error::new(
                    Code::LogCorrupt,
                    format!("stored log hash chain broken at seq {}", row.seq),
                ));
            }
            exp_seq = row.seq - 1;
            exp_hash = row.prev_hash;
        }
    }
    Ok(state)
}

pub fn is_consistent_with_db2(db1: &Connection, state: &State, receipt: &Receipt) -> Result<()> {
    receipt.validate()?;
    let meta = &state.meta;
    if receipt.seq > meta.applied_seq {
        if Some(receipt.seq) != meta.applied_seq.checked_add(1) {
            return Err(corrupt(
                "apply receipt is more than one entry ahead of DB1 checkpoint",
            ));
        }
        if meta.pending_cmd_seq.is_some() {
            return Err(corrupt(
                "apply receipt is ahead of DB1 checkpoint while a CMD is pending",
            ));
        }
        if ![REPAIR_NONE, REPAIR_NO_REPL].contains(&meta.repair_state) {
            return Err(corrupt(
                "apply receipt is ahead of DB1 checkpoint while a repair fence is set",
            ));
        }
        verify_entry(
            db1,
            receipt.seq,
            &receipt.entry_hash.expect("validated hash"),
            "apply",
        )?;
        return Ok(());
    }
    if receipt.seq == -1 {
        if meta.applied_seq != -1 {
            return Err(corrupt(
                "apply receipt seq is -1 but DB1 applied_seq is not",
            ));
        }
        return Ok(());
    }
    if let Some(pending_seq) = meta.pending_cmd_seq
        && receipt.seq == pending_seq
        && receipt.seq > meta.receipt_seq
    {
        if ![REPAIR_NONE, REPAIR_NO_REPL].contains(&meta.repair_state) {
            return Err(corrupt(
                "apply receipt is ahead of DB1 receipt while a repair fence is set",
            ));
        }
        if meta.pending_local_digest != receipt.local_digest {
            return Err(corrupt(
                "apply local digest does not match pending CMD digest",
            ));
        }
        verify_entry(
            db1,
            receipt.seq,
            &receipt.entry_hash.expect("validated hash"),
            "apply",
        )?;
        return Ok(());
    }
    if receipt.seq != meta.receipt_seq {
        return Err(corrupt("apply receipt sequence does not match"));
    }
    if meta.receipt_entry_hash != receipt.entry_hash {
        return Err(corrupt("apply receipt entry hash does not match"));
    }
    if meta.applied_local_digest != receipt.local_digest {
        return Err(corrupt("apply local digest does not match"));
    }
    if state.begin >= 0 && receipt.seq >= state.begin {
        verify_entry(
            db1,
            receipt.seq,
            &receipt.entry_hash.expect("validated hash"),
            "apply",
        )?;
    }
    Ok(())
}

pub fn can_roll_forward(winner_db: &Connection, winner: &State, loser: &State) -> Result<()> {
    if Some(winner.meta.rev) != loser.meta.rev.checked_add(1) {
        return Err(corrupt("DB1 revisions are not adjacent"));
    }
    if winner.election.term < loser.election.term {
        return Err(corrupt("DB1 newer revision regressed election term"));
    }
    if winner.election.term == loser.election.term
        && loser.election.voted_for.is_some()
        && winner.election.voted_for != loser.election.voted_for
    {
        return Err(corrupt("DB1 newer revision changed same-term voted_for"));
    }
    if winner.meta.applied_seq < loser.meta.applied_seq {
        return Err(corrupt("DB1 newer revision regressed applied_seq"));
    }
    if winner.meta.receipt_seq < loser.meta.receipt_seq {
        return Err(corrupt("DB1 newer revision regressed receipt_seq"));
    }
    if loser.meta.repair_state != REPAIR_NONE && winner.meta.repair_state != loser.meta.repair_state
    {
        return Err(corrupt("DB1 newer revision cleared repair fence"));
    }
    if loser.meta.applied_seq >= 0 && winner.begin >= 0 && loser.meta.applied_seq >= winner.begin {
        verify_entry(
            winner_db,
            loser.meta.applied_seq,
            &loser.meta.applied_entry_hash.expect("validated hash"),
            "roll-forward",
        )?;
    }
    Ok(())
}

fn binary(hash: Option<Digest>) -> rmpv::Value {
    hash.map_or(rmpv::Value::Nil, |bytes| {
        rmpv::Value::Binary(bytes.to_vec())
    })
}

pub fn receipt_digest(receipt: &Receipt) -> Result<Digest> {
    receipt.validate()?;
    Ok(checksum(&encode_payload(&rmpv::Value::Array(vec![
        receipt.seq.into(),
        binary(receipt.entry_hash),
        binary(receipt.local_digest),
    ]))?))
}

pub fn state_digest(state: &State) -> Result<Digest> {
    let head = state.head.as_ref().map_or(rmpv::Value::Nil, |h| {
        rmpv::Value::Array(vec![
            h.seq.into(),
            h.term.into(),
            rmpv::Value::Binary(h.prev_hash.to_vec()),
            rmpv::Value::Binary(h.entry_hash.to_vec()),
        ])
    });
    let fields = vec![
        state.election.term.into(),
        state
            .election
            .voted_for
            .as_ref()
            .map_or(rmpv::Value::Nil, |id| id.as_str().into()),
        state.meta.rev.into(),
        state.meta.applied_seq.into(),
        binary(state.meta.applied_entry_hash),
        state.meta.receipt_seq.into(),
        binary(state.meta.receipt_entry_hash),
        state.meta.repair_state.into(),
        state
            .meta
            .pending_cmd_seq
            .map_or(rmpv::Value::Nil, Into::into),
        binary(state.meta.pending_local_digest),
        binary(state.meta.applied_local_digest),
        state.meta.scrub_next_page.into(),
        state.meta.scrub_cycle_end.into(),
        state.meta.scrub_page_count.into(),
        state.begin.into(),
        head,
    ];
    Ok(checksum(&encode_payload(&rmpv::Value::Array(fields))?))
}

#[derive(Clone, Copy, Debug)]
struct LocalCheck {
    heal: Option<ProcRole>,
    survivor: Option<ProcRole>,
}

struct HealthyDb1 {
    role: ProcRole,
    pristine: bool,
}

enum Db1Inspect {
    Empty,
    Healthy(HealthyDb1),
}

fn inspect_locals(
    paths: &DatabasePaths,
    first_ever: bool,
    verify_full: bool,
) -> Result<LocalCheck> {
    let mut apply_incomplete = false;
    let mut apply_pristine = true;
    let mut apply_receipt: Option<Receipt> = None;
    if !file_exists(&paths.apply)? {
        apply_incomplete = true;
    } else {
        read_database(&paths.apply, |db| {
            let tables = schema(db)?;
            if tables.is_empty() {
                apply_incomplete = true;
                return Ok(());
            }
            let receipt = read_apply(db)?;
            apply_pristine = receipt.seq == -1
                && tables.iter().all(|(name, kind)| {
                    kind == "table"
                        && ["monsterft_generation", "monsterft_meta_apply"].contains(&name.as_str())
                });
            apply_receipt = Some(receipt);
            Ok(())
        })?;
    }
    let mut healthy = Vec::with_capacity(2);
    let mut missing = Vec::new();
    let mut damaged: Vec<(ProcRole, Error)> = Vec::new();
    for role in ProcRole::ALL {
        let path = paths.proc(role);
        if !file_exists(path)? {
            missing.push(role);
            continue;
        }
        let inspected = read_database(path, |db| {
            let tables = schema(db)?;
            if tables.is_empty() {
                return Ok(Db1Inspect::Empty);
            }
            let state = if verify_full {
                verify_db1_full(db)?
            } else {
                read_state(db)?
            };
            let pristine = state.head.is_none()
                && state.election.term == 0
                && state.election.voted_for.is_none()
                && state.meta.rev == 0
                && state.meta.applied_seq == -1
                && state.meta.repair_state == REPAIR_NONE
                && state.meta.scrub_next_page == 1
                && state.meta.scrub_cycle_end == 0
                && state.meta.scrub_page_count == 0
                && tables
                    .iter()
                    .all(|(name, kind)| kind == "table" && TABLES.contains(&name.as_str()));
            Ok(Db1Inspect::Healthy(HealthyDb1 { role, pristine }))
        });
        match inspected {
            Ok(Db1Inspect::Empty) => missing.push(role),
            Ok(Db1Inspect::Healthy(entry)) => healthy.push(entry),
            Err(error) => {
                if !error.is_startup_corruption() {
                    return Err(error);
                }
                damaged.push((role, error));
            }
        }
    }
    if missing.is_empty() && damaged.is_empty() {
        if apply_incomplete && (!first_ever || !healthy.iter().all(|entry| entry.pristine)) {
            return Err(corrupt(
                "missing database or schema beside established state",
            ));
        }
        return Ok(LocalCheck {
            heal: None,
            survivor: None,
        });
    }
    if first_ever
        && damaged.is_empty()
        && apply_pristine
        && healthy.iter().all(|entry| entry.pristine)
    {
        return Ok(LocalCheck {
            heal: None,
            survivor: None,
        });
    }
    if !apply_incomplete && healthy.len() == 1 && missing.len() + damaged.len() == 1 {
        let survivor = &healthy[0];
        read_database(paths.proc(survivor.role), |db| {
            let verified = verify_db1_full(db)?;
            if let Some(receipt) = &apply_receipt {
                is_consistent_with_db2(db, &verified, receipt)?;
            }
            Ok(())
        })?;
        let target = damaged
            .first()
            .map(|(role, _)| *role)
            .unwrap_or_else(|| missing[0]);
        return Ok(LocalCheck {
            heal: Some(target),
            survivor: Some(survivor.role),
        });
    }
    if let Some((_, error)) = damaged.into_iter().next() {
        return Err(error);
    }
    Err(corrupt(
        "missing database or schema beside established state",
    ))
}

pub fn check_locals(paths: &DatabasePaths) -> Result<()> {
    inspect_locals(paths, true, false).map(|_| ())
}

pub fn check_locals_with_first_ever(paths: &DatabasePaths, first_ever: bool) -> Result<()> {
    inspect_locals(paths, first_ever, false).map(|_| ())
}

pub fn check_locals_with_options(
    paths: &DatabasePaths,
    first_ever: bool,
    verify_full: bool,
) -> Result<()> {
    inspect_locals(paths, first_ever, verify_full).map(|_| ())
}

pub fn create_apply(db: &Connection, generation: &Digest) -> Result<()> {
    validate_generation(generation)?;
    create_generation(db, generation)?;
    db.execute_batch("CREATE TABLE monsterft_meta_apply (
        id INTEGER PRIMARY KEY CHECK(id=1),
        seq INTEGER NOT NULL, entry_hash BLOB, local_digest BLOB,
        CHECK((seq=-1 AND entry_hash IS NULL AND local_digest IS NULL) OR
            (seq>=0 AND entry_hash IS NOT NULL AND length(entry_hash)=16 AND local_digest IS NOT NULL AND length(local_digest)=16))
    ) STRICT;")?;
    db.execute(
        "INSERT INTO monsterft_meta_apply(id,seq,entry_hash,local_digest) VALUES(1,-1,NULL,NULL)",
        [],
    )?;
    Ok(())
}

pub fn create_meta(db: &Connection, generation: &Digest) -> Result<()> {
    validate_generation(generation)?;
    db.execute_batch("CREATE TABLE monsterft_meta (
        id INTEGER PRIMARY KEY CHECK(id=1), generation BLOB NOT NULL CHECK(length(generation)=16),
        rev INTEGER NOT NULL CHECK(rev>=0),
        applied_seq INTEGER NOT NULL, applied_entry_hash BLOB,
        receipt_seq INTEGER NOT NULL, receipt_entry_hash BLOB,
        repair_state INTEGER NOT NULL CHECK(repair_state IN(0,10019,10020,10021)), pending_cmd_seq INTEGER, pending_local_digest BLOB, applied_local_digest BLOB,
        scrub_next_page INTEGER NOT NULL CHECK(scrub_next_page BETWEEN 1 AND 4294967294),
        scrub_cycle_end INTEGER NOT NULL CHECK(scrub_cycle_end BETWEEN 0 AND 4294967294),
        scrub_page_count INTEGER NOT NULL CHECK(scrub_page_count BETWEEN 0 AND 4294967294),
        row_hash BLOB NOT NULL CHECK(length(row_hash)=16),
        CHECK((applied_seq=-1 AND applied_entry_hash IS NULL AND receipt_seq=-1 AND receipt_entry_hash IS NULL AND applied_local_digest IS NULL) OR
            (applied_seq>=0 AND applied_entry_hash IS NOT NULL AND length(applied_entry_hash)=16 AND
             receipt_seq>=0 AND receipt_seq<=applied_seq AND receipt_entry_hash IS NOT NULL AND length(receipt_entry_hash)=16 AND
             applied_local_digest IS NOT NULL AND length(applied_local_digest)=16)),
        CHECK((pending_cmd_seq IS NULL AND pending_local_digest IS NULL) OR
            (pending_cmd_seq>=0 AND pending_cmd_seq<=applied_seq AND receipt_seq<=pending_cmd_seq AND
             pending_local_digest IS NOT NULL AND length(pending_local_digest)=16)),
        CHECK((scrub_cycle_end=0 AND scrub_next_page=1) OR (scrub_cycle_end>0 AND scrub_next_page<=scrub_cycle_end))
    ) STRICT;")?;
    let init = MetaRow {
        generation: *generation,
        rev: 0,
        applied_seq: -1,
        applied_entry_hash: None,
        receipt_seq: -1,
        receipt_entry_hash: None,
        repair_state: REPAIR_NONE,
        pending_cmd_seq: None,
        pending_local_digest: None,
        applied_local_digest: None,
        scrub_next_page: 1,
        scrub_cycle_end: 0,
        scrub_page_count: 0,
    };
    let row_hash = compute_meta_hash(&init);
    db.execute(
        "INSERT INTO monsterft_meta(id,generation,rev,applied_seq,applied_entry_hash,receipt_seq,receipt_entry_hash,repair_state,pending_cmd_seq,pending_local_digest,applied_local_digest,scrub_next_page,scrub_cycle_end,scrub_page_count,row_hash) VALUES(1,?,0,-1,NULL,-1,NULL,0,NULL,NULL,NULL,1,0,0,?)",
        params![generation.as_slice(), row_hash.as_slice()],
    )?;
    Ok(())
}

fn generation_queries(table: &str) -> Result<(&'static str, &'static str, &'static str)> {
    match table {
        "monsterft_meta" => Ok((
            "SELECT generation FROM monsterft_meta WHERE id=1",
            "UPDATE monsterft_meta SET generation=?,row_hash=? WHERE id=1",
            "DB1",
        )),
        "monsterft_generation" => Ok((
            "SELECT generation FROM monsterft_generation WHERE id=1",
            "UPDATE monsterft_generation SET generation=? WHERE id=1",
            "DB2",
        )),
        _ => Err(Error::new(
            Code::MonsterIllegal,
            "generation table is illegal",
        )),
    }
}

pub fn check_generation(db: &Connection, table: &str, generation: &Digest) -> Result<()> {
    let (query, _, name) = generation_queries(table)?;
    let bytes: Vec<u8> = db
        .prepare_cached(query)?
        .query_row([], |r| r.get(0))
        .optional()
        .map_err(|e| row_error(e, Code::MonsterCorrupt, "stored generation"))?
        .ok_or_else(|| corrupt(format!("{name} generation is missing")))?;
    if stored_generation(bytes, name)? != *generation {
        return Err(Error::new(
            Code::GenerationDiff,
            format!("{name} generation different"),
        ));
    }
    Ok(())
}

pub fn claim_generation(db: &Connection, table: &str, generation: &Digest) -> Result<()> {
    validate_generation(generation)?;
    if db.is_autocommit() {
        return Err(Error::new(
            Code::MonsterIllegal,
            "generation claim requires a transaction",
        ));
    }
    if table == "monsterft_meta" {
        let mut row = read_meta_raw(db)?;
        row.generation = *generation;
        let row_hash = compute_meta_hash(&row);
        if db
            .prepare_cached("UPDATE monsterft_meta SET generation=?,row_hash=? WHERE id=1")?
            .execute(params![generation.as_slice(), row_hash.as_slice()])?
            != 1
        {
            return Err(corrupt("monsterft_meta row is missing"));
        }
        return Ok(());
    }
    let (_, query, _) = generation_queries(table)?;
    if db.prepare_cached(query)?.execute([generation.as_slice()])? != 1 {
        return Err(corrupt(format!("{table} row is missing")));
    }
    Ok(())
}

pub fn open_apply_database(base: &Path, generation: &Digest) -> Result<Connection> {
    open_apply_database_with_first_ever(base, generation, true)
}

pub fn open_apply_database_with_first_ever(
    base: &Path,
    generation: &Digest,
    first_ever: bool,
) -> Result<Connection> {
    validate_generation(generation)?;
    let paths = database_paths(base)?;
    check_locals_with_first_ever(&paths, first_ever)?;
    if let Some(parent) = paths.apply.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let db = Connection::open(paths.apply)?;
    enable_defensive(&db)?;
    db.busy_timeout(std::time::Duration::ZERO)?;
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
    crate::wal::configure_managed_wal(&db)?;
    db.execute_batch("BEGIN IMMEDIATE;")?;
    if schema(&db)?.is_empty() {
        create_apply(&db, generation)?;
    }
    read_apply(&db)?;
    claim_generation(&db, "monsterft_generation", generation)?;
    db.execute_batch("COMMIT")?;
    Ok(db)
}

pub fn write_receipt(db: &Connection, receipt: &Receipt) -> Result<()> {
    receipt.validate()?;
    if db.is_autocommit() {
        return Err(Error::new(
            Code::MonsterIllegal,
            "Apply receipt requires a transaction",
        ));
    }
    let changed = db
        .prepare_cached(
            "UPDATE monsterft_meta_apply SET seq=?,entry_hash=?,local_digest=? WHERE id=1 AND seq<?",
        )?
        .execute(params![
            receipt.seq,
            receipt.entry_hash.as_ref().map(|h| h.as_slice()),
            receipt.local_digest.as_ref().map(|h| h.as_slice()),
            receipt.seq
        ])?;
    if changed != 1 {
        return Err(Error::new(
            Code::SqliteError,
            "Apply receipt update count not one",
        ));
    }
    Ok(())
}

pub fn verify_entry(db: &Connection, seq: i64, hash: &Digest, name: &str) -> Result<()> {
    let row = db
        .prepare_cached("SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq=?")?
        .query_row([seq], stored_row)
        .optional()
        .map_err(|e| row_error(e, Code::LogCorrupt, "stored log"))?
        .ok_or_else(|| corrupt(format!("{name} log entry not found")))?;
    verify_log_row(&row, Some(seq))?;
    if row.entry_hash != *hash {
        return Err(corrupt(format!("{name} entry hash does not match")));
    }
    Ok(())
}

pub fn copy_apply_into(db: &Connection, receipt: &Receipt) -> Result<()> {
    copy_apply_into_inner(db, receipt, false)
}

fn copy_apply_into_inner(db: &Connection, receipt: &Receipt, bump: bool) -> Result<()> {
    receipt.validate()?;
    if receipt.seq < 0 {
        return Err(corrupt("apply receipt sequence is illegal"));
    }
    let previous = receipt.seq - 1;
    update_meta(db, |row| {
        if row.applied_seq != previous
            || row.pending_cmd_seq.is_some()
            || ![REPAIR_NONE, REPAIR_NO_REPL].contains(&row.repair_state)
        {
            return Err(Error::new(
                Code::SqliteError,
                "DB1 copy apply update count not one",
            ));
        }
        row.applied_seq = receipt.seq;
        row.applied_entry_hash = receipt.entry_hash;
        row.receipt_seq = receipt.seq;
        row.receipt_entry_hash = receipt.entry_hash;
        row.pending_cmd_seq = if receipt.seq == 0 {
            None
        } else {
            Some(receipt.seq)
        };
        row.pending_local_digest = if receipt.seq == 0 {
            None
        } else {
            receipt.local_digest
        };
        row.applied_local_digest = receipt.local_digest;
        if bump {
            row.rev = row
                .rev
                .checked_add(1)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "DB1 rev overflow"))?;
        }
        Ok(())
    })
    .map_err(|e| e.context("DB1 copy apply "))?;
    Ok(())
}

pub fn record_staged_apply(db: &Connection, receipt: &Receipt) -> Result<()> {
    receipt.validate()?;
    if receipt.seq <= 0 {
        return Err(corrupt("staged apply receipt sequence is illegal"));
    }
    let previous = receipt.seq - 1;
    update_meta(db, |row| {
        if row.applied_seq != previous
            || row.pending_cmd_seq.is_some()
            || ![REPAIR_NONE, REPAIR_NO_REPL].contains(&row.repair_state)
        {
            return Err(Error::new(
                Code::SqliteError,
                "DB1 record staged apply update count not one",
            ));
        }
        row.applied_seq = receipt.seq;
        row.applied_entry_hash = receipt.entry_hash;
        row.pending_cmd_seq = Some(receipt.seq);
        row.pending_local_digest = receipt.local_digest;
        Ok(())
    })
    .map_err(|e| e.context("DB1 record staged apply "))?;
    Ok(())
}

pub fn commit_apply_receipt(db: &Connection, receipt: &Receipt) -> Result<()> {
    commit_apply_receipt_inner(db, receipt, false)
}

fn commit_apply_receipt_inner(db: &Connection, receipt: &Receipt, bump: bool) -> Result<()> {
    receipt.validate()?;
    if receipt.seq <= 0 {
        return Err(corrupt("committed apply receipt sequence is illegal"));
    }
    update_meta(db, |row| {
        if row.pending_cmd_seq != Some(receipt.seq)
            || row.receipt_seq >= receipt.seq
            || ![REPAIR_NONE, REPAIR_NO_REPL].contains(&row.repair_state)
        {
            return Err(Error::new(
                Code::SqliteError,
                "DB1 commit apply receipt update count not one",
            ));
        }
        row.receipt_seq = receipt.seq;
        row.receipt_entry_hash = receipt.entry_hash;
        row.applied_local_digest = receipt.local_digest;
        if bump {
            row.rev = row
                .rev
                .checked_add(1)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "DB1 rev overflow"))?;
        }
        Ok(())
    })
    .map_err(|e| e.context("DB1 commit apply receipt "))?;
    Ok(())
}

pub fn reconcile_receipt(db: &Connection, receipt: &Receipt) -> Result<Meta> {
    receipt.validate()?;
    let meta = read_meta(db)?;
    if meta.applied_seq >= 0 {
        verify_entry(
            db,
            meta.applied_seq,
            &meta.applied_entry_hash.expect("validated hash"),
            "applied",
        )?;
    }
    if receipt.seq > meta.applied_seq {
        if Some(receipt.seq) != meta.applied_seq.checked_add(1) {
            return Err(corrupt(
                "apply receipt is more than one entry ahead of DB1 checkpoint",
            ));
        }
        if meta.pending_cmd_seq.is_some() {
            return Err(corrupt(
                "apply receipt is ahead of DB1 checkpoint while a CMD is pending",
            ));
        }
        if ![REPAIR_NONE, REPAIR_NO_REPL].contains(&meta.repair_state) {
            return Err(corrupt(
                "apply receipt is ahead of DB1 checkpoint while a repair fence is set",
            ));
        }
        verify_entry(
            db,
            receipt.seq,
            &receipt.entry_hash.expect("validated hash"),
            "apply",
        )?;
        copy_apply_into_inner(db, receipt, true)?;
        return read_meta(db);
    }
    if receipt.seq == -1 {
        if meta.applied_seq != -1 {
            return Err(corrupt(
                "apply receipt seq is -1 but DB1 applied_seq is not",
            ));
        }
        return Ok(meta);
    }
    // Crash B: DB2 committed the pending CMD before DB1 imported the committed receipt.
    if let Some(pending_seq) = meta.pending_cmd_seq
        && receipt.seq == pending_seq
        && receipt.seq > meta.receipt_seq
    {
        if ![REPAIR_NONE, REPAIR_NO_REPL].contains(&meta.repair_state) {
            return Err(corrupt(
                "apply receipt is ahead of DB1 receipt while a repair fence is set",
            ));
        }
        if meta.pending_local_digest != receipt.local_digest {
            return Err(corrupt(
                "apply local digest does not match pending CMD digest",
            ));
        }
        verify_entry(
            db,
            receipt.seq,
            &receipt.entry_hash.expect("validated hash"),
            "apply",
        )?;
        commit_apply_receipt_inner(db, receipt, true)?;
        return read_meta(db);
    }
    if receipt.seq != meta.receipt_seq {
        return Err(corrupt("apply receipt sequence does not match"));
    }
    if meta.receipt_entry_hash != receipt.entry_hash {
        return Err(corrupt("apply receipt entry hash does not match"));
    }
    if meta.applied_local_digest != receipt.local_digest {
        return Err(corrupt("apply local digest does not match"));
    }
    if let Some(pending_seq) = meta.pending_cmd_seq {
        if receipt.seq > pending_seq {
            return Err(corrupt("pending command seq does not match apply receipt"));
        }
        if receipt.seq == pending_seq {
            if meta.pending_local_digest != receipt.local_digest {
                return Err(corrupt(
                    "pending command digest does not match apply receipt",
                ));
            }
        } else {
            // Crash A: DB2 rolled back while pending CMD awaited SYNC; ensure log entry exists.
            let row = db
                .prepare_cached(
                    "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log WHERE seq=?",
                )?
                .query_row([pending_seq], stored_row)
                .optional()
                .map_err(|e| row_error(e, Code::LogCorrupt, "stored log"))?
                .ok_or_else(|| corrupt("pending command log entry not found"))?;
            verify_log_row(&row, Some(pending_seq))?;
        }
    }
    let first: i64 = db
        .query_row("SELECT seq FROM raft_log ORDER BY seq LIMIT 1", [], |r| {
            r.get(0)
        })
        .optional()
        .map_err(|e| row_error(e, Code::LogCorrupt, "stored log begin"))?
        .ok_or_else(|| Error::new(Code::LogCorrupt, "stored log begin is missing"))?;
    valid_nonnegative(first, "stored log begin", Code::LogCorrupt)?;
    if receipt.seq >= first {
        verify_entry(
            db,
            receipt.seq,
            &receipt.entry_hash.expect("validated hash"),
            "apply",
        )?;
    }
    Ok(meta)
}

pub fn copy_db1_into(db: &Connection, donor: &Connection, donor_digest: &Digest) -> Result<()> {
    if db.is_autocommit() {
        return Err(Error::new(
            Code::MonsterIllegal,
            "DB1 copy requires a transaction",
        ));
    }
    let state = read_state(donor)?;
    if state_digest(&state)? != *donor_digest {
        return Err(corrupt("DB1 donor changed after capture"));
    }
    db.execute_batch("DELETE FROM raft_log; DELETE FROM raft_election;")?;
    let mut query =
        donor.prepare("SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log ORDER BY seq")?;
    let mut insert =
        db.prepare("INSERT INTO raft_log(seq,term,prev_hash,entry,entry_hash) VALUES(?,?,?,?,?)")?;
    let mut previous: Option<i64> = None;
    let mut prev_expected: Option<Digest> = None;
    for row in query.query_map([], stored_row)? {
        let row = row.map_err(|e| row_error(e, Code::LogCorrupt, "stored log"))?;
        verify_log_row(&row, None)?;
        if previous.is_some_and(|seq| seq.checked_add(1) != Some(row.seq)) {
            return Err(Error::new(Code::LogCorrupt, "stored log row is corrupt"));
        }
        if prev_expected.is_some_and(|expected| row.prev_hash != expected) {
            return Err(Error::new(
                Code::LogCorrupt,
                format!("stored log hash chain broken at seq {}", row.seq),
            ));
        }
        insert.execute(params![
            row.seq,
            row.term,
            row.prev_hash.as_slice(),
            row.entry,
            row.entry_hash.as_slice()
        ])?;
        previous = Some(row.seq);
        prev_expected = Some(row.entry_hash);
    }
    let elec_hash = compute_election_hash(state.election.term, state.election.voted_for.as_deref());
    db.execute(
        "INSERT INTO raft_election(id,current_term,voted_for,row_hash) VALUES(1,?,?,?)",
        params![
            state.election.term,
            state.election.voted_for,
            elec_hash.as_slice()
        ],
    )?;
    // Generation belongs to the destination owner, not the donor's protocol state.
    let local_meta = read_meta_raw(db)?;
    let next_meta = MetaRow::from_meta(local_meta.generation, &state.meta);
    write_meta_row(db, &next_meta)?;
    if state_digest(&read_state(db)?)? != *donor_digest {
        return Err(corrupt("adopted DB1 state does not match selected donor"));
    }
    Ok(())
}

impl ProtocolStore {
    pub fn new(role: ProcRole, base: impl AsRef<Path>) -> Result<Self> {
        let paths = database_paths(base)?;
        let log = SqliteLog::new(paths.proc(role))?;
        Ok(Self {
            role,
            paths,
            log,
            dirty: false,
            generation: None,
            captured: None,
            donor_snapshot: None,
            adopted: false,
        })
    }

    pub fn db(&self) -> Result<&Connection> {
        self.log.db()
    }
    pub fn load(&self) -> Result<Meta> {
        read_meta(self.db()?)
    }
    pub fn generation(&self) -> Option<Digest> {
        self.generation
    }
    pub fn update_meta(
        &mut self,
        mutate: impl FnOnce(&mut MetaRow) -> Result<()>,
    ) -> Result<MetaRow> {
        let row = update_meta(self.db()?, mutate)?;
        self.dirty = true;
        Ok(row)
    }
    pub fn bump_rev(&mut self) -> Result<()> {
        update_meta(self.db()?, |row| {
            row.rev = row
                .rev
                .checked_add(1)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "DB1 rev overflow"))?;
            Ok(())
        })?;
        self.dirty = false;
        self.log.dirty = false;
        Ok(())
    }
    pub fn captured_receipt(&self) -> Result<Receipt> {
        self.captured
            .as_ref()
            .map(|capture| capture.receipt.clone())
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Apply receipt has not been captured"))
    }
    pub fn check_generation(&self) -> Result<()> {
        let generation = self
            .generation
            .as_ref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "generation has not been claimed"))?;
        check_generation(self.db()?, "monsterft_meta", generation)
    }

    pub fn open(&mut self, generation: &Digest) -> Result<()> {
        self.open_with_options(generation, true, false)
    }

    pub fn open_with_first_ever(&mut self, generation: &Digest, first_ever: bool) -> Result<()> {
        self.open_with_options(generation, first_ever, false)
    }

    pub fn open_with_options(
        &mut self,
        generation: &Digest,
        first_ever: bool,
        verify_full: bool,
    ) -> Result<()> {
        validate_generation(generation)?;
        if self.log.is_open() {
            if self.generation.as_ref() != Some(generation) {
                return Err(Error::new(Code::GenerationDiff, "DB1 generation different"));
            }
            return self.check_generation();
        }
        let local = inspect_locals(&self.paths, first_ever, verify_full)?;
        let result = (|| {
            if local.heal == Some(self.role) {
                delete_sqlite_files(self.paths.proc(self.role))?;
            }
            let heal_survivor = if local.heal == Some(self.role) {
                local.survivor
            } else {
                None
            };
            let paths = self.paths.clone();
            self.log.open(|db| {
                create_meta(db, generation)?;
                if let Some(survivor) = heal_survivor {
                    // Heal atomically inside log.open()'s schema transaction so a mid-heal
                    // crash rolls back cleanly instead of leaving an empty rev=0 DB1.
                    read_database(paths.proc(survivor), |donor_db| {
                        let donor_state = verify_db1_full(donor_db)?;
                        copy_db1_into(db, donor_db, &state_digest(&donor_state)?)
                    })?;
                }
                Ok(())
            })?;
            crate::wal::configure_managed_wal(self.db()?)?;
            self.db()?.execute_batch("BEGIN IMMEDIATE")?;
            read_meta(self.db()?)?;
            claim_generation(self.db()?, "monsterft_meta", generation)?;
            self.log.read_head()?;
            // Prepare once here; subsequent checks reuse the connection's statement cache.
            self.db()?
                .prepare_cached("SELECT generation FROM monsterft_meta WHERE id=1")?;
            self.db()?.execute_batch("COMMIT")?;
            self.generation = Some(*generation);
            Ok(())
        })();
        if let Err(error) = result {
            let _ = self.close();
            return Err(error);
        }
        Ok(())
    }

    pub fn capture(&mut self) -> Result<Capture> {
        self.db()?;
        self.captured = None;
        self.adopted = false;
        self.release_donor()?;
        let generation = self
            .generation
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "generation has not been claimed"))?;
        struct Entry {
            role: ProcRole,
            db: Connection,
            state: State,
            digest: Digest,
        }
        let result = (|| {
            let mut entries: Vec<Option<Entry>> = Vec::with_capacity(2);
            for role in ProcRole::ALL {
                let path = self.paths.proc(role);
                if !file_exists(path)? {
                    entries.push(None);
                    continue;
                }
                let opened = (|| -> Result<Entry> {
                    let db = Connection::open_with_flags(
                        path,
                        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                    )?;
                    enable_defensive(&db)?;
                    db.busy_timeout(std::time::Duration::ZERO)?;
                    db.execute_batch("BEGIN")?;
                    check_generation(&db, "monsterft_meta", &generation)?;
                    let state = read_state(&db)?;
                    let digest = state_digest(&state)?;
                    Ok(Entry {
                        role,
                        db,
                        state,
                        digest,
                    })
                })();
                match opened {
                    Ok(entry) => entries.push(Some(entry)),
                    Err(error) if error.is_startup_corruption() => entries.push(None),
                    Err(error) => return Err(error),
                }
            }
            let receipt = read_database(&self.paths.apply, |db| {
                check_generation(db, "monsterft_generation", &generation)?;
                read_apply(db)
            })?;
            let winner_idx = match (&entries[0], &entries[1]) {
                (Some(a), Some(b)) => {
                    if a.state.meta.rev == b.state.meta.rev {
                        if a.digest != b.digest {
                            return Err(corrupt("DB1 states disagree at the same revision"));
                        }
                        0
                    } else if Some(a.state.meta.rev) == b.state.meta.rev.checked_add(1) {
                        verify_db1_full(&a.db)?;
                        verify_db1_full(&b.db)?;
                        can_roll_forward(&a.db, &a.state, &b.state)?;
                        is_consistent_with_db2(&a.db, &a.state, &receipt)?;
                        0
                    } else if Some(b.state.meta.rev) == a.state.meta.rev.checked_add(1) {
                        verify_db1_full(&b.db)?;
                        verify_db1_full(&a.db)?;
                        can_roll_forward(&b.db, &b.state, &a.state)?;
                        is_consistent_with_db2(&b.db, &b.state, &receipt)?;
                        1
                    } else {
                        return Err(corrupt("DB1 revisions diverged by more than one step"));
                    }
                }
                (Some(survivor), None) => {
                    verify_db1_full(&survivor.db)?;
                    is_consistent_with_db2(&survivor.db, &survivor.state, &receipt)?;
                    0
                }
                (None, Some(survivor)) => {
                    verify_db1_full(&survivor.db)?;
                    is_consistent_with_db2(&survivor.db, &survivor.state, &receipt)?;
                    1
                }
                (None, None) => return Err(corrupt("DB1 states are both unavailable")),
            };
            let selected_digest = entries[winner_idx].as_ref().unwrap().digest;
            let donor_role = entries[winner_idx].as_ref().unwrap().role;
            let needs_adopt = entries[self.role.index()]
                .as_ref()
                .is_none_or(|own| own.digest != selected_digest);
            if needs_adopt {
                let winner = entries[winner_idx].take().unwrap();
                self.donor_snapshot = Some(DonorSnapshot {
                    db: winner.db,
                    digest: selected_digest,
                });
            }
            let mut cleanup = Ok(());
            for reader in entries.into_iter().flatten() {
                let closed = reader.db.close().map_err(|(_, error)| Error::from(error));
                cleanup = cleanup.and(closed);
            }
            cleanup?;
            let capture = Capture {
                state: selected_digest,
                receipt: receipt_digest(&receipt)?,
                donor: donor_role,
            };
            self.captured = Some(Captured { receipt });
            Ok(capture)
        })();
        if result.is_err() {
            let _ = self.release_donor();
        }
        result
    }

    pub fn adopt(&mut self) -> Result<()> {
        if self.captured.is_none() {
            return Err(Error::new(
                Code::MonsterIllegal,
                "DB1 state has not been captured",
            ));
        }
        let result = (|| {
            if let Some(donor) = self.donor_snapshot.as_ref() {
                let db = self.db()?;
                db.execute_batch("BEGIN IMMEDIATE")?;
                let inner = (|| -> Result<()> {
                    self.check_generation()?;
                    copy_db1_into(db, &donor.db, &donor.digest)?;
                    db.execute_batch("COMMIT")?;
                    Ok(())
                })();
                if inner.is_err() && !db.is_autocommit() {
                    let _ = db.execute_batch("ROLLBACK");
                }
                inner?;
            } else {
                self.check_generation()?;
            }
            self.log.read_head()
        })();
        if let Err(error) = result {
            self.captured = None;
            self.adopted = false;
            let _ = self.release_donor();
            return Err(error);
        }
        self.release_donor()?;
        self.adopted = true;
        Ok(())
    }

    pub fn state_digest(&self) -> Result<Digest> {
        let db = self.db()?;
        db.execute_batch("BEGIN")?;
        let result = (|| {
            self.check_generation()?;
            let digest = state_digest(&read_state(db)?)?;
            db.execute_batch("COMMIT")?;
            Ok(digest)
        })();
        if result.is_err() && !db.is_autocommit() {
            let _ = db.execute_batch("ROLLBACK");
        }
        result
    }

    pub fn reconcile(&mut self) -> Result<Meta> {
        if !self.adopted {
            return Err(Error::new(
                Code::MonsterIllegal,
                "DB1 state has not been adopted",
            ));
        }
        let receipt = self
            .captured
            .as_ref()
            .expect("adopted capture")
            .receipt
            .clone();
        let db = self.db()?;
        db.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| {
            self.check_generation()?;
            let meta = reconcile_receipt(db, &receipt)?;
            db.execute_batch("COMMIT")?;
            Ok(meta)
        })();
        if result.is_err() && !db.is_autocommit() {
            let _ = db.execute_batch("ROLLBACK");
        }
        result
    }

    pub fn close(&mut self) -> Result<()> {
        let donor = self.release_donor();
        let owner = self.log.close();
        self.captured = None;
        self.adopted = false;
        self.dirty = false;
        self.generation = None;
        donor.and(owner)
    }

    fn release_donor(&mut self) -> Result<()> {
        match self.donor_snapshot.take() {
            Some(donor) => donor.db.close().map_err(|(_, error)| error.into()),
            None => Ok(()),
        }
    }
}

pub mod optional_digest {
    use serde::{Deserializer, Serializer};
    pub fn serialize<S: Serializer>(
        value: &Option<[u8; 16]>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match value {
            Some(bytes) => serializer.serialize_some(serde_bytes::Bytes::new(bytes)),
            None => serializer.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Option<[u8; 16]>, D::Error> {
        crate::binary::optional_hash(deserializer)
    }
}

#[cfg(any(target_os = "linux", test))]
pub(crate) fn align_fadvise_range(offset: u64, len: u64, os_page: u64) -> Option<(u64, u64)> {
    if len == 0 || os_page == 0 {
        return None;
    }
    let end = offset.checked_add(len)?;
    let aligned_offset = (offset / os_page) * os_page;
    let aligned_end = end.div_ceil(os_page).checked_mul(os_page)?;
    Some((aligned_offset, aligned_end.saturating_sub(aligned_offset)))
}

#[cfg(target_os = "linux")]
fn os_page_size() -> u64 {
    // SAFETY: `sysconf(_SC_PAGESIZE)` is a read-only POSIX query with no preconditions.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(size)
        .ok()
        .filter(|s| *s >= 4096)
        .unwrap_or(4096)
}

#[cfg(target_os = "linux")]
type FileId = (u64, u64);

/// Cached Linux descriptors for advisory OS page-cache eviction during scrubs.
/// Reuses SQLite's already-open descriptors (discovered via `/proc/self/fd`)
/// rather than opening and closing a duplicate descriptor to the same inode,
/// because closing any fd to an open SQLite database releases all POSIX `fcntl`
/// locks held by this process.
#[cfg(target_os = "linux")]
pub(crate) struct ScrubFds {
    db: Option<(libc::c_int, FileId)>,
    wal: Option<(libc::c_int, FileId)>,
}

#[cfg(target_os = "linux")]
impl ScrubFds {
    pub(crate) fn new() -> Self {
        Self {
            db: None,
            wal: None,
        }
    }

    fn fd_matches(fd: libc::c_int, expected: FileId) -> bool {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: `fstat` only writes into `stat` and returns -1 (EBADF) if `fd` is closed.
        if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
            return false;
        }
        // SAFETY: `fstat` succeeded, so `stat` is fully initialized.
        let stat = unsafe { stat.assume_init() };
        #[allow(clippy::unnecessary_cast)]
        let id = (stat.st_dev as u64, stat.st_ino as u64);
        id == expected
    }

    fn path_ids(db_path: &Path) -> (Option<FileId>, Option<FileId>) {
        use std::os::unix::fs::MetadataExt;
        let db_id = std::fs::metadata(db_path)
            .ok()
            .map(|meta| (meta.dev(), meta.ino()));
        let mut wal = db_path.as_os_str().to_os_string();
        wal.push("-wal");
        let wal_id = std::fs::metadata(&wal)
            .ok()
            .map(|meta| (meta.dev(), meta.ino()));
        (db_id, wal_id)
    }

    pub(crate) fn refresh(&mut self, db_path: &Path) {
        let (db_id, wal_id) = Self::path_ids(db_path);
        if !self
            .db
            .is_some_and(|(fd, id)| Some(id) == db_id && Self::fd_matches(fd, id))
        {
            self.db = None;
        }
        if !self
            .wal
            .is_some_and(|(fd, id)| Some(id) == wal_id && Self::fd_matches(fd, id))
        {
            self.wal = None;
        }
        let need_db = db_id.is_some() && self.db.is_none();
        let need_wal = wal_id.is_some() && self.wal.is_none();
        if !need_db && !need_wal {
            return;
        }
        let Ok(entries) = std::fs::read_dir("/proc/self/fd") else {
            return;
        };
        for entry in entries.flatten() {
            let Some(fd) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<libc::c_int>().ok())
                .filter(|fd| *fd >= 0)
            else {
                continue;
            };
            let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
            // SAFETY: `fstat` only writes into `stat` and returns -1 (EBADF) if `fd` is closed.
            if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
                continue;
            }
            // SAFETY: `fstat` succeeded, so `stat` is fully initialized.
            let stat = unsafe { stat.assume_init() };
            #[allow(clippy::unnecessary_cast)]
            let id = (stat.st_dev as u64, stat.st_ino as u64);
            if need_db && self.db.is_none() && db_id == Some(id) {
                self.db = Some((fd, id));
            }
            if need_wal && self.wal.is_none() && wal_id == Some(id) {
                self.wal = Some((fd, id));
            }
            if (!need_db || self.db.is_some()) && (!need_wal || self.wal.is_some()) {
                break;
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.db = None;
        self.wal = None;
    }

    pub(crate) fn evict_range(&mut self, db_path: &Path, page_size: i64, start: u32, count: u32) {
        let Some(page_size) = u64::try_from(page_size).ok().filter(|size| *size >= 512) else {
            return;
        };
        self.refresh(db_path);
        if let Some((fd, _)) = self.db {
            let os_page = os_page_size();
            if let Some((_, aligned_len)) = align_fadvise_range(0, page_size, os_page)
                && let Ok(header_len) = libc::off_t::try_from(aligned_len)
            {
                // SAFETY: `fd` is SQLite's open descriptor for `db_path`; DONTNEED only drops clean cache pages.
                unsafe {
                    libc::posix_fadvise(fd, 0, header_len, libc::POSIX_FADV_DONTNEED);
                }
            }
            if let Some(offset) = u64::from(start.saturating_sub(1)).checked_mul(page_size)
                && let Some(len) = u64::from(count).checked_mul(page_size)
                && let Some((aligned_offset, aligned_len)) =
                    align_fadvise_range(offset, len, os_page)
                && let (Ok(offset), Ok(len)) = (
                    libc::off_t::try_from(aligned_offset),
                    libc::off_t::try_from(aligned_len),
                )
            {
                // SAFETY: `fd` is SQLite's open descriptor for `db_path`; DONTNEED only drops clean cache pages.
                unsafe {
                    libc::posix_fadvise(fd, offset, len, libc::POSIX_FADV_DONTNEED);
                }
            }
        }
        if let Some((fd, _)) = self.wal {
            // SAFETY: `fd` is SQLite's open descriptor for `db_path-wal`; (0, 0) drops clean cache pages for the whole WAL.
            unsafe {
                libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED);
            }
        }
    }

    pub(crate) fn evict_all(&mut self, db_path: &Path) {
        self.refresh(db_path);
        for fd in [self.db, self.wal].into_iter().flatten().map(|(fd, _)| fd) {
            // SAFETY: `fd` is SQLite's open descriptor for `db_path` or `db_path-wal`; (0, 0) drops clean cache pages.
            unsafe {
                libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED);
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) struct ScrubFds;

#[cfg(not(target_os = "linux"))]
impl ScrubFds {
    pub(crate) fn new() -> Self {
        Self
    }
    pub(crate) fn refresh(&mut self, _db_path: &Path) {}
    pub(crate) fn clear(&mut self) {}
    pub(crate) fn evict_range(
        &mut self,
        _db_path: &Path,
        _page_size: i64,
        _start: u32,
        _count: u32,
    ) {
    }
    pub(crate) fn evict_all(&mut self, _db_path: &Path) {}
}

#[cfg(test)]
mod tests {
    use super::align_fadvise_range;

    #[test]
    fn align_fadvise_range_rounds_outward_to_os_page() {
        assert_eq!(align_fadvise_range(0, 4096, 4096), Some((0, 4096)));
        assert_eq!(align_fadvise_range(0, 4096, 65536), Some((0, 65536)));
        assert_eq!(align_fadvise_range(4096, 4096, 65536), Some((0, 65536)));
        assert_eq!(
            align_fadvise_range(65536, 16 * 1024 * 1024, 65536),
            Some((65536, 16 * 1024 * 1024))
        );
        assert_eq!(align_fadvise_range(60000, 12000, 65536), Some((0, 131072)));
        assert_eq!(align_fadvise_range(0, 0, 4096), None);
        assert_eq!(align_fadvise_range(0, 4096, 0), None);
    }
}
