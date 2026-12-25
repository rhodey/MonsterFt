//! The sole DB2 writer. Application changes and their receipt commit together.
use crate::{
    Value,
    dbpage::read_db2_range,
    diagnostics::{Diagnostics, StopHandle, panic_error},
    error::{Code, Error, Result},
    local::{self, LocalReply, Received, SendFrame, StartupRequest},
    protocol::{ApplyCompletion, ApplyTx, Execute, Hash, Outcome, ScrubRange, Seed, digest_cmd},
    repair::{
        db2::{Dispatch, RepairDb2},
        types::RepairApplyRequest,
    },
    rpc::ApplyRequest,
    storage,
    wal::{self, WalCheckpointer},
    wire,
};
use futures_util::{FutureExt, StreamExt, future::LocalBoxFuture, stream::FuturesUnordered};
use rusqlite::{Connection, session::Session};
use std::{
    future::Future,
    ops::AsyncFnMut,
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
};

#[cfg(target_os = "linux")]
type FileId = (u64, u64);

/// Cached Linux descriptors for advisory OS page-cache eviction during DB2 scrubs.
/// Reuses SQLite's already-open descriptors (discovered via `/proc/self/fd` at
/// `Apply::open`) rather than opening and closing a duplicate descriptor to the
/// same inode, because closing any fd to an open SQLite database releases all
/// POSIX `fcntl` locks held by this process.
#[cfg(target_os = "linux")]
struct ScrubFds {
    db: Option<(libc::c_int, FileId)>,
    wal: Option<(libc::c_int, FileId)>,
}

#[cfg(target_os = "linux")]
impl ScrubFds {
    fn new() -> Self {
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

    fn path_ids(apply_path: &Path) -> (Option<FileId>, Option<FileId>) {
        use std::os::unix::fs::MetadataExt;
        let db_id = std::fs::metadata(apply_path)
            .ok()
            .map(|meta| (meta.dev(), meta.ino()));
        let mut wal = apply_path.as_os_str().to_os_string();
        wal.push("-wal");
        let wal_id = std::fs::metadata(&wal)
            .ok()
            .map(|meta| (meta.dev(), meta.ino()));
        (db_id, wal_id)
    }

    fn refresh(&mut self, apply_path: &Path) {
        let (db_id, wal_id) = Self::path_ids(apply_path);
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

    fn clear(&mut self) {
        self.db = None;
        self.wal = None;
    }

    fn evict(&mut self, apply_path: &Path, page_size: i64, range: &ScrubRange) {
        let Some(page_size) = u64::try_from(page_size).ok().filter(|size| *size >= 512) else {
            return;
        };
        self.refresh(apply_path);
        if let Some((fd, _)) = self.db {
            if let Ok(header_len) = libc::off_t::try_from(page_size) {
                // SAFETY: `fd` is SQLite's open descriptor for `apply_path`; DONTNEED only drops clean cache pages.
                unsafe {
                    libc::posix_fadvise(fd, 0, header_len, libc::POSIX_FADV_DONTNEED);
                }
            }
            if let Some(offset) = u64::from(range.start.saturating_sub(1)).checked_mul(page_size)
                && let Some(len) = u64::from(range.count).checked_mul(page_size)
                && let (Ok(offset), Ok(len)) =
                    (libc::off_t::try_from(offset), libc::off_t::try_from(len))
            {
                // SAFETY: `fd` is SQLite's open descriptor for `apply_path`; DONTNEED only drops clean cache pages.
                unsafe {
                    libc::posix_fadvise(fd, offset, len, libc::POSIX_FADV_DONTNEED);
                }
            }
        }
        if let Some((fd, _)) = self.wal {
            // SAFETY: `fd` is SQLite's open descriptor for `apply_path-wal`; (0, 0) drops clean cache pages for the whole WAL.
            unsafe {
                libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED);
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
struct ScrubFds;

#[cfg(not(target_os = "linux"))]
impl ScrubFds {
    fn new() -> Self {
        Self
    }
    fn refresh(&mut self, _apply_path: &Path) {}
    fn clear(&mut self) {}
    fn evict(&mut self, _apply_path: &Path, _page_size: i64, _range: &ScrubRange) {}
}

/// Context shared by all items in one CMD. Setup receives sequence zero and no command.
#[derive(Clone, Debug)]
pub struct ApplyContext {
    pub term: i64,
    pub seq: i64,
    pub index: usize,
    pub match_index: Option<Vec<i64>>,
}

pub trait ApplyCallback {
    fn call<'a>(
        &'a mut self,
        db: &'a Connection,
        command: Option<&'a [u8]>,
        context: &'a ApplyContext,
    ) -> impl Future<Output = Result<Value>> + 'a;
}
pub struct SyncApply<F>(F);
pub struct AsyncApply<F>(F);
pub fn apply_sync<F>(callback: F) -> SyncApply<F>
where
    F: FnMut(&Connection, Option<&[u8]>, &ApplyContext) -> Result<Value>,
{
    SyncApply(callback)
}
pub fn apply_async<F>(callback: F) -> AsyncApply<F>
where
    F: for<'a> AsyncFnMut(&'a Connection, Option<&'a [u8]>, &'a ApplyContext) -> Result<Value>,
{
    AsyncApply(callback)
}
impl<F> ApplyCallback for SyncApply<F>
where
    F: FnMut(&Connection, Option<&[u8]>, &ApplyContext) -> Result<Value>,
{
    async fn call<'a>(
        &'a mut self,
        db: &'a Connection,
        command: Option<&'a [u8]>,
        context: &'a ApplyContext,
    ) -> Result<Value> {
        (self.0)(db, command, context)
    }
}
impl<F> ApplyCallback for AsyncApply<F>
where
    F: for<'a> AsyncFnMut(&'a Connection, Option<&'a [u8]>, &'a ApplyContext) -> Result<Value>,
{
    async fn call<'a>(
        &'a mut self,
        db: &'a Connection,
        command: Option<&'a [u8]>,
        context: &'a ApplyContext,
    ) -> Result<Value> {
        (self.0)(db, command, context).await
    }
}

struct Staged {
    seq: i64,
    entry_hash: Hash,
}

pub struct Apply<C> {
    id: String,
    path: PathBuf,
    callback: C,
    db: Option<Connection>,
    seed: Option<Seed>,
    past_hello: bool,
    ready: bool,
    tick_count: i64,
    staged: Option<Staged>,
    stop: StopHandle,
    close_result: Option<Result<()>>,
    fatal_error: Option<Error>,
    diagnostics: Diagnostics,
    repair: RepairDb2,
    scrub_fds: ScrubFds,
    checkpointer: Option<WalCheckpointer>,
    checkpoint_failed: Option<tokio::sync::oneshot::Receiver<Error>>,
}
impl<C: ApplyCallback> Apply<C> {
    pub fn new(id: impl Into<String>, path: impl AsRef<Path>, callback: C) -> Result<Self> {
        let id = id.into();
        if id.is_empty() {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "id must be non-empty string",
            ));
        }
        let path = path.as_ref().to_owned();
        if path.as_os_str().is_empty() || path == Path::new(":memory:") {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "Apply requires a database file",
            ));
        }
        let repair = RepairDb2::new(path.clone());
        Ok(Self {
            id,
            path,
            callback,
            db: None,
            seed: None,
            past_hello: false,
            ready: false,
            tick_count: 0,
            staged: None,
            stop: StopHandle::default(),
            close_result: None,
            fatal_error: None,
            diagnostics: Diagnostics::default(),
            repair,
            scrub_fds: ScrubFds::new(),
            checkpointer: None,
            checkpoint_failed: None,
        })
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn is_open(&self) -> bool {
        self.db.is_some() && !self.stop.is_stopped()
    }
    pub fn is_stopped(&self) -> bool {
        self.stop.is_stopped()
    }
    pub fn stop_handle(&self) -> StopHandle {
        self.stop.clone()
    }
    pub fn diagnostics(&self) -> &Diagnostics {
        &self.diagnostics
    }
    pub fn fatal_error(&self) -> Option<&Error> {
        self.fatal_error.as_ref()
    }

    pub fn hello(&mut self, seed: Seed) -> Result<()> {
        match self.hello_inner(seed) {
            Ok(()) => Ok(()),
            Err(error) => self.fail(error),
        }
    }
    fn hello_inner(&mut self, seed: Seed) -> Result<()> {
        self.check_running()?;
        if seed == [0; 16] {
            return Err(Error::new(Code::RpcIllegal, "seed must be nonzero"));
        }
        if self.past_hello {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply received hello after startup",
            ));
        }
        self.seed = Some(seed);
        Ok(())
    }
    pub fn open(&mut self) -> Result<()> {
        match self.open_inner(true) {
            Ok(()) => Ok(()),
            Err(error) => self.fail(error),
        }
    }
    fn open_inner(&mut self, first_ever: bool) -> Result<()> {
        self.check_running()?;
        let seed = self
            .seed
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Apply has not received hello"))?;
        self.past_hello = true;
        if self.db.is_some() {
            return Err(Error::new(Code::MonsterIllegal, "Apply is already open"));
        }
        self.db = Some(
            storage::open_apply_database_with_first_ever(&self.path, &seed, first_ever)
                .map_err(startup_error)?,
        );
        if let Ok(paths) = storage::database_paths(&self.path) {
            self.scrub_fds.refresh(&paths.apply);
        }
        Ok(())
    }
    pub fn ready(&mut self) -> Result<()> {
        match self.ready_page_count_inner() {
            Ok(_) => Ok(()),
            Err(error) => self.fail(error),
        }
    }
    fn ready_page_count_inner(&mut self) -> Result<u32> {
        let result = (|| {
            self.check_running()?;
            if self.ready {
                return Err(Error::new(Code::MonsterIllegal, "Apply startup is illegal"));
            }
            let db = self
                .db
                .as_ref()
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "Apply is not open"))?;
            storage::check_generation(
                db,
                "monsterft_generation",
                self.seed.as_ref().ok_or_else(|| {
                    Error::new(Code::MonsterIllegal, "Apply has not received hello")
                })?,
            )?;
            let count = db
                .query_row("PRAGMA page_count", [], |row| row.get::<_, u32>(0))
                .map_err(Error::from)?;
            let apply_path = storage::database_paths(&self.path)?.apply;
            let (checkpointer, checkpoint_failed) = WalCheckpointer::start(apply_path, None)?;
            self.ready = true;
            self.checkpointer = Some(checkpointer);
            self.checkpoint_failed = Some(checkpoint_failed);
            Ok(count)
        })();
        result.map_err(startup_error)
    }
    fn check_running(&self) -> Result<()> {
        if self.stop.is_stopped() {
            Err(self
                .fatal_error
                .clone()
                .unwrap_or_else(|| Error::new(Code::NodeNotOpen, "Apply is stopped")))
        } else {
            Ok(())
        }
    }
    fn fail<T>(&mut self, error: Error) -> Result<T> {
        self.fail_with_reply(error, None, None)
    }
    fn fail_with_reply<T>(
        &mut self,
        error: Error,
        send: Option<&mut SendFrame>,
        reply: Option<LocalReply>,
    ) -> Result<T> {
        let first = !self.stop.is_stopped();
        if first {
            self.fatal_error = Some(error.clone());
        }
        let close_needed = self.close_result.is_none();
        let close_result = if close_needed {
            self.close_resources()
        } else {
            self.close_result.clone().unwrap()
        };
        // Send best-effort fatal ERR after closing DB2 and before local error
        // listeners run (a child owner may exit synchronously inside an error listener).
        if first
            && let Some(send) = send
            && let Some(reply) = reply
        {
            let _ = send_reply(send, reply);
        }
        if first {
            self.diagnostics.error(&error);
        }
        if close_needed {
            self.emit_close_diagnostics(&close_result);
        }
        Err(error)
    }
    /// The owner runner retains this future until completion, even if its caller stops waiting.
    pub async fn execute(&mut self, request: Execute) -> Result<ApplyCompletion> {
        match self.execute_run(&request).await {
            Ok(value) => Ok(value),
            Err(error)
                if request.scrub.is_some()
                    && error.code == Some(Code::RepairOutside)
                    && !self.stop.is_stopped() =>
            {
                Err(error)
            }
            Err(error) => self.fail(error),
        }
    }
    async fn execute_run(&mut self, request: &Execute) -> Result<ApplyCompletion> {
        let result = AssertUnwindSafe(self.execute_inner(request))
            .catch_unwind()
            .await;
        match result {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error))
                if request.scrub.is_some() && error.code == Some(Code::RepairOutside) =>
            {
                if let Some(db) = &self.db
                    && !db.is_autocommit()
                    && let Err(rollback_error) = db.execute_batch("ROLLBACK")
                {
                    let error = Error::from(rollback_error);
                    let error = if error.is_corruption() {
                        error.with_code(Code::RepairCorrupt)
                    } else {
                        error
                    };
                    return Err(error);
                }
                Err(error)
            }
            Ok(Err(error)) => {
                self.staged = None;
                if let Some(db) = &self.db
                    && !db.is_autocommit()
                {
                    let _ = db.execute_batch("ROLLBACK");
                }
                let error = if error.is_corruption() {
                    error.with_code(Code::RepairCorrupt)
                } else {
                    error
                };
                Err(error)
            }
            Err(panic) => {
                self.staged = None;
                if let Some(db) = &self.db
                    && !db.is_autocommit()
                {
                    let _ = db.execute_batch("ROLLBACK");
                }
                Err(panic_error(panic))
            }
        }
    }
    async fn execute_inner(&mut self, request: &Execute) -> Result<ApplyCompletion> {
        self.check_running()?;
        request.validate()?;
        if !self.ready {
            return Err(Error::new(Code::MonsterIllegal, "Apply is not ready"));
        }
        if self.staged.is_some() {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply already has a staged transaction",
            ));
        }
        if request.tick_count <= self.tick_count {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply execution tickCount is not advancing",
            ));
        }
        let defer_commit = request.defer_commit.unwrap_or(request.seq > 0);
        if request.seq == 0 && defer_commit {
            return Err(Error::new(
                Code::RpcIllegal,
                "Apply setup cannot defer commit",
            ));
        }
        self.tick_count = request.tick_count;
        let db = self
            .db
            .as_ref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Apply is not open"))?;
        if let Some(range) = &request.scrub {
            (|| -> Result<()> {
                // Evict SQLite PCache and OS page cache before BEGIN IMMEDIATE pins Page 1.
                let page_size: i64 = db.query_row("PRAGMA main.page_size", [], |row| row.get(0))?;
                db.execute_batch("PRAGMA shrink_memory;")?;
                let apply_path = storage::database_paths(&self.path)?.apply;
                self.scrub_fds.evict(&apply_path, page_size, range);
                Ok(())
            })()
            .map_err(|error| {
                if matches!(error.code, Some(Code::MonsterCorrupt | Code::SqliteError)) {
                    let mut error = error.with_code(Code::RepairOutside);
                    error.message = format!("DB2 scrub {}", error.message);
                    error
                } else {
                    error
                }
            })?;
        }
        db.prepare_cached("BEGIN IMMEDIATE")?.execute([])?;
        storage::check_generation(db, "monsterft_generation", self.seed.as_ref().unwrap())?;
        let previous = storage::read_apply(db)?;
        if request.seq <= previous.seq || (previous.seq == -1 && request.seq != 0) {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply sequence is not advancing",
            ));
        }
        let mut context = ApplyContext {
            term: request.term,
            seq: request.seq,
            index: 0,
            match_index: request.match_index.clone(),
        };
        let mut outcomes = Vec::new();
        let local_digest;
        let patchset_hash;
        if request.seq == 0 {
            self.callback.call(db, None, &context).await?;
            check_transaction(db, &self.stop)?;
            patchset_hash = [0; 16];
            local_digest = [0; 16];
        } else {
            let mut session = Session::new(db)?;
            session.attach::<&str>(None)?;
            if let Some(range) = &request.scrub {
                let result = read_db2_range(db, range, "main").map_err(|error| {
                    if matches!(error.code, Some(Code::MonsterCorrupt | Code::SqliteError)) {
                        let mut error = error.with_code(Code::RepairOutside);
                        error.message = format!("DB2 scrub {}", error.message);
                        error
                    } else {
                        error
                    }
                })?;
                outcomes.push(Outcome::Fulfilled(result_value(result)?));
            } else if let Some(nominee) = &request.repair_complete {
                outcomes.push(Outcome::Fulfilled(i64::from(*nominee == self.id).into()));
            }
            for (index, command) in request.items.as_ref().unwrap().iter().enumerate() {
                check_transaction(db, &self.stop)?;
                context.index = index;
                db.prepare_cached("SAVEPOINT monsterft_item")?.execute([])?;
                let result = self
                    .callback
                    .call(db, Some(command), &context)
                    .await
                    .and_then(|value| {
                        crate::protocol::validate_result_value(&value)?;
                        crate::wire::encode_payload(&value)
                            .map_err(|e| e.with_code(Code::ApplyError))?;
                        Ok(value)
                    });
                match result {
                    Ok(value) => {
                        check_transaction(db, &self.stop)?;
                        db.prepare_cached("RELEASE monsterft_item")?.execute([])?;
                        outcomes.push(Outcome::Fulfilled(value));
                    }
                    Err(error) => {
                        if self.stop.is_stopped() {
                            return Err(Error::new(Code::NodeNotOpen, "Apply is stopped"));
                        }
                        if error.is_corruption() {
                            return Err(error);
                        }
                        let mut warning = error.clone();
                        warning.code = Some(Code::ApplyError);
                        if let Some(panic) = emit_warning(
                            &self.stop,
                            &self.diagnostics,
                            &mut self.fatal_error,
                            &warning,
                        ) {
                            return Err(panic);
                        }
                        if self.stop.is_stopped() {
                            return Err(Error::new(Code::NodeNotOpen, "Apply is stopped"));
                        }
                        if db.is_autocommit() {
                            return Err(error);
                        }
                        db.execute_batch("ROLLBACK TO monsterft_item; RELEASE monsterft_item")
                            .map_err(|error| {
                                let mut error = Error::from(error);
                                error.message = format!("DB2 item rollback {}", error.message);
                                error
                            })?;
                        outcomes.push(Outcome::Rejected(error));
                    }
                }
            }
            let mut patchset = Vec::new();
            session.patchset_strm(&mut patchset)?;
            drop(session); // Receipt metadata must not enter the application digest.
            patchset_hash = crate::wire::checksum(&patchset);
            local_digest = digest_cmd(request.term, request.seq, &patchset_hash, &outcomes)?;
        }
        check_transaction(db, &self.stop)?;
        let receipt = storage::Receipt {
            seq: request.seq,
            entry_hash: Some(request.entry_hash),
            local_digest: Some(local_digest),
        };
        storage::write_receipt(db, &receipt)?;
        check_transaction(db, &self.stop)?;
        if defer_commit {
            self.staged = Some(Staged {
                seq: request.seq,
                entry_hash: request.entry_hash,
            });
        } else {
            db.prepare_cached("COMMIT")?.execute([])?;
            if let Some(checkpointer) = &self.checkpointer {
                checkpointer.maybe_finish_reset(db)?;
            }
        }
        Ok(ApplyCompletion {
            cid: request.cid,
            tick_count: request.tick_count,
            receipt,
            outcomes,
            patchset_hash,
        })
    }
    pub fn commit(&mut self, request: ApplyTx) -> Result<()> {
        match self.commit_inner(&request) {
            Ok(()) => Ok(()),
            Err(error) => self.fail(error),
        }
    }
    fn commit_inner(&mut self, request: &ApplyTx) -> Result<()> {
        let result = (|| -> Result<()> {
            self.check_running()?;
            request.validate()?;
            if !self.ready {
                return Err(Error::new(Code::MonsterIllegal, "Apply is not ready"));
            }
            if request.tick_count <= self.tick_count {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "Apply execution tickCount is not advancing",
                ));
            }
            let staged = self
                .staged
                .as_ref()
                .filter(|s| s.seq == request.seq && s.entry_hash == request.entry_hash)
                .ok_or_else(|| {
                    Error::new(
                        Code::MonsterIllegal,
                        "no matching staged DB2 transaction to commit",
                    )
                })?;
            let _ = staged;
            self.tick_count = request.tick_count;
            let db = self
                .db
                .as_ref()
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "Apply is not open"))?;
            if db.is_autocommit() {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "DB2 staged transaction ended before commit",
                ));
            }
            storage::check_generation(db, "monsterft_generation", self.seed.as_ref().unwrap())?;
            db.prepare_cached("COMMIT")?.execute([])?;
            self.staged = None;
            if let Some(checkpointer) = &self.checkpointer {
                checkpointer.maybe_finish_reset(db)?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.staged = None;
            if let Some(db) = &self.db
                && !db.is_autocommit()
            {
                let _ = db.execute_batch("ROLLBACK");
            }
            let error = if error.is_corruption() {
                error.with_code(Code::RepairCorrupt)
            } else {
                error
            };
            return Err(error);
        }
        Ok(())
    }
    pub fn rollback(&mut self, request: ApplyTx) -> Result<()> {
        match self.rollback_inner(&request) {
            Ok(()) => Ok(()),
            Err(error) => self.fail(error),
        }
    }
    fn rollback_inner(&mut self, request: &ApplyTx) -> Result<()> {
        let result = (|| -> Result<()> {
            self.check_running()?;
            request.validate()?;
            if !self.ready {
                return Err(Error::new(Code::MonsterIllegal, "Apply is not ready"));
            }
            if request.tick_count <= self.tick_count {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "Apply execution tickCount is not advancing",
                ));
            }
            let matched = self
                .staged
                .as_ref()
                .is_some_and(|s| s.seq == request.seq && s.entry_hash == request.entry_hash);
            if !matched {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "no matching staged DB2 transaction to rollback",
                ));
            }
            self.tick_count = request.tick_count;
            self.staged = None;
            if let Some(db) = &self.db
                && !db.is_autocommit()
            {
                db.execute_batch("ROLLBACK")?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.staged = None;
            let error = if error.is_corruption() {
                error.with_code(Code::RepairCorrupt)
            } else {
                error
            };
            return Err(error);
        }
        Ok(())
    }
    fn close_resources(&mut self) -> Result<()> {
        if let Some(result) = &self.close_result {
            return result.clone();
        }
        self.stop.stop();
        self.ready = false;
        self.scrub_fds.clear();
        self.checkpoint_failed = None;
        if let Some(mut checkpointer) = self.checkpointer.take() {
            checkpointer.close();
        }
        let repair_result = self.repair.close();
        self.staged = None;
        let db_result = match self.db.take() {
            None => Ok(()),
            Some(db) => {
                if !db.is_autocommit() {
                    let _ = db.execute_batch("ROLLBACK");
                }
                match db.close() {
                    Ok(()) => Ok(()),
                    Err((db, error)) => {
                        self.db = Some(db);
                        Err(Error::from(error))
                    }
                }
            }
        };
        let result = repair_result.and(db_result);
        self.close_result = Some(result.clone());
        result
    }
    fn emit_close_diagnostics(&self, result: &Result<()>) {
        match result {
            Ok(()) => self.diagnostics.close(),
            Err(error) => self.diagnostics.error(error),
        }
    }
    /// Stops once and retains the first cleanup result. An active runner accepts stop before awaiting work.
    pub fn close(&mut self) -> Result<()> {
        if let Some(result) = &self.close_result {
            return result.clone();
        }
        let result = self.close_resources();
        self.emit_close_diagnostics(&result);
        result
    }

    /// Run the transport-facing owner. An admitted execution remains owned here
    /// until it settles, independently of the remote caller's result waiter.
    pub async fn run(
        mut self,
        mut received: tokio::sync::mpsc::Receiver<Received>,
        mut send: SendFrame,
    ) -> Result<()> {
        let owner_stop = self.stop.clone();
        let mut repair_work: FuturesUnordered<LocalBoxFuture<'static, Option<Value>>> =
            FuturesUnordered::new();
        loop {
            if self.is_stopped() {
                break;
            }
            let message = tokio::select! {
                biased;
                _=owner_stop.stopped()=>None,
                failed=async {
                    match &mut self.checkpoint_failed {
                        Some(rx)=>rx.await,
                        None=>std::future::pending().await,
                    }
                }=>{
                    self.checkpoint_failed = None;
                    if !self.is_stopped() {
                        let error = failed.unwrap_or_else(|_| wal::unexpected_exit_error());
                        let _ = self.fail::<()>(error);
                    }
                    continue;
                },
                reply=repair_work.next(),if !repair_work.is_empty()=>{
                    if let Some(Some(reply))=reply && let Err(error)=send_reply(&mut send,reply) {let _=self.fail::<()>(error);}
                    continue;
                },
                message=received.recv()=>message,
            };
            let Some(message) = message else {
                break;
            };
            if message.from != "gate" {
                let warning = Error::new(
                    Code::RpcIllegal,
                    format!("Apply sender {} is illegal, expected gate", message.from),
                );
                let failure = emit_warning(
                    &self.stop,
                    &self.diagnostics,
                    &mut self.fatal_error,
                    &warning,
                );
                if let Some(error) = failure {
                    let _ = self.fail::<()>(error);
                }
                if self.is_stopped() {
                    let _ = self.close();
                    break;
                }
                continue;
            }
            let request = match parse_request(&message.frame) {
                (_, Ok(request)) => request,
                (correlation, Err(error)) => {
                    let reply = correlation.map(|(cid, tick_count)| LocalReply::Err {
                        cid,
                        tick_count,
                        error: error.clone().without_stack(),
                    });
                    let _ = self.fail_with_reply::<()>(error, Some(&mut send), reply);
                    break;
                }
            };
            match request {
                Request::Repair(request) => {
                    if !self.ready {
                        let cid = request.identity().cid;
                        let error = Error::new(Code::MonsterIllegal, "Apply is not ready");
                        let reply = LocalReply::Err {
                            cid,
                            tick_count: None,
                            error: error.clone().without_stack(),
                        };
                        let _ = self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                        break;
                    }
                    let seed = self.seed.unwrap_or_default();
                    let dispatch = self.repair.receive(request, &seed, self.staged.is_some());
                    if let Err(error) = dispatch_repair(dispatch, &mut send, &mut repair_work) {
                        let _ = self.fail::<()>(error);
                    }
                }
                Request::Commit(request) => {
                    let cid = request.cid;
                    let tick_count = request.tick_count;
                    match self.commit_inner(&request) {
                        Ok(()) => {
                            let mut reply = LocalReply::ack(cid);
                            if let LocalReply::Ack {
                                tick_count: reply_tick,
                                ..
                            } = &mut reply
                            {
                                *reply_tick = Some(tick_count);
                            }
                            if let Err(error) = send_reply(&mut send, reply) {
                                let _ = self.fail::<()>(error);
                            }
                        }
                        Err(error) => {
                            let reply = LocalReply::Err {
                                cid,
                                tick_count: Some(tick_count),
                                error: error.clone().without_stack(),
                            };
                            let _ = self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                        }
                    }
                }
                Request::Rollback(request) => {
                    let cid = request.cid;
                    let tick_count = request.tick_count;
                    match self.rollback_inner(&request) {
                        Ok(()) => {
                            let mut reply = LocalReply::ack(cid);
                            if let LocalReply::Ack {
                                tick_count: reply_tick,
                                ..
                            } = &mut reply
                            {
                                *reply_tick = Some(tick_count);
                            }
                            if let Err(error) = send_reply(&mut send, reply) {
                                let _ = self.fail::<()>(error);
                            }
                        }
                        Err(error) => {
                            let reply = LocalReply::Err {
                                cid,
                                tick_count: Some(tick_count),
                                error: error.clone().without_stack(),
                            };
                            let _ = self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                        }
                    }
                }
                Request::Startup(request) => {
                    let cid = request.cid();
                    let close = matches!(request, StartupRequest::Close { .. });
                    let result = match request {
                        StartupRequest::Hello { seed, .. } => self.hello_inner(seed).map(|()| None),
                        StartupRequest::Open { first_ever, .. } => {
                            self.open_inner(first_ever.unwrap_or(true)).map(|()| None)
                        }
                        StartupRequest::Ready { .. } => self.ready_page_count_inner().map(Some),
                        StartupRequest::Close { .. } => self.close().map(|()| None),
                        _ => Err(Error::new(Code::RpcIllegal, "Apply request is not execute")),
                    };
                    match result {
                        Ok(pages) => {
                            let mut reply = LocalReply::ack(cid);
                            if let Some(count) = pages
                                && let LocalReply::Ack { page_count, .. } = &mut reply
                            {
                                *page_count = Some(count);
                            }
                            if let Err(error) = send_reply(&mut send, reply) {
                                let _ = self.fail::<()>(error);
                            }
                        }
                        Err(error) if close => {
                            let _ = send_reply(
                                &mut send,
                                LocalReply::Err {
                                    cid,
                                    tick_count: None,
                                    error,
                                },
                            );
                        }
                        Err(error) => {
                            let reply = LocalReply::Err {
                                cid,
                                tick_count: None,
                                error: error.clone().without_stack(),
                            };
                            let _ = self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                        }
                    }
                }
                Request::Execute(request) => {
                    let stop = self.stop.clone();
                    let diagnostics = self.diagnostics.clone();
                    let mut close_requests = Vec::new();
                    let mut control_failure = None;
                    let mut channel_closed = false;
                    let mut readers_closed = false;
                    let repair = self.repair.clone();
                    let seed = self.seed.unwrap_or_default();
                    let cid = request.cid;
                    let tick_count = request.tick_count;
                    let is_scrub = request.scrub.is_some();
                    // Only these owner-local handles remain accessible while the
                    // callback borrows DB2. Control never touches that connection.
                    let mut checkpoint_failed = self.checkpoint_failed.take();
                    let result = {
                        let execution = self.execute_run(&request);
                        tokio::pin!(execution);
                        loop {
                            tokio::select! {
                                result=&mut execution=>break result,
                                _=stop.stopped(),if !readers_closed=>{
                                    if let Err(error)=repair.close() {control_failure.get_or_insert(error);}
                                    readers_closed=true;
                                },
                                failed=async {
                                    match &mut checkpoint_failed {
                                        Some(rx)=>rx.await,
                                        None=>std::future::pending().await,
                                    }
                                }=>{
                                    checkpoint_failed = None;
                                    if !stop.is_stopped() {
                                        let error = failed.unwrap_or_else(|_| wal::unexpected_exit_error());
                                        control_fatal(&stop,&diagnostics,&mut control_failure,error);
                                    }
                                },
                                reply=repair_work.next(),if !repair_work.is_empty()=>{
                                    if let Some(Some(reply))=reply && let Err(error)=send_reply(&mut send,reply) {
                                        control_fatal(&stop,&diagnostics,&mut control_failure,error);
                                    }
                                },
                                incoming=received.recv(),if !channel_closed=>{
                                    let Some(incoming)=incoming else {channel_closed=true;stop.stop();continue;};
                                    if incoming.from!="gate" {
                                        if !stop.is_stopped() {
                                            let warning=Error::new(Code::RpcIllegal,format!("Apply sender {} is illegal, expected gate",incoming.from));
                                            emit_warning(&stop,&diagnostics,&mut control_failure,&warning);
                                        }
                                        continue;
                                    }
                                    let (correlation, parsed) = parse_request(&incoming.frame);
                                    match parsed {
                                        Ok(Request::Startup(StartupRequest::Close{cid}))=>{
                                            stop.stop();
                                            if let Err(error)=repair.close() {control_failure.get_or_insert(error);}
                                            close_requests.push(cid);
                                        },
                                        Ok(_) if stop.is_stopped()=>(),
                                        Ok(Request::Repair(request))=>{
                                            let dispatch=repair.receive(request,&seed,true);
                                            if let Err(error)=dispatch_repair(dispatch,&mut send,&mut repair_work) {
                                                control_fatal(&stop,&diagnostics,&mut control_failure,error);
                                            }
                                        },
                                        Ok(request)=>{
                                            let (req_cid, req_tick) = request.correlation();
                                            let error = match request {
                                                Request::Startup(StartupRequest::Hello{..}) => Error::new(Code::MonsterIllegal,"Apply received hello after startup"),
                                                Request::Startup(StartupRequest::Open{..}) => Error::new(Code::MonsterIllegal,"Apply is already open"),
                                                Request::Startup(StartupRequest::Ready{..}) => Error::new(Code::MonsterIllegal,"Apply startup is illegal"),
                                                Request::Startup(_) => Error::new(Code::RpcIllegal,"Apply request is not execute"),
                                                Request::Execute(_)
                                                | Request::Commit(_)
                                                | Request::Rollback(_) => Error::new(Code::MonsterIllegal,"Apply is already executing"),
                                                Request::Repair(_) => unreachable!(),
                                            };
                                            let _ = send_reply(&mut send, LocalReply::Err { cid: req_cid, tick_count: req_tick, error: error.clone().without_stack() });
                                            control_fatal(&stop,&diagnostics,&mut control_failure,error);
                                        },
                                        Err(error)=>{
                                            if let Some((req_cid, req_tick)) = correlation {
                                                let _ = send_reply(&mut send, LocalReply::Err { cid: req_cid, tick_count: req_tick, error: error.clone().without_stack() });
                                            }
                                            control_fatal(&stop,&diagnostics,&mut control_failure,error);
                                        },
                                    }
                                },
                            }
                        }
                    };
                    if let Some(error) = control_failure {
                        self.fatal_error.get_or_insert(error);
                    }
                    if !self.is_stopped() {
                        self.checkpoint_failed = checkpoint_failed;
                    }
                    if self.is_stopped() {
                        let closed = self.close();
                        if close_requests.is_empty()
                            && let Err(error) = result
                        {
                            let _ = send_reply(
                                &mut send,
                                LocalReply::Err {
                                    cid,
                                    tick_count: Some(tick_count),
                                    error: error.without_stack(),
                                },
                            );
                        }
                        for cid in close_requests {
                            let reply = match &closed {
                                Ok(()) => LocalReply::ack(cid),
                                Err(error) => LocalReply::Err {
                                    cid,
                                    tick_count: None,
                                    error: error.clone(),
                                },
                            };
                            let _ = send_reply(&mut send, reply);
                        }
                    } else {
                        match result {
                            Ok(completion) => {
                                if let Err(error) =
                                    send_reply(&mut send, LocalReply::completion(completion))
                                {
                                    let _ = self.fail::<()>(error);
                                }
                            }
                            Err(error) if is_scrub && error.code == Some(Code::RepairOutside) => {
                                if let Err(error) = send_reply(
                                    &mut send,
                                    LocalReply::Err {
                                        cid,
                                        tick_count: Some(tick_count),
                                        error: error.without_stack(),
                                    },
                                ) {
                                    let _ = self.fail::<()>(error);
                                }
                            }
                            Err(error) => {
                                let reply = LocalReply::Err {
                                    cid,
                                    tick_count: Some(tick_count),
                                    error: error.clone().without_stack(),
                                };
                                let _ =
                                    self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                            }
                        }
                    }
                }
            }
            if self.is_stopped() {
                break;
            }
        }
        let close = self.close();
        self.fatal_error.map_or(close, Err)
    }
}

enum Request {
    Startup(StartupRequest),
    Execute(Execute),
    Commit(ApplyTx),
    Rollback(ApplyTx),
    Repair(RepairApplyRequest),
}
impl Request {
    fn correlation(&self) -> (u64, Option<i64>) {
        match self {
            Self::Startup(request) => (request.cid(), None),
            Self::Execute(request) => (request.cid, Some(request.tick_count)),
            Self::Commit(request) | Self::Rollback(request) => {
                (request.cid, Some(request.tick_count))
            }
            Self::Repair(request) => (request.identity().cid, None),
        }
    }
}

fn parse_request(frame: &[u8]) -> (Option<(u64, Option<i64>)>, Result<Request>) {
    let mut value: Value = match wire::decode_frame(frame) {
        Ok(value) => value,
        Err(error) => return (None, Err(error)),
    };
    if local::field(&value, "to").and_then(Value::as_str) == Some("apply") {
        value = match local::field(&value, "message").cloned() {
            Some(message) => message,
            None => {
                return (
                    None,
                    Err(Error::new(Code::RpcIllegal, "Apply envelope is illegal")),
                );
            }
        };
    }
    let correlation = local::field(&value, "cid")
        .and_then(Value::as_u64)
        .filter(|cid| *cid >= 1)
        .map(|cid| {
            let tick = local::field(&value, "tickCount")
                .and_then(Value::as_i64)
                .filter(|t| *t >= 0);
            (cid, tick)
        });
    let parsed = (|| -> Result<Request> {
        if local::kind(&value)? == "execute" {
            let ApplyRequest::Execute { execute } = local::decode_value(value)? else {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "Apply request is not execute",
                ));
            };
            execute.validate()?;
            return Ok(Request::Execute(execute));
        }
        if matches!(local::kind(&value)?, "commit" | "rollback") {
            let request: ApplyRequest = local::decode_value(value)?;
            return match request {
                ApplyRequest::Commit { tx } => {
                    tx.validate()?;
                    Ok(Request::Commit(tx))
                }
                ApplyRequest::Rollback { tx } => {
                    tx.validate()?;
                    Ok(Request::Rollback(tx))
                }
                ApplyRequest::Execute { .. } => unreachable!(),
            };
        }
        if local::kind(&value)?.starts_with("repair_") {
            let request: RepairApplyRequest = local::decode_value(value)?;
            request.validate()?;
            return Ok(Request::Repair(request));
        }
        let request: StartupRequest = local::decode_value(value)?;
        if request.cid() < 1 {
            return Err(Error::new(Code::RpcIllegal, "Apply request cid is illegal"));
        }
        Ok(Request::Startup(request))
    })();
    (correlation, parsed)
}

fn send_reply(send: &mut SendFrame, reply: impl serde::Serialize) -> Result<()> {
    match catch_unwind(AssertUnwindSafe(|| {
        wire::encode_frame(&reply).and_then(|frame| send("gate", frame))
    })) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(mut error)) => {
            error.code = Some(Code::SendError);
            error.message = format!("Apply send {}", error.message);
            Err(error)
        }
        Err(panic) => Err(panic_error(panic).with_code(Code::SendError)),
    }
}

fn dispatch_repair(
    dispatch: Dispatch,
    send: &mut SendFrame,
    work: &mut FuturesUnordered<LocalBoxFuture<'static, Option<Value>>>,
) -> Result<()> {
    send_reply(send, dispatch.reply)?;
    if let Some(completion) = dispatch.completion {
        work.push(completion);
    }
    Ok(())
}

fn startup_error(error: Error) -> Error {
    // BUSY/LOCKED, including extended SQLite codes, need a normal restart.
    if error.is_startup_corruption() {
        error.with_code(Code::RepairCorrupt)
    } else {
        error
    }
}

fn emit_warning(
    stop: &StopHandle,
    diagnostics: &Diagnostics,
    failure: &mut Option<Error>,
    warning: &Error,
) -> Option<Error> {
    diagnostics.warn(warning, |error| {
        if stop.is_stopped() {
            diagnostics.error(&error);
        } else {
            control_fatal(stop, diagnostics, failure, error);
        }
    })
}

fn control_fatal(
    stop: &StopHandle,
    diagnostics: &Diagnostics,
    failure: &mut Option<Error>,
    error: Error,
) {
    if stop.is_stopped() {
        return;
    }
    stop.stop();
    *failure = Some(error.clone());
    diagnostics.error(&error);
}

fn check_transaction(db: &Connection, stop: &StopHandle) -> Result<()> {
    if stop.is_stopped() {
        return Err(Error::new(Code::NodeNotOpen, "Apply is stopped"));
    }
    if db.is_autocommit() {
        return Err(Error::new(
            Code::SqliteError,
            "DB2 application transaction ended",
        ));
    }
    Ok(())
}

/// Convenience for applications returning a Serde value, preserving map order.
pub fn result_value<T: serde::Serialize>(value: T) -> Result<Value> {
    rmpv::ext::to_value(value).map_err(|error| Error::new(Code::ApplyError, error.to_string()))
}
