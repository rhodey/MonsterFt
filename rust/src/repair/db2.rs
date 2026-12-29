//! Apply's independent pinned DB2 reader on a dedicated worker thread;
//! it never writes application pages and never blocks Apply's Execute/Commit loop.
use super::{
    pages::{Inventory, PackedPages, RepairImage},
    types::{AttemptKey, PinInfo, RepairApplyRequest, RepairSession},
};
use crate::{
    Value,
    error::{Code, Error, Result},
    protocol::Seed,
    storage,
};
use futures_util::{
    FutureExt,
    future::{LocalBoxFuture, Shared},
};
use serde::Serialize;
use std::{
    cell::RefCell,
    collections::BTreeSet,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc as std_mpsc,
    },
    thread::{self, JoinHandle},
};
use tokio::sync::oneshot;

fn stopped() -> Error {
    Error::new(Code::NodeNotOpen, "repair snapshot is retired")
}
fn value<T: Serialize>(item: T) -> Result<Value> {
    crate::wire::decode_payload(&crate::wire::encode_payload(&item)?)
}
fn fields(items: Vec<(&str, Value)>) -> Value {
    Value::Map(
        items
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect(),
    )
}
fn session_value(session: &RepairSession) -> Value {
    let mut items = vec![
        ("target", Value::from(session.target.as_str())),
        ("attempt", Value::from(session.attempt.as_str())),
        ("leader", Value::from(session.leader.as_str())),
        ("term", Value::from(session.term)),
    ];
    if let Some(seq) = session.seq {
        items.push(("seq", Value::from(seq)));
    }
    if let Some(hash) = session.hash {
        items.push(("hash", Value::Binary(hash.to_vec())));
    }
    fields(items)
}
fn error_entries(error: Error) -> Vec<(Value, Value)> {
    let mut items = vec![
        ("message".into(), Value::from(error.message)),
        (
            "code".into(),
            error
                .code
                .map_or(Value::Nil, |code| Value::from(code.number())),
        ),
        (
            "sqlCode".into(),
            error.sql_code.map_or(Value::Nil, Value::from),
        ),
    ];
    if let Some(stack) = error.stack {
        items.push(("stack".into(), Value::from(stack)));
    }
    items
}
fn err_reply(cid: u64, session: &RepairSession, error: Error) -> Value {
    let mut reply = error_entries(error);
    reply.push(("type".into(), "err".into()));
    reply.push(("cid".into(), cid.into()));
    reply.push(("session".into(), session_value(session)));
    Value::Map(reply)
}
fn ack_reply(cid: u64, session: &RepairSession, mut extra: Vec<(&str, Value)>) -> Value {
    let mut map: Vec<(Value, Value)> = extra.drain(..).map(|(k, v)| (k.into(), v)).collect();
    map.push(("type".into(), "ack".into()));
    map.push(("cid".into(), cid.into()));
    map.push(("session".into(), session_value(session)));
    Value::Map(map)
}
fn repair_result_value(
    cid: u64,
    session: &RepairSession,
    result: Option<Value>,
    error: Option<Error>,
) -> Value {
    let mut items = vec![
        ("cid", Value::from(cid)),
        ("session", session_value(session)),
    ];
    if let Some(result) = result {
        items.push(("result", result));
    }
    if let Some(error) = error {
        items.push(("error", Value::Map(error_entries(error))));
    }
    fields(items)
}

enum ReleaseReply {
    Async(oneshot::Sender<()>),
    Sync(std_mpsc::Sender<()>),
}
impl ReleaseReply {
    fn send(self) {
        match self {
            Self::Async(tx) => {
                let _ = tx.send(());
            }
            Self::Sync(tx) => {
                let _ = tx.send(());
            }
        }
    }
}

enum WorkerCmd {
    Pin {
        epoch: u64,
        path: PathBuf,
        seed: Seed,
        receipt: storage::Receipt,
        pages: u32,
        reply: oneshot::Sender<Result<PinInfo>>,
    },
    Inventory {
        epoch: u64,
        reply: oneshot::Sender<Result<Inventory>>,
    },
    Read {
        epoch: u64,
        group: u32,
        reply: oneshot::Sender<Result<PackedPages>>,
    },
    Release {
        epoch: Option<u64>,
        reply: ReleaseReply,
    },
    Shutdown,
}

fn worker_main(
    rx: std_mpsc::Receiver<WorkerCmd>,
    cancel_epoch: Arc<AtomicU64>,
    reader_open: Arc<AtomicBool>,
) {
    struct Active {
        epoch: u64,
        pages: u32,
        image: RepairImage,
    }
    let mut active: Option<Active> = None;
    let close_active = |active: &mut Option<Active>| {
        if let Some(prev) = active.take() {
            let _ = prev.image.close();
        }
        reader_open.store(false, Ordering::Release);
    };
    while let Ok(cmd) = rx.recv() {
        match cmd {
            WorkerCmd::Shutdown => {
                close_active(&mut active);
                break;
            }
            WorkerCmd::Release { epoch, reply } => {
                if active
                    .as_ref()
                    .is_some_and(|a| epoch.is_none_or(|target| a.epoch <= target))
                {
                    close_active(&mut active);
                }
                reply.send();
            }
            WorkerCmd::Pin {
                epoch,
                path,
                seed,
                receipt,
                pages,
                reply,
            } => {
                let is_current = || cancel_epoch.load(Ordering::Acquire) == epoch;
                if !is_current() {
                    let _ = reply.send(Err(stopped()));
                    continue;
                }
                close_active(&mut active);
                let result = (|| -> Result<(RepairImage, PinInfo)> {
                    let image = RepairImage::pin(&storage::database_paths(&path)?.apply, true)?;
                    if !is_current() {
                        let _ = image.close();
                        return Err(stopped());
                    }
                    let read = match image.with_db(|db| {
                        storage::check_generation(db, "monsterft_generation", &seed)?;
                        storage::read_apply(db)
                    }) {
                        Ok(read) => read,
                        Err(err) => {
                            let _ = image.close();
                            return Err(err);
                        }
                    };
                    if read.seq != receipt.seq || read.entry_hash != receipt.entry_hash {
                        let _ = image.close();
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "repair receipt coordinates differ",
                        ));
                    }
                    if !is_current() {
                        let _ = image.close();
                        return Err(stopped());
                    }
                    let info = PinInfo {
                        receipt: read,
                        info: image.info(),
                    };
                    Ok((image, info))
                })();
                match result {
                    Ok((image, info)) => {
                        active = Some(Active {
                            epoch,
                            pages,
                            image,
                        });
                        reader_open.store(true, Ordering::Release);
                        let _ = reply.send(Ok(info));
                    }
                    Err(err) => {
                        reader_open.store(false, Ordering::Release);
                        let _ = reply.send(Err(err));
                    }
                }
            }
            WorkerCmd::Inventory { epoch, reply } => {
                let Some(snapshot) = active.as_ref().filter(|a| a.epoch == epoch) else {
                    let _ = reply.send(Err(stopped()));
                    continue;
                };
                let check = || {
                    if cancel_epoch.load(Ordering::Acquire) != epoch {
                        Err(stopped())
                    } else {
                        Ok(())
                    }
                };
                let result = snapshot.image.inventory_sync(snapshot.pages, &check);
                let _ = reply.send(result);
            }
            WorkerCmd::Read {
                epoch,
                group,
                reply,
            } => {
                let Some(snapshot) = active.as_ref().filter(|a| a.epoch == epoch) else {
                    let _ = reply.send(Err(stopped()));
                    continue;
                };
                let check = || {
                    if cancel_epoch.load(Ordering::Acquire) != epoch {
                        Err(stopped())
                    } else {
                        Ok(())
                    }
                };
                let result = (|| -> Result<PackedPages> {
                    check()?;
                    let page_count = snapshot.image.info().page_count;
                    if u64::from(group) >= u64::from(page_count).div_ceil(u64::from(snapshot.pages))
                    {
                        return Err(Error::new(
                            Code::RpcIllegal,
                            "Apply repair group is outside the snapshot",
                        ));
                    }
                    snapshot.image.prepare_sync(&check)?;
                    let start = group * snapshot.pages + 1;
                    let count = snapshot.pages.min(page_count - start + 1);
                    let packed = snapshot.image.pages_packed(start, count)?;
                    check()?;
                    Ok(packed)
                })();
                let _ = reply.send(result);
            }
        }
    }
    close_active(&mut active);
}

type InventoryWork = Shared<LocalBoxFuture<'static, Result<Inventory>>>;
struct Snapshot {
    epoch: u64,
    session: RepairSession,
    pages: u32,
    info: PinInfo,
    inventory: RefCell<Option<InventoryWork>>,
}
struct WorkerHandle {
    tx: std_mpsc::Sender<WorkerCmd>,
    thread: Option<JoinHandle<()>>,
}
struct State {
    snapshot: Option<Rc<Snapshot>>,
    pinning: Option<(AttemptKey, u64)>,
    retired: BTreeSet<AttemptKey>,
    stopping: bool,
    worker: Option<WorkerHandle>,
    cancel_epoch: Arc<AtomicU64>,
    reader_open: Arc<AtomicBool>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            snapshot: None,
            pinning: None,
            retired: BTreeSet::new(),
            stopping: false,
            worker: None,
            cancel_epoch: Arc::new(AtomicU64::new(0)),
            reader_open: Arc::new(AtomicBool::new(false)),
        }
    }
}

#[derive(Clone)]
pub struct RepairDb2 {
    path: PathBuf,
    state: Rc<RefCell<State>>,
}
pub struct Dispatch {
    pub reply: Option<Value>,
    pub completion: Option<LocalBoxFuture<'static, Option<Value>>>,
}

impl RepairDb2 {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            state: Rc::default(),
        }
    }
    pub fn is_reader_open(&self) -> bool {
        self.state.borrow().reader_open.load(Ordering::Acquire)
    }
    fn ensure_worker(state: &mut State) -> Result<std_mpsc::Sender<WorkerCmd>> {
        if state.stopping {
            return Err(stopped());
        }
        if let Some(worker) = &state.worker {
            return Ok(worker.tx.clone());
        }
        let (tx, rx) = std_mpsc::channel();
        let cancel_epoch = state.cancel_epoch.clone();
        let reader_open = state.reader_open.clone();
        let thread = thread::Builder::new()
            .name("ft-repair-db2".into())
            .spawn(move || worker_main(rx, cancel_epoch, reader_open))
            .map_err(|err| {
                Error::new(
                    Code::SqliteError,
                    format!("repair DB2 worker thread spawn failed: {err}"),
                )
            })?;
        state.worker = Some(WorkerHandle {
            tx: tx.clone(),
            thread: Some(thread),
        });
        Ok(tx)
    }
    fn bump_epoch(state: &State) -> u64 {
        state.cancel_epoch.fetch_add(1, Ordering::AcqRel) + 1
    }
    pub fn close(&self) -> Result<()> {
        let worker = {
            let mut state = self.state.borrow_mut();
            state.stopping = true;
            if let Some(snapshot) = state.snapshot.take() {
                state.retired.insert(snapshot.session.key());
            }
            if let Some((key, _)) = state.pinning.take() {
                state.retired.insert(key);
            }
            Self::bump_epoch(&state);
            state.worker.take()
        };
        if let Some(mut worker) = worker {
            let _ = worker.tx.send(WorkerCmd::Shutdown);
            if let Some(handle) = worker.thread.take() {
                let _ = handle.join();
            }
        }
        Ok(())
    }
    fn active(&self, snapshot: &Rc<Snapshot>) -> Result<()> {
        let state = self.state.borrow();
        if !state.stopping
            && state
                .snapshot
                .as_ref()
                .is_some_and(|current| Rc::ptr_eq(current, snapshot))
        {
            Ok(())
        } else {
            Err(stopped())
        }
    }
    fn find(&self, session: &RepairSession) -> Result<Rc<Snapshot>> {
        let snapshot = self.state.borrow().snapshot.clone().ok_or_else(stopped)?;
        if !snapshot.session.same_attempt(session) {
            return Err(stopped());
        }
        if !snapshot.session.same_session(session) {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair snapshot boundary differs",
            ));
        }
        Ok(snapshot)
    }
    pub fn release(&self, session: &RepairSession) -> Result<()> {
        let (tx, epoch) = {
            let mut state = self.state.borrow_mut();
            let key = session.key();
            state.retired.insert(key.clone());
            let snap_epoch = state
                .snapshot
                .as_ref()
                .filter(|s| s.session.same_attempt(session))
                .map(|s| s.epoch);
            let pin_epoch = state
                .pinning
                .as_ref()
                .filter(|(k, _)| *k == key)
                .map(|(_, g)| *g);
            if snap_epoch.is_some() {
                state.snapshot = None;
            }
            if pin_epoch.is_some() {
                state.pinning = None;
            }
            let epoch = snap_epoch.or(pin_epoch);
            if epoch.is_some() {
                Self::bump_epoch(&state);
            }
            (state.worker.as_ref().map(|w| w.tx.clone()), epoch)
        };
        if let (Some(tx), Some(epoch)) = (tx, epoch) {
            let (reply_tx, reply_rx) = std_mpsc::channel();
            if tx
                .send(WorkerCmd::Release {
                    epoch: Some(epoch),
                    reply: ReleaseReply::Sync(reply_tx),
                })
                .is_ok()
            {
                let _ = reply_rx.recv();
            }
        }
        Ok(())
    }
    fn inventory(&self, snapshot: Rc<Snapshot>) -> Result<InventoryWork> {
        if let Some(work) = snapshot.inventory.borrow().clone() {
            return Ok(work);
        }
        let tx = {
            let mut state = self.state.borrow_mut();
            Self::ensure_worker(&mut state)?
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(WorkerCmd::Inventory {
            epoch: snapshot.epoch,
            reply: reply_tx,
        })
        .map_err(|_| Error::new(Code::SqliteError, "repair DB2 worker exited unexpectedly"))?;
        let work = async move {
            reply_rx.await.map_err(|_| {
                Error::new(Code::SqliteError, "repair DB2 worker exited unexpectedly")
            })?
        }
        .boxed_local()
        .shared();
        *snapshot.inventory.borrow_mut() = Some(work.clone());
        Ok(work)
    }
    pub fn receive(&self, request: RepairApplyRequest, seed: &Seed, busy: bool) -> Dispatch {
        let identity = request.identity();
        match request {
            RepairApplyRequest::RepairDb2Pin {
                cid,
                session,
                receipt,
                pages,
            } => {
                let key = session.key();
                let (epoch, tx) = {
                    let mut state = self.state.borrow_mut();
                    if state.stopping || state.retired.contains(&key) {
                        return Dispatch {
                            reply: Some(err_reply(cid, &session, stopped())),
                            completion: None,
                        };
                    }
                    if let Some(snapshot) = state.snapshot.clone() {
                        drop(state);
                        let res = (|| -> Result<PinInfo> {
                            if !snapshot.session.same_attempt(&session) {
                                return Err(stopped());
                            }
                            if !snapshot.session.same_session(&session) {
                                return Err(Error::new(
                                    Code::MonsterIllegal,
                                    "repair snapshot boundary differs",
                                ));
                            }
                            if snapshot.pages != pages
                                || snapshot.info.receipt.seq != receipt.seq
                                || snapshot.info.receipt.entry_hash != receipt.entry_hash
                            {
                                return Err(Error::new(
                                    Code::MonsterIllegal,
                                    "repair snapshot parameters differ",
                                ));
                            }
                            Ok(snapshot.info.clone())
                        })();
                        let reply = match res {
                            Ok(info) => match value(info) {
                                Ok(Value::Map(entries)) => {
                                    let mut map = entries;
                                    map.push(("type".into(), "ack".into()));
                                    map.push(("cid".into(), cid.into()));
                                    map.push(("session".into(), session_value(&session)));
                                    Value::Map(map)
                                }
                                Ok(_) => unreachable!(),
                                Err(err) => err_reply(cid, &session, err),
                            },
                            Err(err) => err_reply(cid, &session, err),
                        };
                        return Dispatch {
                            reply: Some(reply),
                            completion: None,
                        };
                    }
                    if busy || state.pinning.is_some() {
                        return Dispatch {
                            reply: Some(err_reply(
                                cid,
                                &session,
                                Error::new(
                                    Code::MonsterIllegal,
                                    "repair pin overlaps unfinished Apply work",
                                ),
                            )),
                            completion: None,
                        };
                    }
                    let tx = match Self::ensure_worker(&mut state) {
                        Ok(tx) => tx,
                        Err(err) => {
                            return Dispatch {
                                reply: Some(err_reply(cid, &session, err)),
                                completion: None,
                            };
                        }
                    };
                    let epoch = Self::bump_epoch(&state);
                    state.pinning = Some((key.clone(), epoch));
                    (epoch, tx)
                };
                let (reply_tx, reply_rx) = oneshot::channel();
                if tx
                    .send(WorkerCmd::Pin {
                        epoch,
                        path: self.path.clone(),
                        seed: *seed,
                        receipt,
                        pages,
                        reply: reply_tx,
                    })
                    .is_err()
                {
                    let mut state = self.state.borrow_mut();
                    if state.pinning.as_ref().is_some_and(|(_, g)| *g == epoch) {
                        state.pinning = None;
                    }
                    return Dispatch {
                        reply: Some(err_reply(
                            cid,
                            &session,
                            Error::new(Code::SqliteError, "repair DB2 worker exited unexpectedly"),
                        )),
                        completion: None,
                    };
                }
                let owner = self.clone();
                Dispatch {
                    reply: None,
                    completion: Some(
                        async move {
                            let res = reply_rx.await.unwrap_or_else(|_| {
                                Err(Error::new(
                                    Code::SqliteError,
                                    "repair DB2 worker exited unexpectedly",
                                ))
                            });
                            let mut state = owner.state.borrow_mut();
                            if state.pinning.as_ref().is_some_and(|(_, g)| *g == epoch) {
                                state.pinning = None;
                            }
                            if state.stopping {
                                return None;
                            }
                            if state.retired.contains(&key)
                                || state.cancel_epoch.load(Ordering::Acquire) != epoch
                            {
                                return Some(err_reply(cid, &session, stopped()));
                            }
                            match res {
                                Ok(info) => {
                                    state.snapshot = Some(Rc::new(Snapshot {
                                        epoch,
                                        session: session.clone(),
                                        pages,
                                        info: info.clone(),
                                        inventory: RefCell::new(None),
                                    }));
                                    match value(info) {
                                        Ok(Value::Map(mut entries)) => {
                                            entries.push(("type".into(), "ack".into()));
                                            entries.push(("cid".into(), cid.into()));
                                            entries
                                                .push(("session".into(), session_value(&session)));
                                            Some(Value::Map(entries))
                                        }
                                        Ok(_) => unreachable!(),
                                        Err(err) => Some(err_reply(cid, &session, err)),
                                    }
                                }
                                Err(err) => Some(err_reply(cid, &session, err)),
                            }
                        }
                        .boxed_local(),
                    ),
                }
            }
            RepairApplyRequest::RepairDb2Release { cid, session } => {
                let (tx, epoch) = {
                    let mut state = self.state.borrow_mut();
                    let key = session.key();
                    state.retired.insert(key.clone());
                    let snap_epoch = state
                        .snapshot
                        .as_ref()
                        .filter(|s| s.session.same_attempt(&session))
                        .map(|s| s.epoch);
                    let pin_epoch = state
                        .pinning
                        .as_ref()
                        .filter(|(k, _)| *k == key)
                        .map(|(_, g)| *g);
                    if snap_epoch.is_some() {
                        state.snapshot = None;
                    }
                    if pin_epoch.is_some() {
                        state.pinning = None;
                    }
                    let epoch = snap_epoch.or(pin_epoch);
                    if epoch.is_some() {
                        Self::bump_epoch(&state);
                    }
                    (state.worker.as_ref().map(|w| w.tx.clone()), epoch)
                };
                if let (Some(tx), Some(epoch)) = (tx, epoch) {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    if tx
                        .send(WorkerCmd::Release {
                            epoch: Some(epoch),
                            reply: ReleaseReply::Async(reply_tx),
                        })
                        .is_ok()
                    {
                        let owner = self.clone();
                        return Dispatch {
                            reply: None,
                            completion: Some(
                                async move {
                                    let _ = reply_rx.await;
                                    if owner.state.borrow().stopping {
                                        return None;
                                    }
                                    Some(ack_reply(cid, &session, vec![]))
                                }
                                .boxed_local(),
                            ),
                        };
                    }
                }
                Dispatch {
                    reply: Some(ack_reply(cid, &session, vec![])),
                    completion: None,
                }
            }
            RepairApplyRequest::RepairDb2Inventory { cid, session } => {
                let snapshot = match self.find(&session) {
                    Ok(snapshot) => snapshot,
                    Err(err) => {
                        return Dispatch {
                            reply: Some(err_reply(cid, &session, err)),
                            completion: None,
                        };
                    }
                };
                let work = match self.inventory(snapshot.clone()) {
                    Ok(work) => work,
                    Err(err) => {
                        return Dispatch {
                            reply: Some(err_reply(cid, &session, err)),
                            completion: None,
                        };
                    }
                };
                let owner = self.clone();
                let completion = async move {
                    let result = work.await;
                    if owner.active(&snapshot).is_err() {
                        return None;
                    }
                    let result = result.and_then(value);
                    let (result, error) = match result {
                        Ok(value) => (Some(value), None),
                        Err(error) => (None, Some(error)),
                    };
                    Some(fields(vec![
                        ("type", "repair_db2_inventory_result".into()),
                        (
                            "reply",
                            repair_result_value(identity.cid, &identity.session, result, error),
                        ),
                    ]))
                }
                .boxed_local();
                Dispatch {
                    reply: Some(fields(vec![
                        ("type", "ack".into()),
                        ("cid", cid.into()),
                        ("accepted", true.into()),
                    ])),
                    completion: Some(completion),
                }
            }
            RepairApplyRequest::RepairDb2Read {
                cid,
                session,
                group,
            } => {
                let snapshot = match self.find(&session) {
                    Ok(snapshot) => snapshot,
                    Err(err) => {
                        return Dispatch {
                            reply: Some(err_reply(cid, &session, err)),
                            completion: None,
                        };
                    }
                };
                let page_count = snapshot.info.info.page_count;
                if u64::from(group) >= u64::from(page_count).div_ceil(u64::from(snapshot.pages)) {
                    return Dispatch {
                        reply: Some(err_reply(
                            cid,
                            &session,
                            Error::new(
                                Code::RpcIllegal,
                                "Apply repair group is outside the snapshot",
                            ),
                        )),
                        completion: None,
                    };
                }
                let tx = {
                    let mut state = self.state.borrow_mut();
                    match Self::ensure_worker(&mut state) {
                        Ok(tx) => tx,
                        Err(err) => {
                            return Dispatch {
                                reply: Some(err_reply(cid, &session, err)),
                                completion: None,
                            };
                        }
                    }
                };
                let (reply_tx, reply_rx) = oneshot::channel();
                if tx
                    .send(WorkerCmd::Read {
                        epoch: snapshot.epoch,
                        group,
                        reply: reply_tx,
                    })
                    .is_err()
                {
                    return Dispatch {
                        reply: Some(err_reply(
                            cid,
                            &session,
                            Error::new(Code::SqliteError, "repair DB2 worker exited unexpectedly"),
                        )),
                        completion: None,
                    };
                }
                let owner = self.clone();
                Dispatch {
                    reply: None,
                    completion: Some(
                        async move {
                            let res = reply_rx.await.unwrap_or_else(|_| {
                                Err(Error::new(
                                    Code::SqliteError,
                                    "repair DB2 worker exited unexpectedly",
                                ))
                            });
                            if owner.state.borrow().stopping {
                                return None;
                            }
                            if owner.active(&snapshot).is_err() {
                                return Some(err_reply(cid, &session, stopped()));
                            }
                            match res {
                                Ok(packed) => Some(ack_reply(
                                    cid,
                                    &session,
                                    vec![
                                        ("start", packed.start.into()),
                                        ("count", packed.count.into()),
                                        ("kinds", Value::Binary(packed.kinds.to_vec())),
                                        ("pages", Value::Binary(packed.pages.to_vec())),
                                    ],
                                )),
                                Err(err) => Some(err_reply(cid, &session, err)),
                            }
                        }
                        .boxed_local(),
                    ),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repair::types::RepairResult;

    #[test]
    fn manual_repair_values_match_serde_without_panicking() {
        let session = RepairSession {
            target: "c".into(),
            attempt: "a".repeat(32),
            leader: "a".into(),
            term: 3,
            seq: Some(9),
            hash: Some([7; 16]),
        };
        assert_eq!(session_value(&session), value(&session).unwrap());

        let mut error = Error::new(Code::RepairFailed, "boom");
        error.sql_code = Some(11);
        error.stack = Some("trace".into());
        assert_eq!(
            Value::Map(error_entries(error.clone())),
            value(error.clone()).unwrap()
        );

        let result = RepairResult {
            cid: 42,
            session: session.clone(),
            result: Some(fields(vec![("ok", true.into())])),
            error: None,
        };
        assert_eq!(
            repair_result_value(
                result.cid,
                &result.session,
                result.result.clone(),
                result.error.clone(),
            ),
            value(result).unwrap()
        );

        let err_result = RepairResult {
            cid: 43,
            session: session.clone(),
            result: None,
            error: Some(error),
        };
        assert_eq!(
            repair_result_value(
                err_result.cid,
                &err_result.session,
                err_result.result.clone(),
                err_result.error.clone(),
            ),
            value(err_result).unwrap()
        );
    }
}
