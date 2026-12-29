//! Offline installation and the separate notification after normal activation.
use super::{
    pages::{self, Db1LogWriter, Db2Manifest, ImageInfo, PageFormat, RepairImage, RepairWriter},
    types::*,
};
use crate::{
    Value,
    error::{Code, Error, Result},
    gate::{random_id, random_u64},
    local,
    protocol::{Envelope, Status},
    rpc::Rpc,
    storage, wire,
};
use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};

const DB2_READ_CONCURRENCY: usize = 4;
use serde::{Deserialize, Serialize};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc, time::Duration};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time::Instant,
};

#[derive(Clone, Debug)]
pub struct RepairContext {
    pub id: String,
    pub reason: Error,
}
#[derive(Clone, Debug)]
pub struct PreparedRepair {
    pub context: RepairContext,
    pub settings: RepairSettings,
    pub deadline: Instant,
}

pub(crate) struct Outgoing {
    pub to: String,
    pub cid: u64,
    pub frame: bytes::Bytes,
}
struct Pending {
    to: String,
    reply: oneshot::Sender<Result<Value>>,
}
struct TargetState {
    id: String,
    nodes: Vec<String>,
    prepared: PreparedRepair,
    attempt: String,
    next_cid: u64,
    session: Option<RepairSession>,
    admission: Option<RepairSession>,
    observed_term: i64,
    active: bool,
    failure: Option<Error>,
    requests: BTreeMap<u64, Pending>,
    outgoing: mpsc::Sender<Outgoing>,
    changed: Rc<Notify>,
}
#[derive(Clone)]
pub(crate) struct RepairTarget(Rc<RefCell<TargetState>>);

fn failure(code: Code, message: &str) -> Error {
    Error::new(code, message)
}
fn value<T: Serialize>(item: &T) -> Result<Value> {
    wire::decode_payload(&wire::encode_payload(item)?)
}
fn field<'a>(message: &'a Value, name: &str) -> Option<&'a Value> {
    local::field(message, name)
}
fn decode<T: serde::de::DeserializeOwned>(message: Value) -> Result<T> {
    local::decode_value(message)
}
fn map(fields: Vec<(&str, Value)>) -> Value {
    Value::Map(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
fn envelope(id: &str, nodes: &[String], frame: &[u8]) -> Result<Value> {
    let envelope: Envelope<Value> = wire::decode_frame(frame)?;
    let from = field(&envelope.message, "from").and_then(Value::as_str);
    if envelope.to != id
        || from.is_none_or(|from| from == id || !nodes.iter().any(|node| node == from))
    {
        return Err(failure(Code::RpcIllegal, "repair envelope is illegal"));
    }
    Ok(envelope.message)
}
fn frame(
    id: &str,
    to: &str,
    kind: &str,
    cid: u64,
    fields: Vec<(&str, Value)>,
) -> Result<bytes::Bytes> {
    let mut message = vec![
        ("from", id.into()),
        ("type", kind.into()),
        ("cid", cid.into()),
    ];
    message.extend(fields);
    wire::encode_frame(&Envelope {
        to: to.to_owned(),
        message: map(message),
    })
}
fn response_error(message: &Value) -> Result<Error> {
    decode(field(message, "error").unwrap_or(message).clone())
}
fn transient(error: &Error) -> bool {
    matches!(error.code, Some(Code::RpcTimeout | Code::SendError))
}

impl RepairTarget {
    pub(crate) fn new(
        id: String,
        nodes: Vec<String>,
        prepared: PreparedRepair,
        outgoing: mpsc::Sender<Outgoing>,
    ) -> Result<Self> {
        Ok(Self(Rc::new(RefCell::new(TargetState {
            id,
            nodes,
            prepared,
            attempt: random_id()?,
            next_cid: random_u64()?,
            session: None,
            admission: None,
            observed_term: -1,
            active: true,
            failure: None,
            requests: BTreeMap::new(),
            outgoing,
            changed: Rc::new(Notify::new()),
        }))))
    }
    pub(crate) fn deadline(&self) -> Instant {
        self.0.borrow().prepared.deadline
    }
    fn check(&self) -> Result<()> {
        if !self.0.borrow().active {
            return Err(self
                .0
                .borrow()
                .failure
                .clone()
                .unwrap_or_else(|| failure(Code::NodeNotOpen, "repair is retired")));
        }
        if Instant::now() >= self.deadline() {
            let error = failure(Code::RepairTimeout, "online repair deadline expired");
            self.close(error.clone());
            return Err(error);
        }
        Ok(())
    }
    async fn yield_work(&self) -> Result<()> {
        self.check()?;
        tokio::task::yield_now().await;
        self.check()
    }
    pub(crate) fn close(&self, error: Error) {
        let mut state = self.0.borrow_mut();
        if !state.active {
            return;
        }
        state.active = false;
        state.failure = Some(error.clone());
        for (_, pending) in std::mem::take(&mut state.requests) {
            let _ = pending.reply.send(Err(error.clone()));
        }
        state.changed.notify_waiters();
    }
    pub(crate) fn send_failed(&self, cid: u64, error: Error) {
        if let Some(pending) = self.0.borrow_mut().requests.remove(&cid) {
            let _ = pending.reply.send(Err(error.with_code(Code::SendError)));
        }
    }
    pub(crate) fn receive(&self, frame: &[u8]) -> Result<()> {
        let mut state = self.0.borrow_mut();
        if !state.active {
            return Ok(());
        }
        let message = envelope(&state.id, &state.nodes, frame)?;
        let kind = local::kind(&message)?;
        if matches!(kind, "append" | "vote_request" | "commit")
            && let Ok(rpc) = Rpc::parse(message.clone())
            && let Some(term) = rpc.term()
        {
            state.observed_term = state.observed_term.max(term);
            if state
                .session
                .as_ref()
                .or(state.admission.as_ref())
                .is_some_and(|session| term > session.term)
            {
                drop(state);
                self.close(failure(Code::TermDiff, "repair term changed"));
                return Ok(());
            }
        }
        let Some(cid) = field(&message, "cid")
            .and_then(Value::as_u64)
            .filter(|cid| *cid >= 1)
        else {
            return Ok(());
        };
        let from = field(&message, "from").and_then(Value::as_str).unwrap();
        if state
            .requests
            .get(&cid)
            .is_none_or(|request| request.to != from)
        {
            return Ok(());
        }
        let pending = state.requests.remove(&cid).unwrap();
        let result = match kind {
            "ack" => Ok(message),
            "err" => Err(response_error(&message).unwrap_or_else(|err| err)),
            _ => Err(failure(Code::RpcIllegal, "repair response type is illegal")),
        };
        let _ = pending.reply.send(result);
        Ok(())
    }
    async fn wait(&self) -> Result<()> {
        self.check()?;
        let (delay, notify) = {
            let state = self.0.borrow();
            (state.prepared.settings.retryms, state.changed.clone())
        };
        tokio::select! {_=tokio::time::sleep(Duration::from_millis(delay))=>{},_=notify.notified()=>{}}
        self.check()
    }
    async fn request(
        &self,
        to: &str,
        kind: &str,
        fields: Vec<(&str, Value)>,
        retry: bool,
    ) -> Result<Value> {
        loop {
            self.check()?;
            let (cid, rx, deadline) = {
                let mut state = self.0.borrow_mut();
                let cid = state.next_cid;
                state.next_cid = if cid == u64::MAX { 1 } else { cid + 1 };
                let pages = matches!(kind, "repair_read_db1" | "repair_read_db2");
                let timeout = state
                    .prepared
                    .settings
                    .rpc_timeout
                    .saturating_mul(if pages { state.nodes.len() as u64 } else { 1 });
                let deadline =
                    (Instant::now() + Duration::from_millis(timeout)).min(state.prepared.deadline);
                let (reply, rx) = oneshot::channel();
                let frame = frame(&state.id, to, kind, cid, fields.clone())?;
                state.requests.insert(
                    cid,
                    Pending {
                        to: to.to_owned(),
                        reply,
                    },
                );
                if state
                    .outgoing
                    .try_send(Outgoing {
                        to: to.to_owned(),
                        cid,
                        frame,
                    })
                    .is_err()
                {
                    state.requests.remove(&cid);
                    return Err(failure(Code::SendError, "repair transport stopped"));
                }
                (cid, rx, deadline)
            };
            let result = match tokio::time::timeout_at(deadline, rx).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(failure(Code::NodeNotOpen, "repair request retired")),
                Err(_) => Err(Error::new(Code::RpcTimeout, format!("{kind} timeout"))),
            };
            self.0.borrow_mut().requests.remove(&cid);
            self.check()?;
            match result {
                Err(error) if retry && transient(&error) => self.wait().await?,
                result => return result,
            }
        }
    }
    async fn inventory(&self) -> Result<Option<LocalInventory>> {
        self.check()?;
        let settings = self.0.borrow().prepared.settings.clone();
        let image = RepairImage::pin(
            storage::database_paths(&settings.database_path)?.apply,
            true,
        );
        let result = async {
            let image = image?;
            let inventory = image
                .target_inventory(settings.repair_pages, &|| self.check())
                .await?;
            Ok::<_, Error>(LocalInventory {
                info: image.info(),
                hashes: inventory.hashes,
            })
        }
        .await;
        self.check()?;
        Ok(result.ok())
    }
    async fn admit(&self) -> Result<RepairSession> {
        loop {
            self.check()?;
            let nodes = {
                let state = self.0.borrow();
                state
                    .nodes
                    .iter()
                    .filter(|id| **id != state.id)
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let responses = join_all(
                nodes
                    .iter()
                    .map(|id| self.request(id, "repair_discover", vec![], false)),
            )
            .await;
            let mut by_leader = BTreeMap::<String, i64>::new();
            for reply in responses.into_iter().flatten() {
                let Some(leader) = field(&reply, "leader").and_then(Value::as_str) else {
                    continue;
                };
                let Some(term) = field(&reply, "term")
                    .and_then(Value::as_i64)
                    .filter(|term| *term >= 0)
                else {
                    continue;
                };
                if !nodes.iter().any(|id| id == leader) {
                    continue;
                }
                by_leader
                    .entry(leader.to_owned())
                    .and_modify(|existing| *existing = (*existing).max(term))
                    .or_insert(term);
            }
            let mut leaders: Vec<_> = by_leader.into_iter().collect();
            leaders.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
            for (leader, term) in leaders {
                let (id, attempt, pages, observed) = {
                    let state = self.0.borrow();
                    (
                        state.id.clone(),
                        state.attempt.clone(),
                        state.prepared.settings.repair_pages,
                        state.observed_term,
                    )
                };
                if term < observed {
                    continue;
                }
                let result = self
                    .request(
                        &leader,
                        "repair_request",
                        vec![
                            ("term", term.into()),
                            ("attempt", attempt.clone().into()),
                            ("repairPages", pages.into()),
                        ],
                        true,
                    )
                    .await;
                match result {
                    Ok(reply) => {
                        self.check()?;
                        if field(&reply, "accepted").and_then(Value::as_bool) != Some(true)
                            || field(&reply, "attempt").and_then(Value::as_str)
                                != Some(attempt.as_str())
                            || field(&reply, "leader").and_then(Value::as_str)
                                != Some(leader.as_str())
                            || field(&reply, "term").and_then(Value::as_i64) != Some(term)
                        {
                            return Err(failure(
                                Code::RpcIllegal,
                                "repair admission response is illegal",
                            ));
                        }
                        if term < self.0.borrow().observed_term {
                            continue;
                        }
                        let session = RepairSession {
                            target: id,
                            attempt,
                            leader,
                            term,
                            seq: None,
                            hash: None,
                        };
                        self.0.borrow_mut().admission = Some(session.clone());
                        return Ok(session);
                    }
                    Err(error)
                        if matches!(
                            error.code,
                            Some(Code::NotLeader | Code::TermDiff | Code::RepairBusy)
                        ) => {}
                    Err(error) => return Err(error),
                }
            }
            self.wait().await?;
        }
    }
    async fn status(&self, admission: &RepairSession) -> Result<RepairStatus> {
        loop {
            let reply = self
                .request(
                    &admission.leader,
                    "repair_status",
                    vec![
                        ("attempt", admission.attempt.clone().into()),
                        ("term", admission.term.into()),
                    ],
                    true,
                )
                .await?;
            if field(&reply, "pending").and_then(Value::as_bool) == Some(true) {
                self.wait().await?;
                continue;
            }
            let status: RepairStatus = decode(reply)?;
            status.session.validate(true)?;
            status.boundary.validate()?;
            validate_info(&status.db2.info)?;
            let repair_pages = self.0.borrow().prepared.settings.repair_pages;
            let group_count =
                u64::from(status.db2.info.page_count).div_ceil(u64::from(repair_pages));
            if !status.session.same_attempt(admission)
                || status.session.seq != Some(status.boundary.seq)
                || status.session.hash != Some(status.boundary.hash)
                || status.boundary.receipt.seq < 0
                || !status.db2.info.page_size.is_power_of_two()
                || status.db2.repair_pages != repair_pages
                || status.db2.hashes.len() as u64 != group_count
            {
                return Err(failure(Code::RpcIllegal, "repair status is illegal"));
            }
            self.0.borrow_mut().session = Some(status.session.clone());
            return Ok(status);
        }
    }
    async fn read_db1(
        &self,
        session: &RepairSession,
        to_seq: i64,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<LogReply> {
        let reply: LogReply = decode(
            self.request(
                &session.leader,
                "repair_read_db1",
                vec![
                    ("session", value(session)?),
                    ("toSeq", to_seq.into()),
                    ("maxEntries", max_entries.into()),
                    ("maxBytes", max_bytes.into()),
                ],
                true,
            )
            .await?,
        )?;
        if !reply.session.same_session(session) {
            return Err(failure(
                Code::RpcIllegal,
                "repair DB1 log reply session mismatch",
            ));
        }
        Ok(reply)
    }
    async fn read_db2(
        &self,
        session: &RepairSession,
        group: u32,
        start: u32,
        count: u32,
        page_size: u32,
        expected_hash: [u8; 16],
    ) -> Result<PackedPageReply> {
        let reply: PackedPageReply = decode(
            self.request(
                &session.leader,
                "repair_read_db2",
                vec![("group", group.into()), ("session", value(session)?)],
                true,
            )
            .await?,
        )?;
        if !reply.session.same_session(session)
            || reply.start != start
            || reply.count != count
            || reply.kinds.len() != count as usize
            || reply.pages.len() != count as usize * page_size as usize
        {
            return Err(failure(Code::RpcIllegal, "repair page response is illegal"));
        }
        let digest =
            pages::packed_group_digest(reply.start, reply.count, &reply.kinds, &reply.pages)?;
        if digest != expected_hash {
            return Err(failure(Code::RpcIllegal, "repair group digest mismatch"));
        }
        Ok(reply)
    }
    async fn install(
        &self,
        inventory: Option<LocalInventory>,
        status: &RepairStatus,
    ) -> Result<()> {
        self.check()?;
        let settings = self.0.borrow().prepared.settings.clone();
        let election = pages::read_preserved_election(&settings.database_path);
        let election_value = match &election {
            Some(election) => map(vec![
                ("term", election.term.into()),
                (
                    "votedFor",
                    election.voted_for.as_deref().map_or(Value::Nil, Into::into),
                ),
            ]),
            None => Value::Nil,
        };
        pages::write_repair_marker(
            &settings.database_path,
            &map(vec![
                ("session", value(&status.session)?),
                ("boundary", value(&status.boundary)?),
                ("election", election_value),
            ]),
        )?;
        self.yield_work().await?;
        let paths = storage::database_paths(&settings.database_path)?;
        let mut writers = Vec::with_capacity(storage::ProcRole::ALL.len());
        for role in storage::ProcRole::ALL {
            writers.push(Db1LogWriter::open(paths.proc(role))?);
            self.yield_work().await?;
        }
        let full = inventory.as_ref().is_none_or(|old| {
            old.info.page_size != status.db2.info.page_size
                || old.info.auto_vacuum != status.db2.info.auto_vacuum
        });
        let mut db2 = RepairWriter::open(
            &paths.apply,
            PageFormat {
                page_size: status.db2.info.page_size,
                auto_vacuum: status.db2.info.auto_vacuum,
            },
            full,
        )?;
        self.yield_work().await?;
        let mut to_seq = status.boundary.seq;
        let mut expected_hash = status.boundary.hash;
        loop {
            self.check()?;
            let reply = self
                .read_db1(
                    &status.session,
                    to_seq,
                    settings.rpc_max,
                    settings.rpc_max_bytes,
                )
                .await?;
            if reply.entries.is_empty() {
                if reply.done {
                    break;
                }
                return Err(failure(
                    Code::RpcIllegal,
                    "DB1 logical repair slice is empty before done",
                ));
            }
            for entry in &reply.entries {
                if entry.seq != to_seq {
                    return Err(failure(Code::RpcIllegal, "DB1 logical repair sequence gap"));
                }
                let log_row = crate::log::LogRow {
                    seq: entry.seq,
                    term: entry.term,
                    prev_hash: entry.prev_hash,
                    entry: entry.entry.clone(),
                    entry_hash: entry.entry_hash,
                };
                crate::log::verify_log_row(&log_row, Some(to_seq))
                    .map_err(|e| e.with_code(Code::RpcIllegal))?;
                if entry.entry_hash != expected_hash {
                    return Err(failure(
                        Code::RpcIllegal,
                        "DB1 logical repair hash chain mismatch",
                    ));
                }
                expected_hash = entry.prev_hash;
                to_seq -= 1;
            }
            for writer in &mut writers {
                self.check()?;
                writer.write_batch(&reply.entries)?;
            }
            if reply.done || to_seq < 0 {
                break;
            }
            self.yield_work().await?;
        }
        for writer in &mut writers {
            self.check()?;
            writer.finish()?;
            self.yield_work().await?;
        }
        let groups: Vec<u32> = if full {
            (0..status.db2.hashes.len() as u32).collect()
        } else {
            let old = inventory.as_ref().unwrap();
            status
                .db2
                .hashes
                .iter()
                .enumerate()
                .filter_map(|(i, hash)| {
                    (old.hashes.get(i).and_then(Option::as_ref) != Some(hash)).then_some(i as u32)
                })
                .collect()
        };
        let mut in_flight = FuturesUnordered::new();
        let mut next_idx = 0usize;
        let spawn_next = |next_idx: &mut usize, in_flight: &mut FuturesUnordered<_>| {
            if *next_idx >= groups.len() {
                return;
            }
            let group = groups[*next_idx];
            *next_idx += 1;
            let start = (u64::from(group) * u64::from(settings.repair_pages) + 1) as u32;
            let count = settings
                .repair_pages
                .min(status.db2.info.page_count - start + 1);
            let page_size = status.db2.info.page_size;
            let expected_hash = status.db2.hashes[group as usize];
            let target = self.clone();
            let session = status.session.clone();
            in_flight.push(async move {
                target
                    .read_db2(&session, group, start, count, page_size, expected_hash)
                    .await
            });
        };
        for _ in 0..DB2_READ_CONCURRENCY.min(groups.len()) {
            spawn_next(&mut next_idx, &mut in_flight);
        }
        while let Some(res) = in_flight.next().await {
            let reply = res?;
            self.check()?;
            db2.write_packed(reply.start, reply.count, &reply.pages)?;
            spawn_next(&mut next_idx, &mut in_flight);
        }
        self.check()?;
        db2.finish(status.db2.info.page_count)?;
        self.yield_work().await?;
        pages::finalize_repair_with_election(
            &settings.database_path,
            &Db2Manifest {
                page_count: status.db2.info.page_count,
                group_pages: settings.repair_pages,
                hashes: status.db2.hashes.clone(),
            },
            &status.boundary,
            election.as_ref(),
            &|| self.check(),
        )
        .await?;
        self.check()?;
        self.close(failure(Code::NodeNotOpen, "repair is retired"));
        pages::remove_repair_marker(&settings.database_path)
    }
    pub(crate) fn cancel(&self, error: Error) -> Option<Outgoing> {
        self.close(error);
        let mut state = self.0.borrow_mut();
        let session = state.session.as_ref().or(state.admission.as_ref())?.clone();
        let cid = state.next_cid;
        state.next_cid = if cid == u64::MAX { 1 } else { cid + 1 };
        let frame = frame(
            &state.id,
            &session.leader,
            "repair_cancel",
            cid,
            vec![("session", value(&session).ok()?)],
        )
        .ok()?;
        Some(Outgoing {
            to: session.leader,
            cid,
            frame,
        })
    }
    pub(crate) async fn run(&self) -> Result<RepairSession> {
        let result: Result<RepairSession> = async {
            let admission = self.admit().await?;
            let (inventory, status) = tokio::try_join!(self.inventory(), self.status(&admission))?;
            self.install(inventory, &status).await?;
            Ok(status.session)
        }
        .await;
        if let Err(error) = &result
            && let Some(outgoing) = self.cancel(error.clone())
        {
            let _ = self.0.borrow().outgoing.try_send(outgoing);
        }
        result
    }
}

struct LocalInventory {
    info: ImageInfo,
    hashes: Vec<Option<[u8; 16]>>,
}

#[derive(Deserialize)]
struct LogReply {
    session: RepairSession,
    entries: Vec<Db1LogEntry>,
    done: bool,
}
#[derive(Deserialize)]
struct PackedPageReply {
    session: RepairSession,
    start: u32,
    count: u32,
    #[serde(deserialize_with = "crate::binary::bytes")]
    kinds: bytes::Bytes,
    #[serde(deserialize_with = "crate::binary::bytes")]
    pages: bytes::Bytes,
}

pub(crate) struct RepairInstalled {
    id: String,
    nodes: Vec<String>,
    session: RepairSession,
    settings: RepairSettings,
    cid: Option<u64>,
    next_cid: u64,
    pub(crate) deadline: Option<Instant>,
    active: bool,
}
impl RepairInstalled {
    pub(crate) fn new(
        id: String,
        nodes: Vec<String>,
        session: RepairSession,
        settings: RepairSettings,
    ) -> Result<Self> {
        Ok(Self {
            id,
            nodes,
            session,
            settings,
            cid: None,
            next_cid: random_u64()?,
            deadline: Some(Instant::now()),
            active: true,
        })
    }
    pub(crate) fn change(&mut self, status: &Status) {
        if status.term > self.session.term
            || (status.term == self.session.term
                && status
                    .leader
                    .as_ref()
                    .is_some_and(|id| id != &self.session.leader))
        {
            self.close();
        }
    }
    fn close(&mut self) {
        self.active = false;
        self.cid = None;
        self.deadline = None;
    }
    fn retry(&mut self) {
        if self.active {
            self.cid = None;
            self.deadline = Some(Instant::now() + Duration::from_millis(self.settings.retryms));
        }
    }
    pub(crate) fn send_failed(&mut self, cid: u64) {
        if self.cid == Some(cid) {
            self.retry();
        }
    }
    pub(crate) fn on_time(&mut self) -> Result<Option<Outgoing>> {
        if !self.active
            || self
                .deadline
                .is_none_or(|deadline| deadline > Instant::now())
        {
            return Ok(None);
        }
        if self.cid.is_some() {
            self.retry();
            return Ok(None);
        }
        let cid = self.next_cid;
        self.next_cid = if cid == u64::MAX { 1 } else { cid + 1 };
        let outgoing = Outgoing {
            to: self.session.leader.clone(),
            frame: frame(
                &self.id,
                &self.session.leader,
                "repair_installed",
                cid,
                vec![("session", value(&self.session)?)],
            )?,
            cid,
        };
        self.cid = Some(cid);
        self.deadline = Some(Instant::now() + Duration::from_millis(self.settings.rpc_timeout));
        Ok(Some(outgoing))
    }
    pub(crate) fn receive(&mut self, frame: &[u8]) -> bool {
        if !self.active {
            return false;
        }
        let Ok(message) = envelope(&self.id, &self.nodes, frame) else {
            return false;
        };
        if field(&message, "cid").and_then(Value::as_u64) != self.cid
            || field(&message, "from").and_then(Value::as_str) != Some(self.session.leader.as_str())
        {
            return false;
        }
        match local::kind(&message) {
            Ok("ack") => self.close(),
            Ok("err") => {
                let code = response_error(&message).ok().and_then(|e| e.code);
                if matches!(
                    code,
                    Some(Code::NotLeader | Code::TermDiff | Code::RepairFailed)
                ) {
                    self.close();
                } else {
                    self.retry();
                }
            }
            _ => return false,
        }
        true
    }
}

#[cfg(test)]
#[path = "../../test/repair_target.rs"]
mod tests;
