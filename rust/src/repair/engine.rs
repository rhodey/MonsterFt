//! Donor coordination and deterministic repair continuations.
use super::{db1::RepairDb1, pages::ImageInfo, types::*};
use crate::{
    Value,
    engine::{AppendKind, Context, Engine, Replication, Task},
    error::{Code, Error, Result},
    executor::TimerId,
    local,
    protocol::{Entry, Hash, State},
    rpc::{Output, OutputMessage},
    storage::{REPAIR_NONE, Receipt},
    wire,
};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

fn failed(message: impl Into<String>) -> Error {
    Error::new(Code::RepairFailed, message)
}
fn transient(error: &Error) -> bool {
    matches!(error.code, Some(Code::RpcTimeout | Code::SendError))
}
fn value<T: Serialize>(item: &T) -> Result<Value> {
    wire::decode_payload(&wire::encode_payload(item)?)
}
fn decode<T: serde::de::DeserializeOwned>(item: Value) -> Result<T> {
    local::decode_value(item)
}
fn fields(items: impl IntoIterator<Item = (&'static str, Value)>) -> Value {
    Value::Map(items.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
fn add(map: &mut Value, name: &str, item: Value) {
    let Value::Map(entries) = map else {
        unreachable!("encoded message is a map")
    };
    if let Some((_, v)) = entries.iter_mut().find(|(k, _)| k.as_str() == Some(name)) {
        *v = item
    } else {
        entries.push((name.into(), item));
    }
}
fn context_key(report: &RepairReport) -> (i64, Option<Hash>, u32, u32, u8) {
    (
        report.receipt.seq,
        report.receipt.entry_hash,
        report.info.page_count,
        report.info.page_size,
        report.info.auto_vacuum,
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Draining,
    Committing,
    Pinning,
    Voting,
    Ready,
}
#[derive(Clone, Debug)]
pub(crate) struct Donor {
    pub session: RepairSession,
    phase: Phase,
    pages: u32,
    reports: BTreeMap<String, Option<RepairReport>>,
    pinned: BTreeSet<String>,
    unavailable: BTreeSet<String>,
    timer: TimerId,
    boundary: Option<RepairBoundary>,
    db2: Option<Db2Info>,
    sources: Vec<Vec<String>>,
    context: Option<(i64, Option<Hash>, u32, u32, u8)>,
    nominee: Option<String>,
}
impl Donor {
    pub fn blocks_commands(&self) -> bool {
        matches!(
            self.phase,
            Phase::Draining | Phase::Committing | Phase::Pinning
        )
    }
}
#[derive(Clone, Debug)]
pub(crate) struct LocalRepair {
    session: RepairSession,
    pub blocked: bool,
    info: Option<PinInfo>,
    db1: Option<ImageInfo>,
    report: Option<RepairReport>,
    failed: bool,
    pin_cid: Option<u64>,
    inventory_cid: Option<u64>,
    prepare_cid: Option<u64>,
    timer: Option<TimerId>,
}
#[derive(Clone, Debug)]
struct Ready {
    session: RepairSession,
    success: bool,
    error: Option<Error>,
}
#[derive(Clone, Debug)]
pub(crate) struct NextRepair {
    target: String,
    pub next: String,
    pub due: bool,
}
#[derive(Clone, Debug)]
struct Fetch {
    session: RepairSession,
    group: u32,
    sources: Vec<String>,
    index: usize,
    to: String,
    cid: u64,
    transient: Option<Error>,
}
#[derive(Clone, Debug)]
enum RequestAction {
    Report {
        session: RepairSession,
        message: Value,
    },
    Release {
        to: String,
        session: RepairSession,
    },
    Fetch(Fetch),
}
#[derive(Clone, Debug)]
pub(crate) struct Pending {
    to: String,
    timer: TimerId,
    action: RequestAction,
}
#[derive(Clone, Debug)]
enum ReadAction {
    Direct { to: String, cid: u64 },
    Fetch(Box<Fetch>),
}
#[derive(Clone, Debug)]
pub(crate) struct Read {
    session: RepairSession,
    action: ReadAction,
}
#[derive(Clone, Debug)]
pub(crate) struct Release {
    session: RepairSession,
    remote: Option<(String, u64)>,
}
#[derive(Clone, Debug)]
struct FollowerRelease {
    session: RepairSession,
    timer: Option<TimerId>,
    delay: u64,
}
#[derive(Clone, Debug)]
pub enum RepairTask {
    Input(DecodedRepairInput),
    Timeout(u64),
    Expire(RepairSession),
    ExpireLocal(RepairSession),
    Report {
        session: RepairSession,
        message: Value,
    },
    Release(String),
}
pub(crate) struct RepairState {
    pub donor: Option<Donor>,
    pub local: Option<LocalRepair>,
    pub requests: BTreeMap<u64, Pending>,
    pub reads: BTreeMap<u64, Read>,
    pub releases: BTreeMap<u64, Release>,
    retired: BTreeSet<AttemptKey>,
    retired_watermark: Option<(i64, String, i64)>,
    followers: BTreeMap<String, FollowerRelease>,
    ready: Option<Ready>,
    pub next: Option<NextRepair>,
    pin_after_commit: Option<RepairSession>,
    pub last_receipt: Receipt,
}
impl RepairState {
    pub fn new(receipt: Receipt) -> Self {
        Self {
            donor: None,
            local: None,
            requests: BTreeMap::new(),
            reads: BTreeMap::new(),
            releases: BTreeMap::new(),
            retired: BTreeSet::new(),
            retired_watermark: None,
            followers: BTreeMap::new(),
            ready: None,
            next: None,
            pin_after_commit: None,
            last_receipt: receipt,
        }
    }
}

impl Engine {
    fn repair_output<T: Serialize>(
        &self,
        ctx: &mut Context<'_>,
        to: &str,
        message: &T,
    ) -> Result<()> {
        ctx.outputs.push(Output {
            to: to.into(),
            message: OutputMessage::Repair(value(message)?),
        });
        Ok(())
    }
    fn repair_send(&self, ctx: &mut Context<'_>, to: &str, mut message: Value) -> Result<()> {
        add(&mut message, "from", self.id.clone().into());
        self.repair_output(ctx, to, &message)
    }
    fn repair_ack(&self, ctx: &mut Context<'_>, to: &str, cid: u64, mut data: Value) -> Result<()> {
        add(&mut data, "type", "ack".into());
        add(&mut data, "cid", cid.into());
        add(&mut data, "term", self.term.into());
        self.repair_send(ctx, to, data)
    }
    fn repair_empty_ack(&self, ctx: &mut Context<'_>, to: &str, cid: u64) -> Result<()> {
        self.repair_ack(ctx, to, cid, Value::Map(vec![]))
    }
    fn repair_request(
        &mut self,
        ctx: &mut Context<'_>,
        to: String,
        mut message: Value,
        action: RequestAction,
    ) -> Result<()> {
        let cid = self.next_rpc_cid();
        add(&mut message, "cid", cid.into());
        let timer = ctx.executor.after(
            self.rpc_timeout(),
            Task::Repair(RepairTask::Timeout(cid)),
            0,
        )?;
        self.repair.requests.insert(
            cid,
            Pending {
                to: to.clone(),
                timer,
                action,
            },
        );
        self.repair_send(ctx, &to, message)
    }
    pub(crate) fn after_commit(&mut self, repair1: &RepairDb1) -> Result<()> {
        if let Some(session) = self.repair.pin_after_commit.take() {
            repair1.pin(session)?;
        }
        Ok(())
    }
    fn is_repair_retired(&self, session: &RepairSession) -> bool {
        if self.repair.retired.contains(&session.key()) {
            return true;
        }
        self.repair
            .retired_watermark
            .as_ref()
            .is_some_and(|(term, leader, seq)| {
                *term == session.term
                    && *leader == session.leader
                    && session.seq.is_some_and(|s| s <= *seq)
            })
    }
    fn retire_repair(&mut self, session: &RepairSession) {
        self.repair.retired.insert(session.key());
        if let Some(seq) = session.seq {
            let advance =
                self.repair
                    .retired_watermark
                    .as_ref()
                    .is_none_or(|(term, leader, current)| {
                        *term != session.term || *leader != session.leader || seq > *current
                    });
            if advance {
                self.repair.retired_watermark = Some((session.term, session.leader.clone(), seq));
            }
        }
    }
    pub(crate) fn apply_repair_begin(
        &mut self,
        ctx: &mut Context<'_>,
        term: i64,
        seq: i64,
        hash: Hash,
        mut session: RepairSession,
        pages: u32,
    ) -> Result<()> {
        session
            .validate(false)
            .map_err(|e| e.with_code(Code::MonsterCorrupt))?;
        if session.term != term
            || !self.nodes.contains(&session.target)
            || !self.nodes.contains(&session.leader)
            || session.target == session.leader
            || pages == 0
            || pages > 0xffff_fffe
        {
            return Err(Error::new(
                Code::MonsterCorrupt,
                "repair boundary is corrupt",
            ));
        }
        if seq == 0 || self.repair.last_receipt.seq < 0 {
            return Err(Error::new(
                Code::MonsterCorrupt,
                "repair boundary precedes setup",
            ));
        }
        if self.pending_command.is_some() || self.pending_commit.is_some() {
            return Err(Error::new(
                Code::MonsterCorrupt,
                "repair boundary while a CMD is pending",
            ));
        }
        self.advance_applied(ctx, seq, hash)?;
        session.seq = Some(seq);
        session.hash = Some(hash);
        if session.target == self.id
            || session.term != self.term
            || self.leader.as_ref() != Some(&session.leader)
            || self.is_repair_retired(&session)
        {
            ctx.executor.enqueue(Task::ApplyReady);
            return Ok(());
        }
        if let Some(old) = self.repair.local.as_ref().map(|l| l.session.clone()) {
            self.release_local(ctx, &old, None)?;
        }
        let receipt = self.repair.last_receipt.clone();
        let pin_cid = self.next_local_cid();
        let prepare_cid = (session.leader == self.id).then(|| self.next_local_cid());
        let timer = if session.leader != self.id {
            Some(ctx.executor.after(
                self.opts.repair.timeout,
                Task::Repair(RepairTask::ExpireLocal(session.clone())),
                0,
            )?)
        } else {
            None
        };
        self.repair.local = Some(LocalRepair {
            session: session.clone(),
            blocked: true,
            info: None,
            db1: None,
            report: None,
            failed: false,
            pin_cid: Some(pin_cid),
            inventory_cid: None,
            prepare_cid,
            timer,
        });
        if session.leader == self.id {
            self.repair.pin_after_commit = Some(session.clone());
        }
        if let Some(donor) = self
            .repair
            .donor
            .as_mut()
            .filter(|d| d.session.same_attempt(&session))
        {
            donor.session = session.clone();
            donor.phase = Phase::Pinning;
            donor.boundary = Some(RepairBoundary {
                seq,
                hash,
                receipt: receipt.clone(),
            });
        }
        self.repair_output(
            ctx,
            "apply",
            &RepairApplyRequest::RepairDb2Pin {
                cid: pin_cid,
                session: session.clone(),
                receipt,
                pages,
            },
        )?;
        if let Some(cid) = prepare_cid {
            self.repair_output(
                ctx,
                "gate",
                &fields([
                    ("type", "repair_db1_prepare".into()),
                    ("cid", cid.into()),
                    ("session", value(&session)?),
                ]),
            )?;
        }
        Ok(())
    }
    pub(crate) fn repair_task(&mut self, ctx: &mut Context<'_>, task: RepairTask) -> Result<()> {
        match task {
            RepairTask::Input(input) => self.repair_input(ctx, input),
            RepairTask::Timeout(cid) => {
                if let Some(pending) = self.repair.requests.remove(&cid) {
                    self.complete_repair_request(
                        ctx,
                        pending,
                        Some(Error::new(Code::RpcTimeout, "repair RPC timeout")),
                        None,
                    )?;
                }
                Ok(())
            }
            RepairTask::Expire(session) => {
                if self
                    .repair
                    .donor
                    .as_ref()
                    .is_some_and(|d| d.session.same_attempt(&session))
                {
                    self.end_repair(
                        ctx,
                        false,
                        Some(Error::new(Code::RepairTimeout, "repair deadline expired")),
                    )?;
                }
                Ok(())
            }
            RepairTask::ExpireLocal(session) => {
                if self
                    .repair
                    .local
                    .as_ref()
                    .is_some_and(|l| l.session.same_attempt(&session))
                {
                    self.release_local(ctx, &session, None)?;
                }
                Ok(())
            }
            RepairTask::Report { session, message } => {
                self.report_to_leader(ctx, &session, message)
            }
            RepairTask::Release(to) => self.send_release(ctx, &to),
        }
    }
    fn repair_input(&mut self, ctx: &mut Context<'_>, input: DecodedRepairInput) -> Result<()> {
        match input {
            DecodedRepairInput::RepairDb2PinResult { reply } => {
                let Some(local) = self.repair.local.as_mut().filter(|l| {
                    l.pin_cid == Some(reply.cid) && l.session.same_session(&reply.session)
                }) else {
                    return Ok(());
                };
                local.pin_cid = None;
                local.blocked = false;
                if let Some(error) = reply.error {
                    if error.is_corruption() {
                        return Err(error);
                    }
                    self.local_repair_failed(ctx, error, false)?;
                    return self.apply_ready(ctx);
                }
                let info: PinInfo = decode(reply.result.expect("validated result"))?;
                local.info = Some(info.clone());
                let session = local.session.clone();
                if session.leader == self.id {
                    self.record_pinned(ctx, &self.id.clone(), &session)?;
                } else {
                    let message = value(&RepairMessage::RepairPinned {
                        cid: 0,
                        session: session.clone(),
                        receipt: info.receipt,
                        page_count: info.info.page_count,
                    })?;
                    self.report_to_leader(ctx, &session, message)?;
                }
                let cid = self.next_local_cid();
                if let Some(local) = self
                    .repair
                    .local
                    .as_mut()
                    .filter(|l| l.session.same_session(&session))
                {
                    local.inventory_cid = Some(cid);
                    self.repair_output(
                        ctx,
                        "apply",
                        &RepairApplyRequest::RepairDb2Inventory { cid, session },
                    )?;
                }
                self.apply_ready(ctx)
            }
            DecodedRepairInput::RepairDb2InventoryResult { reply } => {
                let Some(local) = self.repair.local.as_mut().filter(|l| {
                    l.inventory_cid == Some(reply.cid) && l.session.same_session(&reply.session)
                }) else {
                    return Ok(());
                };
                local.inventory_cid = None;
                if let Some(error) = reply.error {
                    if error.is_corruption() {
                        return Err(error);
                    }
                    return self.local_repair_failed(ctx, error, false);
                }
                let result: InventoryResult = decode(reply.result.expect("validated result"))?;
                let mut info = local.info.clone().expect("pinned before inventory");
                info.info.page_count = result.page_count;
                let report = RepairReport {
                    info: info.info,
                    receipt: info.receipt,
                    hashes: result.hashes,
                };
                local.report = Some(report.clone());
                let session = local.session.clone();
                if session.leader == self.id {
                    self.record_repair_report(ctx, self.id.clone(), &session, Some(report), None)
                } else {
                    self.report_to_leader(
                        ctx,
                        &session,
                        value(&RepairMessage::RepairReport {
                            cid: 0,
                            session: session.clone(),
                            report: Some(report),
                            error: None,
                        })?,
                    )
                }
            }
            DecodedRepairInput::RepairDb1PrepareFinish { reply } => {
                let Some(local) = self.repair.local.as_mut().filter(|l| {
                    l.prepare_cid == Some(reply.cid) && l.session.same_session(&reply.session)
                }) else {
                    return Ok(());
                };
                local.prepare_cid = None;
                match ctx.repair1.finish_prepare().ok_or_else(|| {
                    Error::new(Code::MonsterIllegal, "DB1 preparation result is missing")
                })? {
                    Ok(info) => {
                        local.db1 = Some(info);
                        self.choose_db2_groups(ctx)
                    }
                    Err(error) => {
                        if error.is_corruption() {
                            return Err(error);
                        }
                        self.local_repair_failed(ctx, error, true)
                    }
                }
            }
            DecodedRepairInput::RepairDb2ReadResult { reply } => {
                let Some(read) = self
                    .repair
                    .reads
                    .get(&reply.cid)
                    .filter(|r| r.session.same_session(&reply.session))
                else {
                    return Ok(());
                };
                let read = read.clone();
                self.repair.reads.remove(&reply.cid);
                if let Some(error) = reply.error.as_ref()
                    && error.is_corruption()
                {
                    return Err(error.clone());
                }
                match read.action {
                    ReadAction::Direct { to, cid } => {
                        if let Some(error) = reply.error {
                            self.rpc_error(ctx, to, cid, error, None);
                            Ok(())
                        } else {
                            let mut result = reply.result.expect("validated result");
                            if !result.is_map() {
                                return Err(Error::new(
                                    Code::RpcIllegal,
                                    "repair read result is illegal",
                                ));
                            }
                            add(&mut result, "session", value(&reply.session)?);
                            self.repair_ack(ctx, &to, cid, result)
                        }
                    }
                    ReadAction::Fetch(fetch) => {
                        self.fetch_received(ctx, *fetch, reply.error, reply.result)
                    }
                }
            }
            DecodedRepairInput::RepairDb2ReleaseResult { reply } => {
                let Some(release) = self
                    .repair
                    .releases
                    .get(&reply.cid)
                    .filter(|r| r.session.same_attempt(&reply.session))
                else {
                    return Ok(());
                };
                let remote = release.remote.clone();
                self.repair.releases.remove(&reply.cid);
                if let Some((to, cid)) = remote {
                    if let Some(error) = reply.error {
                        self.rpc_error(ctx, to, cid, error, None);
                    } else {
                        self.repair_empty_ack(ctx, &to, cid)?;
                    }
                }
                Ok(())
            }
        }
    }
    fn local_repair_failed(
        &mut self,
        ctx: &mut Context<'_>,
        error: Error,
        db1: bool,
    ) -> Result<()> {
        let Some(local) = self.repair.local.as_mut() else {
            return Ok(());
        };
        local.failed = true;
        local.blocked = false;
        let session = local.session.clone();
        self.warn(ctx, error.clone());
        if session.leader == self.id {
            if db1 {
                self.end_repair(ctx, false, Some(error))
            } else {
                self.record_repair_report(ctx, self.id.clone(), &session, None, None)
            }
        } else {
            self.report_to_leader(
                ctx,
                &session,
                value(&RepairMessage::RepairReport {
                    cid: 0,
                    session: session.clone(),
                    report: None,
                    error: Some(error),
                })?,
            )
        }
    }
    fn report_to_leader(
        &mut self,
        ctx: &mut Context<'_>,
        session: &RepairSession,
        message: Value,
    ) -> Result<()> {
        if self
            .repair
            .local
            .as_ref()
            .is_none_or(|l| !l.session.same_session(session))
            || self.term != session.term
            || self.leader.as_ref() != Some(&session.leader)
        {
            return Ok(());
        }
        self.repair_request(
            ctx,
            session.leader.clone(),
            message.clone(),
            RequestAction::Report {
                session: session.clone(),
                message,
            },
        )
    }
    fn record_pinned(
        &mut self,
        ctx: &mut Context<'_>,
        from: &str,
        session: &RepairSession,
    ) -> Result<()> {
        let Some(donor) = self
            .repair
            .donor
            .as_mut()
            .filter(|d| d.session.same_session(session))
        else {
            return Ok(());
        };
        donor.pinned.insert(from.into());
        if donor.phase == Phase::Pinning && donor.pinned.len() >= self.quorum {
            donor.phase = Phase::Voting;
            self.pump_leader(ctx)?;
        }
        Ok(())
    }
    fn record_repair_report(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        session: &RepairSession,
        mut report: Option<RepairReport>,
        mut error: Option<Error>,
    ) -> Result<()> {
        let Some(donor) = self
            .repair
            .donor
            .as_mut()
            .filter(|d| d.session.same_session(session) && from != session.target)
        else {
            return Ok(());
        };
        if donor.reports.contains_key(&from) {
            return Ok(());
        }
        if report
            .as_ref()
            .is_some_and(|r| r.hashes.len() != r.info.page_count.div_ceil(donor.pages) as usize)
        {
            error = Some(Error::new(
                Code::RpcIllegal,
                "repair report has an incomplete group vector",
            ));
            report = None;
        }
        donor.reports.insert(from, report);
        let ready = donor.phase == Phase::Ready;
        if let Some(error) = error {
            self.warn(ctx, error);
        }
        if ready {
            self.update_db2_sources_and_nominee();
            Ok(())
        } else {
            self.choose_db2_groups(ctx)
        }
    }
    fn choose_db2_groups(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let Some(donor) = self
            .repair
            .donor
            .as_ref()
            .filter(|d| matches!(d.phase, Phase::Pinning | Phase::Voting))
        else {
            return Ok(());
        };
        let missing = self.nodes.len() - 1 - donor.reports.len();
        let mut contexts = BTreeMap::<_, Vec<&RepairReport>>::new();
        for report in donor.reports.values().flatten() {
            contexts
                .entry(context_key(report))
                .or_default()
                .push(report);
        }
        let matching = contexts.values().find(|group| group.len() >= self.quorum);
        let Some(matching) = matching else {
            if contexts.values().map(Vec::len).max().unwrap_or(0) + missing < self.quorum {
                self.end_repair(
                    ctx,
                    false,
                    Some(failed("repair snapshot context has no quorum")),
                )?;
            }
            return Ok(());
        };
        let reference = matching[0];
        let mut hashes = Vec::new();
        for index in 0..reference.hashes.len() {
            let mut groups = BTreeMap::<Hash, usize>::new();
            for report in matching {
                *groups.entry(report.hashes[index]).or_default() += 1;
            }
            if let Some((hash, _)) = groups.iter().find(|(_, n)| **n >= self.quorum) {
                hashes.push(*hash);
            } else {
                if groups.values().max().copied().unwrap_or(0) + missing < self.quorum {
                    self.end_repair(
                        ctx,
                        false,
                        Some(failed(format!("repair group {index} has no quorum"))),
                    )?;
                }
                return Ok(());
            }
        }
        if self
            .repair
            .local
            .as_ref()
            .and_then(|l| l.db1.as_ref())
            .is_none()
        {
            return Ok(());
        }
        let context = context_key(reference);
        let info = reference.info;
        let donor = self.repair.donor.as_mut().unwrap();
        donor.db2 = Some(Db2Info {
            info,
            repair_pages: donor.pages,
            hashes,
        });
        donor.context = Some(context);
        donor.phase = Phase::Ready;
        self.update_db2_sources_and_nominee();
        self.pump_leader(ctx)
    }
    fn update_db2_sources_and_nominee(&mut self) {
        let Some(donor) = self.repair.donor.as_mut() else {
            return;
        };
        let Some(db2) = &donor.db2 else {
            return;
        };
        let matching: Vec<_> = donor
            .reports
            .iter()
            .filter_map(|(id, report)| {
                report
                    .as_ref()
                    .filter(|r| Some(context_key(r)) == donor.context)
                    .map(|r| (id, r))
            })
            .collect();
        donor.sources = db2
            .hashes
            .iter()
            .enumerate()
            .map(|(i, hash)| {
                let mut sources: Vec<_> = matching
                    .iter()
                    .filter(|(_, r)| r.hashes[i] == *hash)
                    .map(|(id, _)| (*id).clone())
                    .collect();
                sources.sort_by_key(|id| (id != &self.id, id.clone()));
                sources
            })
            .collect();
        donor.nominee = self
            .nodes
            .iter()
            .find(|id| {
                donor
                    .reports
                    .get(*id)
                    .and_then(Option::as_ref)
                    .is_some_and(|r| {
                        Some(context_key(r)) != donor.context || r.hashes != db2.hashes
                    })
            })
            .cloned();
    }
    pub(crate) fn pump_repair(&mut self, ctx: &mut Context<'_>) -> Result<bool> {
        let Some(phase) = self.repair.donor.as_ref().map(|d| d.phase) else {
            return Ok(false);
        };
        if phase == Phase::Draining {
            self.pump_commands(ctx)?;
            if self.stopped
                || self.fatal_error.is_some()
                || self.repair_state != REPAIR_NONE
                || self
                    .repair
                    .donor
                    .as_ref()
                    .is_none_or(|d| d.phase != Phase::Draining)
                || self.state != State::Leader
                || self.pending_apply.is_some()
                || self.pending_commit.is_some()
                || self.pending_command.is_some()
                || self.leader_command.is_some()
                || self.applied_seq < self.commit_seq
                || self.commit_term != self.term
            {
                return Ok(true);
            }
            let donor = self.repair.donor.as_mut().unwrap();
            donor.phase = Phase::Committing;
            let session = donor.session.clone();
            let pages = donor.pages;
            let payload = wire::encode_payload(&Entry::RepairBegin {
                session: session.clone(),
                repair_pages: pages,
            })?;
            let hash = crate::storage::digest_entry(self.term, &payload);
            let seq =
                self.append_entries(ctx, vec![payload], AppendKind::RepairBegin { session })?;
            if let Some(donor) = self.repair.donor.as_mut() {
                donor.session.seq = Some(seq);
                donor.session.hash = Some(hash);
            }
            return Ok(true);
        }
        Ok(matches!(phase, Phase::Committing | Phase::Pinning))
    }
    fn hold_replication(&mut self, ctx: &mut Context<'_>, target: &str) {
        if let Some(state) = self.replication.remove(target) {
            if let Some(timer) = state.retry_timer {
                ctx.executor.cancel(timer);
            }
            for cid in state.cid.into_iter().chain(state.heartbeat_cids) {
                if let Some(request) = self.requests.remove(&cid) {
                    ctx.executor.cancel(request.timer);
                }
            }
        }
        self.pongs.remove(target);
    }
    fn restore_replication(&mut self, ctx: &mut Context<'_>, target: &str) -> Result<()> {
        if self.state != State::Leader || self.replication.contains_key(target) {
            return Ok(());
        }
        let id = self.operation()?;
        let next_index = ctx
            .store
            .log
            .seq
            .checked_add(1)
            .ok_or_else(|| Error::new(Code::RaftIllegal, "replication sequence exhausted"))?;
        self.replication.insert(
            target.into(),
            Replication {
                id,
                term: self.term,
                next_index,
                match_index: -1,
                cid: None,
                retry_timer: None,
                cancelled: false,
                heartbeat_cids: BTreeSet::new(),
            },
        );
        self.heartbeat_follower(ctx, target, id)
    }
    fn admit_repair(
        &mut self,
        ctx: &mut Context<'_>,
        from: &str,
        term: i64,
        attempt: String,
        pages: u32,
    ) -> Result<()> {
        if self
            .repair
            .retired_watermark
            .as_ref()
            .is_some_and(|(term, leader, _)| {
                *term != self.term
                    || self.state == State::Candidate
                    || self.leader.as_ref() != Some(leader)
            })
        {
            self.repair.retired_watermark = None;
        }
        if self.state != State::Leader {
            return Err(Error::new(Code::NotLeader, "node not leader"));
        }
        if term != self.term {
            return Err(Error::new(Code::TermDiff, "repair leader term changed"));
        }
        if self.opts.repair.pages == 0 {
            return Err(failed("online repair is disabled"));
        }
        if self.quorum >= self.nodes.len() {
            return Err(failed("repair cannot obtain quorum without its target"));
        }
        if let Some(donor) = &self.repair.donor {
            if donor.session.target != from || donor.session.attempt != attempt {
                return Err(Error::new(Code::RepairBusy, "another repair is active"));
            }
            return Ok(());
        }
        let session = RepairSession {
            target: from.into(),
            attempt,
            leader: self.id.clone(),
            term,
            seq: None,
            hash: None,
        };
        if self.repair.retired.contains(&session.key()) {
            return Err(failed("repair attempt is already retired"));
        }
        if pages > self.opts.repair.pages {
            return Err(Error::new(
                Code::RpcIllegal,
                "repair group size exceeds local limit",
            ));
        }
        self.repair.next = None;
        self.hold_replication(ctx, from);
        let timer = ctx.executor.after(
            self.opts.repair.timeout,
            Task::Repair(RepairTask::Expire(session.clone())),
            0,
        )?;
        self.repair.donor = Some(Donor {
            session,
            phase: Phase::Draining,
            pages,
            reports: BTreeMap::new(),
            pinned: BTreeSet::new(),
            unavailable: BTreeSet::new(),
            timer,
            boundary: None,
            db2: None,
            sources: Vec::new(),
            context: None,
            nominee: None,
        });
        ctx.executor.enqueue(Task::PumpLeader);
        Ok(())
    }
    fn release_local(
        &mut self,
        ctx: &mut Context<'_>,
        session: &RepairSession,
        remote: Option<(String, u64)>,
    ) -> Result<()> {
        self.repair.retired.insert(session.key());
        ctx.repair1.release(session)?;
        if self
            .repair
            .pin_after_commit
            .as_ref()
            .is_some_and(|s| s.same_attempt(session))
        {
            self.repair.pin_after_commit = None;
        }
        if self
            .repair
            .local
            .as_ref()
            .is_some_and(|l| l.session.same_attempt(session))
            && let Some(local) = self.repair.local.take()
            && let Some(timer) = local.timer
        {
            ctx.executor.cancel(timer);
        }
        self.repair
            .reads
            .retain(|_, r| !r.session.same_attempt(session));
        self.repair
            .releases
            .retain(|_, r| !r.session.same_attempt(session));
        let cid = self.next_local_cid();
        self.repair.releases.insert(
            cid,
            Release {
                session: session.clone(),
                remote,
            },
        );
        self.repair_output(
            ctx,
            "apply",
            &RepairApplyRequest::RepairDb2Release {
                cid,
                session: session.clone(),
            },
        )?;
        ctx.executor.enqueue(Task::ApplyReady);
        Ok(())
    }
    fn release_follower(
        &mut self,
        ctx: &mut Context<'_>,
        to: &str,
        session: &RepairSession,
    ) -> Result<()> {
        if let Some(existing) = self.repair.followers.get(to) {
            if existing
                .session
                .seq
                .zip(session.seq)
                .is_some_and(|(cur, next)| cur >= next)
            {
                return Ok(());
            }
            if let Some(timer) = existing.timer {
                ctx.executor.cancel(timer);
            }
        }
        let delay = self.retryms();
        self.repair.followers.insert(
            to.into(),
            FollowerRelease {
                session: session.clone(),
                timer: None,
                delay,
            },
        );
        self.send_release(ctx, to)
    }
    fn send_release(&mut self, ctx: &mut Context<'_>, to: &str) -> Result<()> {
        let Some(release) = self.repair.followers.get_mut(to) else {
            return Ok(());
        };
        if self.state != State::Leader || release.session.term != self.term {
            return Ok(());
        }
        release.timer = None;
        let session = release.session.clone();
        self.repair_request(
            ctx,
            to.into(),
            value(&RepairMessage::RepairRelease {
                cid: 0,
                session: session.clone(),
            })?,
            RequestAction::Release {
                to: to.into(),
                session,
            },
        )
    }
    pub(crate) fn end_repair(
        &mut self,
        ctx: &mut Context<'_>,
        success: bool,
        error: Option<Error>,
    ) -> Result<()> {
        let Some(donor) = self.repair.donor.take() else {
            return Ok(());
        };
        ctx.executor.cancel(donor.timer);
        self.repair.ready = Some(Ready {
            session: donor.session.clone(),
            success,
            error: error.clone(),
        });
        self.release_local(ctx, &donor.session, None)?;
        if self.state == State::Leader && self.term == donor.session.term {
            self.restore_replication(ctx, &donor.session.target)?;
            if donor.phase != Phase::Draining {
                for to in self.nodes.clone() {
                    if to != self.id && to != donor.session.target {
                        self.release_follower(ctx, &to, &donor.session)?;
                    }
                }
            }
            if success && let Some(next) = donor.nominee {
                self.repair.next = Some(NextRepair {
                    target: donor.session.target,
                    next,
                    due: false,
                });
            }
            ctx.executor.enqueue(Task::PumpLeader);
        }
        if let Some(error) = error {
            self.warn(ctx, error);
        }
        Ok(())
    }
    pub(crate) fn repair_replicated(&mut self, ctx: &mut Context<'_>, target: &str) {
        if let Some(next) = self.repair.next.as_mut().filter(|n| n.target == target) {
            next.due = true;
            ctx.executor.enqueue(Task::PumpLeader);
        }
    }
    pub(crate) fn repair_leader_changed(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self
            .repair
            .donor
            .as_ref()
            .is_some_and(|d| self.state != State::Leader || d.session.term != self.term)
        {
            self.end_repair(ctx, false, None)?;
        }
        if let Some(session) = self
            .repair
            .local
            .as_ref()
            .filter(|l| {
                l.session.term != self.term
                    || self.state == State::Candidate
                    || self.leader.as_ref() != Some(&l.session.leader)
            })
            .map(|l| l.session.clone())
        {
            self.release_local(ctx, &session, None)?;
        }
        if self
            .repair
            .retired_watermark
            .as_ref()
            .is_some_and(|(term, leader, _)| {
                *term != self.term
                    || self.state == State::Candidate
                    || self.leader.as_ref() != Some(leader)
            })
        {
            self.repair.retired_watermark = None;
        }
        if self.state != State::Leader {
            self.repair.next = None;
        }
        self.repair.followers.retain(|_, release| {
            if self.state != State::Leader || release.session.term != self.term {
                if let Some(timer) = release.timer {
                    ctx.executor.cancel(timer);
                }
                false
            } else {
                true
            }
        });
        Ok(())
    }
    fn request_db2_read(
        &mut self,
        ctx: &mut Context<'_>,
        session: &RepairSession,
        group: u32,
        action: ReadAction,
    ) -> Result<()> {
        let cid = self.next_local_cid();
        self.repair.reads.insert(
            cid,
            Read {
                session: session.clone(),
                action,
            },
        );
        self.repair_output(
            ctx,
            "apply",
            &RepairApplyRequest::RepairDb2Read {
                cid,
                session: session.clone(),
                group,
            },
        )
    }
    fn fetch_next(&mut self, ctx: &mut Context<'_>, mut fetch: Fetch) -> Result<()> {
        let Some(donor) = self
            .repair
            .donor
            .as_ref()
            .filter(|d| d.session.same_session(&fetch.session))
        else {
            return Ok(());
        };
        while fetch
            .sources
            .get(fetch.index)
            .is_some_and(|source| donor.unavailable.contains(source))
        {
            fetch.index += 1;
        }
        let Some(source) = fetch.sources.get(fetch.index).cloned() else {
            self.rpc_error(
                ctx,
                fetch.to,
                fetch.cid,
                fetch
                    .transient
                    .unwrap_or_else(|| failed("winning repair pages are unavailable")),
                None,
            );
            return Ok(());
        };
        if source == self.id {
            self.request_db2_read(
                ctx,
                &fetch.session.clone(),
                fetch.group,
                ReadAction::Fetch(Box::new(fetch)),
            )
        } else {
            self.repair_request(
                ctx,
                source,
                value(&RepairMessage::RepairFetch {
                    cid: 0,
                    session: fetch.session.clone(),
                    group: fetch.group,
                })?,
                RequestAction::Fetch(fetch),
            )
        }
    }
    fn fetch_received(
        &mut self,
        ctx: &mut Context<'_>,
        mut fetch: Fetch,
        error: Option<Error>,
        result: Option<Value>,
    ) -> Result<()> {
        let Some(donor) = self
            .repair
            .donor
            .as_mut()
            .filter(|d| d.session.same_session(&fetch.session))
        else {
            return Ok(());
        };
        if let Some(error) = error {
            if transient(&error) {
                fetch.transient = Some(error);
            } else {
                donor.unavailable.insert(fetch.sources[fetch.index].clone());
            }
            fetch.index += 1;
            self.fetch_next(ctx, fetch)
        } else {
            let mut result = result.unwrap_or_else(|| Value::Map(vec![]));
            add(&mut result, "session", value(&fetch.session)?);
            self.repair_ack(ctx, &fetch.to, fetch.cid, result)
        }
    }
    fn complete_repair_request(
        &mut self,
        ctx: &mut Context<'_>,
        pending: Pending,
        error: Option<Error>,
        reply: Option<Value>,
    ) -> Result<()> {
        match pending.action {
            RequestAction::Report { session, message } => {
                if self
                    .repair
                    .local
                    .as_ref()
                    .is_none_or(|l| !l.session.same_session(&session))
                {
                    return Ok(());
                }
                if let Some(error) = error {
                    if transient(&error) {
                        ctx.executor.after(
                            self.retryms(),
                            Task::Repair(RepairTask::Report { session, message }),
                            0,
                        )?;
                    } else {
                        self.warn(ctx, error);
                        self.release_local(ctx, &session, None)?;
                    }
                }
                Ok(())
            }
            RequestAction::Release { to, session } => {
                let Some(release) = self
                    .repair
                    .followers
                    .get_mut(&to)
                    .filter(|r| r.session.same_attempt(&session))
                else {
                    return Ok(());
                };
                if error.as_ref().is_none_or(|e| !transient(e)) {
                    self.repair.followers.remove(&to);
                } else {
                    let delay = release.delay;
                    release.delay = delay.saturating_mul(2).min(self.opts.election_timeout);
                    release.timer = Some(ctx.executor.after(
                        delay,
                        Task::Repair(RepairTask::Release(to)),
                        0,
                    )?);
                }
                Ok(())
            }
            RequestAction::Fetch(fetch) => {
                if error.is_some() {
                    return self.fetch_received(ctx, fetch, error, None);
                }
                let pages = reply
                    .as_ref()
                    .and_then(|reply| local::field(reply, "pages"))
                    .cloned();
                match pages {
                    Some(pages) => match validate_repair_pages(&pages) {
                        Ok(()) => {
                            self.fetch_received(ctx, fetch, None, Some(fields([("pages", pages)])))
                        }
                        Err(err) => {
                            self.warn(ctx, err.clone());
                            self.fetch_received(ctx, fetch, Some(err), None)
                        }
                    },
                    None => {
                        let err = Error::new(Code::RpcIllegal, "repair_fetch pages are missing");
                        self.warn(ctx, err.clone());
                        self.fetch_received(ctx, fetch, Some(err), None)
                    }
                }
            }
        }
    }
    pub(crate) fn receive_repair(
        &mut self,
        ctx: &mut Context<'_>,
        from: &str,
        message: &Value,
    ) -> Result<bool> {
        let kind = local::field(message, "type")
            .and_then(Value::as_str)
            .unwrap_or("");
        let cid = local::field(message, "cid")
            .and_then(Value::as_u64)
            .filter(|cid| *cid >= 1);
        if matches!(kind, "ack" | "err")
            && let Some(cid) = cid
            && self.repair.requests.get(&cid).is_some_and(|r| r.to == from)
        {
            let Some(term) = local::field(message, "term")
                .and_then(Value::as_i64)
                .filter(|t| *t >= 0)
            else {
                self.warn(
                    ctx,
                    Error::new(Code::RpcIllegal, "repair reply term is illegal"),
                );
                return Ok(true);
            };
            let error = if kind == "err" {
                match decode::<Error>(message.clone()) {
                    Ok(error) => Some(error),
                    Err(error) => {
                        self.warn(ctx, error.context(format!("err from {from}: ")));
                        return Ok(true);
                    }
                }
            } else {
                None
            };
            self.advance_term(ctx, term, None, self.state == State::Leader)?;
            if let Some(request) = self.repair.requests.remove(&cid) {
                ctx.executor.cancel(request.timer);
                self.complete_repair_request(ctx, request, error, Some(message.clone()))?;
            }
            return Ok(true);
        }
        if !kind.starts_with("repair_") {
            return Ok(false);
        }
        let handled = (|| -> Result<()> {
            let request: RepairMessage = decode(message.clone())?;
            request
                .validate()
                .map_err(|error| error.with_code(Code::RpcIllegal))?;
            self.handle_repair(ctx, from, request)
        })();
        if let Err(error) = handled {
            if !matches!(
                error.code,
                Some(
                    Code::RpcIllegal
                        | Code::NotLeader
                        | Code::TermDiff
                        | Code::RepairBusy
                        | Code::RepairFailed
                )
            ) {
                return Err(error);
            }
            if let Some(cid) = cid {
                self.rpc_error(ctx, from.into(), cid, error, None);
            } else {
                self.warn(ctx, error);
            }
        }
        Ok(true)
    }
    fn require_donor(&self, from: &str, session: &RepairSession) -> Result<&Donor> {
        if self.state != State::Leader {
            return Err(Error::new(Code::NotLeader, "node not leader"));
        }
        self.repair
            .donor
            .as_ref()
            .filter(|d| d.session.target == from && d.session.same_session(session))
            .ok_or_else(|| failed("repair attempt is not active"))
    }
    fn handle_repair(
        &mut self,
        ctx: &mut Context<'_>,
        from: &str,
        message: RepairMessage,
    ) -> Result<()> {
        match message {
            RepairMessage::RepairDiscover { cid } => {
                self.repair_ack(ctx, from, cid, fields([("leader", value(&self.leader)?)]))
            }
            RepairMessage::RepairRequest {
                cid,
                term,
                attempt,
                repair_pages,
            } => {
                self.admit_repair(ctx, from, term, attempt.clone(), repair_pages)?;
                self.repair_ack(
                    ctx,
                    from,
                    cid,
                    fields([
                        ("accepted", true.into()),
                        ("attempt", attempt.into()),
                        ("leader", self.id.clone().into()),
                    ]),
                )
            }
            RepairMessage::RepairStatus { cid, attempt, term } => {
                if self
                    .repair
                    .retired_watermark
                    .as_ref()
                    .is_some_and(|(term, leader, _)| {
                        *term != self.term
                            || self.state == State::Candidate
                            || self.leader.as_ref() != Some(leader)
                    })
                {
                    self.repair.retired_watermark = None;
                }
                if self.state != State::Leader {
                    return Err(Error::new(Code::NotLeader, "node not leader"));
                }
                if term != self.term {
                    return Err(Error::new(Code::TermDiff, "repair leader term changed"));
                }
                let Some(donor) = self
                    .repair
                    .donor
                    .as_ref()
                    .filter(|d| d.session.target == from && d.session.attempt == attempt)
                else {
                    let error = self
                        .repair
                        .ready
                        .as_ref()
                        .filter(|r| {
                            r.session.target == from
                                && r.session.attempt == attempt
                                && r.session.term == term
                        })
                        .and_then(|r| r.error.clone())
                        .unwrap_or_else(|| failed("repair attempt is not active"));
                    self.rpc_error(ctx, from.into(), cid, error, None);
                    return Ok(());
                };
                if donor.phase != Phase::Ready {
                    return self.repair_ack(ctx, from, cid, fields([("pending", true.into())]));
                }
                let status = RepairStatus {
                    session: donor.session.clone(),
                    boundary: donor.boundary.clone().unwrap(),
                    db1: self.repair.local.as_ref().and_then(|l| l.db1).unwrap(),
                    db2: donor.db2.clone().unwrap(),
                };
                self.repair_ack(ctx, from, cid, value(&status)?)
            }
            RepairMessage::RepairRelease { cid, session } => {
                if session.leader != from
                    || session.term != self.term
                    || self.leader.as_deref() != Some(from)
                {
                    return Err(Error::new(Code::TermDiff, "repair leader changed"));
                }
                self.retire_repair(&session);
                let target = self
                    .repair
                    .local
                    .as_ref()
                    .filter(|l| {
                        session
                            .seq
                            .zip(l.session.seq)
                            .is_some_and(|(rel, cur)| cur <= rel)
                    })
                    .map_or(session, |l| l.session.clone());
                self.release_local(ctx, &target, Some((from.into(), cid)))
            }
            RepairMessage::RepairPinned { cid, session, .. } => {
                if self.state != State::Leader
                    || self
                        .repair
                        .donor
                        .as_ref()
                        .is_none_or(|d| !d.session.same_session(&session))
                    || from == session.target
                {
                    return Err(failed("repair vote belongs to an inactive attempt"));
                }
                self.record_pinned(ctx, from, &session)?;
                self.repair_empty_ack(ctx, from, cid)
            }
            RepairMessage::RepairReport {
                cid,
                session,
                report,
                error,
            } => {
                if self.state != State::Leader
                    || self
                        .repair
                        .donor
                        .as_ref()
                        .is_none_or(|d| !d.session.same_session(&session))
                    || from == session.target
                {
                    return Err(failed("repair vote belongs to an inactive attempt"));
                }
                self.record_repair_report(ctx, from.into(), &session, report, error)?;
                self.repair_empty_ack(ctx, from, cid)
            }
            RepairMessage::RepairFetch {
                cid,
                session,
                group,
            } => {
                if session.leader != from
                    || self.leader.as_deref() != Some(from)
                    || session.term != self.term
                    || self
                        .repair
                        .local
                        .as_ref()
                        .is_none_or(|l| l.report.is_none() || !l.session.same_session(&session))
                {
                    return Err(failed("repair snapshot is unavailable"));
                }
                self.request_db2_read(
                    ctx,
                    &session,
                    group,
                    ReadAction::Direct {
                        to: from.into(),
                        cid,
                    },
                )
            }
            RepairMessage::RepairCancel { cid, session } => {
                if self
                    .repair
                    .donor
                    .as_ref()
                    .is_some_and(|d| d.session.target == from && d.session.same_attempt(&session))
                {
                    self.end_repair(ctx, false, None)?;
                }
                self.repair_empty_ack(ctx, from, cid)
            }
            RepairMessage::RepairInstalled { cid, session } => {
                if self
                    .repair
                    .ready
                    .as_ref()
                    .is_some_and(|r| r.success && r.session.same_session(&session))
                    && from == session.target
                    && self.state == State::Leader
                    && self.term == session.term
                {
                    return self.repair_empty_ack(ctx, from, cid);
                }
                if self.require_donor(from, &session)?.phase != Phase::Ready {
                    return Err(failed("repair image is not ready"));
                }
                self.end_repair(ctx, true, None)?;
                self.repair_empty_ack(ctx, from, cid)
            }
            RepairMessage::RepairReadDb1 {
                cid,
                session,
                start,
                count,
            } => {
                let donor = self.require_donor(from, &session)?;
                if donor.phase != Phase::Ready {
                    return Err(failed("repair image is not ready"));
                }
                if count > donor.pages || count > self.opts.repair.pages {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "DB1 repair group is too large",
                    ));
                }
                let result = ctx.repair1.read(&session, start, count)?;
                let mut result = value(&result)?;
                add(&mut result, "session", value(&session)?);
                self.repair_ack(ctx, from, cid, result)
            }
            RepairMessage::RepairReadDb2 {
                cid,
                session,
                group,
            } => {
                let donor = self.require_donor(from, &session)?;
                if donor.phase != Phase::Ready {
                    return Err(failed("repair image is not ready"));
                }
                let sources = donor
                    .sources
                    .get(group as usize)
                    .ok_or_else(|| {
                        Error::new(
                            Code::RpcIllegal,
                            "repair group is outside the winning image",
                        )
                    })?
                    .clone();
                self.fetch_next(
                    ctx,
                    Fetch {
                        session,
                        group,
                        sources,
                        index: 0,
                        to: from.into(),
                        cid,
                        transient: None,
                    },
                )
            }
        }
    }
}
