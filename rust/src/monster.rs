//! Command execution and outcome agreement layered on the ordered Raft log.
use crate::{
    engine::*,
    error::{Code, Error, Result},
    protocol::{
        ApplyCompletion, ApplyTx, Entry, Event, Execute, Hash, Outcome, State, command_bytes,
    },
    rpc::{ApplyRequest, ClientReply, Output, OutputMessage, Rpc},
    storage::{self, REPAIR_NO_QUORUM, REPAIR_NO_REPL, REPAIR_NONE, REPAIR_OUTSIDE},
    wire,
};
use bytes::Bytes;
use std::collections::BTreeMap;

impl Engine {
    fn repair_error(&self, state: Option<i64>) -> Error {
        Error::new(
            Code::from_number(state.unwrap_or(self.repair_state)),
            "repair required",
        )
    }
    fn available(&self) -> Result<()> {
        if self.repair_state != REPAIR_NONE {
            return Err(self.repair_error(None));
        }
        if self.draining {
            return Err(Error::new(Code::Draining, "commands are draining"));
        }
        Ok(())
    }
    pub(crate) fn fatal(&mut self, ctx: &mut Context<'_>, error: Error) {
        if self.fatal_error.is_none() {
            self.fatal_error = Some(error);
            ctx.executor.clear();
        }
    }
    pub(crate) fn advance_applied(
        &mut self,
        ctx: &mut Context<'_>,
        seq: i64,
        hash: Hash,
    ) -> Result<()> {
        ctx.store
            .update_meta(|row| {
                row.applied_seq = seq;
                row.applied_entry_hash = Some(hash);
                Ok(())
            })
            .map_err(|e| e.context("DB1 advance applied "))?;
        self.applied_seq = seq;
        Ok(())
    }
    fn prune(&self, ctx: &mut Context<'_>) -> Result<()> {
        let Some(keep) = self.opts.keep else {
            return Ok(());
        };
        if ctx.store.log.begin < 0
            || self.pending_command.is_some()
            || self.pending_apply.is_some()
            || self.pending_commit.is_some()
            || i128::from(self.applied_seq) - i128::from(ctx.store.log.begin) + 1
                < i128::from(keep.trigger)
        {
            return Ok(());
        }
        ctx.store
            .log
            .prune_before(self.applied_seq - keep.target + 1)?;
        Ok(())
    }
    pub(crate) fn start(&mut self, ctx: &mut Context<'_>, page_count: u32) -> Result<()> {
        if self.repair_state != REPAIR_NONE {
            self.fatal(ctx, self.repair_error(None));
            return Ok(());
        }
        self.cache_scrub_page_count(ctx, page_count)?;
        self.prune(ctx)?;
        self.reset_election(ctx)
    }
    pub(crate) fn protocol_failure(
        &mut self,
        ctx: &mut Context<'_>,
        id: u64,
        error: Error,
    ) -> Result<()> {
        if self.leader_command.as_ref().is_none_or(|c| c.id != id) {
            return Ok(());
        }
        let mut command = self.leader_command.take().expect("identity checked");
        if command
            .request
            .as_ref()
            .is_none_or(|r| r.scrub.is_some() || r.repair_complete.is_some() || r.replied)
        {
            self.warn(ctx, error.clone());
        }
        if let Some(request) = &mut command.request {
            self.reply(ctx, request, Some(error), -1, None);
        }
        self.leader_command = Some(command);
        Ok(())
    }
    pub(crate) fn replication_cancelled(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if let Some(mut command) = self.pending_command.take() {
            self.rollback_apply(ctx, &mut command);
            self.pending_command = Some(command);
        }
        ctx.store
            .update_meta(|row| {
                row.repair_state = REPAIR_NO_REPL;
                Ok(())
            })
            .map_err(|e| e.context("DB1 write repair "))?;
        self.repair_state = REPAIR_NO_REPL;
        self.fatal(ctx, self.repair_error(None));
        Ok(())
    }
    fn fence_leader(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if let Some(mut command) = self.pending_command.take() {
            self.rollback_apply(ctx, &mut command);
            self.pending_command = Some(command);
        }
        ctx.store
            .update_meta(|row| {
                row.repair_state = REPAIR_OUTSIDE;
                Ok(())
            })
            .map_err(|e| e.context("DB1 write repair "))?;
        self.repair_state = REPAIR_OUTSIDE;
        self.follower(ctx, None, true)?;
        self.fatal(ctx, self.repair_error(None));
        Ok(())
    }
    pub(crate) fn fence_db2_corruption(
        &mut self,
        ctx: &mut Context<'_>,
        error: Error,
    ) -> Result<()> {
        if let Some(mut command) = self.pending_command.take() {
            self.rollback_apply(ctx, &mut command);
            self.pending_command = Some(command);
        }
        ctx.store
            .update_meta(|row| {
                row.repair_state = REPAIR_OUTSIDE;
                Ok(())
            })
            .map_err(|e| e.context("DB1 write repair "))?;
        self.repair_state = REPAIR_OUTSIDE;
        if self.state == State::Leader {
            self.follower(ctx, None, true)?;
        }
        self.fatal(ctx, error.with_code(Code::RepairOutside));
        Ok(())
    }
    fn finish_drain(&mut self, ctx: &mut Context<'_>) -> bool {
        if !self.draining
            || self.pending_apply.is_some()
            || self.pending_commit.is_some()
            || self.pending_command.is_some()
        {
            return false;
        }
        for client_id in std::mem::take(&mut self.drain_requests) {
            ctx.outputs.push(Output {
                to: "gate".into(),
                message: OutputMessage::Client(ClientReply::Ack {
                    client_id,
                    result: None,
                }),
            });
        }
        true
    }
    pub(crate) fn drain(&mut self, ctx: &mut Context<'_>, client_id: u64) -> Result<()> {
        self.draining = true;
        self.cancel_scrub_timer(ctx);
        self.drain_requests.push(client_id);
        while let Some(mut request) = self.commands.pop_front() {
            self.reply(
                ctx,
                &mut request,
                Some(Error::new(Code::Draining, "commands are draining")),
                -1,
                None,
            );
        }
        self.finish_drain(ctx);
        Ok(())
    }
    fn execute(
        &mut self,
        ctx: &mut Context<'_>,
        term: i64,
        seq: i64,
        hash: Hash,
        entry: Option<Entry>,
        replay: bool,
    ) -> Result<()> {
        let cid = self.next_local_cid();
        let (items, match_index, scrub, repair_complete) = match entry {
            Some(Entry::Cmd {
                items,
                match_index,
                scrub,
                repair_complete,
            }) => (Some(items), Some(match_index), scrub, repair_complete),
            None => (None, None, None, None),
            _ => return Err(Error::new(Code::MonsterIllegal, "Apply entry is not CMD")),
        };
        // Reports belong to this execution, including any received before Apply finishes.
        if !replay {
            self.reports.clear();
        }
        self.pending_apply = Some(PendingApply {
            cid,
            term,
            seq,
            hash,
            tick_count: ctx.tick_count,
            count: if scrub.is_some() || repair_complete.is_some() {
                1
            } else {
                items.as_ref().map_or(0, Vec::len)
            },
            scrub,
            repair_complete: repair_complete.clone(),
            replay,
        });
        ctx.outputs.push(Output {
            to: "apply".into(),
            message: OutputMessage::Apply(ApplyRequest::Execute {
                execute: Execute {
                    cid,
                    tick_count: ctx.tick_count,
                    term,
                    seq,
                    entry_hash: hash,
                    items,
                    match_index,
                    scrub,
                    repair_complete,
                    defer_commit: Some(seq > 0),
                },
            }),
        });
        Ok(())
    }
    fn commit_apply(
        &mut self,
        ctx: &mut Context<'_>,
        seq: i64,
        entry_hash: Hash,
        local_digest: Hash,
        reply: Option<(CommandRequest, i64, Option<Vec<Outcome>>)>,
    ) {
        let cid = self.next_local_cid();
        self.pending_commit = Some(PendingCommit {
            cid,
            tick_count: ctx.tick_count,
            seq,
            entry_hash,
            local_digest,
            reply,
        });
        ctx.outputs.push(Output {
            to: "apply".into(),
            message: OutputMessage::Apply(ApplyRequest::Commit {
                tx: ApplyTx {
                    cid,
                    tick_count: ctx.tick_count,
                    seq,
                    entry_hash,
                },
            }),
        });
    }
    fn rollback_apply(&mut self, ctx: &mut Context<'_>, command: &mut PendingCommand) {
        if !command.staged
            || command.committed
            || self.pending_apply.is_some()
            || self.pending_commit.is_some()
        {
            return;
        }
        command.staged = false;
        let cid = self.next_local_cid();
        ctx.outputs.push(Output {
            to: "apply".into(),
            message: OutputMessage::Apply(ApplyRequest::Rollback {
                tx: ApplyTx {
                    cid,
                    tick_count: ctx.tick_count,
                    seq: command.seq,
                    entry_hash: command.entry_hash,
                },
            }),
        });
    }
    fn sync_agrees(&self, entry: &Entry, digest: &Hash) -> Result<bool> {
        let Entry::Sync {
            quorum,
            agree,
            disagree,
            digest: agreed,
            ..
        } = entry
        else {
            return Ok(false);
        };
        if !*quorum {
            return Ok(false);
        }
        let matches = agreed.as_ref() == Some(digest);
        if agree.contains(&self.id) && !matches {
            return Err(Error::new(
                Code::MonsterCorrupt,
                "SYNC agree contradicts local digest",
            ));
        }
        if disagree.contains(&self.id) && matches {
            return Err(Error::new(
                Code::MonsterCorrupt,
                "SYNC disagree contradicts local digest",
            ));
        }
        Ok(matches)
    }
    fn apply_sync(
        &mut self,
        ctx: &mut Context<'_>,
        entry: Entry,
        seq: i64,
        hash: Hash,
    ) -> Result<bool> {
        entry.validate(&self.nodes, self.quorum, seq)?;
        let Entry::Sync {
            cmd_seq,
            quorum,
            ref agree,
            ref disagree,
            ..
        } = entry
        else {
            return Err(Error::new(Code::MonsterCorrupt, "decision is not SYNC"));
        };
        let (repair, staged, committed, entry_hash, digest) = {
            let command = self
                .pending_command
                .as_ref()
                .filter(|c| c.seq == cmd_seq)
                .ok_or_else(|| Error::new(Code::MonsterCorrupt, "SYNC entry is missing CMD"))?;
            let repair = if !quorum {
                REPAIR_NO_QUORUM
            } else if self.sync_agrees(&entry, &command.digest)? {
                REPAIR_NONE
            } else {
                REPAIR_OUTSIDE
            };
            (
                repair,
                command.staged,
                command.committed,
                command.entry_hash,
                command.digest,
            )
        };
        if repair == REPAIR_NONE && !committed {
            if staged {
                self.commit_apply(ctx, cmd_seq, entry_hash, digest, None);
                return Ok(false);
            }
            // Crash A: DB2 rolled back while pending CMD awaited SYNC; replay and verify before committing.
            let record = self
                .entry(ctx, cmd_seq)?
                .ok_or_else(|| Error::new(Code::MonsterCorrupt, "pending CMD entry is missing"))?;
            let cmd_entry: Entry = wire::decode_payload(&record.entry)
                .map_err(|e| e.with_code(Code::MonsterCorrupt))?;
            cmd_entry.validate(&self.nodes, self.quorum, cmd_seq)?;
            let cmd_hash = record.entry_hash;
            self.execute(ctx, record.term, cmd_seq, cmd_hash, Some(cmd_entry), true)?;
            return Ok(false);
        }
        let mut command = self.pending_command.take().unwrap();
        if let Err(err) = self.write_command_decision(ctx, &command, seq, hash, repair) {
            self.pending_command = Some(command);
            return Err(err);
        }
        let outcomes = if repair == REPAIR_NONE {
            command.outcomes.take()
        } else {
            None
        };
        self.applied_seq = seq;
        self.repair_state = repair;
        self.reports.clear();
        self.event(
            ctx,
            Event::Sync {
                status: self.status(ctx),
                cmd_seq,
                sync_seq: seq,
                quorum,
                agree: agree.clone(),
                disagree: disagree.clone(),
                outcomes,
            },
        );
        if repair != REPAIR_NONE {
            self.rollback_apply(ctx, &mut command);
            self.notify_commit(ctx, self.commit_seq)?;
            self.fatal(ctx, self.repair_error(None));
        }
        Ok(true)
    }
    fn remember_report(&mut self, ctx: &mut Context<'_>, from: String, digest: Hash) {
        self.reports.entry(from).or_insert(digest);
        if self
            .leader_command
            .as_ref()
            .is_some_and(|c| c.phase == Phase::Decision)
        {
            ctx.executor.enqueue(Task::Decide);
        }
    }
    fn announce_outcome(&mut self, ctx: &mut Context<'_>) {
        let Some((seq, digest)) = self.pending_command.as_ref().map(|c| (c.seq, c.digest)) else {
            return;
        };
        if self.state == State::Leader {
            self.remember_report(ctx, self.id.clone(), digest);
        } else if let Some(leader) = &self.leader {
            self.send(
                ctx,
                leader.clone(),
                Rpc::MonsterOutcome {
                    cmd_seq: seq,
                    digest,
                },
            );
        }
    }
    fn append_command(
        &mut self,
        ctx: &mut Context<'_>,
        request: CommandRequest,
        sync: Option<Entry>,
    ) -> Result<()> {
        let mut entries = Vec::new();
        if let Some(sync) = sync {
            entries.push(wire::encode_payload(&sync)?);
        }
        let id = self.operation()?;
        let previous_seq = ctx
            .store
            .log
            .seq
            .checked_add(entries.len() as i64)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "CMD sequence overflow"))?;
        let match_index = self
            .nodes
            .iter()
            .map(|node| {
                if node == &self.id {
                    previous_seq
                } else {
                    self.replication.get(node).map_or(-1, |s| s.match_index)
                }
            })
            .collect();
        entries.push(wire::encode_payload(&Entry::Cmd {
            items: request.items.clone(),
            match_index,
            scrub: request.scrub,
            repair_complete: request.repair_complete.clone(),
        })?);
        self.leader_command = Some(LeaderCommand {
            id,
            term: self.term,
            request: Some(request),
            cmd_seq: -1,
            outcomes: None,
            phase: Phase::Cmd,
            sync_seq: None,
        });
        let seq = self.append_entries(ctx, entries, AppendKind::Command { id })?;
        self.leader_command
            .as_mut()
            .expect("command assigned synchronously")
            .cmd_seq = seq;
        Ok(())
    }
    pub(crate) fn decide(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let Some(command) = self.leader_command.as_ref() else {
            return Ok(());
        };
        if command.phase != Phase::Decision
            || self.state != State::Leader
            || self.term != command.term
        {
            return Ok(());
        }
        let mut groups: BTreeMap<Hash, Vec<String>> = BTreeMap::new();
        for (node, digest) in &self.reports {
            groups.entry(*digest).or_default().push(node.clone());
        }
        let agreement = groups.iter().find(|(_, nodes)| nodes.len() >= self.quorum);
        let largest = groups.values().map(Vec::len).max().unwrap_or(0);
        let impossible =
            agreement.is_none() && largest + self.nodes.len() - self.reports.len() < self.quorum;
        if agreement.is_none() && !impossible {
            return Ok(());
        }
        if let Some(timer) = self.report_timer.take() {
            ctx.executor.cancel(timer);
        }
        let sync = if let Some((digest, nodes)) = agreement {
            Entry::Sync {
                cmd_seq: command.cmd_seq,
                quorum: true,
                digest: Some(*digest),
                agree: nodes.clone(),
                disagree: self
                    .reports
                    .iter()
                    .filter(|(_, d)| *d != digest)
                    .map(|(n, _)| n.clone())
                    .collect(),
            }
        } else {
            Entry::Sync {
                cmd_seq: command.cmd_seq,
                quorum: false,
                digest: None,
                agree: Vec::new(),
                disagree: self.reports.keys().cloned().collect(),
            }
        };
        let (cmd_seq, entry_hash, local, staged, committed, completing) = {
            let pending = self
                .pending_command
                .as_ref()
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "decision has no pending CMD"))?;
            (
                pending.seq,
                pending.entry_hash,
                pending.digest,
                pending.staged,
                pending.committed,
                (pending.scrub.is_some(), pending.repair_complete.is_some()),
            )
        };
        let agrees = self.sync_agrees(&sync, &local)?;
        let has_quorum = matches!(sync, Entry::Sync { quorum: true, .. });
        if !agrees {
            let mut command = self.leader_command.take().unwrap();
            if let Some(request) = &mut command.request {
                self.reply(
                    ctx,
                    request,
                    Some(self.repair_error(Some(if has_quorum {
                        REPAIR_OUTSIDE
                    } else {
                        REPAIR_NO_QUORUM
                    }))),
                    command.cmd_seq,
                    command.outcomes.take(),
                );
            }
            self.leader_command = Some(command);
            if has_quorum {
                return self.fence_leader(ctx);
            }
            let command = self.leader_command.as_mut().unwrap();
            command.phase = Phase::Sync;
            command.sync_seq = None;
            let id = command.id;
            let seq = self.append_entries(
                ctx,
                vec![wire::encode_payload(&sync)?],
                AppendKind::Command { id },
            )?;
            self.leader_command.as_mut().unwrap().sync_seq = Some(seq);
            return Ok(());
        }
        let mut command = self.leader_command.take().unwrap();
        let pending_reply = command
            .request
            .take()
            .map(|request| (request, command.cmd_seq, command.outcomes.take()));
        self.leader_command = Some(command);
        if !committed {
            if staged {
                self.commit_apply(ctx, cmd_seq, entry_hash, local, pending_reply);
            }
        } else if let Some((mut request, seq, outcomes)) = pending_reply {
            self.reply(ctx, &mut request, None, seq, outcomes);
        }
        if let Some(next) = self.next_command(Some(completing))? {
            return self.append_command(ctx, next, Some(sync));
        }
        let command = self.leader_command.as_mut().unwrap();
        command.phase = Phase::Sync;
        command.sync_seq = None;
        let id = command.id;
        let seq = self.append_entries(
            ctx,
            vec![wire::encode_payload(&sync)?],
            AppendKind::Command { id },
        )?;
        self.leader_command.as_mut().unwrap().sync_seq = Some(seq);
        Ok(())
    }
    pub(crate) fn ask_outcomes(&self, ctx: &mut Context<'_>) {
        if self.state != State::Leader {
            return;
        }
        let Some(command) = self
            .leader_command
            .as_ref()
            .filter(|c| c.phase == Phase::Decision)
        else {
            return;
        };
        for to in &self.nodes {
            if to != &self.id && !self.reports.contains_key(to) {
                self.send(
                    ctx,
                    to.clone(),
                    Rpc::MonsterOutcomeRequest {
                        cmd_seq: command.cmd_seq,
                    },
                );
            }
        }
    }
    fn await_decision(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let digest = self
            .pending_command
            .as_ref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "decision has no pending CMD"))?
            .digest;
        self.remember_report(ctx, self.id.clone(), digest);
        self.decide(ctx)?;
        let Some(command) = self
            .leader_command
            .as_ref()
            .filter(|c| c.phase == Phase::Decision)
        else {
            return Ok(());
        };
        // An inherited CMD has no caller; its followers may have already announced.
        if command.request.is_none() {
            self.ask_outcomes(ctx);
        }
        if let Some(timer) = self.report_timer.take() {
            ctx.executor.cancel(timer);
        }
        self.report_timer = Some(ctx.executor.after(
            self.retryms(),
            Task::AskOutcomes,
            self.retryms(),
        )?);
        Ok(())
    }
    pub(crate) fn leader_changed(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        self.repair_leader_changed(ctx)?;
        self.scrub_leader_changed(ctx);
        if self.state != State::Leader
            || self
                .leader_command
                .as_ref()
                .is_some_and(|c| c.term != self.term)
        {
            if let Some(timer) = self.report_timer.take() {
                ctx.executor.cancel(timer);
            }
            let error = Error::new(Code::NotLeader, "node not leader");
            if let Some(mut command) = self.leader_command.take()
                && let Some(request) = &mut command.request
            {
                self.reply(ctx, request, Some(error.clone()), -1, None);
            }
            while let Some(mut request) = self.commands.pop_front() {
                self.reply(ctx, &mut request, Some(error.clone()), -1, None);
            }
            return Ok(());
        }
        ctx.executor.enqueue(Task::PumpLeader);
        Ok(())
    }
    pub(crate) fn pump_leader(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.pump_repair(ctx)? {
            return Ok(());
        }
        self.pump_commands(ctx)
    }
    pub(crate) fn pump_commands(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.stopped || self.fatal_error.is_some() || self.state != State::Leader {
            return Ok(());
        }
        if let Some(command) = self.leader_command.as_mut() {
            if command.term != self.term {
                return Ok(());
            }
            if command.phase == Phase::Cmd
                && self
                    .pending_command
                    .as_ref()
                    .is_some_and(|p| p.seq == command.cmd_seq)
            {
                command.phase = Phase::Decision;
                self.await_decision(ctx)?;
            } else if command.phase == Phase::Sync
                && command.sync_seq.is_some_and(|seq| self.applied_seq >= seq)
                && self.pending_commit.is_none()
            {
                self.leader_command = None;
                self.pump_leader(ctx)?;
            }
            return Ok(());
        }
        if self.commit_term != self.term
            || self.applied_seq < self.commit_seq
            || self.pending_apply.is_some()
            || self.pending_commit.is_some()
        {
            return Ok(());
        }
        if self.repair_state != REPAIR_NONE {
            while let Some(mut request) = self.commands.pop_front() {
                self.reply(ctx, &mut request, Some(self.repair_error(None)), -1, None);
            }
            return Ok(());
        }
        if let Some(pending) = &self.pending_command {
            let seq = pending.seq;
            let id = self.operation()?;
            self.leader_command = Some(LeaderCommand {
                id,
                term: self.term,
                request: None,
                cmd_seq: seq,
                outcomes: None,
                phase: Phase::Decision,
                sync_seq: None,
            });
            self.await_decision(ctx)?;
            return Ok(());
        }
        if self.finish_drain(ctx) {
            return Ok(());
        }
        if let Some(command) = self.next_command(None)? {
            self.append_command(ctx, command, None)?;
        }
        Ok(())
    }
    pub(crate) fn apply_ready(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.stopped
            || self.fatal_error.is_some()
            || self.pending_apply.is_some()
            || self.pending_commit.is_some()
            || self
                .repair
                .local
                .as_ref()
                .is_some_and(|local| local.blocked)
        {
            return Ok(());
        }
        while self.applied_seq < self.commit_seq {
            let seq = self
                .applied_seq
                .checked_add(1)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "applied sequence overflow"))?;
            let record = self.entry(ctx, seq)?.ok_or_else(|| {
                Error::new(Code::MonsterCorrupt, format!("apply entry {seq} not found"))
            })?;
            let hash = record.entry_hash;
            if record.entry.is_empty() {
                if seq == 0 {
                    return self.execute(ctx, record.term, seq, hash, None, false);
                }
                self.advance_applied(ctx, seq, hash)?;
            } else {
                let entry: Entry = wire::decode_payload(&record.entry)
                    .map_err(|e| e.with_code(Code::MonsterCorrupt))?;
                if let Entry::RepairBegin {
                    session,
                    repair_pages,
                } = entry
                {
                    return self.apply_repair_begin(
                        ctx,
                        record.term,
                        seq,
                        hash,
                        session,
                        repair_pages,
                    );
                }
                if matches!(entry, Entry::Cmd { .. }) {
                    if self.draining {
                        self.finish_drain(ctx);
                        return Ok(());
                    }
                    if self.repair_state != REPAIR_NONE {
                        self.fatal(ctx, self.repair_error(None));
                        return Ok(());
                    }
                    entry.validate(&self.nodes, self.quorum, seq)?;
                    if self.pending_command.is_some() {
                        return Err(Error::new(
                            Code::MonsterCorrupt,
                            "CMD entry while another CMD is pending",
                        ));
                    }
                    return self.execute(ctx, record.term, seq, hash, Some(entry), false);
                }
                if !self.apply_sync(ctx, entry, seq, hash)? {
                    return Ok(());
                }
                if self.fatal_error.is_some() {
                    return Ok(());
                }
            }
            self.prune(ctx)?;
            if self.finish_drain(ctx) {
                return Ok(());
            }
        }
        self.pump_leader(ctx)?;
        self.finish_drain(ctx);
        Ok(())
    }
    pub(crate) fn receive_apply_error(
        &mut self,
        ctx: &mut Context<'_>,
        cid: u64,
        tick_count: i64,
        error: Error,
    ) -> Result<()> {
        let pending = self
            .pending_apply
            .as_ref()
            .filter(|pending| pending.cid == cid && pending.tick_count == tick_count)
            .ok_or_else(|| {
                Error::new(Code::MonsterIllegal, "Apply reply has no matching request")
            })?;
        if pending.scrub.is_none() || error.code != Some(Code::RepairOutside) {
            return Err(error);
        }
        ctx.store
            .update_meta(|row| {
                row.repair_state = REPAIR_OUTSIDE;
                Ok(())
            })
            .map_err(|e| e.context("DB1 write repair "))?;
        self.repair_state = REPAIR_OUTSIDE;
        if self.state == State::Leader {
            self.follower(ctx, None, true)?;
        }
        self.fatal(ctx, error);
        Ok(())
    }
    pub(crate) fn receive_apply(
        &mut self,
        ctx: &mut Context<'_>,
        reply: ApplyCompletion,
    ) -> Result<()> {
        let pending = self
            .pending_apply
            .as_ref()
            .filter(|p| p.cid == reply.cid && p.tick_count == reply.tick_count)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Apply reply has no matching request"))?
            .clone();
        reply.receipt.validate()?;
        if reply.receipt.seq == 0 {
            if reply.receipt.local_digest != Some([0; 16]) {
                return Err(Error::new(
                    Code::MonsterCorrupt,
                    "Apply setup receipt digest is not zero",
                ));
            }
            if reply.patchset_hash != [0; 16] {
                return Err(Error::new(
                    Code::MonsterCorrupt,
                    "Apply setup patchset hash is not zero",
                ));
            }
        }
        if reply.receipt.seq != pending.seq {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply receipt sequence does not match execution",
            ));
        }
        if reply.receipt.entry_hash != Some(pending.hash) {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply receipt entry hash does not match execution",
            ));
        }
        if reply.outcomes.len() != pending.count {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply outcome count does not match execution",
            ));
        }
        if reply.receipt.seq > 0 {
            if (pending.scrub.is_some() || pending.repair_complete.is_some())
                && reply.patchset_hash != crate::protocol::empty_patchset_hash()
            {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "Apply internal command patchset hash is not empty",
                ));
            }
            let expected = crate::protocol::digest_cmd(
                pending.term,
                reply.receipt.seq,
                &reply.patchset_hash,
                &reply.outcomes,
            )?;
            if reply.receipt.local_digest != Some(expected) {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "Apply receipt digest does not match execution outcomes",
                ));
            }
        }
        if pending.replay {
            self.pending_apply = None;
            let digest = reply.receipt.local_digest.expect("receipt validated");
            let matches = self
                .pending_command
                .as_ref()
                .is_some_and(|c| c.seq == reply.receipt.seq && c.digest == digest);
            if !matches {
                let mut temp = PendingCommand {
                    seq: reply.receipt.seq,
                    entry_hash: pending.hash,
                    digest,
                    scrub: pending.scrub,
                    repair_complete: pending.repair_complete,
                    outcomes: None,
                    staged: true,
                    committed: false,
                };
                self.rollback_apply(ctx, &mut temp);
                return Err(Error::new(
                    Code::MonsterCorrupt,
                    "replayed CMD digest differs from pending CMD",
                ));
            }
            if let Some(command) = self.pending_command.as_mut() {
                command.staged = true;
            }
            return self.apply_ready(ctx);
        }
        if reply.receipt.seq == 0 {
            self.record_apply(ctx, &reply, pending.scrub)?;
            self.repair.last_receipt = reply.receipt.clone();
            self.applied_seq = reply.receipt.seq;
            self.pending_apply = None;
        } else {
            self.record_staged_apply(ctx, &reply, pending.scrub)?;
            self.applied_seq = reply.receipt.seq;
            self.pending_apply = None;
            let digest = reply.receipt.local_digest.expect("receipt validated");
            let is_internal = pending.scrub.is_some() || pending.repair_complete.is_some();
            if let Some(command) = self
                .leader_command
                .as_mut()
                .filter(|c| c.cmd_seq == reply.receipt.seq)
            {
                command.outcomes = Some(reply.outcomes.clone());
            }
            self.pending_command = Some(PendingCommand {
                seq: reply.receipt.seq,
                entry_hash: pending.hash,
                digest,
                scrub: pending.scrub,
                repair_complete: pending.repair_complete.clone(),
                outcomes: (!is_internal).then_some(reply.outcomes),
                staged: true,
                committed: false,
            });
            self.event(
                ctx,
                Event::Cmd {
                    status: self.status(ctx),
                    cmd_seq: reply.receipt.seq,
                    cmd_count: if pending.scrub.is_some() || pending.repair_complete.is_some() {
                        0
                    } else {
                        pending.count
                    },
                },
            );
            self.announce_outcome(ctx);
        }
        self.prune(ctx)?;
        self.apply_ready(ctx)
    }
    pub(crate) fn receive_apply_commit(
        &mut self,
        ctx: &mut Context<'_>,
        cid: u64,
        tick_count: i64,
        error: Option<Error>,
    ) -> Result<()> {
        let mut pending = self
            .pending_commit
            .take()
            .filter(|p| p.cid == cid && p.tick_count == tick_count)
            .ok_or_else(|| {
                Error::new(
                    Code::MonsterIllegal,
                    "Apply commit reply has no matching request",
                )
            })?;
        if let Some(err) = error {
            if let Some((mut request, _, _)) = pending.reply.take() {
                self.reply(ctx, &mut request, Some(err.clone()), -1, None);
            }
            return Err(err);
        }
        let receipt = storage::Receipt {
            seq: pending.seq,
            entry_hash: Some(pending.entry_hash),
            local_digest: Some(pending.local_digest),
        };
        self.record_commit_receipt(ctx, &receipt)?;
        if let Some(command) = self
            .pending_command
            .as_mut()
            .filter(|c| c.seq == pending.seq)
        {
            command.staged = false;
            command.committed = true;
        }
        if let Some((mut request, cmd_seq, outcomes)) = pending.reply.take() {
            self.reply(ctx, &mut request, None, cmd_seq, outcomes);
        }
        self.prune(ctx)?;
        self.apply_ready(ctx)?;
        self.pump_leader(ctx)?;
        self.finish_drain(ctx);
        Ok(())
    }
    pub(crate) fn submit(
        &mut self,
        ctx: &mut Context<'_>,
        client_id: u64,
        items: Vec<Bytes>,
    ) -> Result<()> {
        let mut request = CommandRequest {
            target: CallTarget::Local(client_id),
            items,
            replied: false,
            scrub: None,
            repair_complete: None,
        };
        let max_bytes = wire::max_frame_bytes()?;
        let validation = self.available().and_then(|()| {
            if command_bytes(&request.items, &self.nodes) > max_bytes {
                Err(Error::new(Code::RpcIllegal, "command items are illegal"))
            } else if self.state != State::Leader && self.leader.is_none() {
                Err(Error::new(Code::NoLeader, "forward no leader"))
            } else {
                Ok(())
            }
        });
        if let Err(error) = validation {
            self.reply(ctx, &mut request, Some(error), -1, None);
            return Ok(());
        }
        if self.state == State::Leader {
            if self.commands.len() >= self.max_commands {
                self.reply(
                    ctx,
                    &mut request,
                    Some(Error::new(Code::SendError, "leader command queue is full")),
                    -1,
                    None,
                );
                return Ok(());
            }
            self.commands.push_back(request);
            self.pump_leader(ctx)?;
        } else {
            let forwarded = self
                .requests
                .values()
                .filter(|r| matches!(r.kind, RequestKind::Forward { .. }))
                .count();
            if forwarded >= self.max_requests {
                self.reply(
                    ctx,
                    &mut request,
                    Some(Error::new(
                        Code::SendError,
                        "forwarded command request queue is full",
                    )),
                    -1,
                    None,
                );
                return Ok(());
            }
            let to = self.leader.clone().expect("leader checked");
            let cid = self.next_rpc_cid();
            let message = Rpc::FwdCmd {
                cid,
                term: self.term,
                items: request.items.clone(),
            };
            self.request(
                ctx,
                to,
                message,
                self.opts.append_timeout_ms(),
                RequestKind::Forward { request },
                Error::new(Code::AppendTimeout, "fwd_cmd timeout"),
            )?;
        }
        Ok(())
    }
    pub(crate) fn receive_monster(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        message: Rpc,
    ) -> Result<()> {
        match message {
            Rpc::FwdCmd { cid, term, items } => {
                let mut request = CommandRequest {
                    target: CallTarget::Remote { to: from, cid },
                    items,
                    replied: false,
                    scrub: None,
                    repair_complete: None,
                };
                let max_bytes = wire::max_frame_bytes()?;
                let validation = if command_bytes(&request.items, &self.nodes) > max_bytes {
                    Err(Error::new(Code::RpcIllegal, "forward CMD illegal"))
                } else if self.state != State::Leader {
                    Err(Error::new(Code::NotLeader, "node not leader"))
                } else if term != self.term {
                    Err(Error::new(Code::TermDiff, "node term different"))
                } else {
                    self.available().and_then(|()| {
                        if self.commands.len() >= self.max_commands {
                            Err(Error::new(Code::SendError, "leader command queue is full"))
                        } else {
                            Ok(())
                        }
                    })
                };
                if let Err(error) = validation {
                    self.reply(ctx, &mut request, Some(error.clone()), -1, None);
                    self.warn(ctx, error);
                    return Ok(());
                }
                self.commands.push_back(request);
                self.pump_leader(ctx)?;
            }
            Rpc::MonsterOutcomeRequest { cmd_seq } => {
                if let Some(command) = self.pending_command.as_ref().filter(|c| c.seq == cmd_seq) {
                    self.send(
                        ctx,
                        from,
                        Rpc::MonsterOutcome {
                            cmd_seq,
                            digest: command.digest,
                        },
                    );
                }
            }
            Rpc::MonsterOutcome { cmd_seq, digest } => {
                if self.state == State::Leader
                    && (self
                        .pending_command
                        .as_ref()
                        .is_some_and(|c| c.seq == cmd_seq)
                        || self
                            .pending_apply
                            .as_ref()
                            .is_some_and(|c| c.seq == cmd_seq))
                {
                    self.remember_report(ctx, from, digest);
                }
            }
            _ => {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "unhandled Raft message reached Monster",
                ));
            }
        }
        Ok(())
    }
}
