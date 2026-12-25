//! Scrubbing and online repair layered on normal command execution.
pub mod db1;
pub mod db2;
mod engine;
pub mod pages;
pub mod scrub_db1;
pub mod target;
pub mod types;
use crate::{
    engine::{CallTarget, CommandRequest, Context, Engine, PendingCommand, Task},
    error::{Code, Error, Result},
    protocol::{ApplyCompletion, Hash, Outcome, ScrubRange, ScrubResult, State},
    storage::{self, REPAIR_NONE},
};
pub(crate) use engine::RepairState;
pub use engine::RepairTask;

impl Engine {
    pub(crate) fn cache_scrub_page_count(
        &mut self,
        ctx: &mut Context<'_>,
        page_count: u32,
    ) -> Result<()> {
        ctx.store
            .update_meta(|row| {
                row.scrub_page_count = i64::from(page_count);
                Ok(())
            })
            .map_err(|e| e.context("DB1 cache scrub page count "))?;
        self.scrub_page_count = i64::from(page_count);
        Ok(())
    }

    pub(crate) fn cancel_scrub_timer(&mut self, ctx: &mut Context<'_>) {
        if let Some(timer) = self.scrub_timer.take() {
            ctx.executor.cancel(timer);
        }
        self.scrub_due = false;
    }

    fn restart_scrub_timer(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        self.cancel_scrub_timer(ctx);
        if self.state == State::Leader
            && !self.draining
            && let Some(scrub) = self.opts.scrub.filter(|scrub| scrub.interval_ms > 0)
        {
            self.scrub_timer = Some(ctx.executor.after(scrub.interval_ms, Task::ScrubDue, 0)?);
        }
        Ok(())
    }

    pub(crate) fn scrub_due(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        self.scrub_timer = None;
        self.scrub_due = true;
        self.pump_leader(ctx)
    }

    pub(crate) fn next_command(
        &mut self,
        completing: Option<(bool, bool)>,
    ) -> Result<Option<CommandRequest>> {
        if self.draining
            || self
                .repair
                .donor
                .as_ref()
                .is_some_and(|donor| donor.blocks_commands())
        {
            return Ok(None);
        }
        if self.repair.next.as_ref().is_some_and(|next| next.due) {
            let next = self.repair.next.take().unwrap();
            return Ok(Some(CommandRequest {
                target: CallTarget::Internal,
                items: Vec::new(),
                replied: false,
                scrub: None,
                repair_complete: Some(next.next),
            }));
        }
        // decide() can append the next CMD together with a not-yet-applied SYNC.
        let count = i128::from(self.scrub_cmd_count)
            + i128::from(
                completing.is_some_and(|(scrub, repair_complete)| !scrub && !repair_complete),
            );
        if let Some(scrub) = self.opts.scrub
            && completing.is_none_or(|(has_scrub, _)| !has_scrub)
            && (self.scrub_due
                || (scrub.interval_cmd > 0 && count >= i128::from(scrub.interval_cmd)))
        {
            let cycle_end = if self.scrub_cycle_end == 0 {
                self.scrub_page_count
            } else {
                self.scrub_cycle_end
            };
            let start = self.scrub_next_page;
            if cycle_end < start {
                return Err(Error::new(
                    Code::MonsterCorrupt,
                    "scrub progress is corrupt",
                ));
            }
            return Ok(Some(CommandRequest {
                target: CallTarget::Internal,
                items: Vec::new(),
                replied: false,
                repair_complete: None,
                scrub: Some(ScrubRange {
                    start: start as u32,
                    count: i64::from(scrub.pages).min(cycle_end - start + 1) as u32,
                    cycle_end: cycle_end as u32,
                }),
            }));
        }
        Ok(self.commands.pop_front())
    }

    pub(crate) fn write_command_decision(
        &mut self,
        ctx: &mut Context<'_>,
        command: &PendingCommand,
        seq: i64,
        hash: Hash,
        repair: i64,
    ) -> Result<()> {
        if repair == REPAIR_NONE {
            if let Some(scrub) = command.scrub {
                let next = i64::from(scrub.start) + i64::from(scrub.count);
                self.scrub_next_page = if next > i64::from(scrub.cycle_end) {
                    1
                } else {
                    next
                };
                self.scrub_cycle_end = if next > i64::from(scrub.cycle_end) {
                    0
                } else {
                    i64::from(scrub.cycle_end)
                };
                self.scrub_cmd_count = 0;
                self.restart_scrub_timer(ctx)?;
            } else if command.repair_complete.is_none() {
                self.scrub_cmd_count = self.scrub_cmd_count.checked_add(1).ok_or_else(|| {
                    Error::new(Code::MonsterIllegal, "scrub command count overflow")
                })?;
            }
        }
        ctx.store
            .update_meta(|row| {
                if row.pending_cmd_seq != Some(command.seq) {
                    return Err(Error::new(
                        Code::SqliteError,
                        "DB1 write CMD decision update count not one",
                    ));
                }
                row.pending_cmd_seq = None;
                row.pending_local_digest = None;
                row.applied_seq = seq;
                row.applied_entry_hash = Some(hash);
                row.repair_state = repair;
                row.scrub_next_page = self.scrub_next_page;
                row.scrub_cycle_end = self.scrub_cycle_end;
                row.scrub_cmd_count = self.scrub_cmd_count;
                Ok(())
            })
            .map_err(|e| e.context("DB1 write CMD decision "))?;
        Ok(())
    }

    pub(crate) fn scrub_leader_changed(&mut self, ctx: &mut Context<'_>) {
        self.cancel_scrub_timer(ctx);
        self.scrub_due = self.state == State::Leader
            && !self.draining
            && self.opts.scrub.is_some_and(|scrub| scrub.interval_ms > 0);
    }

    pub(crate) fn record_apply(
        &mut self,
        ctx: &mut Context<'_>,
        reply: &ApplyCompletion,
        scrub: Option<ScrubRange>,
    ) -> Result<()> {
        storage::copy_apply_into(ctx.store.db()?, &reply.receipt)?;
        ctx.store.dirty = true;
        if scrub.is_some() {
            let Outcome::Fulfilled(value) = &reply.outcomes[0] else {
                return Err(Error::new(Code::RpcIllegal, "scrub result is illegal"));
            };
            let result: ScrubResult = rmpv::ext::from_value(value.clone())
                .map_err(|error| Error::new(Code::RpcIllegal, format!("scrub result: {error}")))?;
            result.validate()?;
            self.cache_scrub_page_count(ctx, result.page_count)?;
        }
        Ok(())
    }

    pub(crate) fn record_staged_apply(
        &mut self,
        ctx: &mut Context<'_>,
        reply: &ApplyCompletion,
        scrub: Option<ScrubRange>,
    ) -> Result<()> {
        storage::record_staged_apply(ctx.store.db()?, &reply.receipt)?;
        ctx.store.dirty = true;
        if scrub.is_some() {
            let Outcome::Fulfilled(value) = &reply.outcomes[0] else {
                return Err(Error::new(Code::RpcIllegal, "scrub result is illegal"));
            };
            let result: ScrubResult = rmpv::ext::from_value(value.clone())
                .map_err(|error| Error::new(Code::RpcIllegal, format!("scrub result: {error}")))?;
            result.validate()?;
            self.cache_scrub_page_count(ctx, result.page_count)?;
        }
        Ok(())
    }

    pub(crate) fn record_commit_receipt(
        &mut self,
        ctx: &mut Context<'_>,
        receipt: &storage::Receipt,
    ) -> Result<()> {
        storage::commit_apply_receipt(ctx.store.db()?, receipt)?;
        ctx.store.dirty = true;
        self.repair.last_receipt = receipt.clone();
        Ok(())
    }
}
