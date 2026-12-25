#[path = "support/protocol.rs"]
#[allow(dead_code)]
mod support;

use bytes::Bytes;
use monsterft::{
    Value,
    engine::{Options, Retention, Scrub},
    error::{Code, Error},
    local::Input,
    protocol::{ApplyCompletion, Entry, Execute, Outcome, ScrubRange, ScrubResult, State},
    rpc::{ApplyRequest, Rpc, RpcEnvelope},
    storage::{self, ProcRole, Receipt},
    wire,
};
use rusqlite::Connection;
use std::{cell::RefCell, collections::VecDeque, rc::Rc};
use support::{Outputs, Protocol};

fn progress(f: &Protocol) -> [i64; 3] {
    let meta = storage::read_meta(&f.db(ProcRole::A)).unwrap();
    [
        meta.scrub_next_page,
        meta.scrub_cycle_end,
        meta.scrub_cmd_count,
    ]
}

fn page_count(f: &Protocol) -> u32 {
    let db = Connection::open(storage::database_paths(&f.base).unwrap().apply).unwrap();
    db.query_row("PRAGMA page_count", [], |row| row.get(0))
        .unwrap()
}

fn persist(f: &Protocol, execute: &Execute, outcomes: Vec<Outcome>) -> ApplyCompletion {
    let db = Connection::open(storage::database_paths(&f.base).unwrap().apply).unwrap();
    let patchset_hash = if execute.seq == 0 {
        [0; 16]
    } else {
        monsterft::protocol::empty_patchset_hash()
    };
    let local_digest = if execute.seq == 0 {
        [0; 16]
    } else {
        monsterft::protocol::digest_cmd(execute.term, execute.seq, &patchset_hash, &outcomes)
            .unwrap()
    };
    let receipt = Receipt {
        seq: execute.seq,
        entry_hash: Some(execute.entry_hash),
        local_digest: Some(local_digest),
    };
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::write_receipt(&db, &receipt).unwrap();
    db.execute_batch("COMMIT").unwrap();
    ApplyCompletion {
        cid: execute.cid,
        tick_count: execute.tick_count,
        receipt,
        outcomes,
        patchset_hash,
    }
}

struct Driver {
    f: Protocol,
    executed: Vec<Execute>,
    published: Outputs,
    hold_scrub: bool,
    held: Option<Execute>,
    hold_replication_seq: Option<i64>,
    reject_next: bool,
}

impl Driver {
    fn new(scrub: Scrub) -> Self {
        Self::with_options(Options {
            scrub: Some(scrub),
            keep: None,
            election_timeout: 1000,
            append_timeout: 100,
            ..Options::default()
        })
    }

    fn with_options(options: Options) -> Self {
        Self {
            f: Protocol::new(options),
            executed: vec![],
            published: vec![],
            hold_scrub: false,
            held: None,
            hold_replication_seq: None,
            reject_next: false,
        }
    }

    fn elect(&mut self) {
        let out = self.f.elect();
        self.drive(out);
        assert_eq!(self.f.status.as_ref().unwrap().state, State::Leader);
    }

    fn drive(&mut self, outputs: Outputs) {
        let mut queue: VecDeque<_> = outputs.into();
        let mut steps = 0;
        while let Some(output) = queue.pop_front() {
            steps += 1;
            assert!(steps < 10_000, "protocol output must quiesce");
            self.published.push(output.clone());
            if output.to == "apply" {
                match rmpv::ext::from_value::<ApplyRequest>(output.message).unwrap() {
                    ApplyRequest::Commit { tx } => {
                        let mut reply = monsterft::local::LocalReply::ack(tx.cid);
                        if let monsterft::local::LocalReply::Ack { tick_count, .. } = &mut reply {
                            *tick_count = Some(tx.tick_count);
                        }
                        queue.extend(self.f.input(Input::ApplyCommitResult {
                            frame: wire::encode_frame(&reply).unwrap(),
                        }));
                        continue;
                    }
                    ApplyRequest::Rollback { tx } => {
                        let mut reply = monsterft::local::LocalReply::ack(tx.cid);
                        if let monsterft::local::LocalReply::Ack { tick_count, .. } = &mut reply {
                            *tick_count = Some(tx.tick_count);
                        }
                        queue.extend(self.f.input(Input::ApplyRollbackResult {
                            frame: wire::encode_frame(&reply).unwrap(),
                        }));
                        continue;
                    }
                    ApplyRequest::Execute { execute } => {
                        self.executed.push(execute.clone());
                        if self.hold_scrub && execute.scrub.is_some() {
                            assert!(self.held.replace(execute).is_none());
                            continue;
                        }
                        let reply = self.completion(&execute);
                        let digest = reply.receipt.local_digest.unwrap();
                        queue.extend(
                            self.f.input(Input::ApplyResult {
                                frame: wire::encode_frame(
                                    &monsterft::local::LocalReply::completion(reply),
                                )
                                .unwrap(),
                            }),
                        );
                        if execute.seq > 0 {
                            queue.extend(self.f.rpc(
                                "b",
                                Rpc::MonsterOutcome {
                                    cmd_seq: execute.seq,
                                    digest,
                                },
                            ));
                        }
                    }
                }
            } else if output.to != "gate" {
                let envelope: RpcEnvelope = rmpv::ext::from_value(output.message).unwrap();
                match envelope.rpc {
                    Rpc::Append {
                        cid,
                        term,
                        seq_p,
                        data,
                        ..
                    } => {
                        let seq = seq_p + data.as_ref().map_or(0, |rows| rows.len() as i64);
                        if data.is_some()
                            && self.hold_replication_seq.is_some_and(|held| seq >= held)
                        {
                            continue;
                        }
                        queue.extend(self.f.rpc(
                            &output.to,
                            Rpc::Ack {
                                cid,
                                term,
                                seq: Some(seq),
                                cmd_seq: None,
                                results: None,
                            },
                        ));
                    }
                    Rpc::MonsterOutcomeRequest { cmd_seq } => {
                        let digest = self.f.receipt().local_digest.unwrap_or([7; 16]);
                        queue.extend(
                            self.f
                                .rpc(&output.to, Rpc::MonsterOutcome { cmd_seq, digest }),
                        );
                    }
                    _ => {}
                }
            }
        }
    }

    fn completion(&mut self, execute: &Execute) -> ApplyCompletion {
        let outcomes = if execute.scrub.is_some() {
            vec![Outcome::Fulfilled(
                rmpv::ext::to_value(ScrubResult {
                    page_count: page_count(&self.f),
                    digest: [5; 16],
                })
                .unwrap(),
            )]
        } else {
            let rejected = std::mem::take(&mut self.reject_next);
            execute.items.as_ref().map_or_else(Vec::new, |items| {
                items
                    .iter()
                    .map(|_| {
                        if rejected {
                            Outcome::Rejected(Error::new(Code::ApplyError, "expected rejection"))
                        } else {
                            Outcome::Fulfilled("ok".into())
                        }
                    })
                    .collect()
            })
        };
        persist(&self.f, execute, outcomes)
    }

    fn submit(&mut self, items: usize) {
        let out = self.f.input(Input::Append {
            client_id: rpc_id(format!("app-{}", self.f.clock)),
            items: (0..items).map(|_| Bytes::from_static(b"app")).collect(),
        });
        self.drive(out);
    }

    fn advance(&mut self, milliseconds: u64) {
        let end = self.f.clock + milliseconds;
        while self.f.clock < end {
            let now = (self.f.clock + 100).min(end);
            let out = self.f.tick(now);
            self.drive(out);
        }
    }

    fn scrubs(&self) -> Vec<ScrubRange> {
        self.executed
            .iter()
            .filter_map(|execute| execute.scrub)
            .collect()
    }
}

#[test]
fn defaults_enable_scrubbing_and_retention() {
    let options = Options::default();
    assert_eq!(options.append_timeout, 3_000);
    let scrub = options.scrub.unwrap();
    assert_eq!(scrub.pages, 4_096);
    assert_eq!(scrub.interval_cmd, 0);
    assert_eq!(scrub.interval_ms, 4_000);
    let keep = options.keep.unwrap();
    assert_eq!(keep.target, 400_000);
    assert_eq!(keep.trigger, 410_000);
    options.validate().unwrap();
    Options {
        scrub: Some(Scrub {
            pages: 0,
            interval_cmd: u64::MAX,
            interval_ms: u64::MAX,
        }),
        keep: None,
        ..Options::default()
    }
    .validate()
    .unwrap();

    Options {
        keep: Some(Retention {
            target: 0,
            trigger: -1,
        }),
        scrub: None,
        ..Options::default()
    }
    .validate()
    .unwrap();
    for scrub in [
        Scrub {
            pages: u32::MAX,
            ..Scrub::default()
        },
        Scrub {
            pages: 1,
            interval_cmd: 0,
            interval_ms: 0,
        },
        Scrub {
            interval_cmd: u64::MAX,
            ..Scrub::default()
        },
        Scrub {
            interval_ms: u64::MAX,
            ..Scrub::default()
        },
    ] {
        assert_eq!(
            Options {
                scrub: Some(scrub),
                ..Options::default()
            }
            .validate()
            .unwrap_err()
            .code,
            Some(Code::ArgumentIllegal)
        );
    }
    let mut driver = Driver::with_options(Options::default());
    driver.elect();
    assert_eq!(
        driver.scrubs().len(),
        1,
        "default leader scrubs after setup"
    );
    for _ in 0..100 {
        driver.submit(1);
    }
    assert_eq!(
        driver.scrubs().len(),
        1,
        "default command interval is disabled"
    );
    driver.advance(4_000);
    assert_eq!(
        driver.scrubs().len(),
        2,
        "default timer threshold is active"
    );
    let mut disabled = Driver::with_options(Options {
        scrub: Some(Scrub {
            pages: 0,
            interval_cmd: u64::MAX,
            interval_ms: u64::MAX,
        }),
        keep: Some(Retention {
            target: 0,
            trigger: -1,
        }),
        ..Options::default()
    });
    disabled.elect();
    disabled.submit(1);
    assert!(disabled.scrubs().is_empty());
}

#[test]
fn command_cadence_counts_batches_including_rejected_batches() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 2,
        interval_ms: 0,
    });
    driver.elect();
    driver.submit(3);
    assert_eq!(progress(&driver.f)[2], 1);
    assert!(driver.scrubs().is_empty());
    driver.reject_next = true;
    driver.submit(1);
    assert_eq!(
        driver.scrubs(),
        vec![ScrubRange {
            start: 1,
            count: 1,
            cycle_end: page_count(&driver.f)
        }]
    );
    assert_eq!(
        progress(&driver.f),
        [2, i64::from(page_count(&driver.f)), 0]
    );
    driver.advance(500);
    assert_eq!(
        driver.scrubs().len(),
        1,
        "scrub/SYNC/heartbeat work does not count as an application CMD"
    );
}

#[test]
fn due_scrubs_are_not_starved_by_the_application_queue() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 2,
        interval_ms: 0,
    });
    driver.elect();
    let mut outputs = vec![];
    for index in 0..8 {
        outputs.extend(driver.f.input(Input::Append {
            client_id: rpc_id(format!("queued-{index}")),
            items: vec![Bytes::from_static(b"queued")],
        }));
    }
    driver.drive(outputs);
    let kinds: Vec<_> = driver
        .executed
        .iter()
        .filter(|execute| execute.seq > 0)
        .map(|execute| execute.scrub.is_some())
        .collect();
    assert_eq!(kinds, [false, false, true].repeat(4));
}

#[test]
fn cycles_keep_their_boundary_during_growth_then_use_the_refreshed_size() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 1,
        interval_ms: 0,
    });
    driver.elect();
    let initial = page_count(&driver.f);
    Connection::open(storage::database_paths(&driver.f.base).unwrap().apply)
        .unwrap()
        .execute_batch("CREATE TABLE bulk(data BLOB); INSERT INTO bulk VALUES(zeroblob(65536))")
        .unwrap();
    let grown = page_count(&driver.f);
    assert!(grown > initial);
    for _ in 0..initial {
        driver.submit(1);
    }
    let cycle = driver.scrubs();
    assert_eq!(
        cycle.iter().map(|range| range.start).collect::<Vec<_>>(),
        (1..=initial).collect::<Vec<_>>()
    );
    assert!(cycle.iter().all(|range| range.cycle_end == initial));
    assert_eq!(progress(&driver.f), [1, 0, 0]);
    driver.submit(1);
    assert_eq!(
        driver.scrubs().last(),
        Some(&ScrubRange {
            start: 1,
            count: 1,
            cycle_end: grown
        })
    );
}

#[test]
fn stale_cycle_beyond_current_page_count_finishes_without_clipping() {
    let mut driver = Driver::new(Scrub {
        pages: 2,
        interval_cmd: 1,
        interval_ms: 0,
    });
    driver.elect();
    let pages = page_count(&driver.f);
    for role in ProcRole::ALL {
        let db = driver.f.db(role);
        storage::update_meta(&db, |row| {
            row.scrub_next_page = i64::from(pages + 1);
            row.scrub_cycle_end = i64::from(pages + 2);
            row.scrub_page_count = i64::from(pages + 2);
            Ok(())
        })
        .unwrap();
    }
    driver.f.reopen();
    assert_eq!(
        storage::read_meta(&driver.f.db(ProcRole::A))
            .unwrap()
            .scrub_page_count,
        i64::from(pages)
    );
    assert_eq!(
        progress(&driver.f),
        [i64::from(pages + 1), i64::from(pages + 2), 0]
    );
    driver.elect();
    driver.submit(1);
    assert_eq!(
        driver.scrubs().last(),
        Some(&ScrubRange {
            start: pages + 1,
            count: 2,
            cycle_end: pages + 2
        })
    );
    assert_eq!(progress(&driver.f), [1, 0, 0]);
    driver.submit(1);
    assert_eq!(
        driver.scrubs().last(),
        Some(&ScrubRange {
            start: 1,
            count: 2,
            cycle_end: pages
        })
    );
}

#[test]
fn idle_timer_and_new_leader_continue_the_saved_cycle() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 0,
        interval_ms: 500,
    });
    driver.elect();
    assert_eq!(driver.scrubs().len(), 1);
    driver.advance(499);
    assert_eq!(driver.scrubs().len(), 1);
    driver.advance(1);
    assert_eq!(driver.scrubs().len(), 2);
    assert!(
        driver
            .executed
            .iter()
            .all(|execute| execute.seq == 0 || execute.scrub.is_some())
    );
    let before = progress(&driver.f);
    driver.f.reopen();
    driver.elect();
    assert_eq!(driver.scrubs().len(), 3);
    assert_eq!(driver.scrubs().last().unwrap().start, before[0] as u32);
    assert_eq!(driver.scrubs().last().unwrap().cycle_end, before[1] as u32);
}

#[test]
fn command_and_timer_intervals_share_a_successful_completion_reset() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 2,
        interval_ms: 500,
    });
    driver.elect();
    driver.advance(300);
    driver.submit(1);
    driver.submit(1);
    assert_eq!(driver.scrubs().len(), 2);
    driver.advance(200);
    assert_eq!(
        driver.scrubs().len(),
        2,
        "the earlier timer was replaced by the command scrub"
    );
    driver.advance(300);
    assert_eq!(driver.scrubs().len(), 3);
}

#[test]
fn pruning_and_restart_preserve_the_cursor_and_partial_command_interval() {
    let mut driver = Driver::with_options(Options {
        scrub: Some(Scrub {
            pages: 1,
            interval_cmd: 3,
            interval_ms: 0,
        }),
        keep: Some(Retention {
            target: 2,
            trigger: 5,
        }),
        ..Options::default()
    });
    driver.elect();
    for _ in 0..5 {
        driver.submit(1);
    }
    let before = progress(&driver.f);
    assert_eq!(before[0], 2);
    assert_eq!(before[2], 2);
    assert!(driver.f.procs.iter().all(|proc| proc.store.log.begin > 0));
    assert!(driver.f.snapshot()[0].1.iter().all(|row| {
        row.entry.is_empty()
            || !matches!(
                wire::decode_payload::<Entry>(&row.entry).unwrap(),
                Entry::Cmd { scrub: Some(_), .. }
            )
    }));
    driver.f.reopen();
    assert_eq!(progress(&driver.f), before);
    driver.elect();
    assert_eq!(
        progress(&driver.f),
        before,
        "election no-op does not consume a command interval"
    );
    driver.submit(1);
    assert_eq!(driver.scrubs().last().unwrap().start, 2);
    assert_eq!(progress(&driver.f)[2], 0);
}

#[test]
fn lost_scrub_completion_recovers_its_decision_without_reexecution() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 1,
        interval_ms: 0,
    });
    driver.elect();
    driver.hold_scrub = true;
    driver.submit(1);
    let execute = driver.held.take().unwrap();
    let before = progress(&driver.f);
    let completion = driver.completion(&execute);
    assert!(driver.f.snapshot()[0].0.meta.applied_seq < completion.receipt.seq);
    driver.hold_scrub = false;
    driver.f.reopen();
    assert_eq!(progress(&driver.f), before);
    assert_eq!(
        driver.f.snapshot()[0].0.meta.pending_cmd_seq,
        Some(execute.seq)
    );
    driver.elect();
    assert_eq!(
        driver
            .executed
            .iter()
            .filter(|request| request.seq == execute.seq)
            .count(),
        1
    );
    assert_eq!(progress(&driver.f)[0], 2);
    assert_eq!(progress(&driver.f)[2], 0);
    driver.f.reopen();
    assert_eq!(
        progress(&driver.f)[0],
        2,
        "another restart cannot advance the same scrub twice"
    );
}

#[test]
fn invalid_scrub_completions_report_their_error_class_and_roll_back_db1() {
    let fields = |page_count: Value, digest: Value| {
        Value::Map(vec![
            ("pageCount".into(), page_count),
            ("digest".into(), digest),
        ])
    };
    let digest = || Value::Binary(vec![5; 16]);
    let mut cases: Vec<_> = [
        ("non-object result", Value::Nil),
        (
            "missing pageCount",
            Value::Map(vec![("digest".into(), digest())]),
        ),
        (
            "missing digest",
            Value::Map(vec![("pageCount".into(), 3.into())]),
        ),
        ("short digest", fields(3.into(), Value::Binary(vec![5; 15]))),
        (
            "non-binary digest",
            fields(3.into(), Value::Array(vec![5.into(); 16])),
        ),
        ("zero pageCount", fields(0.into(), digest())),
        ("excessive pageCount", fields(u32::MAX.into(), digest())),
        ("negative pageCount", fields((-1).into(), digest())),
    ]
    .into_iter()
    .map(|(name, value)| (name, Outcome::Fulfilled(value), Code::RpcIllegal))
    .collect();
    cases.push((
        "rejected scrub",
        Outcome::Rejected(Error::new(Code::ApplyError, "unexpected rejection")),
        Code::RpcIllegal,
    ));

    for (name, outcome, expected) in cases {
        let mut driver = Driver::new(Scrub {
            pages: 1,
            interval_cmd: 1,
            interval_ms: 0,
        });
        driver.elect();
        driver.hold_scrub = true;
        driver.submit(1);
        let execute = driver.held.take().unwrap();
        let before = driver.f.snapshot();
        let reply = persist(&driver.f, &execute, vec![outcome]);

        assert!(
            driver
                .f
                .try_input(Input::ApplyResult {
                    frame: wire::encode_frame(&monsterft::local::LocalReply::completion(reply))
                        .unwrap(),
                })
                .is_none(),
            "{name} must not publish a completion"
        );
        for proc in &driver.f.procs {
            let error = proc.fatal_error().unwrap();
            assert_eq!(error.code, Some(expected), "{name}: {error:?}");
            assert!(
                error.message.starts_with("scrub result"),
                "{name}: {error:?}"
            );
        }
        assert_eq!(driver.f.snapshot(), before, "{name}: DB1 must roll back");
        assert_eq!(driver.f.receipt().seq, execute.seq);
    }

    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 1,
        interval_ms: 0,
    });
    driver.elect();
    driver.hold_scrub = true;
    driver.submit(1);
    let execute = driver.held.take().unwrap();
    let before = driver.f.snapshot();
    let mut reply = driver.completion(&execute);
    reply.receipt.local_digest.as_mut().unwrap()[0] ^= 1;
    assert!(
        driver
            .f
            .try_input(Input::ApplyResult {
                frame: wire::encode_frame(&monsterft::local::LocalReply::completion(reply))
                    .unwrap(),
            })
            .is_none(),
        "tampered scrub digest must not publish a completion"
    );
    for proc in &driver.f.procs {
        let error = proc.fatal_error().unwrap();
        assert_eq!(error.code, Some(Code::MonsterIllegal));
    }
    assert_eq!(driver.f.snapshot(), before);
}

#[test]
fn drain_waits_for_pending_scrub_and_cancels_future_timer_work() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 1,
        interval_ms: 500,
    });
    driver.elect();
    driver.hold_scrub = true;
    driver.submit(1);
    let execute = driver.held.take().unwrap();
    let out = driver.f.input(Input::Drain {
        client_id: rpc_id("drain"),
    });
    assert!(!out.iter().any(|output| {
        output.to == "gate"
            && output.message.as_map().is_some_and(|fields| {
                fields.iter().any(|(key, value)| {
                    key.as_str() == Some("clientId") && value.as_u64() == Some(rpc_id("drain"))
                })
            })
    }));
    driver.drive(out);
    let executions = driver.executed.len();
    driver.advance(600);
    assert_eq!(driver.executed.len(), executions);
    let reply = driver.completion(&execute);
    let digest = reply.receipt.local_digest.unwrap();
    driver.hold_scrub = false;
    let out = driver.f.input(Input::ApplyResult {
        frame: wire::encode_frame(&monsterft::local::LocalReply::completion(reply)).unwrap(),
    });
    driver.drive(out);
    let out = driver.f.rpc(
        "b",
        Rpc::MonsterOutcome {
            cmd_seq: execute.seq,
            digest,
        },
    );
    driver.drive(out);
    assert_eq!(progress(&driver.f)[0], 3);
    assert_eq!(driver.f.snapshot()[0].0.meta.pending_cmd_seq, None);
    assert!(driver.published.iter().any(|output| {
        output.to == "gate"
            && output.message.as_map().is_some_and(|fields| {
                fields.iter().any(|(key, value)| {
                    key.as_str() == Some("clientId") && value.as_u64() == Some(rpc_id("drain"))
                })
            })
    }));
    driver.advance(600);
    assert_eq!(driver.executed.len(), executions);
}

#[test]
fn scrub_cmd_and_sync_commit_timeouts_warn_and_keep_replication_running() {
    for sync in [false, true] {
        let mut driver = Driver::new(Scrub {
            pages: 1,
            interval_cmd: 0,
            interval_ms: 60_000,
        });
        driver.hold_replication_seq = Some(if sync { 2 } else { 1 });
        let warnings = Rc::new(RefCell::new(vec![]));
        for proc in &mut driver.f.procs {
            let role = proc.store.role;
            let warnings = warnings.clone();
            proc.diagnostics
                .on_warn(move |error| warnings.borrow_mut().push((role, error.clone())));
        }
        driver.elect();
        let last = driver.f.snapshot()[0].1.last().unwrap().clone();
        assert!(matches!(
            (sync, wire::decode_payload::<Entry>(&last.entry).unwrap()),
            (false, Entry::Cmd { scrub: Some(_), .. }) | (true, Entry::Sync { .. })
        ));
        driver.advance(100);
        let reports: Vec<_> = warnings
            .borrow()
            .iter()
            .filter(|(_, error)| {
                error.code == Some(Code::AppendTimeout) && error.message == "quorum append timeout"
            })
            .map(|(role, _)| *role)
            .collect();
        assert_eq!(reports, ProcRole::ALL);
        assert_eq!(driver.f.status.as_ref().unwrap().state, State::Leader);
        assert!(
            driver
                .f
                .procs
                .iter()
                .all(|proc| proc.fatal_error().is_none())
        );
        assert!(!driver.published.iter().any(|output| output.to == "gate"
            && output.message.as_map().is_some_and(|fields| {
                fields.iter().any(|(key, value)| {
                    key.as_str() == Some("type") && matches!(value.as_str(), Some("ack" | "err"))
                })
            })));
        driver.hold_replication_seq = None;
        driver.advance(100);
        assert_eq!(driver.f.status.as_ref().unwrap().state, State::Leader);
        assert_eq!(driver.f.snapshot()[0].0.meta.pending_cmd_seq, None);
        assert_eq!(driver.f.snapshot()[0].0.meta.applied_seq, 2);
        assert_eq!(
            driver
                .executed
                .iter()
                .filter(|execute| execute.seq > 0)
                .count(),
            1
        );
        assert_eq!(
            driver.f.snapshot()[0].1.len(),
            3,
            "the original CMD and SYNC finish without duplicate entries"
        );
    }
}

#[test]
fn scrub_completion_rejects_non_empty_patchset_hash_even_with_matching_digest() {
    let mut driver = Driver::new(Scrub {
        pages: 1,
        interval_cmd: 0,
        interval_ms: 60_000,
    });
    driver.hold_scrub = true;
    driver.elect();
    let execute = driver.held.take().unwrap();
    let before = driver.f.snapshot();
    let mut reply = driver.completion(&execute);
    reply.patchset_hash = [9; 16];
    reply.receipt.local_digest = Some(
        monsterft::protocol::digest_cmd(
            execute.term,
            execute.seq,
            &reply.patchset_hash,
            &reply.outcomes,
        )
        .unwrap(),
    );
    assert!(
        driver
            .f
            .try_input(Input::ApplyResult {
                frame: wire::encode_frame(&monsterft::local::LocalReply::completion(reply))
                    .unwrap(),
            })
            .is_none()
    );
    for proc in &driver.f.procs {
        let error = proc
            .fatal_error()
            .expect("scrub non-empty patchsetHash must fail");
        assert_eq!(error.code, Some(Code::MonsterIllegal));
        assert_eq!(
            error.message,
            "Apply internal command patchset hash is not empty"
        );
    }
    assert_eq!(driver.f.snapshot(), before);
}

fn rpc_id(value: impl AsRef<str>) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.as_ref().bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}
