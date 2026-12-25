use bytes::Bytes;
use monsterft::{
    Value,
    error::Code,
    local::{Input, LocalReply, OrderedInput, StartupRequest},
    proc::{Options, Proc},
    storage::{self, ProcRole},
    wire,
};
use std::{cell::RefCell, rc::Rc, time::Duration};

type Replies = Rc<RefCell<Vec<LocalReply>>>;

struct LocalProcs {
    _temp: tempfile::TempDir,
    procs: Vec<Proc>,
    replies: Vec<Replies>,
    fence_publications: Rc<RefCell<Vec<(ProcRole, storage::Meta)>>>,
    _apply: rusqlite::Connection,
}

impl LocalProcs {
    fn new() -> Self {
        Self::open(tempfile::tempdir().unwrap(), [1; 16])
    }

    fn open(temp: tempfile::TempDir, seed: [u8; 16]) -> Self {
        let base = temp.path().join("db");
        let mut procs = Vec::new();
        let mut replies = Vec::new();
        let fence_publications = Rc::new(RefCell::new(Vec::new()));
        let paths = storage::database_paths(&base).unwrap();
        for role in ProcRole::ALL {
            let captured = Rc::new(RefCell::new(Vec::new()));
            let sent = captured.clone();
            let published = fence_publications.clone();
            let path = paths.proc(role).to_owned();
            let mut proc = Proc::new(
                role,
                "a",
                vec!["a".into(), "b".into(), "c".into()],
                Box::new(move |to, frame| {
                    assert_eq!(to, "gate");
                    let reply = wire::decode_frame(&frame)?;
                    if matches!(
                        reply,
                        LocalReply::Ack {
                            outputs: Some(_),
                            ..
                        }
                    ) {
                        storage::read_database(&path, |db| {
                            let meta = storage::read_meta(db)?;
                            if meta.repair_state == storage::REPAIR_NO_REPL {
                                published.borrow_mut().push((role, meta));
                            }
                            Ok(())
                        })?;
                    }
                    sent.borrow_mut().push(reply);
                    Ok(())
                }),
                &base,
                Options {
                    protocol: monsterft::engine::Options {
                        scrub: None,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
            proc.on_receive(
                wire::encode_frame(&StartupRequest::Hello {
                    cid: rpc_id("hello"),
                    seed,
                })
                .unwrap(),
                "gate",
            );
            proc.on_receive(
                wire::encode_frame(&StartupRequest::Open {
                    cid: rpc_id("open"),
                    first_ever: None,
                })
                .unwrap(),
                "gate",
            );
            assert!(!proc.is_stopped());
            procs.push(proc);
            replies.push(captured);
        }
        let apply = storage::open_apply_database(&base, &seed).unwrap();
        for request in [
            StartupRequest::Capture {
                cid: rpc_id("capture"),
            },
            StartupRequest::Adopt {
                cid: rpc_id("adopt"),
            },
            StartupRequest::Reconcile {
                cid: rpc_id("reconcile"),
            },
        ] {
            for proc in &mut procs {
                proc.on_receive(wire::encode_frame(&request).unwrap(), "gate");
                assert!(!proc.is_stopped());
            }
        }
        let page_count = apply
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .unwrap();
        let mut ready = LocalReply::ack(rpc_id("ready"));
        if let LocalReply::Ack {
            page_count: count, ..
        } = &mut ready
        {
            *count = Some(page_count);
        }
        let input = OrderedInput {
            cid: rpc_id("start"),
            tick_count: 1,
            timems: 1,
            input: Input::Start {
                frame: wire::encode_frame(&ready).unwrap(),
            },
        };
        for proc in &mut procs {
            proc.on_receive(wire::encode_frame(&input).unwrap(), "gate");
            assert!(proc.is_open(), "{:?}", proc.fatal_error());
        }
        Self {
            _temp: temp,
            procs,
            replies,
            fence_publications,
            _apply: apply,
        }
    }

    fn reopen(mut self) -> Self {
        for proc in &mut self.procs {
            proc.close().unwrap();
        }
        self.procs.clear();
        self._apply.close().unwrap();
        Self::open(self._temp, [2; 16])
    }
}

#[test]
fn startup_lock_is_reported_without_requesting_repair() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let paths = storage::database_paths(&base).unwrap();
    let locked = rusqlite::Connection::open(&paths.proc_a).unwrap();
    locked.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let replies = Rc::new(RefCell::new(Vec::<LocalReply>::new()));
    let sent = replies.clone();
    let mut proc = Proc::new(
        ProcRole::A,
        "a",
        vec!["a".into(), "b".into(), "c".into()],
        Box::new(move |_, frame| {
            sent.borrow_mut().push(wire::decode_frame(&frame)?);
            Ok(())
        }),
        &base,
        Options::default(),
    )
    .unwrap();
    for request in [
        StartupRequest::Hello {
            cid: rpc_id("hello"),
            seed: [1; 16],
        },
        StartupRequest::Open {
            cid: rpc_id("open"),
            first_ever: None,
        },
    ] {
        proc.on_receive(wire::encode_frame(&request).unwrap(), "gate");
    }
    let error = proc.fatal_error().unwrap();
    assert_eq!(error.code, Some(Code::SqliteError));
    assert_eq!(error.sql_code.unwrap() & 0xff, 5);
    let replies = replies.borrow();
    let LocalReply::Err { error: reply, .. } = replies.last().unwrap() else {
        panic!("missing startup error reply")
    };
    assert_eq!(reply.code, error.code);
    assert_eq!(reply.sql_code, error.sql_code);
    assert!(proc.is_stopped());
}

#[test]
fn three_independent_startups_commit_matching_halves() {
    let locals = LocalProcs::new();
    let states: Vec<_> = locals
        .replies
        .iter()
        .map(|replies| {
            replies
                .borrow()
                .iter()
                .find_map(|reply| match reply {
                    LocalReply::Ack { cid, state, .. } if *cid == rpc_id("reconcile") => *state,
                    _ => None,
                })
                .expect("reconcile returns its canonical DB1 page digest")
        })
        .collect();
    assert!(states.iter().all(|state| state == &states[0]));
    let outputs = locals
        .replies
        .iter()
        .map(|replies| match replies.borrow().last().unwrap() {
            LocalReply::Ack {
                tick_count: Some(1),
                outputs: Some(outputs),
                ..
            } => outputs.clone(),
            _ => panic!("completion missing"),
        })
        .collect::<Vec<_>>();
    assert_eq!(outputs[0].len(), 1);
    assert_eq!(outputs[1].len(), 1);
    assert_eq!(outputs[2].len(), 1);
    let hash = wire::checksum(&outputs[0][0]);
    assert_eq!(outputs[1][0].as_ref(), &hash[..8]);
    assert_eq!(outputs[2][0].as_ref(), &hash[8..]);
    for proc in &locals.procs {
        assert!(proc.store.db().unwrap().is_autocommit());
    }
}

#[test]
fn remote_bad_decode_warns_after_committed_completion() {
    let mut locals = LocalProcs::new();
    let reply_count = locals.replies[0].clone();
    let count = reply_count.borrow().len();
    let seen = Rc::new(RefCell::new(Vec::new()));
    let observed = seen.clone();
    locals.procs[0].diagnostics.on_warn(move |error| {
        assert_eq!(reply_count.borrow().len(), count + 1);
        observed.borrow_mut().push(error.code);
    });
    let corrupt = wire::frame_payload(&[0xc1], &wire::checksum(&[0xc1])).unwrap();
    let input = OrderedInput {
        cid: rpc_id("bad_remote"),
        tick_count: 2,
        timems: 2,
        input: Input::ClusterMessage { frame: corrupt },
    };
    locals.procs[0].on_receive(wire::encode_frame(&input).unwrap(), "gate");
    assert!(locals.procs[0].is_open());
    assert_eq!(*seen.borrow(), vec![Some(Code::FrameCorrupt)]);
    assert_eq!(locals.procs[0].tick_count, 2);
}

#[test]
fn local_checksum_failure_stops_before_error_then_close() {
    let mut locals = LocalProcs::new();
    let proc = &mut locals.procs[0];
    let stop = proc.stop_handle();
    let events = Rc::new(RefCell::new(Vec::new()));
    let errors = events.clone();
    let closes = events.clone();
    proc.diagnostics.on_error(move |error| {
        assert!(stop.is_stopped());
        assert_eq!(error.code, Some(Code::FrameCorrupt));
        errors.borrow_mut().push("error");
    });
    proc.diagnostics
        .on_close(move || closes.borrow_mut().push("close"));
    let before = locals.replies[0].borrow().len();
    proc.on_receive(Bytes::from_static(b"invalid"), "gate");
    assert!(proc.is_stopped());
    assert_eq!(*events.borrow(), vec!["error", "close"]);
    assert_eq!(locals.replies[0].borrow().len(), before);
}

#[test]
fn malformed_apply_outcomes_stop_before_protocol_execution_or_publication() {
    use monsterft::{
        log::LogEntry,
        protocol::{ApplyCompletion, Outcome},
    };

    for outcomes in [
        Value::Nil,
        Value::Array(vec![Value::Nil]),
        Value::Array(vec![Value::Array(vec![0.into()])]),
        Value::Array(vec![Value::Array(vec![2.into(), "value".into()])]),
        Value::Array(vec![Value::Array(vec![
            1.into(),
            7.into(),
            Value::Nil,
            Value::Nil,
        ])]),
    ] {
        let mut locals = LocalProcs::new();
        deliver(
            &mut locals,
            2,
            append_input(
                -1,
                1,
                vec![
                    LogEntry {
                        term: 1,
                        entry: Vec::new(),
                    },
                    command_entry(),
                ],
            ),
        );
        let setup = latest_execute(&locals);
        finish_execute(&mut locals, 3, setup);
        let command = latest_execute(&locals);
        let reply = LocalReply::completion(ApplyCompletion {
            cid: command.cid,
            tick_count: command.tick_count,
            receipt: storage::Receipt {
                seq: command.seq,
                entry_hash: Some(command.entry_hash),
                local_digest: Some([1; 16]),
            },
            outcomes: vec![Outcome::Fulfilled("ok".into())],
            patchset_hash: monsterft::protocol::empty_patchset_hash(),
        });
        let mut reply_value: Value =
            wire::decode_frame(&wire::encode_frame(&reply).unwrap()).unwrap();
        let Value::Map(fields) = &mut reply_value else {
            unreachable!()
        };
        let field = fields
            .iter_mut()
            .find(|(key, _)| key.as_str() == Some("outcomes"))
            .unwrap();
        field.1 = outcomes;
        let input = OrderedInput {
            cid: rpc_id("malformed-apply-outcomes"),
            tick_count: 4,
            timems: 4,
            input: Input::ApplyResult {
                frame: wire::encode_frame(&reply_value).unwrap(),
            },
        };
        let frame = wire::encode_frame(&input).unwrap();
        for (index, proc) in locals.procs.iter_mut().enumerate() {
            let before = storage::read_state(proc.store.db().unwrap()).unwrap();
            let count = locals.replies[index].borrow().len();
            proc.on_receive(frame.clone(), "gate");
            assert!(proc.is_stopped());
            assert_eq!(proc.fatal_error().unwrap().code, Some(Code::RpcIllegal));
            assert_eq!(locals.replies[index].borrow().len(), count + 1);
            assert!(matches!(
                locals.replies[index].borrow().last(),
                Some(LocalReply::Err { error, .. }) if error.code == Some(Code::RpcIllegal)
            ));
            assert_eq!(proc.tick_count, 3, "malformed input never executes");
            assert_eq!(
                storage::read_database(&proc.store.log.path, storage::read_state).unwrap(),
                before
            );
        }
    }
}

#[test]
fn missing_or_malformed_apply_patchset_hash_fails_all_procs_with_rpc_illegal() {
    use monsterft::{
        log::LogEntry,
        protocol::{ApplyCompletion, Outcome, digest_cmd, empty_patchset_hash},
    };
    for replacement in [None, Some(Value::Nil), Some(Value::Binary(vec![0; 15]))] {
        let mut locals = LocalProcs::new();
        deliver(
            &mut locals,
            2,
            append_input(
                -1,
                1,
                vec![
                    LogEntry {
                        term: 1,
                        entry: Vec::new(),
                    },
                    command_entry(),
                ],
            ),
        );
        let setup = latest_execute(&locals);
        finish_execute(&mut locals, 3, setup);
        let command = latest_execute(&locals);
        let outcomes = vec![Outcome::Fulfilled("ok".into())];
        let patchset_hash = empty_patchset_hash();
        let digest = digest_cmd(command.term, command.seq, &patchset_hash, &outcomes).unwrap();
        let reply = LocalReply::completion(ApplyCompletion {
            cid: command.cid,
            tick_count: command.tick_count,
            receipt: storage::Receipt {
                seq: command.seq,
                entry_hash: Some(command.entry_hash),
                local_digest: Some(digest),
            },
            outcomes,
            patchset_hash,
        });
        let mut reply_value: Value =
            wire::decode_frame(&wire::encode_frame(&reply).unwrap()).unwrap();
        let Value::Map(fields) = &mut reply_value else {
            unreachable!()
        };
        if let Some(value) = replacement {
            let field = fields
                .iter_mut()
                .find(|(key, _)| key.as_str() == Some("patchsetHash"))
                .unwrap();
            field.1 = value;
        } else {
            fields.retain(|(key, _)| key.as_str() != Some("patchsetHash"));
        }
        let input = OrderedInput {
            cid: rpc_id("malformed-apply-patchset-hash"),
            tick_count: 4,
            timems: 4,
            input: Input::ApplyResult {
                frame: wire::encode_frame(&reply_value).unwrap(),
            },
        };
        let frame = wire::encode_frame(&input).unwrap();
        for (index, proc) in locals.procs.iter_mut().enumerate() {
            let before = storage::read_state(proc.store.db().unwrap()).unwrap();
            let count = locals.replies[index].borrow().len();
            proc.on_receive(frame.clone(), "gate");
            assert!(proc.is_stopped());
            assert_eq!(proc.fatal_error().unwrap().code, Some(Code::RpcIllegal));
            assert_eq!(locals.replies[index].borrow().len(), count + 1);
            assert!(matches!(
                locals.replies[index].borrow().last(),
                Some(LocalReply::Err { error, .. }) if error.code == Some(Code::RpcIllegal)
            ));
            assert_eq!(proc.tick_count, 3, "malformed input never executes");
            assert_eq!(
                storage::read_database(&proc.store.log.path, storage::read_state).unwrap(),
                before
            );
        }
    }
}

#[test]
fn corrupted_apply_result_frame_fails_all_procs_with_frame_corrupt() {
    use monsterft::{
        log::LogEntry,
        protocol::{ApplyCompletion, Outcome},
    };
    let mut locals = LocalProcs::new();
    deliver(
        &mut locals,
        2,
        append_input(
            -1,
            1,
            vec![
                LogEntry {
                    term: 1,
                    entry: Vec::new(),
                },
                command_entry(),
            ],
        ),
    );
    let setup = latest_execute(&locals);
    finish_execute(&mut locals, 3, setup);
    let command = latest_execute(&locals);
    let mut apply_frame = wire::encode_frame(&LocalReply::completion(ApplyCompletion {
        cid: command.cid,
        tick_count: command.tick_count,
        receipt: storage::Receipt {
            seq: command.seq,
            entry_hash: Some(command.entry_hash),
            local_digest: Some([1; 16]),
        },
        outcomes: vec![Outcome::Fulfilled("ok".into())],
        patchset_hash: monsterft::protocol::empty_patchset_hash(),
    }))
    .unwrap()
    .to_vec();
    let last = apply_frame.len() - 1;
    apply_frame[last] ^= 0xff;
    let frame = wire::encode_frame(&OrderedInput {
        cid: rpc_id("corrupt-apply-frame"),
        tick_count: 4,
        timems: 4,
        input: Input::ApplyResult {
            frame: apply_frame.into(),
        },
    })
    .unwrap();
    for (index, proc) in locals.procs.iter_mut().enumerate() {
        let before = storage::read_state(proc.store.db().unwrap()).unwrap();
        let count = locals.replies[index].borrow().len();
        proc.on_receive(frame.clone(), "gate");
        assert!(proc.is_stopped());
        assert_eq!(proc.fatal_error().unwrap().code, Some(Code::FrameCorrupt));
        assert_eq!(locals.replies[index].borrow().len(), count + 1);
        assert!(matches!(
            locals.replies[index].borrow().last(),
            Some(LocalReply::Err { error, .. }) if error.code == Some(Code::FrameCorrupt)
        ));
        assert_eq!(proc.tick_count, 3);
        assert_eq!(
            storage::read_database(&proc.store.log.path, storage::read_state).unwrap(),
            before
        );
    }
}

#[test]
fn nested_checksum_failure_is_local_after_gates_acceptance() {
    let mut locals = LocalProcs::new();
    let before = locals.replies[0].borrow().len();
    let input = OrderedInput {
        cid: rpc_id("nested"),
        tick_count: 2,
        timems: 2,
        input: Input::ClusterMessage {
            frame: Bytes::from_static(b"bad nested frame"),
        },
    };
    locals.procs[0].on_receive(wire::encode_frame(&input).unwrap(), "gate");
    assert_eq!(
        locals.procs[0].fatal_error().unwrap().code,
        Some(Code::FrameCorrupt)
    );
    assert_eq!(locals.replies[0].borrow().len(), before + 1);
    assert!(matches!(
        locals.replies[0].borrow().last(),
        Some(LocalReply::Err { error, .. }) if error.code == Some(Code::FrameCorrupt)
    ));
}

#[test]
fn stale_generation_overrides_pending_remote_warning() {
    let mut locals = LocalProcs::new();
    let seen = Rc::new(RefCell::new(0));
    let count = seen.clone();
    locals.procs[0]
        .diagnostics
        .on_warn(move |_| *count.borrow_mut() += 1);
    locals.procs[0]
        .store
        .db()
        .unwrap()
        .execute(
            "UPDATE monsterft_meta SET generation=? WHERE id=1",
            [vec![2u8; 16]],
        )
        .unwrap();
    let malformed = wire::frame_payload(&[0xc1], &wire::checksum(&[0xc1])).unwrap();
    let input = OrderedInput {
        cid: rpc_id("stale"),
        tick_count: 2,
        timems: 2,
        input: Input::ClusterMessage { frame: malformed },
    };
    locals.procs[0].on_receive(wire::encode_frame(&input).unwrap(), "gate");
    assert_eq!(
        locals.procs[0].fatal_error().unwrap().code,
        Some(Code::GenerationDiff)
    );
    assert_eq!(*seen.borrow(), 0);
}

#[test]
fn duplicated_tick_and_late_hello_are_terminal_state_errors() {
    let mut locals = LocalProcs::new();
    let tick = OrderedInput {
        cid: rpc_id("duplicate"),
        tick_count: 1,
        timems: 1,
        input: Input::Tick,
    };
    locals.procs[0].on_receive(wire::encode_frame(&tick).unwrap(), "gate");
    assert_eq!(
        locals.procs[0].fatal_error().unwrap().code,
        Some(Code::MonsterIllegal)
    );
    locals.procs[1].on_receive(
        wire::encode_frame(&StartupRequest::Hello {
            cid: rpc_id("late"),
            seed: [1; 16],
        })
        .unwrap(),
        "gate",
    );
    assert_eq!(
        locals.procs[1].fatal_error().unwrap().code,
        Some(Code::MonsterIllegal)
    );
}

#[test]
fn watchdog_is_native_and_runs_without_protocol_clock_advance() {
    let mut locals = LocalProcs::new();
    let proc = &mut locals.procs[0];
    let deadline = proc.watchdog_deadline().unwrap();
    proc.check_watchdog(deadline - Duration::from_millis(1));
    assert!(proc.is_open());
    proc.check_watchdog(deadline);
    assert!(proc.is_stopped());
    assert_eq!(proc.fatal_error().unwrap().code, Some(Code::LocalTimeout));
    assert_eq!(proc.tick_count, 1);
}

#[test]
fn malformed_remote_addresses_warn_without_an_output() {
    use monsterft::protocol::Envelope;
    let mut locals = LocalProcs::new();
    let warnings = Rc::new(RefCell::new(Vec::new()));
    let seen = warnings.clone();
    locals.procs[0]
        .diagnostics
        .on_warn(move |error| seen.borrow_mut().push(error.code));
    for (index, (to, from)) in [
        ("wrong-node", "b"),
        ("a", "a"),
        ("a", "outside"),
        ("a", "procA"),
    ]
    .into_iter()
    .enumerate()
    {
        let frame = wire::encode_frame(&Envelope {
            to: to.to_owned(),
            message: Value::Map(vec![
                ("type".into(), "vote".into()),
                ("from".into(), from.into()),
            ]),
        })
        .unwrap();
        let tick = index as i64 + 2;
        let input = OrderedInput {
            cid: rpc_id(format!("bad-address-{tick}")),
            tick_count: tick,
            timems: tick as u64,
            input: Input::ClusterMessage { frame },
        };
        locals.procs[0].on_receive(wire::encode_frame(&input).unwrap(), "gate");
        assert!(locals.procs[0].is_open());
        assert!(matches!(locals.replies[0].borrow().last().unwrap(),
            LocalReply::Ack { outputs: Some(outputs), tick_count: Some(count), .. }
            if outputs.is_empty() && *count == tick));
        assert_eq!(warnings.borrow().len(), index + 1);
        assert_eq!(warnings.borrow()[index], Some(Code::RpcIllegal));
    }
}

fn deliver(locals: &mut LocalProcs, tick: i64, input: Input) {
    let ordered = OrderedInput {
        cid: rpc_id(format!("input-{tick}")),
        tick_count: tick,
        timems: tick as u64,
        input,
    };
    let frame = wire::encode_frame(&ordered).unwrap();
    for proc in &mut locals.procs {
        proc.on_receive(frame.clone(), "gate");
    }
}

fn append_input(previous: i64, commit: i64, entries: Vec<monsterft::log::LogEntry>) -> Input {
    use monsterft::{
        protocol::Envelope,
        rpc::{Rpc, RpcEnvelope},
    };
    Input::ClusterMessage {
        frame: wire::encode_frame(&Envelope {
            to: "a".into(),
            message: RpcEnvelope {
                from: "b".into(),
                rpc: Rpc::Append {
                    cid: (previous + 2) as u64,
                    term: 1,
                    term_p: if previous < 0 { -1 } else { 1 },
                    seq_p: previous,
                    commit_seq: commit,
                    data: Some(entries),
                    repl_cancelled: None,
                },
            },
        })
        .unwrap(),
    }
}

fn cancellation_input(term: i64) -> Input {
    use monsterft::{
        protocol::Envelope,
        rpc::{Rpc, RpcEnvelope},
    };
    Input::ClusterMessage {
        frame: wire::encode_frame(&Envelope {
            to: "a".into(),
            message: RpcEnvelope {
                from: "b".into(),
                rpc: Rpc::Append {
                    cid: 99,
                    term,
                    term_p: -1,
                    seq_p: -1,
                    commit_seq: -1,
                    data: None,
                    repl_cancelled: Some(true),
                },
            },
        })
        .unwrap(),
    }
}

fn assert_cancellation_completion(locals: &LocalProcs, tick: i64) {
    use monsterft::{protocol::Envelope, rpc::GateNotice};
    let outputs: Vec<_> = locals
        .replies
        .iter()
        .map(|replies| {
            let replies = replies.borrow();
            let LocalReply::Ack {
                tick_count: Some(seen_tick),
                outputs: Some(outputs),
                ..
            } = replies.last().unwrap()
            else {
                panic!("cancellation completion missing");
            };
            assert_eq!(*seen_tick, tick);
            outputs.clone()
        })
        .collect();
    let fence: Envelope<GateNotice> = wire::decode_payload(outputs[0].last().unwrap()).unwrap();
    assert_eq!(fence.to, "gate");
    assert!(matches!(
        fence.message,
        GateNotice::Fence {
            code: Code::RepairNoRepl
        }
    ));
    assert_eq!(outputs[0].len(), outputs[1].len());
    assert_eq!(outputs[0].len(), outputs[2].len());
    for (index, payload) in outputs[0].iter().enumerate() {
        let hash = wire::checksum(payload);
        assert_eq!(outputs[1][index].as_ref(), &hash[..8]);
        assert_eq!(outputs[2][index].as_ref(), &hash[8..]);
    }
}

#[test]
fn cancellation_commits_before_publication_before_setup_and_remains_fenced_on_restart() {
    let mut locals = LocalProcs::new();
    let diagnostics = Rc::new(RefCell::new(Vec::new()));
    for proc in &mut locals.procs {
        let seen = diagnostics.clone();
        proc.diagnostics
            .on_error(move |error| seen.borrow_mut().push(error.code));
    }
    deliver(&mut locals, 2, cancellation_input(0));
    assert_cancellation_completion(&locals, 2);
    assert_eq!(
        locals.fence_publications.borrow().len(),
        3,
        "each separate reader observes COMMIT before the completion is sent"
    );
    for (role, meta) in locals.fence_publications.borrow().iter() {
        assert_eq!(meta.repair_state, storage::REPAIR_NO_REPL, "{role:?}");
        assert_eq!(meta.applied_seq, -1);
    }
    assert_eq!(*diagnostics.borrow(), vec![Some(Code::RepairNoRepl); 3]);
    let states: Vec<_> = locals
        .procs
        .iter()
        .map(|proc| {
            assert!(proc.is_open());
            assert!(!proc.is_stopped());
            assert!(proc.fatal_error().is_none());
            assert!(proc.store.db().unwrap().is_autocommit());
            assert!(proc.watchdog_deadline().is_some());
            storage::read_state(proc.store.db().unwrap()).unwrap()
        })
        .collect();
    let counts: Vec<_> = locals
        .replies
        .iter()
        .map(|replies| replies.borrow().len())
        .collect();
    deliver(
        &mut locals,
        3,
        append_input(
            -1,
            0,
            vec![monsterft::log::LogEntry {
                term: 1,
                entry: vec![],
            }],
        ),
    );
    for (index, proc) in locals.procs.iter().enumerate() {
        assert_eq!(proc.tick_count, 2);
        assert_eq!(locals.replies[index].borrow().len(), counts[index]);
        assert_eq!(
            storage::read_state(proc.store.db().unwrap()).unwrap(),
            states[index]
        );
    }
    let deadline = locals.procs[0].watchdog_deadline().unwrap();
    locals.procs[0].check_watchdog(deadline - Duration::from_millis(1));
    assert!(locals.procs[0].is_open());
    locals.procs[0].check_watchdog(deadline);
    assert_eq!(
        locals.procs[0].fatal_error().unwrap().code,
        Some(Code::LocalTimeout)
    );
    let mut locals = locals.reopen();
    assert_cancellation_completion(&locals, 1);
    for proc in &mut locals.procs {
        assert_eq!(
            proc.store.load().unwrap().repair_state,
            storage::REPAIR_NO_REPL
        );
        assert_eq!(proc.store.load().unwrap().applied_seq, -1);
        proc.on_receive(
            wire::encode_frame(&StartupRequest::Close {
                cid: rpc_id("cleanup"),
            })
            .unwrap(),
            "gate",
        );
        assert!(proc.is_stopped());
        assert!(proc.store.db().is_err());
        assert!(proc.fatal_error().is_none());
    }
}

#[test]
fn failed_cancellation_fence_rolls_back_without_publishing_completion() {
    let mut locals = LocalProcs::new();
    let before: Vec<_> = locals
        .replies
        .iter()
        .map(|replies| replies.borrow().len())
        .collect();
    for proc in &locals.procs {
        proc.store.db().unwrap().execute_batch("CREATE TRIGGER fail_fence BEFORE UPDATE OF repair_state ON monsterft_meta BEGIN SELECT RAISE(ABORT,'failed cancellation fence'); END").unwrap();
    }
    deliver(&mut locals, 2, cancellation_input(1));
    assert!(locals.fence_publications.borrow().is_empty());
    for (index, proc) in locals.procs.iter().enumerate() {
        assert!(proc.is_stopped());
        assert!(!proc.is_open());
        assert_eq!(proc.fatal_error().unwrap().code, Some(Code::SqliteError));
        assert_eq!(locals.replies[index].borrow().len(), before[index] + 1);
        assert!(matches!(
            locals.replies[index].borrow().last(),
            Some(LocalReply::Err { error, .. }) if error.code == Some(Code::SqliteError)
        ));
        storage::read_database(&proc.store.log.path, |db| {
            let state = storage::read_state(db)?;
            assert_eq!(state.meta.repair_state, storage::REPAIR_NONE);
            assert_eq!(
                state.election.term, 0,
                "leader adoption rolls back with the failed fence"
            );
            Ok(())
        })
        .unwrap();
    }
}

fn command_entry() -> monsterft::log::LogEntry {
    monsterft::log::LogEntry {
        term: 1,
        entry: wire::encode_payload(&monsterft::protocol::Entry::Cmd {
            repair_complete: None,
            match_index: vec![-1; 3],
            items: vec![Bytes::from_static(b"command")],
            scrub: None,
        })
        .unwrap(),
    }
}

fn latest_execute(locals: &LocalProcs) -> monsterft::protocol::Execute {
    use monsterft::{protocol::Envelope, rpc::ApplyRequest};
    let replies = locals.replies[0].borrow();
    let LocalReply::Ack {
        outputs: Some(outputs),
        ..
    } = replies.last().unwrap()
    else {
        panic!("expected completion, found {:?}", replies.last());
    };
    outputs
        .iter()
        .find_map(|payload| {
            let envelope: Envelope<Value> = wire::decode_payload(payload).unwrap();
            if envelope.to != "apply" {
                return None;
            }
            let ApplyRequest::Execute { execute } =
                rmpv::ext::from_value(envelope.message).unwrap()
            else {
                return None;
            };
            Some(execute)
        })
        .expect("input did not execute Apply")
}

fn finish_execute(locals: &mut LocalProcs, tick: i64, request: monsterft::protocol::Execute) {
    use monsterft::protocol::{ApplyCompletion, Outcome, digest_cmd, empty_patchset_hash};
    let outcomes = request.items.map_or_else(Vec::new, |items| {
        items.iter().map(|_| Outcome::Fulfilled(1.into())).collect()
    });
    let patchset_hash = if request.seq == 0 {
        [0; 16]
    } else {
        empty_patchset_hash()
    };
    let local_digest = if request.seq == 0 {
        [0; 16]
    } else {
        digest_cmd(request.term, request.seq, &patchset_hash, &outcomes).unwrap()
    };
    let receipt = storage::Receipt {
        seq: request.seq,
        entry_hash: Some(request.entry_hash),
        local_digest: Some(local_digest),
    };
    locals._apply.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::write_receipt(&locals._apply, &receipt).unwrap();
    locals._apply.execute_batch("COMMIT").unwrap();
    deliver(
        locals,
        tick,
        Input::ApplyResult {
            frame: wire::encode_frame(&LocalReply::completion(ApplyCompletion {
                cid: request.cid,
                tick_count: request.tick_count,
                receipt,
                outcomes,
                patchset_hash,
            }))
            .unwrap(),
        },
    );
}

fn append_repair_decision(locals: &mut LocalProcs, quorum: bool) {
    use monsterft::{log::LogEntry, protocol::Entry};
    let sync = Entry::Sync {
        cmd_seq: 1,
        quorum,
        agree: if quorum {
            vec!["b".into(), "c".into()]
        } else {
            Vec::new()
        },
        disagree: if quorum {
            vec!["a".into()]
        } else {
            vec!["a".into(), "b".into(), "c".into()]
        },
        digest: quorum.then_some([9; 16]),
    };
    deliver(
        locals,
        2,
        append_input(
            -1,
            2,
            vec![
                LogEntry {
                    term: 1,
                    entry: Vec::new(),
                },
                command_entry(),
                LogEntry {
                    term: 1,
                    entry: wire::encode_payload(&sync).unwrap(),
                },
            ],
        ),
    );
    assert!(
        locals.procs[0].is_open(),
        "{:?}",
        locals.procs[0].fatal_error()
    );
    let setup = latest_execute(locals);
    assert_eq!(setup.seq, 0);
    assert_eq!(setup.tick_count, 2);
    finish_execute(locals, 3, setup);
    assert!(
        locals.procs[0].is_open(),
        "{:?}",
        locals.procs[0].fatal_error()
    );
    let command = latest_execute(locals);
    assert_eq!(command.seq, 1);
    assert_eq!(command.tick_count, 3);
    finish_execute(locals, 4, command);
}

#[test]
fn repair_decisions_commit_before_agreed_completion_and_remain_inert_until_cleanup() {
    use monsterft::{
        protocol::{Envelope, Event},
        rpc::GateNotice,
    };
    for (quorum, code, repair) in [
        (true, Code::RepairOutside, storage::REPAIR_OUTSIDE),
        (false, Code::RepairNoQuorum, storage::REPAIR_NO_QUORUM),
    ] {
        let mut locals = LocalProcs::new();
        let replies = locals.replies[0].clone();
        let path = locals.procs[0].store.log.path.clone();
        let stop = locals.procs[0].stop_handle();
        let observed = Rc::new(RefCell::new(Vec::new()));
        let errors = observed.clone();
        locals.procs[0].diagnostics.on_error(move |error| {
            assert!(!stop.is_stopped());
            assert_eq!(error.code, Some(code));
            // Another connection can observe only committed state, even from
            // the synchronous repair error listener.
            let db = rusqlite::Connection::open(&path).unwrap();
            let meta = storage::read_meta(&db).unwrap();
            assert_eq!(meta.repair_state, repair);
            assert_eq!(meta.applied_seq, 2);
            assert_eq!(meta.pending_cmd_seq, None);
            let replies = replies.borrow();
            let LocalReply::Ack {
                tick_count: Some(4),
                outputs: Some(outputs),
                ..
            } = replies.last().unwrap()
            else {
                panic!("repair error preceded its completion");
            };
            let out: Envelope<GateNotice> = wire::decode_payload(outputs.last().unwrap()).unwrap();
            assert_eq!(out.to, "gate");
            assert!(matches!(out.message, GateNotice::Fence { code: seen } if seen == code));
            errors.borrow_mut().push("error");
        });
        let closes = observed.clone();
        locals.procs[0]
            .diagnostics
            .on_close(move || closes.borrow_mut().push("close"));
        append_repair_decision(&mut locals, quorum);
        for proc in &locals.procs {
            assert!(proc.is_open());
            assert!(!proc.is_stopped());
            assert!(proc.fatal_error().is_none());
            assert!(proc.store.db().unwrap().is_autocommit());
            assert_eq!(
                storage::read_meta(proc.store.db().unwrap())
                    .unwrap()
                    .repair_state,
                repair
            );
        }
        assert_eq!(*observed.borrow(), vec!["error"]);
        let outputs: Vec<_> = locals
            .replies
            .iter()
            .map(|replies| {
                let replies = replies.borrow();
                let LocalReply::Ack {
                    tick_count: Some(4),
                    outputs: Some(outputs),
                    ..
                } = replies.last().unwrap()
                else {
                    panic!("repair completion missing");
                };
                outputs.clone()
            })
            .collect();
        assert_eq!(outputs[0].len(), outputs[1].len());
        assert_eq!(outputs[0].len(), outputs[2].len());
        for (index, payload) in outputs[0].iter().enumerate() {
            let hash = wire::checksum(payload);
            assert_eq!(outputs[1][index].as_ref(), &hash[..8]);
            assert_eq!(outputs[2][index].as_ref(), &hash[8..]);
        }
        let decoded: Vec<Envelope<Value>> = outputs[0]
            .iter()
            .map(|out| wire::decode_payload(out).unwrap())
            .collect();
        assert!(
            decoded[..decoded.len() - 1].iter().any(|out| {
                out.to == "gate"
                    && matches!(
                        rmpv::ext::from_value::<Event>(out.message.clone()),
                        Ok(Event::Sync { cmd_seq: 1, .. })
                    )
            }),
            "committed ordinary SYNC output precedes the fence"
        );
        assert_eq!(storage::read_apply(&locals._apply).unwrap().seq, 1);
        let before: Vec<_> = locals.replies.iter().map(|r| r.borrow().len()).collect();
        let snapshots: Vec<_> = locals
            .procs
            .iter()
            .map(|p| storage::read_state(p.store.db().unwrap()).unwrap())
            .collect();
        deliver(&mut locals, 5, append_input(2, 3, vec![command_entry()]));
        for (index, proc) in locals.procs.iter_mut().enumerate() {
            proc.on_receive(
                wire::encode_frame(&StartupRequest::Hello {
                    cid: rpc_id("ignored-restart"),
                    seed: [2; 16],
                })
                .unwrap(),
                "gate",
            );
            assert_eq!(locals.replies[index].borrow().len(), before[index]);
            assert_eq!(proc.tick_count, 4);
            assert_eq!(
                storage::read_state(proc.store.db().unwrap()).unwrap(),
                snapshots[index]
            );
            proc.on_receive(
                wire::encode_frame(&StartupRequest::Close {
                    cid: rpc_id("cleanup"),
                })
                .unwrap(),
                "gate",
            );
            assert!(proc.is_stopped());
            assert!(!proc.is_open());
            assert!(proc.store.db().is_err());
            assert!(proc.fatal_error().is_none());
            assert!(
                matches!(locals.replies[index].borrow().last().unwrap(), LocalReply::Ack { cid, .. } if *cid == rpc_id("cleanup"))
            );
        }
        assert_eq!(*observed.borrow(), vec!["error", "close"]);
    }
}

#[test]
fn inert_repair_owners_keep_the_normal_gate_watchdog() {
    for (quorum, code) in [(true, Code::RepairOutside), (false, Code::RepairNoQuorum)] {
        let mut locals = LocalProcs::new();
        let previous_deadline = locals.procs[0].watchdog_deadline().unwrap();
        let errors = Rc::new(RefCell::new(Vec::new()));
        let seen = errors.clone();
        locals.procs[0]
            .diagnostics
            .on_error(move |error| seen.borrow_mut().push(error.code));
        append_repair_decision(&mut locals, quorum);
        let deadline = locals.procs[0].watchdog_deadline().unwrap();
        assert!(
            deadline >= previous_deadline,
            "repair completion resets the ordinary watchdog"
        );
        deliver(&mut locals, 5, Input::Tick);
        let proc = &mut locals.procs[0];
        assert_eq!(
            proc.watchdog_deadline(),
            Some(deadline),
            "ignored input does not extend the deadline"
        );
        proc.check_watchdog(deadline - Duration::from_millis(1));
        assert!(proc.is_open());
        assert!(!proc.is_stopped());
        proc.check_watchdog(deadline);
        assert!(proc.is_stopped());
        assert!(!proc.is_open());
        assert_eq!(proc.fatal_error().unwrap().code, Some(Code::LocalTimeout));
        assert_eq!(*errors.borrow(), vec![Some(code), Some(Code::LocalTimeout)]);
        assert_eq!(proc.tick_count, 4);
    }
}

#[test]
fn inert_repair_owners_observe_stop_requests_before_ignoring_inputs() {
    for quorum in [true, false] {
        for startup in [true, false] {
            let mut locals = LocalProcs::new();
            append_repair_decision(&mut locals, quorum);
            let proc = &mut locals.procs[0];
            assert!(proc.is_open());
            let closes = Rc::new(RefCell::new(0));
            let seen = closes.clone();
            proc.diagnostics.on_close(move || *seen.borrow_mut() += 1);
            let replies = locals.replies[0].borrow().len();
            proc.stop_handle().stop();
            let frame = if startup {
                wire::encode_frame(&StartupRequest::Hello {
                    cid: rpc_id("cancelled-startup"),
                    seed: [2; 16],
                })
            } else {
                wire::encode_frame(&OrderedInput {
                    cid: rpc_id("cancelled-tick"),
                    tick_count: 5,
                    timems: 5,
                    input: Input::Tick,
                })
            }
            .unwrap();
            proc.on_receive(frame, "gate");
            assert!(proc.is_stopped());
            assert!(!proc.is_open());
            assert!(proc.store.db().is_err());
            assert!(proc.fatal_error().is_none());
            assert_eq!(proc.watchdog_deadline(), None);
            assert_eq!(proc.tick_count, 4);
            assert_eq!(locals.replies[0].borrow().len(), replies);
            assert_eq!(*closes.borrow(), 1);
        }
    }
}

#[test]
fn warning_listener_failure_stops_before_later_listeners() {
    let mut locals = LocalProcs::new();
    let stop = locals.procs[0].stop_handle();
    let events = Rc::new(RefCell::new(Vec::new()));
    locals.procs[0]
        .diagnostics
        .on_warn(|_| panic!("warning listener failed"));
    let observed = events.clone();
    locals.procs[0].diagnostics.on_warn(move |_| {
        assert!(stop.is_stopped());
        observed.borrow_mut().push("later warning");
    });
    locals.procs[0]
        .diagnostics
        .on_error(|_| panic!("error listener failed"));
    let observed = events.clone();
    locals.procs[0].diagnostics.on_error(move |error| {
        assert!(error.message.contains("warning listener failed"));
        observed.borrow_mut().push("error");
    });
    let observed = events.clone();
    locals.procs[0]
        .diagnostics
        .on_close(move || observed.borrow_mut().push("close"));
    locals.procs[0].on_receive(Bytes::new(), "not-gate");
    assert!(locals.procs[0].is_stopped());
    assert_eq!(*events.borrow(), vec!["error", "close", "later warning"]);
}

#[test]
fn runtime_corruption_promotes_to_repair_corrupt_and_replies_best_effort() {
    let mut locals = LocalProcs::new();
    let db1_path = locals.procs[0].store.log.path.clone();
    let other = rusqlite::Connection::open(&db1_path).unwrap();
    other
        .execute(
            "UPDATE monsterft_meta SET generation = zeroblob(16) WHERE id = 1",
            [],
        )
        .unwrap();
    drop(other);
    let before = locals.replies[0].borrow().len();
    let cid = rpc_id("corrupt-gen");
    let order = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let replies = locals.replies[0].clone();
    let seen = order.clone();
    let check_path = db1_path.clone();
    locals.procs[0].diagnostics.on_error(move |error| {
        assert_eq!(error.code, Some(Code::RepairCorrupt));
        // Best-effort ERR reply must already be sent and DB1 closed before on_error runs.
        assert_eq!(replies.borrow().len(), before + 1);
        let check = rusqlite::Connection::open(&check_path).unwrap();
        check.execute_batch("BEGIN EXCLUSIVE; ROLLBACK;").unwrap();
        seen.borrow_mut().push("error");
    });
    let seen = order.clone();
    locals.procs[0]
        .diagnostics
        .on_close(move || seen.borrow_mut().push("close"));
    locals.procs[0].on_receive(
        wire::encode_frame(&OrderedInput {
            cid,
            tick_count: 2,
            timems: 2,
            input: Input::Tick,
        })
        .unwrap(),
        "gate",
    );
    assert!(locals.procs[0].is_stopped());
    assert_eq!(
        locals.procs[0].fatal_error().unwrap().code,
        Some(Code::RepairCorrupt)
    );
    assert_eq!(*order.borrow(), vec!["error", "close"]);
    let replies = locals.replies[0].borrow();
    assert_eq!(replies.len(), before + 1);
    assert!(matches!(
        replies.last().unwrap(),
        LocalReply::Err {
            cid: got_cid,
            error: monsterft::error::Error {
                code: Some(Code::RepairCorrupt),
                ..
            },
            ..
        } if *got_cid == cid
    ));
}

#[test]
fn proc_enforces_bounded_clock_steps_after_start() {
    let mut locals = LocalProcs::new();
    // Default Options: election_timeout = 1500, local_timeout = 1000 -> max_time_step = 15_000.
    // LocalProcs::new starts at tick_count = 1, timems = 1.
    locals.procs[0].on_receive(
        wire::encode_frame(&OrderedInput {
            cid: rpc_id("step-ok"),
            tick_count: 2,
            timems: 15_001,
            input: Input::Tick,
        })
        .unwrap(),
        "gate",
    );
    assert!(
        locals.procs[0].is_open(),
        "{:?}",
        locals.procs[0].fatal_error()
    );
    locals.procs[0].on_receive(
        wire::encode_frame(&OrderedInput {
            cid: rpc_id("step-too-large"),
            tick_count: 3,
            timems: 30_002,
            input: Input::Tick,
        })
        .unwrap(),
        "gate",
    );
    assert!(locals.procs[0].is_stopped());
    assert_eq!(
        locals.procs[0].fatal_error().unwrap().code,
        Some(Code::MonsterIllegal)
    );
}

fn rpc_id(value: impl AsRef<str>) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.as_ref().bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}
