//! Ports of JS raft-safety, replication-liveness, paired-recovery, retention,
//! and recovery regressions. See README.md for scope and remaining priorities.
#[path = "support/protocol.rs"]
mod support;

use bytes::Bytes;
use monsterft::{
    engine::{Options, Retention},
    error::{Code, Error},
    local::{Input, OrderedInput},
    protocol::{ApplyCompletion, Event, Outcome, State},
    rpc::{ClientReply, GateNotice, Rpc, RpcEnvelope},
    storage::{self, Receipt},
};
use std::collections::VecDeque;
use support::*;

fn options() -> Options {
    Options {
        keep: None,
        scrub: None,
        ..Default::default()
    }
}

fn assert_fence(out: &Outputs, code: Code) {
    assert!(executes(out).is_empty(), "repair does not execute Apply");
    let final_output = out.last().expect("repair completion contains its fence");
    assert_eq!(final_output.to, "gate");
    assert!(matches!(
        rmpv::ext::from_value::<GateNotice>(final_output.message.clone()).unwrap(),
        GateNotice::Fence { code: seen } if seen == code
    ));
    assert_eq!(
        out.iter()
            .filter(|output| {
                output.to == "gate"
                    && rmpv::ext::from_value::<GateNotice>(output.message.clone()).is_ok()
            })
            .count(),
        1
    );
}

#[test]
fn apply_completion_failures_distinguish_receipt_corruption_from_execution_mismatch() {
    for (case, code, message) in [
        (
            "missing entry hash",
            Code::RepairCorrupt,
            "apply receipt is illegal",
        ),
        (
            "missing local digest",
            Code::RepairCorrupt,
            "apply receipt is illegal",
        ),
        (
            "setup digest",
            Code::RepairCorrupt,
            "Apply setup receipt digest is not zero",
        ),
        (
            "setup patchset hash",
            Code::RepairCorrupt,
            "Apply setup patchset hash is not zero",
        ),
        (
            "sequence",
            Code::MonsterIllegal,
            "Apply receipt sequence does not match execution",
        ),
        (
            "initial receipt",
            Code::MonsterIllegal,
            "Apply receipt sequence does not match execution",
        ),
        (
            "entry hash",
            Code::MonsterIllegal,
            "Apply receipt entry hash does not match execution",
        ),
        (
            "missing outcome",
            Code::MonsterIllegal,
            "Apply outcome count does not match execution",
        ),
        (
            "extra outcome",
            Code::MonsterIllegal,
            "Apply outcome count does not match execution",
        ),
        (
            "tampered fulfilled outcome",
            Code::MonsterIllegal,
            "Apply receipt digest does not match execution outcomes",
        ),
        (
            "tampered rejected outcome",
            Code::MonsterIllegal,
            "Apply receipt digest does not match execution outcomes",
        ),
        (
            "mismatched patchset hash",
            Code::MonsterIllegal,
            "Apply receipt digest does not match execution outcomes",
        ),
    ] {
        let mut f = Protocol::new(options());
        let out = if matches!(case, "setup digest" | "setup patchset hash") {
            f.rpc("b", append(1, -1, -1, 0, Some(vec![noop(1)])))
        } else {
            f.setup();
            f.rpc("b", append(1, 0, 1, 1, Some(vec![command()])))
        };
        let execute = executes(&out).remove(0);
        let outcomes: Vec<_> = execute
            .items
            .unwrap_or_default()
            .iter()
            .map(|_| Outcome::Fulfilled("ok".into()))
            .collect();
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
        let mut reply = ApplyCompletion {
            cid: execute.cid,
            tick_count: execute.tick_count,
            receipt: Receipt {
                seq: execute.seq,
                entry_hash: Some(execute.entry_hash),
                local_digest: Some(local_digest),
            },
            outcomes,
            patchset_hash,
        };
        match case {
            "missing entry hash" => reply.receipt.entry_hash = None,
            "missing local digest" => reply.receipt.local_digest = None,
            "setup digest" => reply.receipt.local_digest = Some([1; 16]),
            "setup patchset hash" => reply.patchset_hash = [1; 16],
            "sequence" => reply.receipt.seq += 1,
            "initial receipt" => reply.receipt = Receipt::empty(),
            "entry hash" => reply.receipt.entry_hash.as_mut().unwrap()[0] ^= 1,
            "missing outcome" => reply.outcomes.clear(),
            "extra outcome" => reply.outcomes.push(Outcome::Fulfilled("extra".into())),
            "tampered fulfilled outcome" => {
                reply.outcomes = vec![Outcome::Fulfilled("tampered".into())];
            }
            "tampered rejected outcome" => {
                reply.outcomes = vec![Outcome::Rejected(monsterft::error::Error::new(
                    Code::ApplyError,
                    "tampered",
                ))];
            }
            "mismatched patchset hash" => reply.patchset_hash = [9; 16],
            _ => unreachable!(),
        }
        let before = f.snapshot();
        let receipt = f.receipt();
        assert!(
            f.try_input(Input::ApplyResult {
                frame: monsterft::wire::encode_frame(&monsterft::local::LocalReply::completion(
                    reply
                ))
                .unwrap(),
            })
            .is_none(),
            "{case}"
        );
        for proc in &f.procs {
            assert!(proc.is_stopped(), "{case}");
            let error = proc.fatal_error().unwrap();
            assert_eq!(error.code, Some(code), "{case}: {error:?}");
            assert_eq!(error.message, message, "{case}");
        }
        assert_eq!(f.snapshot(), before, "{case}: DB1 must remain unchanged");
        assert_eq!(f.receipt(), receipt, "{case}: no additional Apply work");
    }

    let mut valid = Protocol::new(options());
    valid.setup();
    for (state, _) in valid.snapshot() {
        assert_eq!(state.meta.applied_seq, 0);
        assert_eq!(state.meta.applied_local_digest, Some([0; 16]));
    }
    assert!(valid.procs.iter().all(|proc| proc.fatal_error().is_none()));
}

#[test]
fn no_quorum_sync_stays_unfenced_until_commit_then_blocks_repeated_restart() {
    let mut f = Protocol::new(options());
    f.setup();
    f.pending();
    let decision = monsterft::log::LogEntry {
        term: 1,
        entry: monsterft::wire::encode_payload(&monsterft::protocol::Entry::Sync {
            cmd_seq: 1,
            quorum: false,
            agree: vec![],
            disagree: f.nodes.clone(),
            digest: None,
        })
        .unwrap(),
    };
    f.rpc("b", append(1, 1, 1, 1, Some(vec![decision])));
    assert!(f.procs.iter().all(|proc| proc.is_open()));
    assert!(f.snapshot().iter().all(|(state, _)| {
        state.meta.repair_state == storage::REPAIR_NONE && state.meta.pending_cmd_seq == Some(1)
    }));
    let input = f.rpc_input("b", append(1, 2, 1, 2, None));
    let out = f.input(input);
    assert_fence(&out, Code::RepairNoQuorum);
    assert!(
        rpcs(&out, "b")
            .iter()
            .any(|rpc| matches!(rpc, Rpc::Ack { .. })),
        "the append ACK is retained"
    );
    assert!(
        out.iter().any(|output| {
            output.to == "gate"
                && matches!(
                    rmpv::ext::from_value::<Event>(output.message.clone()),
                    Ok(Event::Sync { cmd_seq: 1, .. })
                )
        }),
        "the committed SYNC event is retained"
    );
    let receipt = f.receipt();
    for attempt in 0..3 {
        if attempt > 0 {
            let out = f
                .try_reopen()
                .expect("normal restart reports its existing fence");
            assert_fence(&out, Code::RepairNoQuorum);
        }
        for proc in &f.procs {
            assert!(proc.is_open());
            assert!(!proc.is_stopped());
            assert!(proc.fatal_error().is_none());
        }
        for (state, _) in f.snapshot() {
            assert_eq!(state.meta.repair_state, storage::REPAIR_NO_QUORUM);
            assert_eq!(state.meta.applied_seq, 2);
            assert_eq!(state.meta.pending_cmd_seq, None);
        }
        let before = f.snapshot();
        assert!(
            f.try_input(Input::Tick).is_none(),
            "fenced owners ignore protocol input"
        );
        assert_eq!(f.snapshot(), before);
        assert_eq!(f.receipt(), receipt, "restart does not execute Apply");
    }
}

#[test]
fn interrupted_no_quorum_application_preserves_local_majority_and_never_reexecutes_apply() {
    for applied in [1, 2] {
        let mut f = Protocol::new(options());
        f.setup();
        f.pending();
        let decision = monsterft::log::LogEntry {
            term: 1,
            entry: monsterft::wire::encode_payload(&monsterft::protocol::Entry::Sync {
                cmd_seq: 1,
                quorum: false,
                agree: vec![],
                disagree: f.nodes.clone(),
                digest: None,
            })
            .unwrap(),
        };
        f.rpc("b", append(1, 1, 1, 1, Some(vec![decision])));
        let receipt = f.receipt();
        let input = f.rpc_input("b", append(1, 2, 1, 2, None));
        let frame = monsterft::wire::encode_frame(&OrderedInput {
            cid: rpc_id("partial-sync"),
            tick_count: f.procs[0].tick_count + 1,
            timems: f.clock,
            input,
        })
        .unwrap();
        // Interrupt Gate's delivery after only this many owners committed the
        // fencing input. The remaining owners never receive that input.
        for proc in f.procs.iter_mut().take(applied) {
            proc.on_receive(frame.clone(), "gate");
            assert!(proc.is_open());
            assert!(!proc.is_stopped());
            assert!(proc.fatal_error().is_none());
        }
        assert_eq!(
            f.snapshot()
                .iter()
                .filter(|(state, _)| { state.meta.repair_state == storage::REPAIR_NO_QUORUM })
                .count(),
            applied
        );
        let resumed = f.try_reopen().expect("restart completes local agreement");
        assert_fence(&resumed, Code::RepairNoQuorum);
        for proc in &f.procs {
            assert!(proc.is_open());
            assert!(!proc.is_stopped());
            assert!(proc.fatal_error().is_none());
        }
        for (state, _) in f.snapshot() {
            assert_eq!(state.meta.repair_state, storage::REPAIR_NO_QUORUM);
            assert_eq!(state.meta.applied_seq, 2);
            assert_eq!(state.meta.pending_cmd_seq, None);
        }
        assert_eq!(f.receipt(), receipt);
    }
}

#[test]
fn failed_repair_fence_write_rolls_back_without_publishing_completion() {
    for (quorum, code) in [(true, Code::RepairOutside), (false, Code::RepairNoQuorum)] {
        let mut f = Protocol::new(options());
        f.setup();
        f.pending();
        let decision = monsterft::log::LogEntry {
            term: 1,
            entry: monsterft::wire::encode_payload(&monsterft::protocol::Entry::Sync {
                cmd_seq: 1,
                quorum,
                agree: if quorum {
                    vec!["b".into(), "c".into()]
                } else {
                    vec![]
                },
                disagree: if quorum {
                    vec!["a".into()]
                } else {
                    f.nodes.clone()
                },
                digest: quorum.then_some([9; 16]),
            })
            .unwrap(),
        };
        f.rpc("b", append(1, 1, 1, 1, Some(vec![decision])));
        let before = f.snapshot();
        let receipt = f.receipt();
        f.sql("CREATE TRIGGER reject_fence BEFORE UPDATE ON monsterft_meta WHEN NEW.repair_state != 0 BEGIN SELECT RAISE(ABORT,'repair fence write failed'); END;");
        let input = f.rpc_input("b", append(1, 2, 1, 2, None));
        assert!(f.try_input(input).is_none());
        for proc in &f.procs {
            assert!(proc.is_stopped());
            let error = proc.fatal_error().unwrap();
            assert_eq!(error.code, Some(Code::SqliteError));
            assert!(error.message.contains("repair fence write failed"));
        }
        assert_eq!(
            f.snapshot(),
            before,
            "a failed fence leaves the committed checkpoint unchanged"
        );
        assert_eq!(f.receipt(), receipt);
        f.sql("DROP TRIGGER reject_fence");
        f.reopen();
        for (after_pair, before_pair) in f.snapshot().into_iter().zip(&before) {
            assert_eq!(after_pair.1, before_pair.1);
            assert_eq!(after_pair.0.election, before_pair.0.election);
            assert_eq!(after_pair.0.head, before_pair.0.head);
            let mut a_meta = after_pair.0.meta.clone();
            a_meta.rev = before_pair.0.meta.rev;
            assert_eq!(a_meta, before_pair.0.meta);
        }
        let out = f.rpc("b", append(1, 2, 1, 2, None));
        assert_fence(&out, code);
        assert_eq!(f.receipt(), receipt, "retry never re-executes the CMD");
    }
}

#[test]
fn votes_are_durable_before_publication_and_cannot_change_after_restart() {
    let mut f = Protocol::new(options());
    let vote = Rpc::VoteRequest {
        term: 1,
        term_p: -1,
        seq_p: -1,
    };
    for (from, granted) in [("b", true), ("c", false), ("b", true)] {
        let out = f.rpc(from, vote.clone());
        assert!(
            matches!(rpcs(&out, from)[0], Rpc::Vote { vote_granted, .. } if vote_granted == granted)
        );
    }
    assert_eq!(*f.vote_publications.borrow(), 2);
    f.reopen();
    let out = f.rpc("c", vote);
    assert!(matches!(
        rpcs(&out, "c")[0],
        Rpc::Vote {
            vote_granted: false,
            ..
        }
    ));
    f.elect();
    assert_eq!(
        *f.vote_publications.borrow(),
        4,
        "self vote observed durably before both election requests"
    );
    assert!(
        f.snapshot()
            .iter()
            .all(|(s, _)| s.election.voted_for.as_deref() == Some("a"))
    );
}

#[test]
fn log_freshness_and_unique_votes_govern_configured_election_quorum() {
    for (term_p, seq_p, granted) in [(1, 9, false), (2, 0, false), (2, 1, true), (3, 0, true)] {
        let mut f = Protocol::new(options());
        f.rpc("b", append(2, -1, -1, -1, Some(vec![noop(2); 2])));
        let out = f.rpc(
            "c",
            Rpc::VoteRequest {
                term: 4,
                term_p,
                seq_p,
            },
        );
        assert!(
            matches!(rpcs(&out, "c")[0], Rpc::Vote { vote_granted, .. } if vote_granted == granted)
        );
    }
    let mut f = Protocol::with_members(
        Options {
            quorum: Some(4),
            ..options()
        },
        "a",
        &["a", "b", "c", "d", "e"],
    );
    f.tick(10_000);
    for from in ["b", "b", "c"] {
        f.rpc(
            from,
            Rpc::Vote {
                term: 1,
                vote_granted: true,
                term_p: -1,
                seq_p: -1,
            },
        );
        assert_eq!(f.status.as_ref().unwrap().state, State::Candidate);
        assert!(f.status.as_ref().unwrap().followers.is_empty());
    }
    f.rpc(
        "d",
        Rpc::Vote {
            term: 1,
            vote_granted: true,
            term_p: -1,
            seq_p: -1,
        },
    );
    assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
    assert_eq!(f.status.as_ref().unwrap().followers, ["b", "c", "d"]);
}

#[test]
fn election_sql_failures_publish_nothing_and_preserve_durable_state() {
    for action in ["self", "grant", "higher append"] {
        let mut f = Protocol::new(options());
        let before = f.snapshot();
        f.sql("CREATE TRIGGER reject_vote BEFORE UPDATE ON raft_election BEGIN SELECT RAISE(ABORT,'vote write failed'); END;");
        let input = match action {
            "self" => {
                f.clock = 10_000;
                Input::Tick
            }
            "grant" => f.rpc_input(
                "b",
                Rpc::VoteRequest {
                    term: 5,
                    term_p: -1,
                    seq_p: -1,
                },
            ),
            _ => f.rpc_input("b", append(5, -1, -1, -1, Some(vec![noop(5)]))),
        };
        assert!(f.try_input(input).is_none(), "{action}");
        for proc in &f.procs {
            let error = proc.fatal_error().unwrap();
            assert_eq!(error.code, Some(Code::SqliteError));
            assert!(error.message.contains("vote write failed"));
        }
        assert_eq!(f.snapshot(), before);
        f.sql("DROP TRIGGER reject_vote");
        f.reopen();
        for (after_pair, before_pair) in f.snapshot().into_iter().zip(&before) {
            assert_eq!(after_pair.1, before_pair.1);
            assert_eq!(after_pair.0.election, before_pair.0.election);
            assert_eq!(after_pair.0.head, before_pair.0.head);
            let mut a_meta = after_pair.0.meta.clone();
            a_meta.rev = before_pair.0.meta.rev;
            assert_eq!(a_meta, before_pair.0.meta);
        }
    }
}

#[test]
fn old_term_majority_cannot_commit_until_current_term_entry_is_replicated() {
    let mut f = Protocol::new(Options {
        rpc_max: 1,
        ..options()
    });
    f.rpc("b", append(1, -1, -1, -1, Some(vec![noop(1); 3])));
    let elected = f.elect();
    let Rpc::Append { cid, term, .. } = page(&elected, "b", true) else {
        unreachable!()
    };
    let mut out = f.rpc(
        "b",
        Rpc::Err {
            cid,
            term,
            error: Error::new(Code::ReplBacktrack, "empty"),
            log_seq: Some(-1),
        },
    );
    f.input(Input::Append {
        client_id: rpc_id("queued"),
        items: vec![Bytes::from_static(b"later")],
    });
    for _ in 0..3 {
        out = f.rpc("b", ack(&page(&out, "b", true)));
        assert_eq!(f.status.as_ref().unwrap().commit_seq, -1);
        assert_eq!(
            f.status.as_ref().unwrap().seq,
            3,
            "queued CMD waits for election commitment"
        );
        assert!(executes(&out).is_empty());
    }
    out = f.rpc("b", ack(&page(&out, "b", true)));
    assert_eq!(f.status.as_ref().unwrap().commit_seq, 3);
    let execute = executes(&out).remove(0);
    assert_eq!(execute.seq, 0);
    assert!(execute.items.is_none());
    let out = f.complete(execute);
    assert_eq!(f.status.as_ref().unwrap().seq, 4);
    page(&out, "b", true);
}

#[test]
fn duplicate_replication_preserves_suffix_and_commits_only_verified_history() {
    let mut f = Protocol::new(options());
    f.setup();
    let original = vec![noop(1), noop(2), noop(2)];
    f.rpc("b", append(3, 0, 1, -1, Some(original.clone())));
    let before = f.snapshot();
    let out = f.rpc("b", append(3, 0, 1, -1, Some(original.clone())));
    assert!(matches!(rpcs(&out, "b")[0], Rpc::Ack { .. }));
    assert_eq!(f.snapshot(), before);
    f.rpc("b", append(3, 0, 1, 3, Some(original[..1].to_vec())));
    assert_eq!(f.snapshot()[0].1, before[0].1);
    assert_eq!(f.status.as_ref().unwrap().commit_seq, 1);
    f.rpc("b", append(3, 1, 1, 3, None));
    assert_eq!(f.status.as_ref().unwrap().commit_seq, 1);
    f.rpc("b", append(3, 1, 1, 3, Some(vec![noop(3); 2])));
    assert!(f.snapshot().iter().all(|(s, _)| s.meta.applied_seq == 3));
    f.rpc("b", append(3, 3, 3, 100, None));
    assert_eq!(f.status.as_ref().unwrap().commit_seq, 3);
}

#[test]
fn failed_replacement_rolls_back_trim_and_new_election_term_together() {
    let mut f = Protocol::new(options());
    f.setup();
    f.rpc("b", append(1, 0, 1, -1, Some(vec![noop(1); 2])));
    let before = f.snapshot();
    f.sql("CREATE TRIGGER reject_replace BEFORE INSERT ON raft_log WHEN NEW.term=2 BEGIN SELECT RAISE(ABORT,'replacement failed'); END;");
    let input = f.rpc_input("b", append(2, 0, 1, -1, Some(vec![noop(2)])));
    assert!(f.try_input(input).is_none());
    for proc in &f.procs {
        assert_eq!(proc.fatal_error().unwrap().code, Some(Code::SqliteError));
        assert!(
            proc.fatal_error()
                .unwrap()
                .message
                .contains("replacement failed")
        );
    }
    assert_eq!(f.snapshot(), before);
    f.sql("DROP TRIGGER reject_replace");
    f.reopen();
    for (after_pair, before_pair) in f.snapshot().into_iter().zip(&before) {
        assert_eq!(after_pair.1, before_pair.1);
        assert_eq!(after_pair.0.election, before_pair.0.election);
        assert_eq!(after_pair.0.head, before_pair.0.head);
        let mut a_meta = after_pair.0.meta.clone();
        a_meta.rev = before_pair.0.meta.rev;
        assert_eq!(a_meta, before_pair.0.meta);
    }
}

fn liveness_options() -> Options {
    Options {
        election_timeout: std::time::Duration::from_millis(150),
        append_timeout: std::time::Duration::from_secs(1),
        ..options()
    }
}

fn cancellation(term: i64) -> Rpc {
    let mut message = append(term, -1, -1, -1, None);
    if let Rpc::Append { repl_cancelled, .. } = &mut message {
        *repl_cancelled = Some(true);
    }
    message
}

#[test]
fn cancellation_rejects_stale_terms_and_malformed_messages_before_leader_adoption() {
    let mut f = Protocol::new(options());
    f.setup();
    let before = f.snapshot();
    let status = f.status.clone();
    let stale = f.rpc("b", cancellation(0));
    assert!(matches!(&rpcs(&stale, "b")[0], Rpc::Err { error, .. }
        if error.code == Some(Code::TermDiff)));
    for data in [None, Some(vec![noop(1)])] {
        for flag in [
            None,
            Some(monsterft::Value::Nil),
            Some(1.into()),
            Some("true".into()),
            Some(false.into()),
            Some(true.into()),
        ] {
            if (data.is_some() && flag.is_none())
                || (data.is_none() && matches!(flag, Some(monsterft::Value::Boolean(_))))
            {
                continue;
            }
            let mut message: monsterft::Value = monsterft::wire::decode_payload(
                &monsterft::wire::encode_payload(&RpcEnvelope {
                    from: "c".into(),
                    rpc: append(9, -1, -1, -1, data.clone()),
                })
                .unwrap(),
            )
            .unwrap();
            let monsterft::Value::Map(fields) = &mut message else {
                unreachable!()
            };
            fields.retain(|(key, _)| key.as_str() != Some("replCancelled"));
            if let Some(flag) = flag {
                fields.push(("replCancelled".into(), flag));
            }
            let out = f.input(Input::ClusterMessage {
                frame: monsterft::wire::encode_frame(&monsterft::protocol::Envelope {
                    to: "a".into(),
                    message,
                })
                .unwrap(),
            });
            assert!(matches!(&rpcs(&out, "c")[0], Rpc::Err { error, .. }
                if error.code == Some(Code::RpcIllegal)));
            assert_eq!(f.snapshot(), before);
            assert_eq!(f.status, status);
            assert!(f.procs.iter().all(|proc| !proc.is_stopped()));
        }
    }
    let out = f.rpc("c", cancellation(2));
    assert_fence(&out, Code::RepairNoRepl);
    let status = f.status.as_ref().unwrap();
    assert_eq!(status.term, 2);
    assert_eq!(status.leader.as_deref(), Some("c"));
    for (state, _) in f.snapshot() {
        assert_eq!(state.meta.repair_state, storage::REPAIR_NO_REPL);
    }
}

#[test]
fn same_term_cancellation_follows_ordinary_leader_adoption_in_every_state() {
    for state in ["fresh follower", "candidate", "follower", "leader"] {
        let mut f = Protocol::new(options());
        match state {
            "candidate" => {
                f.tick(10_000);
            }
            "follower" => f.setup(),
            "leader" => {
                let elected = f.elect();
                let ready = f.rpc("b", ack(&page(&elected, "b", true)));
                f.complete(executes(&ready).remove(0));
            }
            _ => {}
        }
        let term = f.status.as_ref().unwrap().term;
        let out = f.rpc("c", cancellation(term));
        assert_fence(&out, Code::RepairNoRepl);
        let status = f.status.as_ref().unwrap();
        assert_eq!(status.state, State::Follower, "{state}");
        assert_eq!(status.leader.as_deref(), Some("c"));
        assert_eq!(status.term, term);
        for (stored, _) in f.snapshot() {
            assert_eq!(stored.meta.repair_state, storage::REPAIR_NO_REPL);
        }
    }
}

#[test]
fn heartbeats_report_each_followers_cancellation_without_marking_ordinary_retries() {
    for terminal in [false, true] {
        let mut f = Protocol::new(liveness_options());
        let elected = f.elect();
        let base = f.clock;
        let data = page(&elected, "b", true);
        f.clock = base + 40;
        f.rpc(
            "b",
            Rpc::Err {
                cid: data.cid().unwrap(),
                term: 1,
                error: Error::new(
                    if terminal {
                        Code::ReplForgot
                    } else {
                        Code::RpcIllegal
                    },
                    "replication rejected",
                ),
                log_seq: None,
            },
        );
        let out = f.tick(base + 45);
        for (peer, expected) in [("b", terminal), ("c", false)] {
            assert!(matches!(page(&out, peer, false), Rpc::Append {
                repl_cancelled: Some(cancelled), ..
            } if cancelled == expected));
        }
        assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
        assert!(
            f.snapshot()
                .iter()
                .all(|(state, _)| state.meta.repair_state == storage::REPAIR_NONE)
        );
    }
}

#[test]
fn lost_page_ack_can_fence_a_caught_up_follower_after_retention_prunes_the_retry() {
    let options = Options {
        keep: Some(Retention {
            target: 2,
            trigger: 5,
        }),
        election_timeout: std::time::Duration::from_secs(1),
        append_timeout: std::time::Duration::from_millis(100),
        ..options()
    };
    let mut a = Protocol::new(options.clone());
    let mut b = Protocol::with_members(options.clone(), "b", &["a", "b", "c"]);
    let mut c = Protocol::with_members(options, "c", &["a", "b", "c"]);
    a.setup();
    for follower in [&mut b, &mut c] {
        let out = follower.rpc("a", append(1, -1, -1, 0, Some(vec![noop(1)])));
        follower.complete(executes(&out).remove(0));
    }
    a.rpc("b", append(1, 0, 1, 0, Some(vec![noop(1); 3])));
    let elected = a.elect();
    let rejected = b.rpc("a", page(&elected, "b", true));
    let retransmit = a.rpc("b", rpcs(&rejected, "a").remove(0));
    let lost = b.rpc("a", page(&retransmit, "b", true));
    assert!(matches!(rpcs(&lost, "a")[0], Rpc::Ack { .. }));
    let rejected = c.rpc("a", page(&elected, "c", true));
    let retransmit = a.rpc("c", rpcs(&rejected, "a").remove(0));
    let confirmed = c.rpc("a", page(&retransmit, "c", true));
    let committed = a.rpc("c", rpcs(&confirmed, "a").remove(0));
    b.rpc("a", commit(&committed, "b"));
    c.rpc("a", commit(&committed, "c"));
    let expected = a.snapshot()[0].1.clone();
    assert_eq!(expected.first().unwrap().seq, 3);
    for f in [&a, &b, &c] {
        assert_eq!(f.snapshot()[0].0.meta.applied_seq, 4);
        assert_eq!(f.snapshot()[0].1, expected);
    }
    let base = a.clock;
    a.tick(base + 100);
    a.tick(base + 200);
    let notified = a.tick(base + 300);
    let message = page(&notified, "b", false);
    assert!(matches!(
        &message,
        Rpc::Append {
            repl_cancelled: Some(true),
            ..
        }
    ));
    assert!(matches!(
        page(&notified, "c", false),
        Rpc::Append {
            repl_cancelled: Some(false),
            ..
        }
    ));
    let fenced = b.rpc("a", message);
    assert_fence(&fenced, Code::RepairNoRepl);
    assert_eq!(
        b.snapshot()[0].1,
        expected,
        "the cancellation policy fences even matching history"
    );
    assert_eq!(a.status.as_ref().unwrap().state, State::Leader);
}

#[test]
fn heartbeat_restores_live_quorum_and_commits_an_already_acknowledged_command() {
    let mut f = Protocol::with_members(liveness_options(), "a", &["a", "b", "c", "d", "e"]);
    let election = f.elect();
    let base = f.clock;
    f.rpc("b", ack(&page(&election, "b", true)));
    let ready = f.rpc("c", ack(&page(&election, "c", true)));
    f.complete(executes(&ready).remove(0));
    for to in ["b", "c"] {
        for heartbeat in rpcs(&ready, to)
            .iter()
            .filter(|r| matches!(r, Rpc::Append { data: None, .. }))
        {
            f.rpc(to, ack(heartbeat));
        }
    }
    f.clock = base + 1;
    let command = f.input(Input::Append {
        client_id: rpc_id("user-command"),
        items: vec![Bytes::from_static(b"insert")],
    });
    f.clock = base + 2;
    f.rpc("b", ack(&page(&command, "b", true)));
    let heartbeat = page(&f.tick(base + 45), "b", false);
    f.tick(base + 90);
    f.tick(base + 135);
    f.clock = base + 155;
    f.rpc("c", ack(&page(&command, "c", true)));
    assert_eq!(
        f.status.as_ref().unwrap().commit_seq,
        0,
        "B expired before C acknowledged"
    );
    f.clock = base + 160;
    let out = f.rpc("b", ack(&heartbeat));
    let status = f.status.as_ref().unwrap();
    assert_eq!(status.followers, ["b", "c"]);
    assert_eq!(status.state, State::Leader);
    assert_eq!(status.commit_seq, 1);
    assert_eq!(
        executes(&out)[0].seq,
        1,
        "same-input commitment starts Apply"
    );
}

#[test]
fn missing_data_and_heartbeat_replies_do_not_block_liveness_or_invent_commitment() {
    let mut f = Protocol::new(liveness_options());
    let data = page(&f.elect(), "b", true);
    let base = f.clock;
    let first = page(&f.tick(base + 45), "b", false);
    let second = page(&f.tick(base + 90), "b", false);
    assert_ne!(first.cid(), second.cid());
    f.clock = base + 91;
    f.rpc("b", ack(&second));
    for offset in [135, 180, 225] {
        let time = base + offset;
        let heartbeat = page(&f.tick(time), "b", false);
        f.clock = time + 1;
        f.rpc("b", ack(&heartbeat));
        assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
        assert_eq!(
            f.status.as_ref().unwrap().commit_seq,
            -1,
            "heartbeat is not a data acknowledgment"
        );
    }
    let out = f.rpc("b", ack(&data));
    assert_eq!(
        f.status.as_ref().unwrap().commit_seq,
        0,
        "original data request is still pending"
    );
    assert_eq!(executes(&out)[0].seq, 0);
}

#[test]
fn heartbeat_does_not_change_data_retry_deadline_and_new_term_cancels_old_work() {
    let mut f = Protocol::new(liveness_options());
    let data = page(&f.elect(), "b", true);
    let base = f.clock;
    f.clock = base + 40;
    f.rpc(
        "b",
        Rpc::Err {
            cid: data.cid().unwrap(),
            term: 1,
            error: Error::new(Code::RpcIllegal, "temporary rejection"),
            log_seq: None,
        },
    );
    let out = f.tick(base + 45);
    assert!(
        !rpcs(&out, "b")
            .iter()
            .any(|r| matches!(r, Rpc::Append { data: Some(_), .. }))
    );
    let heartbeat = page(&out, "b", false);
    f.clock = base + 46;
    f.rpc("b", ack(&heartbeat));
    let retried = page(&f.tick(base + 55), "b", true);
    assert_ne!(retried.cid(), data.cid());
    if let (Rpc::Append { data: a, .. }, Rpc::Append { data: b, .. }) = (&retried, &data) {
        assert_eq!(a, b);
    }
    let heartbeat = page(&f.tick(base + 90), "b", false);
    let mut higher = ack(&heartbeat);
    if let Rpc::Ack { term, .. } = &mut higher {
        *term = 2;
    }
    f.clock = base + 91;
    f.rpc("b", higher);
    assert_eq!(f.status.as_ref().unwrap().state, State::Follower);
    assert!(f.snapshot().iter().all(|(s, _)| s.election.term == 2));
    f.clock = base + 92;
    let out = f.rpc("b", ack(&retried));
    assert_eq!(f.status.as_ref().unwrap().commit_seq, -1);
    assert!(rpcs(&out, "b").is_empty());
    let out = f.tick(base + 140);
    assert!(
        rpcs(&out, "b").is_empty(),
        "old periodic heartbeat was cancelled"
    );
}

#[test]
fn command_commit_timeout_keeps_the_original_entry_until_replication_recovers() {
    for paired in [false, true] {
        let mut f = Protocol::new(Options {
            election_timeout: std::time::Duration::from_secs(1),
            append_timeout: std::time::Duration::from_millis(100),
            ..options()
        });
        let out = f.elect();
        let out = f.rpc("b", ack(&page(&out, "b", true)));
        f.complete(executes(&out).remove(0));
        let term = f.status.as_ref().unwrap().term;
        let first_id = rpc_id("first");
        let next_id = rpc_id("next");
        let mut out = f.input(Input::Append {
            client_id: first_id,
            items: vec![Bytes::from_static(b"first")],
        });
        let client_id = if paired {
            let committed = f.rpc("b", ack(&page(&out, "b", true)));
            f.input(Input::Append {
                client_id: next_id,
                items: vec![Bytes::from_static(b"next")],
            });
            f.complete(executes(&committed).remove(0));
            let first_digest = f.snapshot()[0].0.meta.pending_local_digest.unwrap();
            out = f.rpc(
                "b",
                Rpc::MonsterOutcome {
                    cmd_seq: 1,
                    digest: first_digest,
                },
            );
            let commit = commits(&out).remove(0);
            f.complete_commit(commit);
            next_id
        } else {
            first_id
        };
        let original = page(&out, "b", true);
        let before = f.snapshot();
        let start = f.clock;
        let timed_out = f.tick(start + 100);
        assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
        assert_eq!(f.status.as_ref().unwrap().term, term);
        assert!(timed_out.iter().any(|output| output.to == "gate"
            && matches!(rmpv::ext::from_value::<ClientReply>(output.message.clone()),
                Ok(ClientReply::Err { client_id: seen, error, .. })
                if seen == client_id && error.code == Some(Code::AppendTimeout))));
        assert_eq!(
            f.snapshot(),
            before,
            "timeout preserves the pending log and receipt"
        );

        let retry = page(&f.tick(start + 200), "b", true);
        if let (Rpc::Append { data: original, .. }, Rpc::Append { data: retry, .. }) =
            (&original, &retry)
        {
            assert_eq!(original, retry, "replication retries the same entries");
        }
        let applied = f.rpc("b", ack(&retry));
        let execute = executes(&applied).remove(0);
        let cmd_seq = if paired { 3 } else { 1 };
        assert_eq!(execute.seq, cmd_seq);
        f.complete(execute);
        let cmd_digest = f.snapshot()[0].0.meta.pending_local_digest.unwrap();
        let decision = f.rpc(
            "b",
            Rpc::MonsterOutcome {
                cmd_seq,
                digest: cmd_digest,
            },
        );
        let commit = commits(&decision).remove(0);
        let after_commit = f.complete_commit(commit);
        assert!(
            !decision
                .iter()
                .chain(after_commit.iter())
                .any(|output| output.to == "gate"
                    && rmpv::ext::from_value::<ClientReply>(output.message.clone()).is_ok()),
            "late agreement does not reply to the timed-out caller again"
        );
        f.rpc("b", ack(&page(&decision, "b", true)));
        assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
        assert_eq!(f.status.as_ref().unwrap().term, term);
        assert!(f.procs.iter().all(|proc| proc.fatal_error().is_none()));
        let final_state = f.snapshot();
        assert_eq!(final_state[0].0.meta.pending_cmd_seq, None);
        assert_eq!(final_state[0].0.meta.applied_seq, cmd_seq + 1);
        assert_eq!(
            final_state[0].1.len(),
            (cmd_seq + 2) as usize,
            "each CMD and SYNC appears only once"
        );
    }
}

#[test]
fn backtracking_replaces_empty_equal_and_longer_divergent_logs_with_delayed_delivery() {
    for delay in [0, 4] {
        for length in [0, 20, 30] {
            let mut a = Protocol::new(liveness_options());
            let mut b = Protocol::with_members(liveness_options(), "b", &["a", "b", "c"]);
            a.rpc("c", append(3, -1, -1, -1, Some(vec![noop(2); 20])));
            if length > 0 {
                b.rpc("c", append(3, -1, -1, -1, Some(vec![noop(1); length])));
            }
            let mut queue = VecDeque::new();
            let collect = |from: &str, out: Outputs, now: u64| {
                out.into_iter()
                    .filter(|o| o.to == "a" || o.to == "b")
                    .map(|o| (from.to_owned(), o, now + delay))
                    .collect::<Vec<_>>()
            };
            queue.extend(collect("a", a.elect(), a.clock));
            let elected_at = a.clock;
            let mut backtracks = 0;
            let mut deliveries = 0;
            let mut now = elected_at;
            while let Some((from, output, due)) = queue.pop_front() {
                deliveries += 1;
                assert!(deliveries < 1000, "replication must quiesce");
                now = due;
                let envelope: RpcEnvelope = rmpv::ext::from_value(output.message).unwrap();
                let rejection = matches!(&envelope.rpc, Rpc::Err { error, .. } if error.code == Some(Code::ReplBacktrack));
                let node = if output.to == "a" { &mut a } else { &mut b };
                node.clock = now;
                let out = node.rpc(&from, envelope.rpc);
                if rejection {
                    backtracks += 1;
                    assert_eq!(
                        node.status.as_ref().unwrap().commit_seq,
                        -1,
                        "a rejection never proves a matching entry"
                    );
                }
                queue.extend(collect(&output.to, out, now));
            }
            assert_eq!(backtracks, if length == 0 { 1 } else { 20 });
            assert_eq!(a.status.as_ref().unwrap().state, State::Leader);
            assert_eq!(a.status.as_ref().unwrap().term, 4);
            assert_eq!(a.status.as_ref().unwrap().commit_seq, 20);
            assert_eq!(a.snapshot()[0].1, b.snapshot()[0].1);
            if delay > 0 && length > 0 {
                assert!(now - elected_at > 150);
            }
        }
    }
}

#[test]
fn drain_between_paired_entries_leaves_applied_sync_and_resumable_command() {
    let mut f = Protocol::new(options());
    f.setup();
    f.pending();
    f.input(Input::Drain {
        client_id: rpc_id("drain"),
    });
    let out = f.rpc("b", append(1, 1, 1, 3, Some(vec![sync(1), command()])));
    assert!(executes(&out).is_empty());
    let commit = commits(&out).remove(0);
    let out = f.complete_commit(commit);
    let replies: Vec<ClientReply> = out
        .iter()
        .filter(|o| o.to == "gate")
        .filter_map(|o| rmpv::ext::from_value(o.message.clone()).ok())
        .collect();
    assert!(
        matches!(&replies[..], [ClientReply::Ack { client_id, result: None }] if *client_id == rpc_id("drain"))
    );
    assert!(
        f.snapshot()
            .iter()
            .all(|(s, _)| s.meta.applied_seq == 2 && s.meta.pending_cmd_seq.is_none())
    );
    assert_eq!(f.receipt().seq, 1);
    f.stop();
    f.reopen();
    let out = f.rpc("b", append(1, 3, 1, 3, None));
    let execute = executes(&out).remove(0);
    assert_eq!(execute.seq, 3);
    assert_eq!(
        execute.items.as_ref().unwrap(),
        &[Bytes::from_static(b"next")]
    );
    f.complete(execute);
    assert_eq!(f.receipt().seq, 1);
}

#[test]
fn retention_and_sync_checkpoint_failures_rollback_input_without_repeating_apply() {
    for fault in ["delete", "checkpoint"] {
        let mut f = Protocol::new(Options {
            keep: Some(Retention {
                target: 3,
                trigger: 6,
            }),
            ..options()
        });
        f.setup();
        f.pending();
        f.rpc("b", append(1, 1, 1, 5, Some(vec![noop(1); 4])));
        let before = f.snapshot();
        let receipt = f.receipt();
        f.sql(if fault == "delete" {
            "CREATE TRIGGER retention_fault BEFORE DELETE ON raft_log BEGIN SELECT RAISE(ABORT,'retention delete failed'); END;"
        } else {
            "CREATE TRIGGER retention_fault BEFORE UPDATE ON monsterft_meta WHEN NEW.pending_cmd_seq IS NULL BEGIN SELECT RAISE(ABORT,'SYNC checkpoint failed'); END;"
        });
        let input = f.rpc_input("b", append(1, 5, 1, 6, Some(vec![sync(1)])));
        let out = f
            .try_input(input)
            .expect("SYNC commits and requests DB2 commit");
        let commit = commits(&out).remove(0);
        let mut reply = monsterft::local::LocalReply::ack(commit.cid);
        if let monsterft::local::LocalReply::Ack { tick_count, .. } = &mut reply {
            *tick_count = Some(commit.tick_count);
        }
        assert!(
            f.try_input(Input::ApplyCommitResult {
                frame: monsterft::wire::encode_frame(&reply).unwrap(),
            })
            .is_none(),
            "{fault}"
        );
        assert!(
            f.procs
                .iter()
                .all(|p| p.fatal_error().unwrap().code == Some(Code::SqliteError))
        );
        let mut after_meta = f.snapshot()[0].0.meta.clone();
        after_meta.rev = before[0].0.meta.rev;
        assert_eq!(
            after_meta, before[0].0.meta,
            "pruning and checkpoint rollback together"
        );
        assert_eq!(f.receipt(), receipt);
        f.sql("DROP TRIGGER retention_fault");
        f.reopen();
        let out = f.rpc("b", append(1, 6, 1, 6, None));
        let replay = executes(&out).remove(0);
        assert_eq!(replay.seq, 1);
        let out = f.complete(replay);
        let commit = commits(&out).remove(0);
        f.complete_commit(commit);
        for (state, rows) in f.snapshot() {
            assert_eq!(state.meta.applied_seq, 6);
            assert_eq!(state.meta.pending_cmd_seq, None);
            assert_eq!(rows[0].seq, 4);
        }
    }
}

#[test]
fn repeated_paired_entries_prune_history_and_restart_without_reexecuting_receipt() {
    let mut f = Protocol::new(Options {
        keep: Some(Retention {
            target: 3,
            trigger: 6,
        }),
        ..options()
    });
    f.setup();
    f.pending();
    for _ in 0..12 {
        let head = f.status.as_ref().unwrap().seq;
        let out = f.rpc(
            "b",
            append(1, head, 1, head + 2, Some(vec![sync(head), command()])),
        );
        let commit = commits(&out).remove(0);
        let out = f.complete_commit(commit);
        let execute = executes(&out).remove(0);
        assert_eq!(execute.seq, head + 2);
        assert!(
            f.snapshot()
                .iter()
                .all(|(s, _)| s.meta.applied_seq == head + 1)
        );
        f.complete(execute);
        assert!(f.snapshot().iter().all(|(_, rows)| rows.len() <= 6));
    }
    assert!(f.snapshot()[0].1[0].seq > 0);
    let pending_seq = f.snapshot()[0].0.meta.pending_cmd_seq.unwrap();
    let receipt = f.receipt();
    f.reopen();
    assert_eq!(f.receipt(), receipt);
    assert!(
        f.snapshot()
            .iter()
            .all(|(s, _)| s.meta.pending_cmd_seq == Some(pending_seq))
    );
    let out = f.rpc(
        "b",
        append(
            1,
            pending_seq,
            1,
            pending_seq + 1,
            Some(vec![sync(pending_seq)]),
        ),
    );
    let replay = executes(&out).remove(0);
    assert_eq!(replay.seq, pending_seq);
    let out = f.complete(replay);
    let commit = commits(&out).remove(0);
    let out = f.complete_commit(commit);
    let events: Vec<Event> = out
        .iter()
        .filter(|o| o.to == "gate")
        .filter_map(|o| rmpv::ext::from_value(o.message.clone()).ok())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Sync { cmd_seq, .. } if *cmd_seq == pending_seq))
    );
    assert!(
        f.snapshot()
            .iter()
            .all(|(s, _)| s.meta.pending_cmd_seq.is_none())
    );
}

#[test]
fn apply_sync_rejects_agree_or_disagree_contradicting_local_digest() {
    for (name, agree, disagree, flip_digest, message) in [
        (
            "agree contradicts local digest",
            vec!["a".into(), "b".into()],
            vec![],
            true,
            "SYNC agree contradicts local digest",
        ),
        (
            "disagree contradicts local digest",
            vec!["b".into(), "c".into()],
            vec!["a".into()],
            false,
            "SYNC disagree contradicts local digest",
        ),
    ] {
        let mut f = Protocol::new(options());
        f.setup();
        f.pending();
        let before = f.snapshot();
        let mut sync_digest = before[0].0.meta.pending_local_digest.unwrap();
        if flip_digest {
            sync_digest[0] ^= 1;
        }
        let decision = monsterft::log::LogEntry {
            term: 1,
            entry: monsterft::wire::encode_payload(&monsterft::protocol::Entry::Sync {
                cmd_seq: 1,
                quorum: true,
                agree,
                disagree,
                digest: Some(sync_digest),
            })
            .unwrap(),
        };
        let input = f.rpc_input("b", append(1, 1, 1, 2, Some(vec![decision])));
        assert!(f.try_input(input).is_none(), "{name}");
        for proc in &f.procs {
            assert!(proc.is_stopped(), "{name}");
            let error = proc.fatal_error().expect("contradictory SYNC must fail");
            assert_eq!(error.code, Some(Code::RepairCorrupt), "{name}");
            assert_eq!(error.message, message, "{name}");
        }
        assert_eq!(f.snapshot(), before, "{name}");
    }
}

fn rpc_id(value: impl AsRef<str>) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.as_ref().bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}
