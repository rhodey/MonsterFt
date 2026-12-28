//! Real Proc transactions with a controlled network and Apply completions.
#[allow(dead_code)]
#[path = "support/protocol.rs"]
mod support;

use monsterft::{
    Value, engine,
    error::{Code, Error},
    local::Input,
    log::LogEntry,
    protocol::{Entry, Envelope, State},
    repair::types::{RepairInput, RepairMessage, RepairOptions, RepairResult, RepairSession},
    rpc::{self, Rpc},
    wire,
};
use support::{Outputs, Protocol, ack, append, executes, page};

fn cid(name: &str) -> String {
    format!("{name:0<32}")
}
fn rcid(name: &str) -> u64 {
    let mut hash = 1u64;
    for byte in name.bytes() {
        hash = hash.wrapping_mul(131).wrapping_add(u64::from(byte)).max(1);
    }
    hash
}
fn options() -> engine::Options {
    engine::Options {
        keep: None,
        scrub: None,
        repair: Some(RepairOptions {
            pages: 256,
            timeout: std::time::Duration::from_millis(200),
        }),
        ..Default::default()
    }
}
fn kind(message: &Value) -> &str {
    rpc::field(message, "type")
        .and_then(Value::as_str)
        .unwrap_or("")
}
fn named(out: &Outputs, to: &str, name: &str) -> Vec<Value> {
    out.iter()
        .filter(|o| o.to == to && kind(&o.message) == name)
        .map(|o| o.message.clone())
        .collect()
}
fn repair_input(f: &Protocol, from: &str, message: RepairMessage) -> Input {
    let mut message: Value =
        wire::decode_payload(&wire::encode_payload(&message).unwrap()).unwrap();
    let Value::Map(fields) = &mut message else {
        unreachable!()
    };
    fields.push(("from".into(), from.into()));
    Input::ClusterMessage {
        frame: wire::encode_frame(&Envelope {
            to: f.id.clone(),
            message,
        })
        .unwrap(),
    }
}
fn send(f: &mut Protocol, from: &str, message: RepairMessage) -> Outputs {
    f.input(repair_input(f, from, message))
}
fn leader() -> Protocol {
    let mut f = Protocol::new(options());
    let out = f.elect();
    let out = f.rpc("b", ack(&page(&out, "b", true)));
    f.complete(executes(&out).remove(0));
    f
}
fn request(f: &mut Protocol, target: &str, attempt: &str) -> Outputs {
    send(
        f,
        target,
        RepairMessage::RepairRequest {
            cid: rcid("request"),
            term: f.status.as_ref().unwrap().term,
            attempt: cid(attempt),
            repair_pages: 256,
        },
    )
}
fn error(out: &Outputs, to: &str) -> Error {
    rmpv::ext::from_value(named(out, to, "err").remove(0)).unwrap()
}
fn boundary(f: &mut Protocol) -> (RepairSession, Value) {
    let out = request(f, "c", "attempt");
    let data = page(&out, "b", true);
    let out = f.rpc("b", ack(&data));
    let pin = named(&out, "apply", "repair_db2_pin").remove(0);
    let session = rmpv::ext::from_value(rpc::field(&pin, "session").unwrap().clone()).unwrap();
    (session, pin)
}

fn repair_ack_frame<T: serde::Serialize>(
    cid: u64,
    session: &RepairSession,
    body: &T,
) -> bytes::Bytes {
    let Value::Map(mut fields) =
        wire::decode_payload(&wire::encode_payload(body).unwrap()).unwrap()
    else {
        panic!("expected map")
    };
    fields.push(("type".into(), "ack".into()));
    fields.push(("cid".into(), cid.into()));
    fields.push((
        "session".into(),
        wire::decode_payload(&wire::encode_payload(session).unwrap()).unwrap(),
    ));
    wire::encode_frame(&Value::Map(fields)).unwrap()
}

fn repair_err_frame(cid: u64, session: &RepairSession, error: &Error) -> bytes::Bytes {
    let Value::Map(mut fields) =
        wire::decode_payload(&wire::encode_payload(error).unwrap()).unwrap()
    else {
        panic!("expected map")
    };
    fields.push(("type".into(), "err".into()));
    fields.push(("cid".into(), cid.into()));
    fields.push((
        "session".into(),
        wire::decode_payload(&wire::encode_payload(session).unwrap()).unwrap(),
    ));
    wire::encode_frame(&Value::Map(fields)).unwrap()
}

fn inventory_result_frame(reply: RepairResult) -> bytes::Bytes {
    wire::encode_frame(&monsterft::repair::types::RepairInventoryNotice {
        kind: "repair_db2_inventory_result".into(),
        reply,
    })
    .unwrap()
}

#[test]
fn local_append_failure_during_repair_pinned_stops_all_three_procs() {
    use monsterft::repair::{pages::ImageInfo, types::PinInfo};

    let mut f = leader();
    let (session, pin) = boundary(&mut f);
    let result = PinInfo {
        info: ImageInfo {
            page_count: 3,
            page_size: 4096,
            auto_vacuum: 0,
        },
        receipt: f.receipt(),
    };
    f.input(Input::Repair(RepairInput::RepairDb2PinResult {
        frame: repair_ack_frame(
            rpc::field(&pin, "cid").unwrap().as_u64().unwrap(),
            &session,
            &result,
        ),
    }));
    let queued = f.input(Input::Append {
        client_id: rcid("queued-command"),
        items: vec![bytes::Bytes::from_static(b"one")],
    });
    assert!(named(&queued, "b", "append").is_empty());
    f.sql(
        "CREATE TRIGGER fail_append BEFORE INSERT ON raft_log
         BEGIN SELECT RAISE(ABORT, 'injected append fault'); END;",
    );
    let input = repair_input(
        &f,
        "b",
        RepairMessage::RepairPinned {
            cid: rcid("pinned"),
            session,
            receipt: f.receipt(),
            page_count: 3,
        },
    );
    assert!(f.try_input(input).is_none(), "no peer error is published");
    for proc in &f.procs {
        assert!(proc.is_stopped());
        let error = proc.fatal_error().unwrap();
        assert_eq!(error.code, Some(Code::SqliteError));
        assert!(error.message.contains("injected append fault"));
    }
}

#[test]
fn malformed_stale_and_inactive_repair_requests_remain_peer_errors() {
    let mut f = leader();
    let term = f.status.as_ref().unwrap().term;
    let out = f.input(Input::ClusterMessage {
        frame: wire::encode_frame(&Envelope {
            to: f.id.clone(),
            message: Value::Map(vec![
                ("from".into(), "b".into()),
                ("type".into(), "repair_read_db1".into()),
                ("cid".into(), rcid("malformed").into()),
            ]),
        })
        .unwrap(),
    });
    assert_eq!(error(&out, "b").code, Some(Code::RpcIllegal));
    let out = send(
        &mut f,
        "b",
        RepairMessage::RepairRequest {
            cid: rcid("stale"),
            term: term - 1,
            attempt: cid("stale-attempt"),
            repair_pages: 256,
        },
    );
    assert_eq!(error(&out, "b").code, Some(Code::TermDiff));
    let out = send(
        &mut f,
        "b",
        RepairMessage::RepairStatus {
            cid: rcid("status"),
            attempt: cid("inactive"),
            term,
        },
    );
    assert_eq!(error(&out, "b").code, Some(Code::RepairFailed));
    let session = RepairSession {
        target: "c".into(),
        attempt: cid("malformed-receipt"),
        leader: "a".into(),
        term,
        seq: Some(1),
        hash: Some([1; 16]),
    };
    let mut receipt = f.receipt();
    receipt.entry_hash = None;
    let out = send(
        &mut f,
        "b",
        RepairMessage::RepairPinned {
            cid: rcid("invalid-receipt"),
            session,
            receipt,
            page_count: 3,
        },
    );
    assert_eq!(error(&out, "b").code, Some(Code::RpcIllegal));
    assert!(f.procs.iter().all(|proc| proc.fatal_error().is_none()));

    let mut follower = Protocol::new(options());
    follower.setup();
    let out = request(&mut follower, "c", "not-leader");
    assert_eq!(error(&out, "c").code, Some(Code::NotLeader));
    assert!(
        follower
            .procs
            .iter()
            .all(|proc| proc.fatal_error().is_none())
    );
}

#[test]
fn polling_an_expired_repair_returns_its_saved_failure_without_stopping_donor() {
    let mut f = leader();
    let (session, _) = boundary(&mut f);
    f.tick(f.clock + 201);
    let out = send(
        &mut f,
        "c",
        RepairMessage::RepairStatus {
            cid: rcid("expired-status"),
            attempt: session.attempt,
            term: session.term,
        },
    );
    assert_eq!(error(&out, "c").code, Some(Code::RepairTimeout));
    assert!(f.procs.iter().all(|proc| proc.fatal_error().is_none()));
}

#[test]
fn admission_holds_replication_and_duplicate_does_not_extend_total_deadline() {
    let mut f = leader();
    let start = f.clock;
    let out = request(&mut f, "c", "attempt");
    assert_eq!(named(&out, "c", "ack").len(), 1);
    assert!(named(&out, "c", "append").is_empty());
    let out = request(&mut f, "b", "other");
    assert_eq!(error(&out, "b").code, Some(Code::RepairBusy));
    f.tick(start + 150);
    assert_eq!(named(&request(&mut f, "c", "attempt"), "c", "ack").len(), 1);
    let out = f.tick(start + 201);
    assert_eq!(
        named(&out, "c", "append").len(),
        1,
        "expiry restores ordinary replication"
    );
    assert_eq!(named(&out, "b", "repair_release").len(), 1);
    let out = request(&mut f, "c", "attempt");
    assert_eq!(error(&out, "c").code, Some(Code::RepairFailed));
    let out = request(&mut f, "c", "new-attempt");
    assert_eq!(named(&out, "c", "ack").len(), 1);
}

#[test]
fn boundary_commit_timeout_keeps_the_attempt_until_commit_or_repair_expiry() {
    for expire in [false, true] {
        let mut opts = options();
        opts.election_timeout = std::time::Duration::from_secs(1);
        opts.append_timeout = std::time::Duration::from_millis(50);
        opts.repair = Some(RepairOptions {
            pages: opts.repair.unwrap().pages,
            timeout: std::time::Duration::from_millis(500),
        });
        let mut f = Protocol::new(opts);
        let out = f.elect();
        let out = f.rpc("b", ack(&page(&out, "b", true)));
        f.complete(executes(&out).remove(0));
        let term = f.status.as_ref().unwrap().term;
        let start = f.clock;
        let requested = request(&mut f, "c", "attempt");
        let original = page(&requested, "b", true);
        f.tick(start + 50);
        assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
        assert_eq!(f.status.as_ref().unwrap().term, term);
        assert_eq!(
            named(&request(&mut f, "c", "attempt"), "c", "ack").len(),
            1,
            "the original attempt remains admitted after its append timeout"
        );

        let out: Outputs = f
            .tick(start + if expire { 501 } else { 150 })
            .into_iter()
            .filter(|output| kind(&output.message) == "append")
            .collect();
        let retry = page(&out, "b", true);
        if let (Rpc::Append { data: original, .. }, Rpc::Append { data: retry, .. }) =
            (&original, &retry)
        {
            assert_eq!(original, retry, "the same repair marker is retried");
        }
        let committed = f.rpc("b", ack(&retry));
        assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
        assert_eq!(f.status.as_ref().unwrap().term, term);
        assert_eq!(f.snapshot()[0].0.meta.applied_seq, 1);
        assert_eq!(
            f.snapshot()[0].1.len(),
            2,
            "no duplicate repair marker is appended"
        );
        assert!(f.procs.iter().all(|proc| proc.fatal_error().is_none()));
        if expire {
            assert!(
                named(&committed, "apply", "repair_db2_pin").is_empty(),
                "a late committed marker cannot reopen the expired snapshot"
            );
            let out = request(&mut f, "c", "attempt");
            assert_eq!(error(&out, "c").code, Some(Code::RepairFailed));
        } else {
            let pin = named(&committed, "apply", "repair_db2_pin").remove(0);
            let session: RepairSession =
                rmpv::ext::from_value(rpc::field(&pin, "session").unwrap().clone()).unwrap();
            assert_eq!(session.attempt, cid("attempt"));
            assert_eq!(session.seq, Some(1));
        }
    }
}

#[test]
fn committed_boundary_pins_both_databases_and_pin_failure_makes_quorum_impossible() {
    let mut f = leader();
    let (session, pin) = boundary(&mut f);
    assert!(session.seq.is_some());
    assert!(session.hash.is_some());
    let out = f.input(Input::Repair(RepairInput::RepairDb2PinResult {
        frame: repair_err_frame(
            rpc::field(&pin, "cid").unwrap().as_u64().unwrap(),
            &session,
            &Error::new(Code::SqliteError, "unreadable donor snapshot"),
        ),
    }));
    // With a three-member cluster and c excluded, a failed a report leaves no
    // possible quorum even if b eventually supplies a complete good inventory.
    assert_eq!(named(&out, "b", "repair_release").len(), 1);
    let out = send(
        &mut f,
        "c",
        RepairMessage::RepairStatus {
            cid: rcid("status"),
            attempt: session.attempt,
            term: session.term,
        },
    );
    assert_eq!(error(&out, "c").code, Some(Code::RepairFailed));
}

#[test]
fn release_before_boundary_replay_prevents_reopening_retired_snapshot() {
    let mut f = Protocol::new(options());
    f.setup();
    let session = RepairSession {
        target: "c".into(),
        attempt: cid("retired"),
        leader: "b".into(),
        term: 1,
        seq: Some(1),
        hash: Some([1; 16]),
    };
    let out = send(
        &mut f,
        "b",
        RepairMessage::RepairRelease {
            cid: rcid("release"),
            session: session.clone(),
        },
    );
    assert_eq!(named(&out, "apply", "repair_db2_release").len(), 1);
    let mut entry_session = session;
    entry_session.seq = None;
    entry_session.hash = None;
    let entry = LogEntry {
        term: 1,
        entry: wire::encode_payload(&Entry::RepairBegin {
            session: entry_session,
            repair_pages: 256,
        })
        .unwrap(),
    };
    let out = f.rpc("b", append(1, 0, 1, 1, Some(vec![entry])));
    assert!(named(&out, "apply", "repair_db2_pin").is_empty());
    assert_eq!(f.snapshot()[0].0.meta.applied_seq, 1);
}

#[test]
fn pin_report_retries_rpc_timeout_but_terminal_rejection_closes_snapshot() {
    let mut opts = options();
    opts.repair = Some(RepairOptions {
        pages: opts.repair.unwrap().pages,
        timeout: std::time::Duration::from_secs(2),
    });
    let mut f = Protocol::new(opts);
    f.setup();
    let session = RepairSession {
        target: "c".into(),
        attempt: cid("replay"),
        leader: "b".into(),
        term: 1,
        seq: None,
        hash: None,
    };
    let entry = LogEntry {
        term: 1,
        entry: wire::encode_payload(&Entry::RepairBegin {
            session,
            repair_pages: 256,
        })
        .unwrap(),
    };
    let out = f.rpc("b", append(1, 0, 1, 1, Some(vec![entry])));
    let pin = named(&out, "apply", "repair_db2_pin").remove(0);
    let session: RepairSession =
        rmpv::ext::from_value(rpc::field(&pin, "session").unwrap().clone()).unwrap();
    let result = monsterft::repair::types::PinInfo {
        info: monsterft::repair::pages::ImageInfo {
            page_count: 3,
            page_size: 4096,
            auto_vacuum: 0,
        },
        receipt: f.receipt(),
    };
    let out = f.input(Input::Repair(RepairInput::RepairDb2PinResult {
        frame: repair_ack_frame(
            rpc::field(&pin, "cid").unwrap().as_u64().unwrap(),
            &session,
            &result,
        ),
    }));
    let report = named(&out, "b", "repair_pinned").remove(0);
    let now = f.clock;
    let expired = f.tick(now + 450);
    assert!(named(&expired, "apply", "repair_db2_release").is_empty());
    assert!(named(&expired, "b", "repair_pinned").is_empty());
    let retry = named(&f.tick(now + 600), "b", "repair_pinned").remove(0);
    assert_eq!(
        rpc::field(&retry, "session"),
        rpc::field(&report, "session")
    );
    assert_eq!(
        rpc::field(&retry, "receipt"),
        rpc::field(&report, "receipt")
    );
    assert_ne!(rpc::field(&retry, "cid"), rpc::field(&report, "cid"));
    let cid = rpc::field(&retry, "cid").unwrap().as_u64().unwrap();
    let out = f.rpc(
        "b",
        Rpc::Err {
            cid,
            term: 1,
            error: Error::new(Code::RepairFailed, "repair attempt is retired"),
            log_seq: None,
        },
    );
    assert_eq!(named(&out, "apply", "repair_db2_release").len(), 1);
    // A delayed successful completion from the now-closed inventory is ignored.
    let inventory = named(&out, "apply", "repair_db2_inventory");
    assert!(inventory.is_empty());
}

#[test]
fn release_retries_stop_after_term_change() {
    let mut f = leader();
    let (session, _) = boundary(&mut f);
    let out = send(
        &mut f,
        "c",
        RepairMessage::RepairCancel {
            cid: rcid("cancel"),
            session: session.clone(),
        },
    );
    let release = named(&out, "b", "repair_release").remove(0);
    let old_cid = rpc::field(&release, "cid").unwrap().as_u64().unwrap();
    f.rpc(
        "b",
        Rpc::VoteRequest {
            term: session.term + 1,
            term_p: session.term,
            seq_p: session.seq.unwrap(),
        },
    );
    f.rpc(
        "b",
        Rpc::Err {
            cid: old_cid,
            term: session.term + 1,
            error: Error::new(Code::SendError, "connection closed"),
            log_seq: None,
        },
    );
    let out = f.tick(f.clock + 500);
    assert!(named(&out, "b", "repair_release").is_empty());
}

#[test]
fn vote_counts_require_echoed_candidate_head_but_higher_terms_still_advance() {
    let mut f = Protocol::new(options());
    f.setup();
    f.tick(10_000);
    let term = f.status.as_ref().unwrap().term;
    f.rpc(
        "b",
        Rpc::Vote {
            term,
            vote_granted: true,
            term_p: -1,
            seq_p: -1,
        },
    );
    assert_eq!(
        f.status.as_ref().unwrap().state,
        monsterft::protocol::State::Candidate
    );
    f.rpc(
        "b",
        Rpc::Vote {
            term,
            vote_granted: true,
            term_p: 1,
            seq_p: 0,
        },
    );
    assert_eq!(
        f.status.as_ref().unwrap().state,
        monsterft::protocol::State::Leader
    );
    f.rpc(
        "c",
        Rpc::Vote {
            term: term + 1,
            vote_granted: true,
            term_p: -1,
            seq_p: -1,
        },
    );
    assert_eq!(f.status.as_ref().unwrap().term, term + 1);
    assert_eq!(
        f.status.as_ref().unwrap().state,
        monsterft::protocol::State::Follower
    );
}

#[test]
fn unreadable_scrub_result_fences_all_three_proc_files_without_advancing_receipt() {
    use monsterft::{protocol::ScrubRange, storage};
    let mut f = Protocol::new(options());
    f.setup();
    let before = f.receipt();
    let entry = LogEntry {
        term: 1,
        entry: wire::encode_payload(&Entry::Cmd {
            match_index: vec![0; 3],
            items: vec![],
            repair_complete: None,
            scrub: Some(ScrubRange {
                start: 1,
                count: 1,
                cycle_end: 3,
            }),
        })
        .unwrap(),
    };
    let out = f.rpc("b", append(1, 0, 1, 1, Some(vec![entry])));
    let execute = executes(&out).remove(0);
    let out = f.input(Input::ApplyResult {
        frame: wire::encode_frame(&monsterft::local::LocalReply::Err {
            cid: execute.cid,
            tick_count: Some(execute.tick_count),
            error: Error::new(Code::RepairOutside, "scrub page is unreadable"),
        })
        .unwrap(),
    });
    assert_eq!(named(&out, "gate", "fence").len(), 1);
    assert_eq!(f.receipt(), before);
    for (state, _) in f.snapshot() {
        assert_eq!(state.meta.repair_state, storage::REPAIR_OUTSIDE);
        assert_eq!(state.meta.applied_seq, 0);
    }
    assert!(
        f.procs.iter().all(|proc| !proc.is_stopped()),
        "Gate coordinates owner shutdown"
    );
}

#[test]
fn late_fifth_member_can_replace_failed_voter_without_fixed_quorum_membership() {
    use monsterft::repair::{
        pages::{ImageInfo, Inventory},
        types::{PinInfo, RepairReport},
    };
    for agrees in [true, false] {
        let mut f = Protocol::with_members(options(), "a", &["a", "b", "c", "d", "e"]);
        let out = f.elect();
        let b = page(&out, "b", true);
        let c = page(&out, "c", true);
        f.rpc("b", ack(&b));
        let out = f.rpc("c", ack(&c));
        f.complete(executes(&out).remove(0));
        let out = request(&mut f, "e", "attempt");
        let b = page(&out, "b", true);
        let c = page(&out, "c", true);
        f.rpc("b", ack(&b));
        let out = f.rpc("c", ack(&c));
        let pin = named(&out, "apply", "repair_db2_pin").remove(0);
        let session: RepairSession =
            rmpv::ext::from_value(rpc::field(&pin, "session").unwrap().clone()).unwrap();
        let receipt = f.receipt();
        let info = ImageInfo {
            page_count: 3,
            page_size: 4096,
            auto_vacuum: 0,
        };
        let result = PinInfo {
            info,
            receipt: receipt.clone(),
        };
        let out = f.input(Input::Repair(RepairInput::RepairDb2PinResult {
            frame: repair_ack_frame(
                rpc::field(&pin, "cid").unwrap().as_u64().unwrap(),
                &session,
                &result,
            ),
        }));
        let inventory = named(&out, "apply", "repair_db2_inventory").remove(0);
        let result = Inventory {
            page_count: 3,
            hashes: vec![[7; 16]],
        };
        f.input(Input::Repair(RepairInput::RepairDb2InventoryResult {
            frame: inventory_result_frame(RepairResult {
                cid: rpc::field(&inventory, "cid").unwrap().as_u64().unwrap(),
                session: session.clone(),
                result: Some(
                    wire::decode_payload(&wire::encode_payload(&result).unwrap()).unwrap(),
                ),
                error: None,
            }),
        }));
        send(
            &mut f,
            "b",
            RepairMessage::RepairReport {
                cid: rcid("b-report"),
                session: session.clone(),
                report: Some(RepairReport {
                    info,
                    receipt: receipt.clone(),
                    hashes: vec![[7; 16]],
                }),
                error: None,
            },
        );
        let out = send(
            &mut f,
            "c",
            RepairMessage::RepairReport {
                cid: rcid("c-report"),
                session: session.clone(),
                report: None,
                error: Some(Error::new(Code::NodeNotOpen, "member fenced after pinning")),
            },
        );
        assert!(
            named(&out, "b", "repair_release").is_empty(),
            "late d can still complete quorum"
        );
        let status = |f: &mut Protocol| {
            send(
                f,
                "e",
                RepairMessage::RepairStatus {
                    cid: rcid("status"),
                    attempt: session.attempt.clone(),
                    term: session.term,
                },
            )
        };
        assert_eq!(
            rpc::field(&named(&status(&mut f), "e", "ack")[0], "pending").and_then(Value::as_bool),
            Some(true)
        );
        send(
            &mut f,
            "d",
            RepairMessage::RepairReport {
                cid: rcid("d-report"),
                session: session.clone(),
                report: Some(RepairReport {
                    info,
                    receipt,
                    hashes: vec![[if agrees { 7 } else { 8 }; 16]],
                }),
                error: None,
            },
        );
        let out = status(&mut f);
        if agrees {
            // a/b/d have established the DB2 vote and DB1 needs no async prepare step.
            assert!(
                rpc::field(&named(&out, "e", "ack")[0], "session").is_some()
                    && rpc::field(&named(&out, "e", "ack")[0], "pending").is_none()
            );
        } else {
            assert_eq!(error(&out, "e").code, Some(Code::RepairFailed));
        }
    }
}

#[test]
fn successive_donor_db1_replacements_do_not_revive_delayed_grants_when_term_repeats() {
    use monsterft::{
        protocol::State,
        repair::types::PinInfo,
        rpc::RpcEnvelope,
        storage::{self, ProcRole},
    };
    use rusqlite::Connection;

    fn output_rpc(outputs: &Outputs, to: &str, kind: &str) -> Rpc {
        rmpv::ext::from_value::<RpcEnvelope>(named(outputs, to, kind).remove(0))
            .unwrap()
            .rpc
    }
    fn commit_boundary(donor: &mut Protocol, target: &str) -> RepairSession {
        let out = request(donor, target, &format!("copy-{target}"));
        let d = page(&out, "d", true);
        let e = page(&out, "e", true);
        donor.rpc("d", ack(&d));
        let out = donor.rpc("e", ack(&e));
        let pin = named(&out, "apply", "repair_db2_pin").remove(0);
        let session: RepairSession =
            rmpv::ext::from_value(rpc::field(&pin, "session").unwrap().clone()).unwrap();
        let paths = storage::database_paths(&donor.base).unwrap();
        let db = Connection::open(paths.apply).unwrap();
        let info = monsterft::repair::pages::ImageInfo {
            page_count: db
                .query_row("PRAGMA page_count", [], |row| row.get(0))
                .unwrap(),
            page_size: 4096,
            auto_vacuum: 0,
        };
        let result = PinInfo {
            info,
            receipt: donor.receipt(),
        };
        donor.input(Input::Repair(RepairInput::RepairDb2PinResult {
            frame: repair_ack_frame(
                rpc::field(&pin, "cid").unwrap().as_u64().unwrap(),
                &session,
                &result,
            ),
        }));
        session
    }
    fn replace(target: &mut Protocol, donor: &Protocol) {
        let source = donor.db(ProcRole::A);
        source.execute_batch("BEGIN").unwrap();
        let digest = storage::state_digest(&storage::read_state(&source).unwrap()).unwrap();
        let paths = storage::database_paths(&target.base).unwrap();
        for role in ProcRole::ALL {
            let db = Connection::open(paths.proc(role)).unwrap();
            db.execute_batch("PRAGMA synchronous=FULL; BEGIN IMMEDIATE")
                .unwrap();
            storage::copy_db1_into(&db, &source, &digest).unwrap();
            db.execute_batch("COMMIT").unwrap();
            db.close().unwrap();
        }
        source.execute_batch("ROLLBACK").unwrap();
        target.reopen();
    }

    let nodes = ["a", "b", "c", "d", "e"];
    let mut a = Protocol::with_members(options(), "a", &nodes);
    let mut b = Protocol::with_members(options(), "b", &nodes);
    let mut c = Protocol::with_members(options(), "c", &nodes);
    a.setup();
    let out = b.rpc("c", append(1, -1, -1, 0, Some(vec![support::noop(1)])));
    b.complete(executes(&out).remove(0));
    c.tick(10_000);
    for peer in ["d", "e"] {
        let out = c.rpc(
            peer,
            Rpc::Vote {
                term: 1,
                vote_granted: true,
                term_p: -1,
                seq_p: -1,
            },
        );
        if peer == "e" {
            let d = page(&out, "d", true);
            let e = page(&out, "e", true);
            c.rpc("d", ack(&d));
            let out = c.rpc("e", ack(&e));
            c.complete(executes(&out).remove(0));
        }
    }

    let out = a.tick(10_000);
    let old_request = output_rpc(&out, "b", "vote_request");
    let delayed = output_rpc(&b.rpc("a", old_request.clone()), "a", "vote");
    assert!(matches!(
        delayed,
        Rpc::Vote {
            term: 2,
            vote_granted: true,
            term_p: 1,
            seq_p: 0
        }
    ));
    assert_eq!(b.snapshot()[0].0.election.voted_for.as_deref(), Some("a"));
    a.stop();

    let first = commit_boundary(&mut c, "a");
    assert_eq!(first.seq, Some(1));
    assert_eq!(c.snapshot()[0].0.meta.applied_seq, 1);
    replace(&mut a, &c);
    assert_eq!(
        a.status.as_ref().unwrap().term,
        1,
        "donor election state lowers the target's old term"
    );
    assert_eq!(a.snapshot()[0].0.election.voted_for.as_deref(), Some("c"));
    send(
        &mut c,
        "a",
        RepairMessage::RepairCancel {
            cid: rcid("cancel-a"),
            session: first,
        },
    );

    b.stop();
    let second = commit_boundary(&mut c, "b");
    assert_eq!(second.seq, Some(2));
    replace(&mut b, &c);
    assert_eq!(
        b.status.as_ref().unwrap().term,
        1,
        "the earlier voter's term is also replaced"
    );
    assert_eq!(b.snapshot()[0].0.election.voted_for.as_deref(), Some("c"));
    let second_entry = c.snapshot()[0]
        .1
        .iter()
        .find(|entry| entry.seq == 2)
        .unwrap()
        .entry
        .clone();
    a.rpc(
        "c",
        append(
            1,
            1,
            1,
            2,
            Some(vec![LogEntry {
                term: 1,
                entry: second_entry,
            }]),
        ),
    );
    assert_eq!(a.snapshot()[0].0.meta.applied_seq, 2);
    let out = a.tick(10_000);
    let fresh_request = output_rpc(&out, "b", "vote_request");
    assert!(matches!(
        old_request,
        Rpc::VoteRequest {
            term: 2,
            term_p: 1,
            seq_p: 0
        }
    ));
    assert!(
        matches!(
            fresh_request,
            Rpc::VoteRequest {
                term: 2,
                term_p: 1,
                seq_p: 2
            }
        ),
        "numeric term and last-log term repeat, while fresh boundaries advance seqP"
    );
    a.rpc("b", delayed);
    assert_eq!(a.status.as_ref().unwrap().state, State::Candidate);
    let fresh_c = output_rpc(&c.rpc("a", fresh_request.clone()), "a", "vote");
    assert!(matches!(
        fresh_c,
        Rpc::Vote {
            vote_granted: true,
            ..
        }
    ));
    a.rpc("c", fresh_c);
    assert_eq!(
        a.status.as_ref().unwrap().state,
        State::Candidate,
        "the delayed B vote cannot combine with self and fresh C to create a majority"
    );
    let fresh_b = output_rpc(&b.rpc("a", fresh_request), "a", "vote");
    assert!(matches!(
        fresh_b,
        Rpc::Vote {
            vote_granted: true,
            ..
        }
    ));
    a.rpc("b", fresh_b);
    assert_eq!(a.status.as_ref().unwrap().state, State::Leader);
}

#[test]
fn repair_status_scopes_saved_failure_and_checks_term() {
    let mut f = leader();
    let (session, _) = boundary(&mut f);
    f.tick(f.clock + 201);
    let same = send(
        &mut f,
        "c",
        RepairMessage::RepairStatus {
            cid: rcid("same"),
            attempt: session.attempt.clone(),
            term: session.term,
        },
    );
    assert_eq!(error(&same, "c").code, Some(Code::RepairTimeout));
    let other_attempt = send(
        &mut f,
        "c",
        RepairMessage::RepairStatus {
            cid: rcid("other-attempt"),
            attempt: cid("unrelated"),
            term: session.term,
        },
    );
    assert_eq!(error(&other_attempt, "c").code, Some(Code::RepairFailed));
    let other_target = send(
        &mut f,
        "b",
        RepairMessage::RepairStatus {
            cid: rcid("other-target"),
            attempt: session.attempt.clone(),
            term: session.term,
        },
    );
    assert_eq!(error(&other_target, "b").code, Some(Code::RepairFailed));
    let stale_term = send(
        &mut f,
        "c",
        RepairMessage::RepairStatus {
            cid: rcid("stale-term"),
            attempt: session.attempt,
            term: session.term + 1,
        },
    );
    assert_eq!(error(&stale_term, "c").code, Some(Code::TermDiff));
}

#[test]
fn malformed_correlated_repair_err_warns_without_crashing_or_advancing_term() {
    let mut f = leader();
    let (_session, _) = boundary(&mut f);
    let out = f.tick(f.clock + 201);
    let release = named(&out, "b", "repair_release")[0].clone();
    let release_cid = rpc::field(&release, "cid").unwrap().as_u64().unwrap();
    let term_before = f.status.as_ref().unwrap().term;
    // Malformed err (non-string `message`) with higher term must not advance term or crash Proc.
    let message = Value::Map(vec![
        ("from".into(), "b".into()),
        ("type".into(), "err".into()),
        ("cid".into(), release_cid.into()),
        ("term".into(), (term_before + 5).into()),
        ("message".into(), 123.into()),
    ]);
    f.input(Input::ClusterMessage {
        frame: wire::encode_frame(&Envelope {
            to: f.id.clone(),
            message,
        })
        .unwrap(),
    });
    assert!(f.procs.iter().all(|proc| proc.fatal_error().is_none()));
    assert_eq!(f.status.as_ref().unwrap().term, term_before);
    assert_eq!(f.status.as_ref().unwrap().state, State::Leader);
}

#[test]
fn repair_report_rejects_negative_receipt_seq() {
    use monsterft::repair::{pages::ImageInfo, types::RepairReport};
    let mut f = leader();
    let (session, _) = boundary(&mut f);
    let out = send(
        &mut f,
        "b",
        RepairMessage::RepairReport {
            cid: rcid("neg-receipt"),
            session,
            report: Some(RepairReport {
                info: ImageInfo {
                    page_size: 4096,
                    page_count: 2,
                    auto_vacuum: 0,
                },
                receipt: monsterft::storage::Receipt::empty(),
                hashes: vec![[1; 16]],
            }),
            error: None,
        },
    );
    assert_eq!(error(&out, "b").code, Some(Code::RpcIllegal));
    assert!(f.procs.iter().all(|proc| proc.fatal_error().is_none()));
}

#[test]
fn repair_request_rejects_group_size_exceeding_local_limit() {
    let mut f = leader();
    let term = f.status.as_ref().unwrap().term;
    let out = send(
        &mut f,
        "c",
        RepairMessage::RepairRequest {
            cid: rcid("too-large"),
            term,
            attempt: cid("attempt-large"),
            repair_pages: 257,
        },
    );
    assert_eq!(error(&out, "c").code, Some(Code::RpcIllegal));
    assert!(f.procs.iter().all(|proc| proc.fatal_error().is_none()));
}

#[test]
fn follower_release_retries_back_off_until_ack_replacement_or_term_change() {
    // 1. Retries do not stop after 2 * election_timeout or 8 attempts; they back off up to election_timeout.
    let mut f = leader();
    let term = f.status.as_ref().unwrap().term;
    let (_session, _) = boundary(&mut f);
    let mut out = f.tick(f.clock + 201);
    let mut rel = named(&out, "b", "repair_release").remove(0);
    assert!(
        rpc::field(rpc::field(&rel, "session").unwrap(), "seq")
            .and_then(Value::as_i64)
            .is_some(),
        "repair_release carries boundary seq"
    );
    let expected_delays = [150u64, 300, 600, 1200, 1500, 1500, 1500, 1500, 1500, 1500];
    for delay in expected_delays {
        let rel_cid = rpc::field(&rel, "cid").unwrap().as_u64().unwrap();
        f.rpc(
            "b",
            Rpc::Err {
                cid: rel_cid,
                term,
                error: Error::new(Code::SendError, "offline"),
                log_seq: None,
            },
        );
        let target = f.clock + delay;
        let mut next_rel = None;
        while f.clock < target {
            let step = (f.clock + 250).min(target);
            out = f.tick(step);
            for msg in named(&out, "c", "append") {
                let cid = rpc::field(&msg, "cid").unwrap().as_u64().unwrap();
                let seq_p = rpc::field(&msg, "seqP").unwrap().as_i64().unwrap();
                f.rpc(
                    "c",
                    Rpc::Ack {
                        cid,
                        term,
                        seq: Some(seq_p + 1),
                        cmd_seq: None,
                        results: None,
                    },
                );
            }
            if f.clock < target {
                assert!(
                    named(&out, "b", "repair_release").is_empty(),
                    "release waits for backoff delay {delay}"
                );
            } else {
                next_rel = named(&out, "b", "repair_release").pop();
            }
        }
        rel = next_rel.expect("release retries at backoff deadline");
    }
    let final_cid = rpc::field(&rel, "cid").unwrap().as_u64().unwrap();
    f.rpc(
        "b",
        Rpc::Ack {
            cid: final_cid,
            term,
            seq: None,
            cmd_seq: None,
            results: None,
        },
    );
    let later = f.tick(f.clock + 2_000);
    assert!(named(&later, "b", "repair_release").is_empty());

    // 2. Cancelling in Phase::Draining emits no repair_release, and repeated appended repairs keep 1 slot per follower.
    let mut f2 = leader();
    let term2 = f2.status.as_ref().unwrap().term;
    f2.input(Input::Append {
        client_id: rcid("busy"),
        items: vec![bytes::Bytes::from_static(b"item")],
    });
    let draining_attempt = cid("draining-cancel");
    send(
        &mut f2,
        "c",
        RepairMessage::RepairRequest {
            cid: rcid("req-draining"),
            term: term2,
            attempt: draining_attempt.clone(),
            repair_pages: 4,
        },
    );
    let draining_cancel = send(
        &mut f2,
        "c",
        RepairMessage::RepairCancel {
            cid: rcid("can-draining"),
            session: RepairSession {
                target: "c".into(),
                attempt: draining_attempt,
                leader: "a".into(),
                term: term2,
                seq: None,
                hash: None,
            },
        },
    );
    assert!(named(&draining_cancel, "b", "repair_release").is_empty());

    let mut f3 = leader();
    let term3 = f3.status.as_ref().unwrap().term;
    for i in 0..6 {
        let attempt = cid(&format!("rapid-{i}"));
        let req_out = send(
            &mut f3,
            "c",
            RepairMessage::RepairRequest {
                cid: rcid(&format!("req-{i}")),
                term: term3,
                attempt: attempt.clone(),
                repair_pages: 4,
            },
        );
        assert_eq!(named(&req_out, "c", "ack").len(), 1);
        let cancel_out = send(
            &mut f3,
            "c",
            RepairMessage::RepairCancel {
                cid: rcid(&format!("can-{i}")),
                session: RepairSession {
                    target: "c".into(),
                    attempt,
                    leader: "a".into(),
                    term: term3,
                    seq: None,
                    hash: None,
                },
            },
        );
        assert_eq!(named(&cancel_out, "b", "repair_release").len(), 1);
    }
    // Only the latest release (1 slot per follower) retries after rpc_timeout (450ms) + retry (150ms).
    f3.tick(f3.clock + 450);
    let retry_wave = f3.tick(f3.clock + 150);
    assert_eq!(named(&retry_wave, "b", "repair_release").len(), 1);
}

#[test]
fn follower_auto_releases_db2_on_repair_timeout_and_enforces_seq_watermark() {
    let mut opts = options();
    opts.repair = Some(RepairOptions {
        pages: opts.repair.unwrap().pages,
        timeout: std::time::Duration::from_millis(500),
    });
    opts.election_timeout = std::time::Duration::from_secs(5);
    let mut f = Protocol::new(opts);
    f.setup();
    let make_begin = |attempt: &str| LogEntry {
        term: 1,
        entry: wire::encode_payload(&Entry::RepairBegin {
            session: RepairSession {
                target: "c".into(),
                attempt: cid(attempt),
                leader: "b".into(),
                term: 1,
                seq: None,
                hash: None,
            },
            repair_pages: 4,
        })
        .unwrap(),
    };

    // 1. Applying repair_begin on follower pins DB2 (never DB1) and auto-releases at repairTimeout.
    let r1 = f.rpc("b", append(1, 0, 1, 1, Some(vec![make_begin("first")])));
    assert_eq!(named(&r1, "apply", "repair_db2_pin").len(), 1);
    assert!(named(&r1, "gate", "repair_db1_prepare").is_empty());
    let now = f.clock;
    assert!(
        named(&f.tick(now + 499), "apply", "repair_db2_release").is_empty(),
        "DB2 pin stays open before repairTimeout"
    );
    let expired = f.tick(now + 500);
    assert_eq!(
        named(&expired, "apply", "repair_db2_release").len(),
        1,
        "follower local repairTimeout releases DB2 pin without repair_release"
    );

    // 2. Higher-seq repair_release releases an active lower-seq pin and skips intermediate repair_begins.
    let r2 = f.rpc("b", append(1, 1, 1, 2, Some(vec![make_begin("second")])));
    let second_pin = named(&r2, "apply", "repair_db2_pin").remove(0);
    let second_session: RepairSession =
        rmpv::ext::from_value(rpc::field(&second_pin, "session").unwrap().clone()).unwrap();
    assert_eq!(second_session.seq, Some(2));
    let higher_session = RepairSession {
        target: "c".into(),
        attempt: cid("fourth"),
        leader: "b".into(),
        term: 1,
        seq: Some(4),
        hash: Some([4; 16]),
    };
    let rel = send(
        &mut f,
        "b",
        RepairMessage::RepairRelease {
            cid: rcid("rel-4"),
            session: higher_session.clone(),
        },
    );
    let db2_rel = named(&rel, "apply", "repair_db2_release").remove(0);
    let rel_session: RepairSession =
        rmpv::ext::from_value(rpc::field(&db2_rel, "session").unwrap().clone()).unwrap();
    assert_eq!(
        rel_session.attempt, second_session.attempt,
        "higher-seq repair_release closes the active lower-seq Apply DB2 pin"
    );
    let r3 = f.rpc("b", append(1, 2, 1, 3, Some(vec![make_begin("third")])));
    assert!(
        named(&r3, "apply", "repair_db2_pin").is_empty(),
        "intermediate repair_begin at or below watermark is skipped"
    );

    // 3. Stale lower-seq repair_release does not disturb a newer active localRepair.
    let r4 = f.rpc(
        "b",
        append(
            1,
            3,
            1,
            5,
            Some(vec![make_begin("fourth"), make_begin("fifth")]),
        ),
    );
    assert_eq!(named(&r4, "apply", "repair_db2_pin").len(), 1);
    let fifth_pin = named(&r4, "apply", "repair_db2_pin").remove(0);
    let fifth_session: RepairSession =
        rmpv::ext::from_value(rpc::field(&fifth_pin, "session").unwrap().clone()).unwrap();
    assert_eq!(fifth_session.seq, Some(5));
    let stale_rel = send(
        &mut f,
        "b",
        RepairMessage::RepairRelease {
            cid: rcid("rel-4-stale"),
            session: higher_session,
        },
    );
    let stale_db2_rel = named(&stale_rel, "apply", "repair_db2_release").remove(0);
    let stale_rel_session: RepairSession =
        rmpv::ext::from_value(rpc::field(&stale_db2_rel, "session").unwrap().clone()).unwrap();
    assert_ne!(
        stale_rel_session.attempt, fifth_session.attempt,
        "stale lower-seq repair_release leaves newer active localRepair intact"
    );
}

#[test]
fn donor_self_read_corruption_fences_donor_with_repair_outside() {
    use monsterft::local::Input;
    use monsterft::repair::pages::Inventory;
    use monsterft::repair::types::{PinInfo, RepairInput};
    use monsterft::storage;

    let fence_code = |out: &Outputs| -> Option<Code> {
        let fence = named(out, "gate", "fence").into_iter().next()?;
        rmpv::ext::from_value::<Code>(rpc::field(&fence, "code")?.clone()).ok()
    };

    // 1. Non-corruption SqliteError (no corruption sql_code) aborts only the target's repair; donor stays healthy.
    let mut f = leader();
    let (session, pin_msg) = boundary(&mut f);
    let pin_cid = rpc::field(&pin_msg, "cid").unwrap().as_u64().unwrap();
    let abort_out = f.input(Input::Repair(RepairInput::RepairDb2PinResult {
        frame: repair_err_frame(
            pin_cid,
            &session,
            &Error::new(Code::SqliteError, "transient busy"),
        ),
    }));
    assert!(
        f.procs
            .iter()
            .all(|proc| proc.is_open() && proc.fatal_error().is_none())
    );
    assert!(
        !named(&abort_out, "c", "repair_abort").is_empty()
            || !named(&abort_out, "b", "repair_release").is_empty(),
        "non-corruption donor read failure aborts repair without killing donor"
    );

    // 2. Leader pin corruption-class SqliteError (SQLITE_CORRUPT=11) fences REPAIR_OUTSIDE without DB1 .corrupt hints.
    let mut f2 = leader();
    let (session2, pin_msg2) = boundary(&mut f2);
    let pin_cid2 = rpc::field(&pin_msg2, "cid").unwrap().as_u64().unwrap();
    let mut corrupt = Error::new(Code::SqliteError, "database disk image is malformed");
    corrupt.sql_code = Some(11);
    let out2 = f2.input(Input::Repair(RepairInput::RepairDb2PinResult {
        frame: repair_err_frame(pin_cid2, &session2, &corrupt),
    }));
    assert_eq!(fence_code(&out2), Some(Code::RepairOutside));
    for proc in &f2.procs {
        assert!(
            !proc.is_stopped(),
            "fenced Proc stays alive for Gate cleanup"
        );
        assert_eq!(
            storage::read_meta(proc.store.db().unwrap())
                .unwrap()
                .repair_state,
            storage::REPAIR_OUTSIDE
        );
        assert!(
            !storage::corrupt_hint_path(proc.store.paths.proc(proc.role)).exists(),
            "DB2 corruption must not write bogus DB1 .corrupt hint"
        );
    }

    // 3. Follower inventory corruption reports failure to leader AND fences REPAIR_OUTSIDE.
    let make_begin = |attempt: &str| LogEntry {
        term: 1,
        entry: wire::encode_payload(&Entry::RepairBegin {
            session: RepairSession {
                target: "c".into(),
                attempt: cid(attempt),
                leader: "b".into(),
                term: 1,
                seq: None,
                hash: None,
            },
            repair_pages: 4,
        })
        .unwrap(),
    };
    let mut f3 = Protocol::new(options());
    f3.setup();
    let r3 = f3.rpc(
        "b",
        append(1, 0, 1, 1, Some(vec![make_begin("inv-corrupt")])),
    );
    let pin3 = named(&r3, "apply", "repair_db2_pin").remove(0);
    let session3: RepairSession =
        rmpv::ext::from_value(rpc::field(&pin3, "session").unwrap().clone()).unwrap();
    let pin_cid3 = rpc::field(&pin3, "cid").unwrap().as_u64().unwrap();
    let info3 = PinInfo {
        info: monsterft::repair::pages::ImageInfo {
            page_count: 8,
            page_size: 4096,
            auto_vacuum: 0,
        },
        receipt: f3.receipt(),
    };
    let pinned3 = f3.input(Input::Repair(RepairInput::RepairDb2PinResult {
        frame: repair_ack_frame(pin_cid3, &session3, &info3),
    }));
    let inv3 = named(&pinned3, "apply", "repair_db2_inventory").remove(0);
    let inv_cid3 = rpc::field(&inv3, "cid").unwrap().as_u64().unwrap();
    let out3 = f3.input(Input::Repair(RepairInput::RepairDb2InventoryResult {
        frame: inventory_result_frame(RepairResult {
            cid: inv_cid3,
            session: session3.clone(),
            result: None,
            error: Some(corrupt.clone()),
        }),
    }));
    assert_eq!(named(&out3, "b", "repair_report").len(), 1);
    assert_eq!(fence_code(&out3), Some(Code::RepairOutside));
    for proc in &f3.procs {
        assert!(!proc.is_stopped());
        assert_eq!(
            storage::read_meta(proc.store.db().unwrap())
                .unwrap()
                .repair_state,
            storage::REPAIR_OUTSIDE
        );
        assert!(!storage::corrupt_hint_path(proc.store.paths.proc(proc.role)).exists());
    }

    // 4. Follower direct repair_fetch read corruption replies err to leader AND fences REPAIR_OUTSIDE.
    let mut f4 = Protocol::new(options());
    f4.setup();
    let r4 = f4.rpc(
        "b",
        append(1, 0, 1, 1, Some(vec![make_begin("read-corrupt")])),
    );
    let pin4 = named(&r4, "apply", "repair_db2_pin").remove(0);
    let session4: RepairSession =
        rmpv::ext::from_value(rpc::field(&pin4, "session").unwrap().clone()).unwrap();
    let pin_cid4 = rpc::field(&pin4, "cid").unwrap().as_u64().unwrap();
    let info4 = PinInfo {
        info: monsterft::repair::pages::ImageInfo {
            page_count: 8,
            page_size: 4096,
            auto_vacuum: 0,
        },
        receipt: f4.receipt(),
    };
    let pinned4 = f4.input(Input::Repair(RepairInput::RepairDb2PinResult {
        frame: repair_ack_frame(pin_cid4, &session4, &info4),
    }));
    let inv4 = named(&pinned4, "apply", "repair_db2_inventory").remove(0);
    let inv_cid4 = rpc::field(&inv4, "cid").unwrap().as_u64().unwrap();
    let inv_res4 = Inventory {
        page_count: 8,
        hashes: vec![[1; 16], [2; 16]],
    };
    f4.input(Input::Repair(RepairInput::RepairDb2InventoryResult {
        frame: inventory_result_frame(RepairResult {
            cid: inv_cid4,
            session: session4.clone(),
            result: Some(wire::decode_payload(&wire::encode_payload(&inv_res4).unwrap()).unwrap()),
            error: None,
        }),
    }));
    let fetch_cid4 = rcid("fetch-4");
    let fetch_out4 = send(
        &mut f4,
        "b",
        RepairMessage::RepairFetch {
            cid: fetch_cid4,
            session: session4.clone(),
            group: 0,
        },
    );
    let read_req4 = named(&fetch_out4, "apply", "repair_db2_read").remove(0);
    let read_cid4 = rpc::field(&read_req4, "cid").unwrap().as_u64().unwrap();
    let out4 = f4.input(Input::Repair(RepairInput::RepairDb2ReadResult {
        frame: repair_err_frame(read_cid4, &session4, &corrupt),
    }));
    assert_eq!(named(&out4, "b", "err").len(), 1);
    assert_eq!(fence_code(&out4), Some(Code::RepairOutside));
    for proc in &f4.procs {
        assert!(!proc.is_stopped());
        assert_eq!(
            storage::read_meta(proc.store.db().unwrap())
                .unwrap()
                .repair_state,
            storage::REPAIR_OUTSIDE
        );
        assert!(!storage::corrupt_hint_path(proc.store.paths.proc(proc.role)).exists());
    }
}
