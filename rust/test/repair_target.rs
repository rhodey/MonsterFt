use super::*;

fn target(timeout: u64) -> (RepairTarget, mpsc::Receiver<Outgoing>) {
    let (send, receive) = mpsc::channel(64);
    let target = RepairTarget::new(
        "a".into(),
        vec!["a".into(), "b".into(), "c".into()],
        PreparedRepair {
            context: RepairContext {
                id: "a".into(),
                reason: failure(Code::RepairOutside, "repair required"),
            },
            settings: RepairSettings {
                database_path: "/unused-repair-test".into(),
                repair_pages: 8,
                repair_timeout: timeout,
                rpc_timeout: 10,
                retryms: 2,
                rpc_max: 1024,
                rpc_max_bytes: 32 * 1024 * 1024,
            },
            deadline: Instant::now() + Duration::from_millis(timeout),
        },
        send,
    )
    .unwrap();
    (target, receive)
}
fn session() -> RepairSession {
    RepairSession {
        target: "a".into(),
        attempt: "attempt-0000000000000000000000000".into(),
        leader: "b".into(),
        term: 4,
        seq: Some(10),
        hash: Some([9; 16]),
    }
}
fn term(target: &RepairTarget, term: i64) {
    let frame = frame(
        "c",
        "a",
        "append",
        1,
        vec![
            ("term", term.into()),
            ("termP", 4.into()),
            ("seqP", 10.into()),
            ("commitSeq", 10.into()),
            ("replCancelled", false.into()),
        ],
    )
    .unwrap();
    target.receive(&frame).unwrap();
}
fn ack(target: &RepairTarget, outgoing: &Outgoing, fields: Vec<(&str, Value)>) {
    let response = frame(&outgoing.to, "a", "ack", outgoing.cid, fields).unwrap();
    target.receive(&response).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn one_rpc_timeout_leaves_the_total_repair_deadline_active() {
    let (target, mut outgoing) = target(1000);
    let deadline = target.deadline();
    let error = target
        .request("b", "repair_discover", vec![], false)
        .await
        .unwrap_err();
    assert_eq!(error.code, Some(Code::RpcTimeout));
    assert!(outgoing.try_recv().is_ok());
    assert!(outgoing.try_recv().is_err());
    assert!(target.0.borrow().requests.is_empty());
    assert_eq!(target.deadline(), deadline);
    assert!(target.check().is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn retries_keep_one_deadline_and_retire_pending_requests() {
    let (target, mut outgoing) = target(150);
    let requests = target.request("b", "repair_status", vec![], true);
    let observations = async {
        let mut cids = Vec::new();
        while let Ok(Some(message)) =
            tokio::time::timeout(Duration::from_millis(200), outgoing.recv()).await
        {
            cids.push(message.cid);
        }
        cids
    };
    let (result, cids) = tokio::join!(requests, observations);
    assert_eq!(result.unwrap_err().code, Some(Code::RepairTimeout));
    assert!(cids.len() > 1);
    let unique: std::collections::BTreeSet<_> = cids.iter().collect();
    assert_eq!(unique.len(), cids.len());
    assert!(target.0.borrow().requests.is_empty());
    assert!(!target.0.borrow().active);
}

#[tokio::test(flavor = "current_thread")]
async fn delayed_admission_cannot_override_a_newer_observed_term() {
    let (target, mut outgoing) = target(500);
    let admission = target.admit();
    let peer = async {
        for _ in 0..2 {
            let message = outgoing.recv().await.unwrap();
            ack(
                &target,
                &message,
                vec![("leader", "b".into()), ("term", 4.into())],
            );
        }
        let stale = outgoing.recv().await.unwrap();
        let request: Envelope<Value> = wire::decode_frame(&stale.frame).unwrap();
        let attempt = field(&request.message, "attempt").unwrap().clone();
        term(&target, 5);
        ack(
            &target,
            &stale,
            vec![
                ("accepted", true.into()),
                ("attempt", attempt.clone()),
                ("leader", "b".into()),
                ("term", 4.into()),
            ],
        );
        // The stale acknowledgement causes discovery again, rather than status or writes.
        for _ in 0..2 {
            let message = outgoing.recv().await.unwrap();
            let request: Envelope<Value> = wire::decode_frame(&message.frame).unwrap();
            assert_eq!(local::kind(&request.message).unwrap(), "repair_discover");
            ack(
                &target,
                &message,
                vec![("leader", "b".into()), ("term", 5.into())],
            );
        }
        let current = outgoing.recv().await.unwrap();
        ack(
            &target,
            &current,
            vec![
                ("accepted", true.into()),
                ("attempt", attempt),
                ("leader", "b".into()),
                ("term", 5.into()),
            ],
        );
    };
    let (result, ()) = tokio::join!(admission, peer);
    assert_eq!(result.unwrap().term, 5);
    term(&target, 6);
    assert_eq!(target.check().unwrap_err().code, Some(Code::TermDiff));
}

#[test]
fn cancellation_closes_the_handler_and_supplies_best_effort_release() {
    let (target, _) = target(500);
    target.0.borrow_mut().session = Some(session());
    let outgoing = target.cancel(failure(Code::NodeNotOpen, "closed")).unwrap();
    let message: Envelope<Value> = wire::decode_frame(&outgoing.frame).unwrap();
    assert_eq!(local::kind(&message.message).unwrap(), "repair_cancel");
    assert!(!target.0.borrow().active);
    assert!(target.check().is_err());
}

#[test]
fn installed_notification_retries_fresh_cids_and_stops_on_ack_or_new_term() {
    let (target, _) = target(500);
    let settings = target.0.borrow().prepared.settings.clone();
    let mut installed = RepairInstalled::new(
        "a".into(),
        vec!["a".into(), "b".into(), "c".into()],
        session(),
        settings.clone(),
    )
    .unwrap();
    let first = installed.on_time().unwrap().unwrap();
    installed.deadline = Some(Instant::now());
    assert!(installed.on_time().unwrap().is_none());
    installed.deadline = Some(Instant::now());
    let second = installed.on_time().unwrap().unwrap();
    assert_ne!(first.cid, second.cid);
    assert!(!installed.receive(&frame("b", "a", "ack", first.cid, vec![]).unwrap()));
    assert!(installed.receive(&frame("b", "a", "ack", second.cid, vec![]).unwrap()));
    assert!(installed.on_time().unwrap().is_none());
    let mut installed = RepairInstalled::new(
        "a".into(),
        vec!["a".into(), "b".into(), "c".into()],
        session(),
        settings,
    )
    .unwrap();
    installed.change(&Status {
        state: crate::protocol::State::Follower,
        leader: None,
        term: 5,
        seq: 10,
        commit_seq: 10,
        commit_term: 4,
        followers: vec![],
    });
    assert!(installed.on_time().unwrap().is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_err_reply_delivers_rpc_illegal_instead_of_node_not_open() {
    let (target, mut outgoing) = target(500);
    let req = target.request("b", "repair_status", vec![], false);
    let peer = async {
        let message = outgoing.recv().await.unwrap();
        let bad_err = frame(
            &message.to,
            "a",
            "err",
            message.cid,
            vec![("term", 4.into()), ("message", 123.into())],
        )
        .unwrap();
        target.receive(&bad_err).unwrap();
    };
    let (result, ()) = tokio::join!(req, peer);
    assert_eq!(result.unwrap_err().code, Some(Code::RpcIllegal));
}

#[tokio::test(flavor = "current_thread")]
async fn status_rejects_zero_page_count_negative_receipt_and_bad_groups() {
    use super::super::pages::ImageInfo;
    for case in 0..3 {
        let (target, mut outgoing) = target(500);
        let attempt = target.0.borrow().attempt.clone();
        let admission = RepairSession {
            target: "a".into(),
            attempt: attempt.clone(),
            leader: "b".into(),
            term: 4,
            seq: None,
            hash: None,
        };
        let poll = target.status(&admission);
        let peer = async {
            let msg = outgoing.recv().await.unwrap();
            let mut status = RepairStatus {
                session: RepairSession {
                    seq: Some(10),
                    hash: Some([9; 16]),
                    ..admission.clone()
                },
                boundary: RepairBoundary {
                    term: 1,
                    seq: 10,
                    hash: [9; 16],
                    receipt: storage::Receipt {
                        seq: 9,
                        entry_hash: Some([1; 16]),
                        local_digest: Some([2; 16]),
                    },
                    scrub_meta: None,
                },
                db2: Db2Info {
                    info: ImageInfo {
                        page_size: 4096,
                        page_count: 8,
                        auto_vacuum: 0,
                    },
                    repair_pages: 8,
                    hashes: vec![[3; 16]],
                },
            };
            match case {
                0 => {
                    status.db2.info.page_count = 0;
                    status.db2.hashes.clear();
                }
                1 => status.boundary.receipt = storage::Receipt::empty(),
                _ => status.db2.hashes.push([4; 16]),
            }
            let Value::Map(entries) = value(&status).unwrap() else {
                unreachable!()
            };
            let fields: Vec<_> = entries
                .into_iter()
                .map(|(k, v)| (k.as_str().unwrap().to_owned(), v))
                .collect();
            let mut message = vec![
                ("from".into(), "b".into()),
                ("type".into(), "ack".into()),
                ("cid".into(), msg.cid.into()),
            ];
            for (k, v) in fields {
                message.push((k.into(), v));
            }
            let raw = wire::encode_frame(&Envelope {
                to: "a".into(),
                message: Value::Map(message),
            })
            .unwrap();
            target.receive(&raw).unwrap();
        };
        let (result, ()) = tokio::join!(poll, peer);
        assert_eq!(result.unwrap_err().code, Some(Code::RpcIllegal));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn admit_ignores_negative_discovery_terms_and_deduplicates_leaders() {
    let (target, mut outgoing) = target(500);
    let admission = target.admit();
    let peer = async {
        // Round 1: b reports negative term for c; c reports valid term 4 for b.
        for _ in 0..2 {
            let msg = outgoing.recv().await.unwrap();
            let fields = if msg.to == "b" {
                vec![("leader", "c".into()), ("term", (-1).into())]
            } else {
                vec![("leader", "b".into()), ("term", 4.into())]
            };
            ack(&target, &msg, fields);
        }
        // Only b should receive a repair_request (c with term -1 must be skipped).
        let req = outgoing.recv().await.unwrap();
        assert_eq!(req.to, "b");
        let parsed: Envelope<Value> = wire::decode_frame(&req.frame).unwrap();
        let attempt = field(&parsed.message, "attempt").unwrap().clone();
        ack(
            &target,
            &req,
            vec![
                ("accepted", true.into()),
                ("attempt", attempt),
                ("leader", "b".into()),
                ("term", 4.into()),
            ],
        );
    };
    let (result, ()) = tokio::join!(admission, peer);
    assert_eq!(result.unwrap().leader, "b");
}

#[tokio::test(flavor = "current_thread")]
async fn read_db2_rejects_packed_group_digest_mismatch() {
    let (target, mut outgoing) = target(500);
    let session = session();
    let read = target.read_db2(&session, 0, 1, 1, 4096, [0xaa; 16]);
    let peer = async {
        let req = outgoing.recv().await.unwrap();
        ack(
            &target,
            &req,
            vec![
                ("session", rmpv::ext::to_value(&session).unwrap()),
                ("start", 1.into()),
                ("count", 1.into()),
                ("kinds", Value::Binary(vec![0])),
                ("pages", Value::Binary(vec![7; 4096])),
            ],
        );
    };
    let (result, ()) = tokio::join!(read, peer);
    let err = result.err().expect("digest mismatch must fail");
    assert_eq!(err.code, Some(Code::RpcIllegal));
    assert!(err.message.contains("digest mismatch"), "{err}");
}
