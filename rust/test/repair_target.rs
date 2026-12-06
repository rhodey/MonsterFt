use super::*;

fn target(timeout: u64) -> (RepairTarget, mpsc::UnboundedReceiver<Outgoing>) {
    let (send, receive) = mpsc::unbounded_channel();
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
        "heartbeat-0000000000000000000000",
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
    let response = frame(&outgoing.to, "a", "ack", &outgoing.cid, fields).unwrap();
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
    let (target, mut outgoing) = target(65);
    let requests = target.request("b", "repair_status", vec![], true);
    let observations = async {
        let mut cids = Vec::new();
        while let Ok(Some(message)) =
            tokio::time::timeout(Duration::from_millis(80), outgoing.recv()).await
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
    let admission = target.admit(&None);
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
    );
    let first = installed.on_time().unwrap().unwrap();
    installed.deadline = Some(Instant::now());
    assert!(installed.on_time().unwrap().is_none());
    installed.deadline = Some(Instant::now());
    let second = installed.on_time().unwrap().unwrap();
    assert_ne!(first.cid, second.cid);
    assert!(!installed.receive(&frame("b", "a", "ack", &first.cid, vec![]).unwrap()));
    assert!(installed.receive(&frame("b", "a", "ack", &second.cid, vec![]).unwrap()));
    assert!(installed.on_time().unwrap().is_none());
    let mut installed = RepairInstalled::new(
        "a".into(),
        vec!["a".into(), "b".into(), "c".into()],
        session(),
        settings,
    );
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
