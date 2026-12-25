use bytes::Bytes;
use futures_util::FutureExt;
use monsterft::{
    Value,
    error::{Code, Error},
    gate::{EventKind, Gate, GateEvent, GateOptions, GateRunner},
    local::{Input, LocalReply, OrderedInput, PROCS},
    protocol::Envelope,
    rpc::{ClientReply, GateNotice, Output, OutputMessage},
    storage::{Capture, ProcRole},
    wire,
};
use std::{cell::RefCell, rc::Rc, sync::RwLock, time::Duration};
use tokio::{sync::mpsc, task::LocalSet};

static INBOX_ENV_LOCK: RwLock<()> = RwLock::new(());

struct InboxEnvGuard(Option<String>);
impl InboxEnvGuard {
    fn set(value: &str) -> Self {
        let previous = std::env::var("FT_MAX_INBOX").ok();
        // SAFETY: callers hold INBOX_ENV_LOCK exclusively while mutating FT_MAX_INBOX across Gate::new.
        unsafe { std::env::set_var("FT_MAX_INBOX", value) };
        Self(previous)
    }
}
impl Drop for InboxEnvGuard {
    fn drop(&mut self) {
        // SAFETY: callers hold INBOX_ENV_LOCK exclusively until after this guard drops.
        unsafe {
            match &self.0 {
                Some(value) => std::env::set_var("FT_MAX_INBOX", value),
                None => std::env::remove_var("FT_MAX_INBOX"),
            }
        }
    }
}

type Frame = (String, Bytes);
struct Harness {
    gate: Gate,
    runner: Option<GateRunner>,
    local: mpsc::UnboundedReceiver<Frame>,
    remote: mpsc::UnboundedReceiver<Frame>,
    errors: mpsc::UnboundedReceiver<Error>,
    append_timeout: u64,
}
impl Harness {
    fn new() -> Self {
        Self::with_options(GateOptions {
            tick_interval: Duration::from_secs(3600),
            ..Default::default()
        })
    }
    fn with_options(options: GateOptions) -> Self {
        let _guard = INBOX_ENV_LOCK.read().unwrap();
        Self::new_inner(options)
    }
    fn with_max_inbox(options: GateOptions, max_inbox: usize) -> Self {
        let _lock = INBOX_ENV_LOCK.write().unwrap();
        let value = max_inbox.to_string();
        let _env = InboxEnvGuard::set(&value);
        Self::new_inner(options)
    }
    fn new_inner(options: GateOptions) -> Self {
        let (local_tx, local) = mpsc::unbounded_channel();
        let (remote_tx, remote) = mpsc::unbounded_channel();
        let (error_tx, errors) = mpsc::unbounded_channel();
        let (gate, runner) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(move |to, frame| {
                remote_tx.send((to.into(), frame)).unwrap();
                Ok(())
            }),
            Box::new(move |to, frame| {
                local_tx.send((to.into(), frame)).unwrap();
                Ok(())
            }),
            options,
        )
        .unwrap();
        gate.on_error(move |error| {
            error_tx.send(error.clone()).unwrap();
        });
        Self {
            gate,
            runner: Some(runner),
            local,
            remote,
            errors,
            append_timeout: 1500,
        }
    }
    fn start(&mut self) -> tokio::task::JoinHandle<()> {
        tokio::task::spawn_local(self.runner.take().unwrap().run())
    }
    async fn open(&mut self) {
        let opening = self.gate.open();
        for (to, input) in self.start_requests().await {
            self.complete(&to, &input, vec![]);
        }
        opening.await.unwrap();
    }
    async fn start_requests(&mut self) -> Vec<(String, OrderedInput)> {
        let mut starts = Vec::new();
        while starts.len() < 3 {
            let (to, frame) = self.local.recv().await.unwrap();
            let value: Value = wire::decode_frame(&frame).unwrap();
            let fields = value.as_map().unwrap();
            let field = |name: &str| {
                fields
                    .iter()
                    .find(|(key, _)| key.as_str() == Some(name))
                    .map(|(_, value)| value)
                    .unwrap()
            };
            let kind = field("type").as_str().unwrap();
            let cid = field("cid").as_u64().unwrap();
            if kind == "start" {
                starts.push((to, wire::decode_frame::<OrderedInput>(&frame).unwrap()));
                continue;
            }
            let mut reply = startup_reply(kind, cid);
            if kind == "hello"
                && let LocalReply::Ack { append_timeout, .. } = &mut reply
            {
                *append_timeout = Some(self.append_timeout);
            }
            self.gate
                .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                .unwrap();
        }
        starts
    }
    fn complete(&self, to: &str, input: &OrderedInput, outputs: Vec<Bytes>) {
        let reply = LocalReply::Ack {
            cid: input.cid,
            tick_count: Some(input.tick_count),
            outputs: Some(outputs),
            selection: None,
            state: None,
            receipt: None,
            outcomes: None,
            patchset_hash: None,
            page_count: None,
            append_timeout: None,
            repair: None,
        };
        self.gate
            .on_receive(wire::encode_frame(&reply).unwrap(), Some(to))
            .unwrap();
    }
    async fn next_input(&mut self) -> Vec<(String, OrderedInput)> {
        let mut result = Vec::new();
        for _ in 0..3 {
            let (to, frame) = self.local.recv().await.unwrap();
            result.push((to, wire::decode_frame(&frame).unwrap()));
        }
        result
    }
    fn trigger(&self) {
        self.gate
            .on_receive(wire::encode_frame(&remote_value()).unwrap(), None)
            .unwrap();
    }
    async fn close(&mut self) {
        let closing = self.gate.close();
        for _ in 0..4 {
            let (to, frame) = self.local.recv().await.unwrap();
            let request: monsterft::local::StartupRequest = wire::decode_frame(&frame).unwrap();
            assert!(matches!(
                request,
                monsterft::local::StartupRequest::Close { .. }
            ));
            self.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::ack(request.cid())).unwrap(),
                    Some(&to),
                )
                .unwrap();
        }
        closing.await.unwrap();
    }
    async fn reconcile_requests(&mut self) -> Vec<(String, u64)> {
        let mut requests = Vec::new();
        while requests.len() < 3 {
            let (to, frame) = self.local.recv().await.unwrap();
            let request: monsterft::local::StartupRequest = wire::decode_frame(&frame).unwrap();
            if matches!(request, monsterft::local::StartupRequest::Reconcile { .. }) {
                requests.push((to, request.cid()));
                continue;
            }
            let kind = if matches!(request, monsterft::local::StartupRequest::Hello { .. }) {
                "hello"
            } else if matches!(request, monsterft::local::StartupRequest::Capture { .. }) {
                "capture"
            } else {
                "ack"
            };
            self.gate
                .on_receive(
                    wire::encode_frame(&startup_reply(kind, request.cid())).unwrap(),
                    Some(&to),
                )
                .unwrap();
        }
        requests
    }
}
fn startup_reply(kind: &str, cid: u64) -> LocalReply {
    let mut reply = LocalReply::ack(cid);
    if let LocalReply::Ack {
        selection,
        state,
        page_count,
        append_timeout,
        ..
    } = &mut reply
    {
        if kind == "hello" {
            *append_timeout = Some(1500);
        }
        if kind == "capture" {
            *selection = Some(Capture {
                state: [1; 16],
                receipt: [2; 16],
                donor: ProcRole::A,
            });
        } else if kind == "reconcile" {
            *state = Some([3; 16]);
        } else if kind == "ready" {
            *page_count = Some(4);
        }
    }
    reply
}

#[tokio::test(flavor = "current_thread")]
async fn capture_readers_wait_for_each_previous_proc_to_finish() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            let opening = h.gate.open();
            let mut captured = 0;
            loop {
                let (to, frame) = h.local.recv().await.unwrap();
                let request: monsterft::local::StartupRequest = wire::decode_frame(&frame).unwrap();
                let kind = match &request {
                    monsterft::local::StartupRequest::Hello { .. } => "hello",
                    monsterft::local::StartupRequest::Capture { .. } => {
                        assert_eq!(to, PROCS[captured]);
                        tokio::task::yield_now().await;
                        assert!(
                            h.local.try_recv().is_err(),
                            "later readers and adoption wait for this capture"
                        );
                        captured += 1;
                        "capture"
                    }
                    _ => "ack",
                };
                h.gate
                    .on_receive(
                        wire::encode_frame(&startup_reply(kind, request.cid())).unwrap(),
                        Some(&to),
                    )
                    .unwrap();
                if captured == PROCS.len() {
                    break;
                }
            }
            for (to, input) in h.start_requests().await {
                h.complete(&to, &input, vec![]);
            }
            opening.await.unwrap();
            assert!(h.errors.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn reconciled_page_disagreement_blocks_apply_ready_and_protocol_start() {
    LocalSet::new()
        .run_until(async {
            for outlier in PROCS {
                let mut h = Harness::new();
                let driver = h.start();
                let opening = h.gate.open();
                let requests = h.reconcile_requests().await;
                for (index, (to, cid)) in requests.iter().enumerate() {
                    let mut reply = startup_reply("reconcile", *cid);
                    if to == outlier
                        && let LocalReply::Ack { state, .. } = &mut reply
                    {
                        *state = Some([4; 16]);
                    }
                    h.gate
                        .on_receive(wire::encode_frame(&reply).unwrap(), Some(to))
                        .unwrap();
                    if index < 2 {
                        tokio::task::yield_now().await;
                        assert!(!h.gate.is_stopped());
                        assert!(h.local.try_recv().is_err());
                    }
                }
                assert_eq!(opening.await.unwrap_err().code, Some(Code::LocalDisagree));
                assert_eq!(
                    h.errors.recv().await.unwrap().message,
                    "reconciled DB1 pages disagree"
                );
                assert!(h.local.try_recv().is_err(), "no Apply ready or Proc start");
                assert!(h.remote.try_recv().is_err());
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn reconcile_completion_requires_a_binary_sixteen_byte_state() {
    LocalSet::new()
        .run_until(async {
            for bad in [
                None,
                Some(Value::Nil),
                Some(Value::Array(vec![3.into(); 16])),
                Some(Value::Binary(vec![3; 15])),
                Some(Value::Binary(vec![3; 17])),
                Some("sixteen-letters!!".into()),
            ] {
                let mut h = Harness::new();
                let driver = h.start();
                let opening = h.gate.open();
                let requests = h.reconcile_requests().await;
                let (to, cid) = &requests[0];
                let expected = if bad.as_ref().is_none_or(Value::is_nil) {
                    Code::RpcIllegal
                } else {
                    Code::FrameCorrupt
                };
                let mut reply = vec![("type".into(), "ack".into()), ("cid".into(), (*cid).into())];
                if let Some(bad) = bad {
                    reply.push(("state".into(), bad));
                }
                h.gate
                    .on_receive(wire::encode_frame(&Value::Map(reply)).unwrap(), Some(to))
                    .unwrap();
                assert_eq!(opening.await.unwrap_err().code, Some(expected));
                assert!(h.local.try_recv().is_err());
                assert!(h.remote.try_recv().is_err());
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn retained_donor_adoption_reaches_the_barrier_before_a_changed_owner_is_rejected() {
    use monsterft::{
        apply::{Apply, apply_sync},
        local::StartupRequest,
        proc::{Options, Proc},
        storage::{self, ProtocolStore},
    };
    LocalSet::new().run_until(async {
        for outlier in ProcRole::ALL {
            let directory = tempfile::tempdir().unwrap();
            let base = directory.path().join("db");
            let mut stores: Vec<_> = ProcRole::ALL.into_iter().map(|role| {
                let mut store = ProtocolStore::new(role, &base, 1024).unwrap();
                store.open(&[1; 16]).unwrap();
                store
            }).collect();
            storage::open_apply_database(&base, &[1; 16]).unwrap().close().unwrap();
            for store in &mut stores {
                if store.role != outlier {
                    store.log.election(5, Some("b".into())).unwrap();
                }
                store.close().unwrap();
            }
            let mut h = Harness::new();
            let mut procs: Vec<_> = ProcRole::ALL.into_iter().map(|role| {
                let gate = h.gate.clone();
                Proc::new(
                    role, "a", vec!["a".into(), "b".into(), "c".into()],
                    Box::new(move |to, frame| {
                        assert_eq!(to, "gate");
                        gate.on_receive(frame, Some(role.as_str()))
                    }),
                    &base, Options::default(),
                ).unwrap()
            }).collect();
            let calls = Rc::new(RefCell::new(0));
            let observed = calls.clone();
            let mut apply = Apply::new("a", &base, apply_sync(move |_, _, _| {
                *observed.borrow_mut() += 1;
                Ok(Value::Nil)
            })).unwrap();
            let driver = h.start();
            let mut opening = Box::pin(h.gate.open());
            let changed = ProcRole::ALL.into_iter().find(|role| *role != outlier).unwrap();
            let mut phases = Vec::new();
            let error = loop {
                tokio::select! {
                    result = &mut opening => break result.unwrap_err(),
                    request = h.local.recv() => {
                        let (to, frame) = request.unwrap();
                        let request: StartupRequest = wire::decode_frame(&frame).unwrap();
                        phases.push(request.clone());
                        if to == "apply" {
                            match request {
                                StartupRequest::Hello { seed, .. } => apply.hello(seed).unwrap(),
                                StartupRequest::Open { .. } => apply.open().unwrap(),
                                _ => panic!("Apply must not become ready after disagreement"),
                            }
                            h.gate.on_receive(wire::encode_frame(&LocalReply::ack(request.cid())).unwrap(), Some(&to)).unwrap();
                        } else {
                            let owner = procs.iter_mut().find(|proc| proc.role.as_str() == to).unwrap();
                            if owner.role == changed && matches!(request, StartupRequest::Adopt { .. }) {
                                owner.store.log.election(6, Some("c".into())).unwrap();
                            }
                            owner.on_receive(frame, "gate");
                            assert!(!owner.is_stopped(), "{:?}", owner.fatal_error());
                        }
                    }
                }
            };
            assert_eq!(error.code, Some(Code::LocalDisagree));
            assert!(phases.iter().any(|request| matches!(request, StartupRequest::Reconcile { .. })));
            assert!(!phases.iter().any(|request| matches!(request, StartupRequest::Ready { .. })));
            assert!(h.local.try_recv().is_err());
            assert!(h.remote.try_recv().is_err());
            assert_eq!(*calls.borrow(), 0);
            let expected = procs[outlier.index()].store.page_digest().unwrap();
            for proc in &mut procs {
                let state = storage::read_state(proc.store.db().unwrap()).unwrap();
                assert_eq!(state.election.term, if proc.role == changed { 6 } else { 5 });
                assert_eq!(proc.store.page_digest().unwrap() == expected, proc.role != changed);
                proc.close().unwrap();
            }
            apply.close().unwrap();
            h.close().await;
            driver.abort();

            // A new startup still has the original two matching images.
            let mut stores: Vec<_> = ProcRole::ALL.into_iter().map(|role| {
                let mut store = ProtocolStore::new(role, &base, 1024).unwrap();
                store.open(&[2; 16]).unwrap();
                store
            }).collect();
            let apply = storage::open_apply_database(&base, &[2; 16]).unwrap();
            for store in &mut stores { store.capture().unwrap(); }
            for store in &mut stores { store.adopt().unwrap(); }
            for store in &mut stores { store.reconcile().unwrap(); }
            let expected = stores[0].page_digest().unwrap();
            for store in &mut stores {
                assert_eq!(store.page_digest().unwrap(), expected);
                assert_eq!(storage::read_state(store.db().unwrap()).unwrap().election.term, 5);
                store.close().unwrap();
            }
            apply.close().unwrap();
        }
    }).await;
}
fn remote_value() -> Value {
    Value::Map(vec![
        ("to".into(), "b".into()),
        (
            "message".into(),
            Value::Map(vec![
                ("type".into(), "vote".into()),
                ("from".into(), "a".into()),
                ("term".into(), 1.into()),
                ("voteGranted".into(), true.into()),
            ]),
        ),
    ])
}
fn outputs(payloads: &[Bytes], role: &str) -> Vec<Bytes> {
    payloads
        .iter()
        .map(|payload| match role {
            "procA" => payload.clone(),
            "procB" => Bytes::copy_from_slice(&wire::checksum(payload)[..8]),
            "procC" => Bytes::copy_from_slice(&wire::checksum(payload)[8..]),
            _ => panic!("unknown role"),
        })
        .collect()
}

fn fence(code: Code) -> Bytes {
    wire::encode_payload(&Output {
        to: "gate".into(),
        message: OutputMessage::Notice(GateNotice::Fence { code }),
    })
    .unwrap()
    .into()
}

#[tokio::test(flavor = "current_thread")]
async fn repair_shutdown_waits_for_three_completions_and_preserves_outputs() {
    LocalSet::new()
        .run_until(async {
            for code in [
                Code::RepairNoQuorum,
                Code::RepairOutside,
                Code::RepairNoRepl,
            ] {
                for reverse in [false, true] {
                    let mut h = Harness::new();
                    let observed = Rc::new(RefCell::new(Vec::new()));
                    let errors = observed.clone();
                    let gate = h.gate.clone();
                    h.gate.on_error(move |_| {
                        assert!(gate.is_stopped());
                        errors.borrow_mut().push("shutdown");
                    });
                    let driver = h.start();
                    h.open().await;
                    let events = observed.clone();
                    h.gate
                        .on(EventKind::Commit, move |_| {
                            events.borrow_mut().push("commit")
                        })
                        .unwrap();
                    let work = h.gate.append(Bytes::from_static(b"one"));
                    let queued = h.gate.append(Bytes::from_static(b"two"));
                    let mut requests = h.next_input().await;
                    let Input::Append { client_id, .. } = &requests[0].1.input else {
                        panic!("expected append");
                    };
                    let expected = Error::new(code, "original command repair error");
                    let payloads = vec![
                        wire::encode_payload(&remote_value()).unwrap().into(),
                        shutdown_event_payload(EventKind::Commit),
                        wire::encode_payload(&Output {
                            to: "gate".into(),
                            message: OutputMessage::Client(ClientReply::Err {
                                client_id: *client_id,
                                error: expected.clone(),
                            }),
                        })
                        .unwrap()
                        .into(),
                        fence(code),
                    ];
                    if reverse {
                        requests.reverse();
                    }
                    let (to, input) = &requests[0];
                    let mut stale = input.clone();
                    stale.cid = 999_999;
                    h.complete(to, &stale, outputs(&payloads, to));
                    for (to, input) in &requests[..2] {
                        h.complete(to, input, outputs(&payloads, to));
                        h.complete(to, input, outputs(&payloads, to));
                        tokio::task::yield_now().await;
                        assert!(h.gate.is_open());
                        assert!(h.remote.try_recv().is_err());
                        assert!(h.errors.try_recv().is_err());
                        assert!(observed.borrow().is_empty());
                    }
                    let (to, input) = &requests[2];
                    h.complete(to, input, outputs(&payloads, to));
                    assert_eq!(work.await.unwrap_err(), expected);
                    assert_eq!(queued.await.unwrap_err().code, Some(code));
                    assert_eq!(h.errors.recv().await.unwrap().code, Some(code));
                    assert!(h.errors.try_recv().is_err());
                    assert_eq!(*observed.borrow(), vec!["commit", "shutdown"]);
                    let (to, frame) = h.remote.try_recv().unwrap();
                    assert_eq!(to, "b");
                    assert_eq!(&frame[16..], payloads[0].as_ref());
                    assert!(h.remote.try_recv().is_err());
                    assert!(
                        h.local.try_recv().is_err(),
                        "no next input or automatic close"
                    );
                    h.close().await;
                    driver.abort();
                }
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn repair_fence_rejects_startup_after_three_completions() {
    LocalSet::new()
        .run_until(async {
            for code in [
                Code::RepairNoQuorum,
                Code::RepairOutside,
                Code::RepairNoRepl,
            ] {
                let mut h = Harness::new();
                let driver = h.start();
                let opening = h.gate.open();
                for (to, input) in h.start_requests().await {
                    h.complete(&to, &input, outputs(&[fence(code)], &to));
                }
                assert_eq!(opening.await.unwrap_err().code, Some(code));
                assert_eq!(h.errors.recv().await.unwrap().code, Some(code));
                assert!(h.gate.is_stopped());
                assert!(!h.gate.is_open());
                assert!(h.local.try_recv().is_err());
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn repair_code_agreement_precedes_release_and_validation_occurs_when_routing() {
    LocalSet::new()
        .run_until(async {
            for disagreement in [false, true] {
                let mut h = Harness::new();
                let driver = h.start();
                h.open().await;
                h.trigger();
                for (to, input) in h.next_input().await {
                    let code = if !disagreement {
                        Code::SqliteError
                    } else if to == "procB" {
                        Code::RepairOutside
                    } else {
                        Code::RepairNoQuorum
                    };
                    let payloads = vec![
                        wire::encode_payload(&remote_value()).unwrap().into(),
                        fence(code),
                    ];
                    h.complete(&to, &input, outputs(&payloads, &to));
                }
                let expected = if disagreement {
                    Code::LocalDisagree
                } else {
                    Code::RpcIllegal
                };
                assert_eq!(h.errors.recv().await.unwrap().code, Some(expected));
                assert_eq!(h.remote.try_recv().is_err(), disagreement);
                assert!(h.gate.is_stopped());
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn incomplete_repair_agreement_uses_normal_input_timeout() {
    LocalSet::new()
        .run_until(async {
            for count in [1, 2] {
                let mut h = Harness::with_options(GateOptions {
                    local_timeout: Duration::from_millis(30),
                    tick_interval: Duration::from_secs(3600),
                    ..Default::default()
                });
                let driver = h.start();
                h.open().await;
                h.trigger();
                let requests = h.next_input().await;
                for (to, input) in &requests[..count] {
                    h.complete(to, input, outputs(&[fence(Code::RepairNoQuorum)], to));
                }
                assert_eq!(
                    h.errors.recv().await.unwrap().code,
                    Some(Code::LocalTimeout)
                );
                assert!(h.gate.is_stopped());
                assert!(h.local.try_recv().is_err());
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn remote_fence_frame_is_passed_to_procs_without_stopping_gate() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let payload = fence(Code::RepairNoQuorum);
            h.gate
                .on_receive(
                    wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap(),
                    None,
                )
                .unwrap();
            for (to, input) in h.next_input().await {
                assert!(matches!(input.input, Input::ClusterMessage { .. }));
                h.complete(&to, &input, vec![]);
            }
            tokio::task::yield_now().await;
            assert!(h.gate.is_open());
            assert!(h.errors.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn full_output_list_agreement_precedes_any_release() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            let payload = Bytes::from(wire::encode_payload(&remote_value()).unwrap());
            let payloads = vec![payload.clone(), payload];
            for (to, input) in requests {
                let mut reported = outputs(&payloads, &to);
                if to == "procC" {
                    let mut corrupted = reported[1].to_vec();
                    corrupted[0] ^= 1;
                    reported[1] = corrupted.into();
                }
                h.complete(&to, &input, reported);
            }
            assert_eq!(
                h.errors.recv().await.unwrap().code,
                Some(Code::LocalDisagree)
            );
            assert!(h.remote.try_recv().is_err());
            assert!(h.local.try_recv().is_err());
            assert!(h.gate.is_stopped());
            // Fatal handling does not coordinate shutdown; explicit cleanup still does.
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn third_completion_gates_outputs_and_the_next_input() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            let payload = Bytes::from(wire::encode_payload(&remote_value()).unwrap());
            for (to, input) in &requests[..2] {
                h.complete(to, input, outputs(std::slice::from_ref(&payload), to));
            }
            h.trigger();
            tokio::task::yield_now().await;
            assert!(h.remote.try_recv().is_err());
            assert!(h.local.try_recv().is_err());
            let (to, input) = &requests[2];
            h.complete(to, input, outputs(std::slice::from_ref(&payload), to));
            let (to, frame) = h.remote.recv().await.unwrap();
            assert_eq!(to, "b");
            assert_eq!(&frame[16..], payload.as_ref());
            assert_eq!(&frame[..16], wire::checksum(&payload));
            let next = h.next_input().await;
            assert!(
                next.iter()
                    .all(|(_, next)| next.tick_count == input.tick_count + 1)
            );
            for (to, input) in next {
                h.complete(&to, &input, vec![]);
            }
            h.close().await;
            assert!(h.errors.try_recv().is_err());
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn stopped_gate_keeps_close_wait_until_explicit_successful_cleanup() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let wait = h.gate.await_event(EventKind::Close, |_| Ok(true));
            h.gate
                .on_receive(Bytes::from_static(b"bad local frame"), Some(PROCS[0]))
                .unwrap();
            assert_eq!(
                h.errors.recv().await.unwrap().code,
                Some(Code::FrameCorrupt)
            );
            assert!(h.local.try_recv().is_err());
            h.close().await;
            assert_eq!(wait.await.unwrap(), GateEvent::Close);
            assert_eq!(
                h.gate.open().await.unwrap_err().code,
                Some(Code::FrameCorrupt)
            );
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn late_close_wait_does_not_reinvoke_earlier_false_conditions() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            let calls = Rc::new(RefCell::new(0));
            let counter = calls.clone();
            let older = h.gate.await_event(EventKind::Close, move |_| {
                *counter.borrow_mut() += 1;
                Ok(false)
            });
            h.gate.close().await.unwrap();
            assert_eq!(*calls.borrow(), 1);
            assert_eq!(
                h.gate
                    .await_event(EventKind::Close, |_| Ok(true))
                    .await
                    .unwrap(),
                GateEvent::Close
            );
            assert_eq!(
                *calls.borrow(),
                1,
                "registration is not another close event"
            );
            drop(older);
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn panicking_local_transport_stops_gate_and_reports_local_failure() {
    LocalSet::new()
        .run_until(async {
            let (gate, runner) = {
                let _guard = INBOX_ENV_LOCK.read().unwrap();
                Gate::new(
                    "a",
                    vec!["a".into(), "b".into(), "c".into()],
                    Box::new(|_, _| Ok(())),
                    Box::new(|_, _| panic!("local transport panicked")),
                    GateOptions::default(),
                )
            }
            .unwrap();
            let errors = Rc::new(RefCell::new(Vec::new()));
            let capture = errors.clone();
            gate.on_error(move |error| capture.borrow_mut().push(error.clone()));
            let driver = tokio::task::spawn_local(runner.run());
            assert!(gate.open().await.is_err());
            assert!(
                gate.is_stopped(),
                "transport panic must not leave an apparently live owner"
            );
            assert_eq!(errors.borrow().len(), 1);
            assert!(
                errors.borrow()[0]
                    .message
                    .contains("local transport panicked")
            );
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn input_timeout_stops_gate_without_automatic_close() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::with_options(GateOptions {
                local_timeout: Duration::from_millis(30),
                tick_interval: Duration::from_secs(3600),
                ..Default::default()
            });
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            for (to, input) in &requests[..2] {
                h.complete(to, input, vec![]);
            }
            assert_eq!(
                h.errors.recv().await.unwrap().code,
                Some(Code::LocalTimeout)
            );
            assert!(h.local.try_recv().is_err());
            assert!(h.gate.is_stopped());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_close_failure_preserves_details_and_is_not_retried() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let wait = h.gate.await_event(EventKind::Close, |_| Ok(true));
            let closing = h.gate.close();
            let expected = Error::new(Code::FsError, "database owner close failed");
            for index in 0..4 {
                let (to, frame) = h.local.recv().await.unwrap();
                let request: monsterft::local::StartupRequest = wire::decode_frame(&frame).unwrap();
                let reply = if index == 0 {
                    LocalReply::Err {
                        cid: request.cid(),
                        tick_count: None,
                        error: expected.clone(),
                    }
                } else {
                    LocalReply::ack(request.cid())
                };
                h.gate
                    .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                    .unwrap();
            }
            assert_eq!(closing.await.unwrap_err(), expected);
            assert_eq!(wait.await.unwrap_err(), expected);
            assert_eq!(h.gate.close().await.unwrap_err(), expected);
            assert!(h.local.try_recv().is_err());
            assert!(
                h.errors.try_recv().is_err(),
                "owner diagnostic is not mirrored by Gate"
            );
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_drain_waiter_does_not_cancel_shutdown_or_skip_final_outputs() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let closed = h.gate.await_event(EventKind::Close, |_| Ok(true));
            drop(h.gate.drain_cmd());
            let requests = h.next_input().await;
            let monsterft::local::Input::Drain { client_id } = &requests[0].1.input else {
                panic!("expected drain")
            };
            let ack = Value::Map(vec![
                ("to".into(), "gate".into()),
                (
                    "message".into(),
                    Value::Map(vec![
                        ("type".into(), "ack".into()),
                        ("clientId".into(), (*client_id).into()),
                    ]),
                ),
            ]);
            let payloads = vec![
                Bytes::from(wire::encode_payload(&ack).unwrap()),
                Bytes::from(wire::encode_payload(&remote_value()).unwrap()),
            ];
            for (to, input) in requests {
                h.complete(&to, &input, outputs(&payloads, &to));
            }
            assert_eq!(h.remote.recv().await.unwrap().0, "b");
            for _ in 0..4 {
                let (to, frame) = h.local.recv().await.unwrap();
                let request: monsterft::local::StartupRequest = wire::decode_frame(&frame).unwrap();
                assert!(matches!(
                    request,
                    monsterft::local::StartupRequest::Close { .. }
                ));
                h.gate
                    .on_receive(
                        wire::encode_frame(&LocalReply::ack(request.cid())).unwrap(),
                        Some(&to),
                    )
                    .unwrap();
            }
            assert_eq!(closed.await.unwrap(), GateEvent::Close);
            h.gate.drain_cmd().await.unwrap();
            assert!(h.errors.try_recv().is_err());
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn leader_waits_observe_final_change_not_intermediate_commit_status() {
    use monsterft::protocol::{Envelope, Event, State, Status};
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let mut plain = h.gate.await_leader(false);
            let mut committed = h.gate.await_leader(true);
            let intermediate = Status {
                state: State::Leader,
                leader: Some("a".into()),
                term: 2,
                seq: 1,
                commit_seq: 1,
                commit_term: 2,
                followers: vec!["b".into()],
            };
            let final_state = Status {
                state: State::Follower,
                leader: None,
                term: 3,
                seq: 1,
                commit_seq: 1,
                commit_term: 2,
                followers: vec![],
            };
            let observed = Rc::new(RefCell::new(Vec::new()));
            let captured = observed.clone();
            let gate = h.gate.clone();
            h.gate
                .on(EventKind::Commit, move |_| {
                    captured.borrow_mut().push(gate.status())
                })
                .unwrap();
            let (notify, mut changes) = mpsc::unbounded_channel();
            h.gate
                .on(EventKind::Change, move |_| {
                    notify.send(()).unwrap();
                })
                .unwrap();
            let payloads = vec![
                Bytes::from(
                    wire::encode_payload(&Envelope {
                        to: "gate".into(),
                        message: Event::Commit {
                            status: intermediate.clone(),
                            seq: 1,
                        },
                    })
                    .unwrap(),
                ),
                Bytes::from(
                    wire::encode_payload(&Envelope {
                        to: "gate".into(),
                        message: Event::Change {
                            status: final_state.clone(),
                        },
                    })
                    .unwrap(),
                ),
            ];
            h.trigger();
            for (to, input) in h.next_input().await {
                h.complete(&to, &input, outputs(&payloads, &to));
            }
            changes.recv().await.unwrap();
            assert!((&mut plain).now_or_never().is_none());
            assert!((&mut committed).now_or_never().is_none());
            assert_eq!(h.gate.status(), final_state);
            assert_eq!(*observed.borrow(), vec![intermediate]);
            let final_state = Status {
                leader: Some("b".into()),
                commit_term: 3,
                ..final_state
            };
            let payloads = vec![Bytes::from(
                wire::encode_payload(&Envelope {
                    to: "gate".into(),
                    message: Event::Change {
                        status: final_state,
                    },
                })
                .unwrap(),
            )];
            h.trigger();
            for (to, input) in h.next_input().await {
                h.complete(&to, &input, outputs(&payloads, &to));
            }
            plain.await.unwrap();
            committed.await.unwrap();
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_owner_does_not_leave_a_live_public_handle() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let stopped = h.gate.wait_stopped();
            driver.abort();
            let _ = driver.await;
            assert_eq!(stopped.await.code, Some(Code::NodeNotOpen));
            assert!(h.gate.is_stopped());
            assert!(!h.gate.is_open());
            assert!(
                h.gate
                    .append(Bytes::from_static(b"not admitted"))
                    .await
                    .is_err()
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn warning_listener_failure_stops_gate_before_later_listeners() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let observed = Rc::new(RefCell::new(false));
            h.gate.on_warn(|_| panic!("warning listener failed"));
            let gate = h.gate.clone();
            let later = observed.clone();
            h.gate.on_warn(move |_| {
                *later.borrow_mut() = gate.is_stopped();
            });
            h.gate.on_error(|_| panic!("error listener failed"));
            let (notice, mut received) = mpsc::unbounded_channel();
            h.gate.on_error(move |_| {
                notice.send(()).unwrap();
            });
            let driver = h.start();
            h.open().await;
            h.gate
                .on_receive(Bytes::from_static(b"bad remote checksum"), None)
                .unwrap();
            received.recv().await.unwrap();
            assert!(h.gate.is_stopped());
            assert!(*observed.borrow());
            assert!(
                h.errors
                    .recv()
                    .await
                    .unwrap()
                    .message
                    .contains("warning listener failed")
            );
            assert!(h.local.try_recv().is_err());
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn event_listener_failure_stops_gate_before_later_listeners_or_outputs() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.gate
                .on(EventKind::Commit, |_| panic!("commit listener failed"))
                .unwrap();
            let gate = h.gate.clone();
            let (notice, mut received) = mpsc::unbounded_channel();
            h.gate
                .on(EventKind::Commit, move |_| {
                    notice.send(gate.is_stopped()).unwrap();
                })
                .unwrap();
            let status = monsterft::protocol::Status {
                state: monsterft::protocol::State::Follower,
                leader: Some("b".into()),
                term: 1,
                seq: 0,
                commit_seq: 0,
                commit_term: 1,
                followers: vec![],
            };
            let payloads = vec![
                Bytes::from(
                    wire::encode_payload(&monsterft::protocol::Envelope {
                        to: "gate".into(),
                        message: monsterft::protocol::Event::Commit { status, seq: 0 },
                    })
                    .unwrap(),
                ),
                Bytes::from(wire::encode_payload(&remote_value()).unwrap()),
            ];
            h.trigger();
            for (to, input) in h.next_input().await {
                h.complete(&to, &input, outputs(&payloads, &to));
            }
            assert!(received.recv().await.unwrap());
            assert!(h.gate.is_stopped());
            assert!(
                h.errors
                    .recv()
                    .await
                    .unwrap()
                    .message
                    .contains("commit listener failed")
            );
            assert!(h.remote.try_recv().is_err());
            assert!(h.local.try_recv().is_err());
            driver.abort();
        })
        .await;
}

fn shutdown_event_payload(kind: EventKind) -> Bytes {
    use monsterft::protocol::{Envelope, Event, State, Status};
    let status = Status {
        state: State::Follower,
        leader: Some("b".into()),
        term: 1,
        seq: 1,
        commit_seq: 1,
        commit_term: 1,
        followers: vec![],
    };
    let message = match kind {
        EventKind::Commit => Event::Commit { status, seq: 1 },
        EventKind::Cmd => Event::Cmd {
            status,
            cmd_seq: 1,
            cmd_count: 1,
        },
        EventKind::Change => Event::Change { status },
        _ => unreachable!(),
    };
    wire::encode_payload(&Envelope {
        to: "gate".into(),
        message,
    })
    .unwrap()
    .into()
}

#[tokio::test(flavor = "current_thread")]
async fn listener_shutdown_is_immediate_and_skips_later_outputs_and_inputs() {
    LocalSet::new()
        .run_until(async {
            for kind in [EventKind::Change, EventKind::Commit, EventKind::Cmd] {
                for close in [false, true] {
                    let mut h = Harness::new();
                    let driver = h.start();
                    h.open().await;
                    let gate = h.gate.clone();
                    h.gate
                        .on(kind, move |_| {
                            if close {
                                drop(gate.close());
                            } else {
                                gate.stop().unwrap();
                            }
                            assert!(gate.is_stopped());
                            assert!(!gate.is_open());
                        })
                        .unwrap();
                    let gate = h.gate.clone();
                    let (notice, mut received) = mpsc::unbounded_channel();
                    h.gate
                        .on(kind, move |_| {
                            notice.send(gate.is_stopped()).unwrap();
                        })
                        .unwrap();
                    let pending = h.gate.append_batch(vec![Bytes::from_static(b"command")]);
                    let inputs = h.next_input().await;
                    // Already queued work must not start after this input's listener stops Gate.
                    h.trigger();
                    let payloads = vec![
                        shutdown_event_payload(kind),
                        wire::encode_payload(&remote_value()).unwrap().into(),
                    ];
                    for (to, input) in inputs {
                        h.complete(&to, &input, outputs(&payloads, &to));
                    }
                    assert!(received.recv().await.unwrap());
                    assert_eq!(pending.await.unwrap_err().code, Some(Code::NodeNotOpen));
                    assert!(h.remote.try_recv().is_err());
                    assert!(h.errors.try_recv().is_err());
                    if !close {
                        assert!(h.local.try_recv().is_err());
                    }
                    // Accepted close survives dropping its result; explicit close after stop still works.
                    h.close().await;
                    assert!(h.local.try_recv().is_err());
                    driver.abort();
                }
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn condition_shutdown_rejects_itself_and_all_other_ordinary_waits() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let gate = h.gate.clone();
            let waiting = h.gate.await_event(EventKind::Cmd, move |_| {
                drop(gate.close());
                Ok(true)
            });
            let other = h.gate.await_event(EventKind::Change, |_| {
                panic!("cancelled predicate must not run")
            });
            let pending = h.gate.append_batch(vec![Bytes::from_static(b"command")]);
            let inputs = h.next_input().await;
            let payloads = vec![
                shutdown_event_payload(EventKind::Cmd),
                shutdown_event_payload(EventKind::Change),
            ];
            for (to, input) in inputs {
                h.complete(&to, &input, outputs(&payloads, &to));
            }
            assert_eq!(waiting.await.unwrap_err().code, Some(Code::NodeNotOpen));
            assert_eq!(other.await.unwrap_err().code, Some(Code::NodeNotOpen));
            assert_eq!(pending.await.unwrap_err().code, Some(Code::NodeNotOpen));
            assert!(h.errors.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn rejected_shutdown_admission_does_not_mark_gate_stopped() {
    {
        let _lock = INBOX_ENV_LOCK.write().unwrap();
        let _env = InboxEnvGuard::set("0");
        let err = match Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            Box::new(|_, _| Ok(())),
            GateOptions::default(),
        ) {
            Ok(_) => panic!("zero FT_MAX_INBOX must be rejected"),
            Err(error) => error,
        };
        assert_eq!(err.code, Some(Code::ArgumentIllegal));
    }
    let h = Harness::with_max_inbox(GateOptions::default(), 1);
    drop(h.gate.open());
    assert_eq!(
        h.gate.close().await.unwrap_err().code,
        Some(Code::SendError)
    );
    assert!(!h.gate.is_stopped());
    assert!(h.gate.stop().is_err());
    assert!(!h.gate.is_stopped());
}

#[tokio::test(flavor = "current_thread")]
async fn synchronous_listener_and_waiter_registration_sees_queued_incoming_events() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            for seq in 1..=32_i64 {
                let status = monsterft::protocol::Status {
                    state: monsterft::protocol::State::Follower,
                    leader: Some("b".into()),
                    term: 1,
                    seq,
                    commit_seq: seq,
                    commit_term: 1,
                    followers: vec![],
                };
                let payloads = vec![Bytes::from(
                    wire::encode_payload(&monsterft::protocol::Envelope {
                        to: "gate".into(),
                        message: monsterft::protocol::Event::Commit { status, seq },
                    })
                    .unwrap(),
                )];
                h.trigger();
                let inputs = h.next_input().await;
                for (to, input) in inputs {
                    h.complete(&to, &input, outputs(&payloads, &to));
                }
                let (tx, mut rx) = mpsc::unbounded_channel();
                h.gate
                    .on(EventKind::Commit, move |event| {
                        if let GateEvent::Commit(seen) = event
                            && *seen == seq
                        {
                            let _ = tx.send(*seen);
                        }
                    })
                    .unwrap();
                let wait = h.gate.await_event(EventKind::Commit, move |event| {
                    Ok(matches!(event, GateEvent::Commit(seen) if *seen == seq))
                });
                let observed = tokio::time::timeout(Duration::from_millis(500), wait)
                    .await
                    .expect("waiter should not miss already-queued incoming commit")
                    .unwrap();
                assert_eq!(observed, GateEvent::Commit(seq));
                let notified = tokio::time::timeout(Duration::from_millis(500), rx.recv())
                    .await
                    .expect("listener should not miss already-queued incoming commit")
                    .unwrap();
                assert_eq!(notified, seq);
            }
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn accepted_stop_is_immediate_and_preserves_existing_fatal_error() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.gate.stop().unwrap();
            assert!(h.gate.is_stopped());
            assert!(!h.gate.is_open());
            let error = h.gate.wait_stopped().await;
            assert_eq!(error.code, Some(Code::NodeNotOpen));
            h.gate.stop().unwrap();
            assert_eq!(h.gate.wait_stopped().await, error);
            h.close().await;
            driver.abort();

            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.gate
                .on_receive(Bytes::from_static(b"bad local frame"), Some("procA"))
                .unwrap();
            let error = h.errors.recv().await.unwrap();
            h.gate.stop().unwrap();
            assert_eq!(h.gate.wait_stopped().await, error);
            h.close().await;
            assert_eq!(h.gate.wait_stopped().await, error);
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn apply_ready_page_count_is_forwarded_to_all_ordered_starts() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            let opening = h.gate.open();
            let requests = h.start_requests().await;
            for (to, input) in requests {
                assert!(matches!(
                    input.input,
                    Input::Start { ref frame }
                        if monsterft::local::decode_start_frame(frame).unwrap() == 4
                ));
                h.complete(&to, &input, vec![]);
            }
            opening.await.unwrap();
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn apply_ready_rejects_missing_or_unsupported_page_counts_before_start() {
    LocalSet::new()
        .run_until(async {
            for page_count in [None, Some(0), Some(u32::MAX)] {
                let mut h = Harness::new();
                let driver = h.start();
                let opening = h.gate.open();
                loop {
                    let (to, frame) = h.local.recv().await.unwrap();
                    let value: Value = wire::decode_frame(&frame).unwrap();
                    let fields = value.as_map().unwrap();
                    let field = |name: &str| {
                        &fields
                            .iter()
                            .find(|(key, _)| key.as_str() == Some(name))
                            .unwrap()
                            .1
                    };
                    let kind = field("type").as_str().unwrap();
                    let mut reply = startup_reply(kind, field("cid").as_u64().unwrap());
                    if kind == "ready" {
                        assert_eq!(to, "apply");
                        if let LocalReply::Ack {
                            page_count: count, ..
                        } = &mut reply
                        {
                            *count = page_count;
                        }
                    }
                    h.gate
                        .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                        .unwrap();
                    if kind == "ready" {
                        break;
                    }
                }
                assert_eq!(opening.await.unwrap_err().code, Some(Code::RpcIllegal));
                assert!(
                    h.local.try_recv().is_err(),
                    "invalid count cannot reach Proc start"
                );
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn append_deadline_does_not_cancel_queued_work_or_return_buffer_ownership() {
    use monsterft::protocol::{CommandResult, Outcome};
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            h.append_timeout = 25;
            let driver = h.start();
            h.open().await;
            h.trigger();
            let held = h.next_input().await;
            let bytes = Bytes::from_static(b"still owned by Monster");
            let operation = h.gate.append_batch(vec![bytes]);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(operation.await.unwrap_err().code, Some(Code::AppendTimeout));
            assert!(h.gate.is_open());
            assert!(h.errors.try_recv().is_err());
            for (to, input) in held {
                h.complete(&to, &input, vec![]);
            }
            let requests = h.next_input().await;
            let Input::Append { client_id, items } = &requests[0].1.input else {
                panic!("expected queued append")
            };
            assert_eq!(items[0], Bytes::from_static(b"still owned by Monster"));
            let payload = wire::encode_payload(&Output {
                to: "gate".into(),
                message: OutputMessage::Client(ClientReply::Ack {
                    client_id: *client_id,
                    result: Some(CommandResult {
                        cmd_seq: 1,
                        results: vec![Outcome::Fulfilled(1.into())],
                    }),
                }),
            })
            .unwrap();
            for (to, input) in requests {
                h.complete(&to, &input, outputs(&[payload.clone().into()], &to));
            }
            tokio::task::yield_now().await;
            assert!(h.gate.is_open());
            assert!(h.errors.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn apply_watchdog_defaults_to_twice_append_timeout_and_allows_an_override() {
    use monsterft::{protocol::Execute, rpc::ApplyRequest};
    LocalSet::new()
        .run_until(async {
            for explicit in [None, Some(Duration::from_millis(600))] {
                let mut h = Harness::with_options(GateOptions {
                    tick_interval: Duration::from_secs(3600),
                    apply_timeout: explicit,
                    ..Default::default()
                });
                h.append_timeout = 200;
                let driver = h.start();
                h.open().await;
                h.trigger();
                let requests = h.next_input().await;
                let execute = Execute {
                    cid: 200,
                    term: 1,
                    seq: 1,
                    tick_count: requests[0].1.tick_count,
                    entry_hash: [1; 16],
                    items: Some(vec![Bytes::from_static(b"slow")]),
                    match_index: Some(vec![0; 3]),
                    scrub: None,
                    repair_complete: None,
                    defer_commit: None,
                };
                let payload: Bytes = wire::encode_payload(&Output {
                    to: "apply".into(),
                    message: OutputMessage::Apply(ApplyRequest::Execute { execute }),
                })
                .unwrap()
                .into();
                for (to, input) in requests {
                    h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
                }
                let (to, _) = h.local.recv().await.unwrap();
                assert_eq!(to, "apply");
                tokio::time::sleep(Duration::from_millis(250)).await;
                assert!(
                    h.gate.is_open(),
                    "Apply remains alive after the append budget"
                );
                if explicit.is_some() {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    assert!(
                        h.gate.is_open(),
                        "explicit watchdog exceeds inherited duration"
                    );
                }
                let error =
                    tokio::time::timeout(Duration::from_millis(1000), h.gate.wait_stopped())
                        .await
                        .unwrap();
                assert_eq!(error.code, Some(Code::ApplyTimeout));
                assert!(!h.gate.repair_needed());
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn repair_marker_blocks_database_open_and_before_repair_controls_the_next_attempt() {
    use monsterft::repair::{pages, types::RepairSettings};
    LocalSet::new()
        .run_until(async {
            for (enabled, allowed) in [(false, true), (true, false), (true, true)] {
                let directory = tempfile::tempdir().unwrap();
                let base = directory.path().join("db");
                pages::write_repair_marker(&base, &Value::Nil).unwrap();
                let calls = Rc::new(RefCell::new(Vec::new()));
                let observed = calls.clone();
                let mut h = Harness::with_options(GateOptions {
                    before_repair: Some(Rc::new(move |context| {
                        observed.borrow_mut().push(context);
                        Box::pin(async move { Ok(allowed) })
                    })),
                    ..Default::default()
                });
                let driver = h.start();
                let opening = h.gate.open();
                for _ in 0..4 {
                    let (to, frame) = h.local.recv().await.unwrap();
                    let request: monsterft::local::StartupRequest =
                        wire::decode_frame(&frame).unwrap();
                    let mut reply = startup_reply("hello", request.cid());
                    if PROCS.contains(&to.as_str())
                        && let LocalReply::Ack { repair, .. } = &mut reply
                    {
                        *repair = Some(RepairSettings {
                            database_path: base.clone(),
                            repair_pages: if enabled { 256 } else { 0 },
                            repair_timeout: if enabled { 600_000 } else { 0 },
                            rpc_timeout: 450,
                            retryms: 150,
                        });
                    }
                    h.gate
                        .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                        .unwrap();
                }
                assert_eq!(opening.await.unwrap_err().code, Some(Code::RepairOutside));
                assert!(h.gate.repair_needed());
                assert!(h.local.try_recv().is_err(), "no database owner was opened");
                let prepared = h.gate.prepare_auto_repair().await.unwrap();
                assert_eq!(prepared.is_some(), enabled && allowed);
                assert_eq!(calls.borrow().len(), usize::from(enabled));
                if let Some(prepared) = prepared {
                    assert_eq!(prepared.context.id, "a");
                    assert_eq!(prepared.context.reason.code, Some(Code::RepairOutside));
                    assert!(prepared.deadline > tokio::time::Instant::now());
                }
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

fn repair_session() -> monsterft::repair::types::RepairSession {
    monsterft::repair::types::RepairSession {
        target: "c".into(),
        leader: "a".into(),
        attempt: "attempt-0000000000000000000000000".into(),
        term: 1,
        seq: Some(2),
        hash: Some([2; 16]),
    }
}
fn typed_value(kind: &str, item: &impl serde::Serialize) -> Value {
    let Value::Map(mut fields) =
        wire::decode_payload(&wire::encode_payload(item).unwrap()).unwrap()
    else {
        panic!("expected map")
    };
    fields.push(("type".into(), kind.into()));
    Value::Map(fields)
}

#[tokio::test(flavor = "current_thread")]
async fn db1_prepare_uses_three_notices_then_an_ordinary_ordered_completion() {
    use monsterft::repair::types::{RepairIdentity, RepairInput};
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let identity = RepairIdentity {
                cid: 202,
                session: repair_session(),
            };
            let message = typed_value("repair_db1_prepare", &identity);
            let payload: Bytes = wire::encode_payload(&Output {
                to: "gate".into(),
                message: OutputMessage::Repair(message),
            })
            .unwrap()
            .into();
            h.trigger();
            for (to, input) in h.next_input().await {
                h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            for _ in 0..3 {
                let (to, frame) = h.local.recv().await.unwrap();
                let request: RepairIdentity = wire::decode_frame(&frame).unwrap();
                assert_eq!(request.cid, identity.cid);
                h.gate
                    .on_receive(
                        wire::encode_frame(&LocalReply::ack(request.cid)).unwrap(),
                        Some(&to),
                    )
                    .unwrap();
            }
            let notice =
                wire::encode_frame(&typed_value("repair_db1_prepare_result", &identity)).unwrap();
            for role in &PROCS[..2] {
                h.gate.on_receive(notice.clone(), Some(role)).unwrap();
            }
            tokio::task::yield_now().await;
            assert!(h.local.try_recv().is_err());
            h.gate.on_receive(notice, Some(PROCS[2])).unwrap();
            for (to, input) in h.next_input().await {
                let Input::Repair(RepairInput::RepairDb1PrepareFinish { reply }) = &input.input
                else {
                    panic!("expected ordered preparation completion")
                };
                assert_eq!(reply.cid, identity.cid);
                assert!(reply.session.same_session(&identity.session));
                h.complete(&to, &input, vec![]);
            }
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn db2_inventory_acceptance_is_not_its_ordered_result() {
    use monsterft::repair::types::{RepairApplyRequest, RepairInput, RepairResult};
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let request = RepairApplyRequest::RepairDb2Inventory {
                cid: 204,
                session: repair_session(),
            };
            let payload: Bytes = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Repair(
                    wire::decode_payload(&wire::encode_payload(&request).unwrap()).unwrap(),
                ),
            })
            .unwrap()
            .into();
            h.trigger();
            for (to, input) in h.next_input().await {
                h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            let (to, frame) = h.local.recv().await.unwrap();
            assert_eq!(to, "apply");
            let sent: Envelope<RepairApplyRequest> = wire::decode_frame(&frame).unwrap();
            let identity = sent.message.identity();
            h.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::ack(identity.cid)).unwrap(),
                    Some("apply"),
                )
                .unwrap();
            tokio::task::yield_now().await;
            assert!(h.local.try_recv().is_err());
            let notice = monsterft::repair::types::RepairInventoryNotice {
                kind: "repair_db2_inventory_result".into(),
                reply: RepairResult {
                    cid: identity.cid,
                    session: identity.session,
                    result: Some(Value::Map(vec![
                        ("pageCount".into(), 1.into()),
                        ("hashes".into(), Value::Binary(vec![1; 16])),
                    ])),
                    error: None,
                },
            };
            let notice_frame = wire::encode_frame(&notice).unwrap();
            h.gate
                .on_receive(notice_frame.clone(), Some("apply"))
                .unwrap();
            for (to, input) in h.next_input().await {
                assert!(matches!(
                    input.input,
                    Input::Repair(RepairInput::RepairDb2InventoryResult { ref frame })
                        if frame == &notice_frame
                ));
                h.complete(&to, &input, vec![]);
            }
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn gate_ignores_pre_open_local_frames_and_rejects_mismatched_db1_prepare_session() {
    use monsterft::repair::types::RepairSession;
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            // Stray malformed local frame before open() must be ignored, not fatal.
            h.gate
                .on_receive(Bytes::from_static(b"corrupt-pre-open"), Some("procA"))
                .unwrap();
            tokio::task::yield_now().await;
            assert!(!h.gate.is_stopped());

            h.open().await;
            let cid = 210u64;
            let session = repair_session();
            let wrong_session = RepairSession {
                term: session.term + 1,
                ..session.clone()
            };
            let prepare_out: Bytes = wire::encode_payload(&Output {
                to: "gate".into(),
                message: OutputMessage::Repair(Value::Map(vec![
                    ("type".into(), "repair_db1_prepare".into()),
                    ("cid".into(), cid.into()),
                    (
                        "session".into(),
                        wire::decode_payload(&wire::encode_payload(&session).unwrap()).unwrap(),
                    ),
                ])),
            })
            .unwrap()
            .into();
            h.trigger();
            for (to, input) in h.next_input().await {
                h.complete(
                    &to,
                    &input,
                    outputs(std::slice::from_ref(&prepare_out), &to),
                );
            }
            for _ in 0..3 {
                let (to, _frame) = h.local.recv().await.unwrap();
                assert!(to.starts_with("proc"));
            }
            let bad_result = Value::Map(vec![
                ("type".into(), "repair_db1_prepare_result".into()),
                ("cid".into(), cid.into()),
                (
                    "session".into(),
                    wire::decode_payload(&wire::encode_payload(&wrong_session).unwrap()).unwrap(),
                ),
            ]);
            h.gate
                .on_receive(wire::encode_frame(&bad_result).unwrap(), Some("procA"))
                .unwrap();
            let stopped = h.gate.wait_stopped().await;
            assert_eq!(stopped.code, Some(Code::LocalDisagree));
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn mailbox_capacity_evicts_pre_open_cluster_messages_for_start_and_rejects_drain_without_stopping()
 {
    use monsterft::local::StartupRequest;
    LocalSet::new()
        .run_until(async {
            // 1. Drain rejects with SendError when ordered queue is full, without stopping Gate.
            let opts = GateOptions::default();
            let mut h = Harness::with_max_inbox(opts.clone(), 4);
            let driver = h.start();
            h.open().await;
            // Occupy in-flight slot + fill ordered queue to capacity (4).
            let _a0 = h.gate.append(Bytes::from_static(b"0"));
            let inflight = h.next_input().await;
            let mut extra = Vec::new();
            for i in 0..4u8 {
                extra.push(h.gate.append(Bytes::from(vec![i])));
                tokio::task::yield_now().await;
            }
            assert_eq!(
                h.gate.drain_cmd().await.unwrap_err().code,
                Some(Code::SendError)
            );
            assert!(h.gate.is_open(), "rejected drain leaves Gate open");
            for (to, input) in inflight {
                h.complete(&to, &input, vec![]);
            }
            h.close().await;
            driver.abort();

            // 2. Saturated pre-open cluster_message queue evicts the oldest cluster_message
            //    so startup succeeds at Stage::Ready without exceeding FT_MAX_INBOX.
            let mut h2 = Harness::with_max_inbox(opts, 4);
            let driver2 = h2.start();
            let open = h2.gate.open();
            let mut hello_cids = Vec::new();
            for _ in 0..4 {
                let (to, frame) = h2.local.recv().await.unwrap();
                let req: StartupRequest = wire::decode_frame(&frame).unwrap();
                hello_cids.push((to, req.cid()));
            }
            // Queue 4 distinct cluster frames while Stage::Hello is active (filling self.queue to 4).
            for seq in 1u64..=4 {
                let payload = wire::encode_payload(&Value::Map(vec![
                    ("type".into(), "ping".into()),
                    ("seq".into(), seq.into()),
                ]))
                .unwrap();
                let cluster_frame =
                    wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap();
                h2.gate.on_receive(cluster_frame, None).unwrap();
                tokio::task::yield_now().await;
            }
            // Complete Hello -> Open -> Capture -> Adopt -> Reconcile -> Ready.
            for (to, cid) in hello_cids {
                let mut reply = LocalReply::ack(cid);
                if to != "apply"
                    && let LocalReply::Ack { append_timeout, .. } = &mut reply
                {
                    *append_timeout = Some(100);
                }
                h2.gate
                    .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                    .unwrap();
            }
            loop {
                let Some((to, frame)) = h2.local.recv().await else {
                    break;
                };
                let req: StartupRequest = wire::decode_frame(&frame).unwrap();
                let mut reply = LocalReply::ack(req.cid());
                let is_ready = matches!(req, StartupRequest::Ready { .. });
                if matches!(req, StartupRequest::Capture { .. })
                    && let LocalReply::Ack { selection, .. } = &mut reply
                {
                    *selection = Some(Capture {
                        state: [1; 16],
                        receipt: [2; 16],
                        donor: monsterft::storage::ProcRole::A,
                    });
                } else if matches!(req, StartupRequest::Reconcile { .. })
                    && let LocalReply::Ack { state, .. } = &mut reply
                {
                    *state = Some([3; 16]);
                } else if is_ready && let LocalReply::Ack { page_count, .. } = &mut reply {
                    *page_count = Some(2);
                }
                h2.gate
                    .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                    .unwrap();
                if is_ready {
                    break;
                }
            }
            // Complete the Start input so open() finishes.
            let start_reqs = h2.next_input().await;
            assert!(matches!(start_reqs[0].1.input, Input::Start { .. }));
            for (to, input) in start_reqs {
                h2.complete(&to, &input, vec![]);
            }
            open.await
                .expect("saturated pre-open queue must evict cluster_message and open");
            assert!(h2.gate.is_open());
            // The oldest pre-open cluster_message (seq=1) was evicted; seq=2,3,4 remain.
            let mut delivered = Vec::new();
            for _ in 0..3 {
                let reqs = h2.next_input().await;
                let Input::ClusterMessage { frame } = &reqs[0].1.input else {
                    panic!("expected buffered cluster_message");
                };
                let decoded: Value = wire::decode_frame(frame).unwrap();
                let seq = decoded
                    .as_map()
                    .unwrap()
                    .iter()
                    .find(|(k, _)| k.as_str() == Some("seq"))
                    .and_then(|(_, v)| v.as_u64())
                    .unwrap();
                delivered.push(seq);
                for (to, input) in reqs {
                    h2.complete(&to, &input, vec![]);
                }
            }
            assert_eq!(delivered, vec![2, 3, 4]);
            h2.close().await;
            driver2.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn gate_handles_runtime_repair_corrupt_and_immediate_apply_execute_err() {
    use monsterft::{protocol::Execute, rpc::ApplyRequest};

    LocalSet::new()
        .run_until(async {
            // 1. Runtime RepairCorrupt from a Proc fails Gate immediately and sets repair_needed().
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.trigger();
            let inputs = h.next_input().await;
            let (to, input) = &inputs[0];
            let mut proc_err = Error::new(Code::RepairCorrupt, "proc corrupt");
            proc_err.sql_code = Some(11);
            h.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::Err {
                        cid: input.cid,
                        tick_count: None,
                        error: proc_err,
                    })
                    .unwrap(),
                    Some(to),
                )
                .unwrap();
            let err = h.errors.recv().await.unwrap();
            assert_eq!(err.code, Some(Code::RepairCorrupt));
            assert!(h.gate.repair_needed());
            assert!(h.gate.is_stopped());
            h.close().await;
            driver.abort();

            // 2. Runtime RepairCorrupt from Apply execute sets repair_needed() and stops Gate immediately.
            let mut h2 = Harness::new();
            let driver2 = h2.start();
            h2.open().await;
            h2.trigger();
            let requests2 = h2.next_input().await;
            let exec_tick = requests2[0].1.tick_count;
            let exec_cid = 206u64;
            let execute = Execute {
                cid: exec_cid,
                tick_count: exec_tick,
                term: 1,
                seq: 0,
                entry_hash: [0; 16],
                match_index: None,
                items: None,
                scrub: None,
                repair_complete: None,
                defer_commit: None,
            };
            let payload: Bytes = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Apply(ApplyRequest::Execute { execute }),
            })
            .unwrap()
            .into();
            for (to, input) in requests2 {
                h2.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            let (apply_to, _) = h2.local.recv().await.unwrap();
            assert_eq!(apply_to, "apply");
            let mut db2_err = Error::new(Code::RepairCorrupt, "db2 corrupt");
            db2_err.sql_code = Some(11);
            h2.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::Err {
                        cid: exec_cid,
                        tick_count: Some(exec_tick),
                        error: db2_err,
                    })
                    .unwrap(),
                    Some("apply"),
                )
                .unwrap();
            let err2 = h2.errors.recv().await.unwrap();
            assert_eq!(err2.code, Some(Code::RepairCorrupt));
            assert!(h2.gate.repair_needed());
            assert!(h2.gate.is_stopped());
            h2.close().await;
            driver2.abort();

            // 3. Fatal ApplyError from Apply execute stops Gate immediately without repair_needed().
            let mut h3 = Harness::new();
            let driver3 = h3.start();
            h3.open().await;
            h3.trigger();
            let requests3 = h3.next_input().await;
            let exec_tick3 = requests3[0].1.tick_count;
            let exec_cid3 = 208u64;
            let execute3 = Execute {
                cid: exec_cid3,
                tick_count: exec_tick3,
                term: 1,
                seq: 0,
                entry_hash: [0; 16],
                match_index: None,
                items: None,
                scrub: None,
                repair_complete: None,
                defer_commit: None,
            };
            let payload3: Bytes = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Apply(ApplyRequest::Execute { execute: execute3 }),
            })
            .unwrap()
            .into();
            for (to, input) in requests3 {
                h3.complete(&to, &input, outputs(std::slice::from_ref(&payload3), &to));
            }
            let (apply_to3, _) = h3.local.recv().await.unwrap();
            assert_eq!(apply_to3, "apply");
            h3.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::Err {
                        cid: exec_cid3,
                        tick_count: Some(exec_tick3),
                        error: Error::new(Code::ApplyError, "commit failed"),
                    })
                    .unwrap(),
                    Some("apply"),
                )
                .unwrap();
            let err3 = h3.errors.recv().await.unwrap();
            assert_eq!(err3.code, Some(Code::ApplyError));
            assert!(!h3.gate.repair_needed());
            assert!(h3.gate.is_stopped());
            h3.close().await;
            driver3.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn gate_rejects_oversized_append_with_argument_illegal_and_internal_codes_stay_classified() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let oversized = Bytes::from(vec![0u8; 64 * 1024 * 1024]);
            assert_eq!(
                h.gate.append(oversized.clone()).await.unwrap_err().code,
                Some(Code::ArgumentIllegal)
            );
            assert_eq!(
                h.gate.append_batch(vec![oversized]).await.unwrap_err().code,
                Some(Code::ArgumentIllegal)
            );
            assert!(h.gate.is_open());
            assert!(h.local.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;

    assert_eq!(
        monsterft::random::Random::new([0; 16]).unwrap_err().code,
        Some(Code::MonsterIllegal)
    );
    let mut rng = monsterft::random::Random::new([1; 16]).unwrap();
    assert_eq!(rng.int(5, 2).unwrap_err().code, Some(Code::MonsterIllegal));
    assert_eq!(
        monsterft::storage::validate_generation(&[0; 16])
            .unwrap_err()
            .code,
        Some(Code::MonsterIllegal)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn gate_listener_off_removes_protocol_warn_and_error_listeners() {
    use monsterft::protocol::{Event, State, Status};
    use std::cell::Cell;
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;

            let events = Rc::new(RefCell::new(Vec::<&'static str>::new()));
            let removed_warn_id = Rc::new(Cell::new(None));
            let self_warn_id = Rc::new(Cell::new(None));

            let gate_for_warn = h.gate.clone();
            let ev = events.clone();
            let target_warn = removed_warn_id.clone();
            let own_warn = self_warn_id.clone();
            let w1 = h.gate.on_warn(move |_| {
                ev.borrow_mut().push("warn1");
                if let Some(id) = own_warn.get() {
                    assert!(gate_for_warn.off(id));
                }
                if let Some(id) = target_warn.get() {
                    assert!(gate_for_warn.off(id));
                    assert!(!gate_for_warn.off(id));
                }
            });
            self_warn_id.set(Some(w1));
            let ev2 = events.clone();
            let w2 = h.gate.on_warn(move |_| ev2.borrow_mut().push("warn2"));
            removed_warn_id.set(Some(w2));

            let ev3 = events.clone();
            let c1 = h
                .gate
                .on(EventKind::Commit, move |_| ev3.borrow_mut().push("commit1"))
                .unwrap();
            let ev4 = events.clone();
            let _c2 = h
                .gate
                .on(EventKind::Commit, move |_| ev4.borrow_mut().push("commit2"))
                .unwrap();
            assert!(h.gate.off(c1));
            assert!(!h.gate.off(c1));

            let ev5 = events.clone();
            let e1 = h.gate.on_error(move |_| ev5.borrow_mut().push("err1"));
            assert!(h.gate.off(e1));

            // Bad cluster frame triggers warn listeners without stopping Gate.
            h.gate.on_receive(Bytes::from_static(b"bad"), None).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(*events.borrow(), vec!["warn1"]);

            // Next warning sees neither w1 nor w2.
            h.gate.on_receive(Bytes::from_static(b"bad"), None).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(*events.borrow(), vec!["warn1"]);

            // Trigger a Commit event via Proc outputs: only c2 runs.
            h.trigger();
            let requests = h.next_input().await;
            let payload: Bytes = wire::encode_payload(&Output {
                to: "gate".into(),
                message: OutputMessage::Event(Event::Commit {
                    status: Status {
                        state: State::Leader,
                        leader: Some("a".into()),
                        term: 1,
                        seq: 1,
                        commit_seq: 1,
                        commit_term: 1,
                        followers: vec!["b".into(), "c".into()],
                    },
                    seq: 1,
                }),
            })
            .unwrap()
            .into();
            for (to, input) in requests {
                h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            tokio::task::yield_now().await;
            assert_eq!(*events.borrow(), vec!["warn1", "commit2"]);

            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn gate_captures_late_repair_corrupt_after_stop() {
    use monsterft::{protocol::Execute, rpc::ApplyRequest};
    tokio::task::LocalSet::new()
        .run_until(async {
            // 1. Late runtime Proc RepairCorrupt arriving after gate.stop() sets repair_needed().
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            let (to, input) = requests.into_iter().next().unwrap();
            h.gate.stop().unwrap();
            h.gate.wait_stopped().await;
            assert!(!h.gate.repair_needed());
            let mut err = Error::new(Code::RepairCorrupt, "late proc corrupt");
            err.sql_code = Some(11);
            h.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::Err {
                        cid: input.cid,
                        tick_count: None,
                        error: err,
                    })
                    .unwrap(),
                    Some(&to),
                )
                .unwrap();
            tokio::task::yield_now().await;
            assert!(h.gate.repair_needed());
            h.close().await;
            driver.abort();

            // 2. Late Apply execute RepairCorrupt arriving after gate.stop() sets repair_needed().
            let mut h2 = Harness::new();
            let driver2 = h2.start();
            h2.open().await;
            h2.trigger();
            let requests2 = h2.next_input().await;
            let exec_tick = requests2[0].1.tick_count;
            let exec_cid = 306u64;
            let execute = Execute {
                cid: exec_cid,
                tick_count: exec_tick,
                term: 1,
                seq: 0,
                entry_hash: [0; 16],
                match_index: None,
                items: None,
                scrub: None,
                repair_complete: None,
                defer_commit: None,
            };
            let payload: Bytes = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Apply(ApplyRequest::Execute { execute }),
            })
            .unwrap()
            .into();
            for (to, input) in requests2 {
                h2.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            let (apply_to, _) = h2.local.recv().await.unwrap();
            assert_eq!(apply_to, "apply");
            h2.gate.stop().unwrap();
            h2.gate.wait_stopped().await;
            assert!(!h2.gate.repair_needed());
            let mut db2_err = Error::new(Code::RepairCorrupt, "late db2 corrupt");
            db2_err.sql_code = Some(11);
            h2.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::Err {
                        cid: exec_cid,
                        tick_count: Some(exec_tick),
                        error: db2_err,
                    })
                    .unwrap(),
                    Some("apply"),
                )
                .unwrap();
            tokio::task::yield_now().await;
            assert!(h2.gate.repair_needed());
            h2.close().await;
            driver2.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_apply_result_evicts_droppable_cluster_message_when_inbox_full() {
    use monsterft::{protocol::Execute, rpc::ApplyRequest};
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::with_max_inbox(GateOptions::default(), 4);
            let driver = h.start();
            h.open().await;
            // Start an Apply execution and occupy the in-flight slot so cluster_messages queue up.
            h.trigger();
            let requests = h.next_input().await;
            let exec_tick = requests[0].1.tick_count;
            let exec_cid = 505u64;
            let execute = Execute {
                cid: exec_cid,
                tick_count: exec_tick,
                term: 1,
                seq: 0,
                entry_hash: [0; 16],
                match_index: None,
                items: None,
                scrub: None,
                repair_complete: None,
                defer_commit: None,
            };
            let payload: Bytes = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Apply(ApplyRequest::Execute { execute }),
            })
            .unwrap()
            .into();
            for (to, input) in requests {
                h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            let (apply_to, _) = h.local.recv().await.unwrap();
            assert_eq!(apply_to, "apply");

            // Keep one input in flight and fill all 4 queue slots with cluster_messages.
            let _a0 = h.gate.append(Bytes::from_static(b"hold"));
            let held = h.next_input().await;
            for seq in 10u64..=13 {
                let msg = wire::encode_payload(&Value::Map(vec![
                    ("type".into(), "ping".into()),
                    ("seq".into(), seq.into()),
                ]))
                .unwrap();
                h.gate
                    .on_receive(
                        wire::frame_payload(&msg, &wire::checksum(&msg)).unwrap(),
                        None,
                    )
                    .unwrap();
                tokio::task::yield_now().await;
            }
            // Now deliver Apply's execute completion while the queue is saturated with cluster_messages.
            let mut apply_reply = LocalReply::ack(exec_cid);
            if let LocalReply::Ack {
                tick_count,
                receipt,
                patchset_hash,
                outcomes,
                ..
            } = &mut apply_reply
            {
                *tick_count = Some(exec_tick);
                *receipt = Some(monsterft::storage::Receipt {
                    seq: 0,
                    entry_hash: Some([0; 16]),
                    local_digest: Some([0; 16]),
                });
                *patchset_hash = Some([0; 16]);
                *outcomes = Some(vec![]);
            }
            h.gate
                .on_receive(wire::encode_frame(&apply_reply).unwrap(), Some("apply"))
                .unwrap();
            tokio::task::yield_now().await;
            assert!(
                h.gate.is_open(),
                "apply_result must evict droppable cluster_message"
            );

            // Complete the held input and verify remaining cluster_messages + ApplyResult are delivered.
            for (to, input) in held {
                h.complete(&to, &input, vec![]);
            }
            let mut saw_apply_result = false;
            for _ in 0..4 {
                let reqs = h.next_input().await;
                if matches!(reqs[0].1.input, Input::ApplyResult { .. }) {
                    saw_apply_result = true;
                }
                for (to, input) in reqs {
                    h.complete(&to, &input, vec![]);
                }
            }
            assert!(
                saw_apply_result,
                "ApplyResult was delivered after evicting oldest cluster_message"
            );
            assert!(h.gate.is_open());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn command_bytes_boundary_accounts_for_longest_node_id_and_append_rpc_envelope() {
    use monsterft::{
        log::LogEntry,
        protocol::{Entry, Execute},
        rpc::{ApplyRequest, Rpc, RpcEnvelope},
    };
    LocalSet::new()
        .run_until(async {
            let long_id = format!("node-{}", "x".repeat(80));
            let nodes = vec!["a".into(), "b".into(), long_id.clone()];
            let limit = wire::max_frame_bytes().unwrap();
            // Overhead for a 1-item batch with 3 nodes including an 85-byte ID:
            // 256 + 2 * 85 + 9 * 3 + 5 = 458 bytes.
            let max_item_len = limit - (256 + 2 * long_id.len() + 9 * nodes.len() + 5);
            let at_limit = Bytes::from(vec![7u8; max_item_len]);
            let over_limit = Bytes::from(vec![7u8; max_item_len + 1]);

            // Verify worst-case wire frames carrying at_limit all encode within max_frame_bytes().
            let packed_cmd = wire::encode_payload(&Entry::Cmd {
                items: vec![at_limit.clone()],
                match_index: vec![1 << 60, 1 << 60, 1 << 60],
                scrub: None,
                repair_complete: None,
            })
            .unwrap();
            let append_rpc = wire::encode_payload(&Output {
                to: long_id.clone(),
                message: OutputMessage::Cluster(RpcEnvelope {
                    from: long_id.clone(),
                    rpc: Rpc::Append {
                        cid: (1u64 << 63) - 1,
                        term: (1i64 << 62) - 1,
                        seq_p: (1i64 << 62) - 1,
                        term_p: (1i64 << 62) - 1,
                        commit_seq: (1i64 << 62) - 1,
                        repl_cancelled: None,
                        data: Some(vec![LogEntry {
                            term: (1i64 << 62) - 1,
                            entry: packed_cmd,
                        }]),
                    },
                }),
            })
            .unwrap();
            assert!(append_rpc.len() + wire::HASH_BYTES <= limit);

            let fwd_rpc = wire::encode_payload(&Output {
                to: long_id.clone(),
                message: OutputMessage::Cluster(RpcEnvelope {
                    from: long_id.clone(),
                    rpc: Rpc::FwdCmd {
                        cid: (1u64 << 63) - 1,
                        term: (1i64 << 62) - 1,
                        items: vec![at_limit.clone()],
                    },
                }),
            })
            .unwrap();
            assert!(fwd_rpc.len() + wire::HASH_BYTES <= limit);

            let exec_frame = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Apply(ApplyRequest::Execute {
                    execute: Execute {
                        cid: (1u64 << 63) - 1,
                        tick_count: (1i64 << 62) - 1,
                        term: (1i64 << 62) - 1,
                        seq: (1i64 << 62) - 1,
                        entry_hash: [1; 16],
                        items: Some(vec![at_limit.clone()]),
                        match_index: Some(vec![1 << 60, 1 << 60, 1 << 60]),
                        scrub: None,
                        repair_complete: None,
                        defer_commit: None,
                    },
                }),
            })
            .unwrap();
            assert!(exec_frame.len() + wire::HASH_BYTES <= limit);

            let gate_input = wire::encode_frame(&OrderedInput {
                cid: (1u64 << 63) - 1,
                tick_count: (1i64 << 62) - 1,
                timems: (1u64 << 62) - 1,
                input: Input::Append {
                    client_id: (1u64 << 63) - 1,
                    items: vec![at_limit.clone()],
                },
            })
            .unwrap();
            assert!(gate_input.len() <= limit);

            // Gate accepts at_limit and rejects over_limit with ArgumentIllegal.
            let (local_tx, mut local_rx) = mpsc::unbounded_channel();
            let (gate, runner) = Gate::new(
                "a",
                nodes,
                Box::new(move |_, _| Ok(())),
                Box::new(move |to, frame| {
                    let _ = local_tx.send((to.to_owned(), frame));
                    Ok(())
                }),
                GateOptions::default(),
            )
            .unwrap();
            let driver = tokio::task::spawn_local(runner.run());
            assert_eq!(
                gate.append(over_limit).await.unwrap_err().code,
                Some(Code::ArgumentIllegal)
            );
            assert!(local_rx.try_recv().is_err());
            gate.close().await.unwrap();
            driver.abort();
        })
        .await;
}

struct FirstEverEnvGuard(Option<String>);
impl FirstEverEnvGuard {
    fn set(value: Option<&str>) -> Self {
        let previous = std::env::var("FT_FIRST_EVER").ok();
        // SAFETY: callers hold INBOX_ENV_LOCK exclusively while mutating FT_FIRST_EVER across Gate::new.
        unsafe {
            match value {
                Some(v) => std::env::set_var("FT_FIRST_EVER", v),
                None => std::env::remove_var("FT_FIRST_EVER"),
            }
        }
        Self(previous)
    }
}
impl Drop for FirstEverEnvGuard {
    fn drop(&mut self) {
        // SAFETY: callers hold INBOX_ENV_LOCK exclusively until after this guard drops.
        unsafe {
            match &self.0 {
                Some(value) => std::env::set_var("FT_FIRST_EVER", value),
                None => std::env::remove_var("FT_FIRST_EVER"),
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn ft_first_ever_env_and_blank_disk_guards() {
    LocalSet::new()
        .run_until(async {
            // 1. Validate FT_FIRST_EVER parsing.
            for bad in ["", "2", "true", "yes"] {
                let _lock = INBOX_ENV_LOCK.write().unwrap();
                let _env = FirstEverEnvGuard::set(Some(bad));
                let err = match Gate::new(
                    "a",
                    vec!["a".into(), "b".into(), "c".into()],
                    Box::new(|_, _| Ok(())),
                    Box::new(|_, _| Ok(())),
                    GateOptions::default(),
                ) {
                    Ok(_) => panic!("invalid FT_FIRST_EVER={bad:?} must be rejected"),
                    Err(error) => error,
                };
                assert_eq!(err.code, Some(Code::ArgumentIllegal));
            }

            let temp = tempfile::tempdir().unwrap();
            let base = temp.path().join("node");
            let repair = monsterft::repair::types::RepairSettings {
                database_path: base.clone(),
                repair_pages: 8,
                repair_timeout: 5_000,
                rpc_timeout: 450,
                retryms: 50,
            };

            let run_startup = |options: GateOptions| {
                let (local_tx, mut local_rx) = mpsc::unbounded_channel();
                let (gate, runner) = Gate::new(
                    "a",
                    vec!["a".into(), "b".into(), "c".into()],
                    Box::new(|_, _| Ok(())),
                    Box::new(move |to, frame| {
                        let _ = local_tx.send((to.to_owned(), frame));
                        Ok(())
                    }),
                    options,
                )
                .unwrap();
                gate.on_error(|_| {});
                let driver = tokio::task::spawn_local(runner.run());
                let repair = repair.clone();
                async move {
                    let opening = gate.open();
                    let mut requests = Vec::new();
                    let responder = tokio::task::spawn_local({
                        let gate = gate.clone();
                        async move {
                            while requests.len() < 4 {
                                let Some((to, frame)) = local_rx.recv().await else {
                                    break;
                                };
                                let value: Value = wire::decode_frame(&frame).unwrap();
                                let kind = value
                                    .as_map()
                                    .unwrap()
                                    .iter()
                                    .find(|(k, _)| k.as_str() == Some("type"))
                                    .unwrap()
                                    .1
                                    .as_str()
                                    .unwrap()
                                    .to_owned();
                                let cid = value
                                    .as_map()
                                    .unwrap()
                                    .iter()
                                    .find(|(k, _)| k.as_str() == Some("cid"))
                                    .unwrap()
                                    .1
                                    .as_u64()
                                    .unwrap();
                                requests.push(kind.clone());
                                let mut reply = LocalReply::ack(cid);
                                if to != "apply"
                                    && let LocalReply::Ack {
                                        append_timeout,
                                        repair: repair_ack,
                                        ..
                                    } = &mut reply
                                {
                                    *append_timeout = Some(3_000);
                                    *repair_ack = Some(repair.clone());
                                }
                                let _ =
                                    gate.on_receive(wire::encode_frame(&reply).unwrap(), Some(&to));
                            }
                            requests
                        }
                    });
                    let err = opening.await.unwrap_err();
                    let _ = gate.close().await;
                    driver.abort();
                    let requests = responder.await.unwrap();
                    (err, gate.repair_needed(), requests)
                }
            };

            // 2. Blank disk with first_ever = false (default) requests online repair and creates 0 files.
            {
                let (err, repair_needed, requests) = {
                    let _lock = INBOX_ENV_LOCK.write().unwrap();
                    let _env = FirstEverEnvGuard::set(Some("0"));
                    run_startup(GateOptions {
                        startup_timeout: Some(Duration::from_millis(100)),
                        ..Default::default()
                    })
                }
                .await;
                assert_eq!(err.code, Some(Code::RepairOutside));
                assert_eq!(err.message, "blank disk requires online repair");
                assert!(repair_needed);
                assert_eq!(requests, vec!["hello", "hello", "hello", "hello"]);
                assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
            }

            // 3. All 4 files present with FT_FIRST_EVER=1 fails loudly with MonsterIllegal and no repair.
            let paths = monsterft::storage::database_paths(&base).unwrap();
            for path in [&paths.proc_a, &paths.proc_b, &paths.proc_c, &paths.apply] {
                std::fs::write(path, b"existing").unwrap();
            }
            {
                let (err, repair_needed, requests) = {
                    let _lock = INBOX_ENV_LOCK.write().unwrap();
                    let _env = FirstEverEnvGuard::set(Some("1"));
                    run_startup(GateOptions {
                        startup_timeout: Some(Duration::from_millis(100)),
                        ..Default::default()
                    })
                }
                .await;
                assert_eq!(err.code, Some(Code::MonsterIllegal));
                assert_eq!(
                    err.message,
                    "FT_FIRST_EVER=1 cannot be set when database files already exist"
                );
                assert!(!repair_needed);
                assert_eq!(requests, vec!["hello", "hello", "hello", "hello"]);
            }
            let (err, repair_needed, _) = run_startup(GateOptions {
                first_ever: Some(true),
                startup_timeout: Some(Duration::from_millis(100)),
                ..Default::default()
            })
            .await;
            assert_eq!(err.code, Some(Code::MonsterIllegal));
            assert_eq!(
                err.message,
                "FT_FIRST_EVER=1 cannot be set when database files already exist"
            );
            assert!(!repair_needed);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn partial_empty_files_without_first_ever_request_repair() {
    use monsterft::{
        apply::{Apply, apply_sync},
        local::Received,
        proc::{Options as ProcOptions, Proc},
        storage::ProcRole,
    };

    tokio::task::LocalSet::new()
        .run_until(async {
            for all_four in [false, true] {
                let temp = tempfile::tempdir().unwrap();
                let base = temp.path().join("node");
                let paths = monsterft::storage::database_paths(&base).unwrap();
                if all_four {
                    for path in [&paths.proc_a, &paths.proc_b, &paths.proc_c, &paths.apply] {
                        std::fs::write(path, b"").unwrap();
                    }
                } else {
                    std::fs::write(&paths.proc_a, b"").unwrap();
                }

                let (gate_tx, mut gate_rx) = mpsc::channel::<(String, Bytes)>(64);
                let mut senders: std::collections::BTreeMap<String, mpsc::Sender<Received>> =
                    std::collections::BTreeMap::new();
                let (gate, runner) = Gate::new(
                    "a",
                    vec!["a".into(), "b".into(), "c".into()],
                    Box::new(|_, _| Ok(())),
                    Box::new({
                        let gate_tx = gate_tx.clone();
                        move |to, frame| {
                            let _ = gate_tx.try_send((to.to_owned(), frame));
                            Ok(())
                        }
                    }),
                    GateOptions {
                        first_ever: Some(false),
                        startup_timeout: Some(Duration::from_millis(200)),
                        ..Default::default()
                    },
                )
                .unwrap();
                gate.on_error(|_| {});

                let mut handles = Vec::new();
                for role in ProcRole::ALL {
                    let (tx, rx) = mpsc::channel::<Received>(64);
                    senders.insert(role.as_str().to_owned(), tx);
                    let gate_clone = gate.clone();
                    let role_name = role.as_str().to_owned();
                    let proc = Proc::new(
                        role,
                        "a",
                        vec!["a".into(), "b".into(), "c".into()],
                        Box::new(move |_, frame| gate_clone.on_receive(frame, Some(&role_name))),
                        &base,
                        ProcOptions::default(),
                    )
                    .unwrap();
                    proc.diagnostics.on_error(|_| {});
                    handles.push(tokio::task::spawn_local(async move {
                        let _ = proc.run(rx).await;
                    }));
                }
                let (apply_tx, apply_rx) = mpsc::channel::<Received>(64);
                senders.insert("apply".to_owned(), apply_tx);
                let apply = Apply::new("a", &base, apply_sync(|_, _, _| Ok(Value::Nil))).unwrap();
                apply.diagnostics().on_error(|_| {});
                let gate_clone = gate.clone();
                handles.push(tokio::task::spawn_local(async move {
                    let _ = apply
                        .run(
                            apply_rx,
                            Box::new(move |_, frame| gate_clone.on_receive(frame, Some("apply"))),
                        )
                        .await;
                }));
                let router = tokio::task::spawn_local(async move {
                    while let Some((to, frame)) = gate_rx.recv().await {
                        if let Some(tx) = senders.get(&to) {
                            let _ = tx.try_send(Received {
                                from: "gate".into(),
                                frame,
                            });
                        }
                    }
                });
                let driver = tokio::task::spawn_local(runner.run());

                let err = gate.open().await.unwrap_err();
                assert_eq!(err.code, Some(Code::RepairCorrupt));
                assert!(gate.repair_needed());

                let _ = gate.close().await;
                driver.abort();
                router.abort();
                for h in handles {
                    h.abort();
                }
            }
        })
        .await;
}
