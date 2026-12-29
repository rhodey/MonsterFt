use bytes::Bytes;
use monsterft::{
    Value,
    error::{Code, Error, Result},
    gate::GateMessage,
    gate::{BeforeRepair, Gate, GateOptions},
    local::LocalReply,
    protocol::Envelope,
    repair::types::RepairSettings,
    rpc::{ClientReply, GateNotice},
    storage::{Capture, ProcRole},
    supervisor::{ChildRole, ChildSpec, Children, Setup, Supervisor, SupervisorOptions},
    wire,
};
use std::{
    cell::{Cell, RefCell},
    future::Future,
    rc::Rc,
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::LocalSet,
};

#[test]
#[ignore]
fn supervised_idle_child() {
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}
fn child_spec() -> ChildSpec {
    ChildSpec::new(std::env::current_exe().unwrap()).args([
        "--exact",
        "supervised_idle_child",
        "--ignored",
        "--nocapture",
    ])
}
fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(key, _)| key.as_str() == Some(name))
        .map(|(_, value)| value)
}
fn run(future: impl Future<Output = Result<()>>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(LocalSet::new().run_until(async {
            tokio::time::timeout(Duration::from_secs(15), future)
                .await
                .expect("supervision test deadline")
                .unwrap()
        }));
}
async fn until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..2000 {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("condition timed out")
}
#[derive(Default)]
struct Run {
    requests: RefCell<Vec<String>>,
    close_delay: Cell<Duration>,
    drain_error: RefCell<Option<Error>>,
    children: RefCell<Children>,
    stops: Cell<usize>,
    cleanups: Cell<usize>,
    gate: RefCell<Option<Gate>>,
    failed: RefCell<Option<oneshot::Sender<Result<()>>>>,
    fence: Cell<Option<Code>>,
    held_fence: RefCell<Option<GateMessage>>,
    gate_errors: RefCell<Vec<Error>>,
    live_children_at_stop: Cell<usize>,
    repair: RefCell<Option<RepairSettings>>,
    before_repair: RefCell<Option<BeforeRepair>>,
    proc_b_corrupt_ticks: Cell<usize>,
    proc_b_late_open_corrupt: Cell<bool>,
    create_db_files_on_open: Cell<bool>,
    tick_interval: Cell<Duration>,
}

fn setup(
    record: Rc<Run>,
    cleanup_fails: bool,
    stop_fails: bool,
    close_fails: bool,
) -> Result<Setup> {
    let receiver: Rc<RefCell<Option<mpsc::Sender<GateMessage>>>> = Rc::new(RefCell::new(None));
    let send_to = receiver.clone();
    let logs = record.clone();
    let local_send = Box::new(move |to: &str, frame: Bytes| -> Result<()> {
        let value: Value = wire::decode_frame(&frame)?;
        let kind = field(&value, "type").and_then(Value::as_str).unwrap();
        let cid = field(&value, "cid").and_then(Value::as_u64).unwrap();
        logs.requests.borrow_mut().push(format!("{to}/{kind}"));
        if kind == "open"
            && logs.create_db_files_on_open.get()
            && let Some(repair) = logs.repair.borrow().as_ref()
            && let Ok(paths) = monsterft::storage::database_paths(&repair.database_path)
        {
            let target = match to {
                "procA" => &paths.proc_a,
                "procB" => &paths.proc_b,
                _ => &paths.apply,
            };
            std::fs::write(target, b"created").unwrap();
        }
        let mut reply = if kind == "close" && close_fails {
            LocalReply::Err {
                cid,
                tick_count: None,
                error: Error::new(Code::SqliteError, "injected close failure"),
            }
        } else if kind == "open" && to == "procB" && logs.proc_b_late_open_corrupt.get() {
            logs.proc_b_late_open_corrupt.set(false);
            if let Some(child) = logs.children.borrow().get(&ChildRole::ProcB).cloned() {
                tokio::task::spawn_local(async move {
                    let _ = child.kill().await;
                });
            }
            let receiver = send_to.borrow().as_ref().unwrap().clone();
            let mut err = Error::new(Code::RepairCorrupt, "late startup corrupt");
            err.sql_code = Some(11);
            let frame = wire::encode_frame(&LocalReply::Err {
                cid,
                tick_count: None,
                error: err,
            })?;
            let from = to.to_owned();
            tokio::task::spawn_local(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let _ = receiver.try_send((frame, Some(from)));
            });
            return Ok(());
        } else if kind == "tick" && to == "procB" && logs.proc_b_corrupt_ticks.get() > 0 {
            logs.proc_b_corrupt_ticks
                .set(logs.proc_b_corrupt_ticks.get() - 1);
            let mut err = Error::new(Code::RepairCorrupt, "single DB1 corrupt");
            err.sql_code = Some(11);
            LocalReply::Err {
                cid,
                tick_count: None,
                error: err,
            }
        } else if kind == "capture" {
            LocalReply::Ack {
                cid,
                tick_count: None,
                outputs: None,
                selection: Some(Capture {
                    state: [0; 16],
                    receipt: [0; 16],
                    donor: ProcRole::A,
                }),
                state: None,
                receipt: None,
                outcomes: None,
                patchset_hash: None,
                page_count: None,
                append_timeout: None,
                repair: None,
            }
        } else if let Some(tick) = field(&value, "tickCount").and_then(Value::as_i64) {
            let mut outputs = Vec::new();
            if kind == "drain" {
                let client_id = field(&value, "clientId").and_then(Value::as_u64).unwrap();
                let payload = wire::encode_payload(&Envelope {
                    to: "gate".into(),
                    message: if let Some(error) = logs.drain_error.borrow().clone() {
                        ClientReply::Err { client_id, error }
                    } else {
                        ClientReply::Ack {
                            client_id,
                            result: None,
                        }
                    },
                })?;
                outputs.push(if to == "procA" {
                    Bytes::from(payload)
                } else {
                    Bytes::copy_from_slice(&wire::checksum(&payload))
                });
            }
            if let Some(code) = logs.fence.get() {
                let payload = wire::encode_payload(&Envelope {
                    to: "gate".into(),
                    message: GateNotice::Fence { code },
                })?;
                outputs.push(if to == "procA" {
                    Bytes::from(payload)
                } else {
                    Bytes::copy_from_slice(&wire::checksum(&payload))
                });
            }
            LocalReply::Ack {
                cid,
                tick_count: Some(tick),
                outputs: Some(outputs),
                selection: None,
                state: None,
                receipt: None,
                outcomes: None,
                patchset_hash: None,
                page_count: None,
                append_timeout: None,
                repair: None,
            }
        } else if kind == "reconcile" {
            let mut reply = LocalReply::ack(cid);
            if let LocalReply::Ack { state, .. } = &mut reply {
                *state = Some([0; 16]);
            }
            reply
        } else if kind == "ready" {
            let mut reply = LocalReply::ack(cid);
            if let LocalReply::Ack { page_count, .. } = &mut reply {
                *page_count = Some(4);
            }
            reply
        } else {
            LocalReply::ack(cid)
        };
        if kind == "hello"
            && let LocalReply::Ack {
                append_timeout,
                repair,
                ..
            } = &mut reply
        {
            *append_timeout = Some(1500);
            *repair = logs.repair.borrow().clone();
        }
        let receiver = send_to.borrow().as_ref().unwrap().clone();
        let message = (wire::encode_frame(&reply)?, Some(to.to_owned()));
        if logs.fence.get().is_some() && to == "procB" && field(&value, "tickCount").is_some() {
            assert!(logs.held_fence.borrow_mut().replace(message).is_none());
            return Ok(());
        }
        let delay = if kind == "close" {
            logs.close_delay.get()
        } else {
            Duration::ZERO
        };
        if delay.is_zero() {
            receiver
                .try_send(message)
                .map_err(|_| Error::new(Code::SendError, "mock local queue full"))?;
        } else {
            tokio::task::spawn_local(async move {
                tokio::time::sleep(delay).await;
                receiver.send(message).await.unwrap();
            });
        }
        Ok(())
    });
    let (gate, runner) = Gate::new(
        "1",
        vec!["1".into(), "2".into(), "3".into()],
        Box::new(|_, _| Ok(())),
        local_send,
        GateOptions {
            tick_interval: if record.tick_interval.get().is_zero() {
                Duration::from_secs(60)
            } else {
                record.tick_interval.get()
            },
            local_timeout: Duration::from_millis(500),
            before_repair: record.before_repair.borrow().clone(),
            first_ever: Some(true),
            ..Default::default()
        },
    )?;
    *receiver.borrow_mut() = Some(gate.receiver());
    *record.gate.borrow_mut() = Some(gate.clone());
    let diagnostics = record.clone();
    gate.on_error(move |error| diagnostics.gate_errors.borrow_mut().push(error.clone()));
    let gate_task = tokio::task::spawn_local(runner.run());
    let (failed_tx, failed_rx) = oneshot::channel();
    *record.failed.borrow_mut() = Some(failed_tx);
    let ready = record.clone();
    let stop = record.clone();
    let cleanup = record.clone();
    Ok(Setup::new(gate, std::array::from_fn(|_| child_spec()))
        .ready(move |children| async move {
            *ready.children.borrow_mut() = children;
            Ok(())
        })
        .failed(async move { failed_rx.await.unwrap_or(Ok(())) })
        .stop(move || {
            stop.stops.set(stop.stops.get() + 1);
            stop.live_children_at_stop.set(
                stop.children
                    .borrow()
                    .values()
                    .filter(|child| !child.has_exited())
                    .count(),
            );
            assert!(stop.gate.borrow().as_ref().unwrap().is_stopped());
            if stop_fails {
                Err(Error::new(Code::SupervisorError, "injected stop failure"))
            } else {
                Ok(())
            }
        })
        .cleanup(move || async move {
            cleanup.cleanups.set(cleanup.cleanups.get() + 1);
            assert!(
                cleanup
                    .children
                    .borrow()
                    .values()
                    .all(|child| child.has_exited()),
                "cleanup runs only after actual owner exits"
            );
            gate_task.abort();
            if cleanup_fails {
                Err(Error::new(Code::FsError, "injected cleanup failure"))
            } else {
                Ok(())
            }
        }))
}
fn options() -> SupervisorOptions {
    SupervisorOptions {
        restart_delay: Duration::from_millis(5),
        startup_timeout: Duration::from_secs(2),
    }
}

#[test]
fn forced_and_graceful_close_reap_four_compiled_children_and_retain_first_result() {
    run(async {
        for graceful in [false, true] {
            let record = Rc::new(Run::default());
            let copy = record.clone();
            let (supervisor, runner) = Supervisor::new(
                move || {
                    let copy = copy.clone();
                    async move { setup(copy, false, false, false) }
                },
                options(),
            )?;
            let closes = Rc::new(Cell::new(0));
            let count = closes.clone();
            supervisor.on_close(move || count.set(count.get() + 1))?;
            let task = tokio::task::spawn_local(runner.run());
            supervisor.open().await?;
            assert!(supervisor.gate().unwrap().is_open());
            assert_eq!(record.children.borrow().len(), 3);
            supervisor.close(graceful).await?;
            supervisor.close(!graceful).await?;
            assert!(supervisor.is_stopped());
            assert!(supervisor.gate().is_none());
            assert_eq!(record.cleanups.get(), 1);
            assert_eq!(record.stops.get(), 1);
            assert_eq!(closes.get(), 1);
            let closes = record
                .requests
                .borrow()
                .iter()
                .filter(|r| r.ends_with("/close"))
                .count();
            assert_eq!(closes, if graceful { 3 } else { 0 });
            assert!(supervisor.open().await.is_err());
            task.await.unwrap();
        }
        Ok(())
    })
}

#[test]
fn child_exit_restarts_only_after_old_owners_exit_and_cleanup() {
    run(async {
        let records = Rc::new(RefCell::new(Vec::<Rc<Run>>::new()));
        let copy = records.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move {
                    for old in copy.borrow().iter() {
                        assert_eq!(old.cleanups.get(), 1);
                        assert!(
                            old.children
                                .borrow()
                                .values()
                                .all(|child| child.has_exited())
                        );
                    }
                    let record = Rc::new(Run::default());
                    copy.borrow_mut().push(record.clone());
                    setup(record, false, false, false)
                }
            },
            options(),
        )?;
        let opens = Rc::new(Cell::new(0));
        let count = opens.clone();
        supervisor.on_open(move |_| count.set(count.get() + 1))?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        let child = records.borrow()[0].children.borrow()[&ChildRole::Apply].clone();
        child.kill().await?;
        child.wait().await?;
        until(|| opens.get() >= 2).await;
        assert_eq!(records.borrow().len(), 2);
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn failed_transport_restarts_without_forwarding_its_diagnostic() {
    run(async {
        let records = Rc::new(RefCell::new(Vec::<Rc<Run>>::new()));
        let copy = records.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move {
                    let record = Rc::new(Run::default());
                    copy.borrow_mut().push(record.clone());
                    setup(record, false, false, false)
                }
            },
            options(),
        )?;
        let errors = Rc::new(RefCell::new(Vec::new()));
        let copy = errors.clone();
        supervisor.on_error(move |error| copy.borrow_mut().push(error.clone()));
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        records.borrow()[0]
            .failed
            .borrow_mut()
            .take()
            .unwrap()
            .send(Err(Error::new(
                Code::SendError,
                "transport already reported",
            )))
            .unwrap();
        until(|| records.borrow().len() == 2 && supervisor.gate().is_some_and(|g| g.is_open()))
            .await;
        assert!(errors.borrow().is_empty());
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn repair_agreement_stops_supervision_only_after_the_third_completion() {
    run(async {
        for code in [
            Code::RepairNoQuorum,
            Code::RepairOutside,
            Code::RepairNoRepl,
        ] {
            for starting in [false, true] {
                let record = Rc::new(Run::default());
                if starting {
                    record.fence.set(Some(code));
                }
                let copy = record.clone();
                let (supervisor, runner) = Supervisor::new(
                    move || {
                        let copy = copy.clone();
                        async move { setup(copy, false, false, false) }
                    },
                    SupervisorOptions {
                        restart_delay: Duration::from_secs(60),
                        ..options()
                    },
                )?;
                let opens = Rc::new(Cell::new(0));
                let count = opens.clone();
                supervisor.on_open(move |_| count.set(count.get() + 1))?;
                let task = tokio::task::spawn_local(runner.run());
                let mut opening = Some(supervisor.open());
                let mut operation = None;
                if !starting {
                    opening.take().unwrap().await?;
                    record.fence.set(Some(code));
                    operation = Some(
                        supervisor
                            .gate()
                            .unwrap()
                            .append_batch(vec![Bytes::from_static(b"repair")]),
                    );
                }
                until(|| record.held_fence.borrow().is_some()).await;
                // Let Gate consume A/B's replies while C's completion remains held.
                tokio::task::yield_now().await;
                let gate = record.gate.borrow().as_ref().unwrap().clone();
                assert!(!gate.is_stopped());
                assert_eq!(opens.get(), usize::from(!starting));
                assert!(record.gate_errors.borrow().is_empty());
                assert_eq!(record.stops.get(), 0);
                assert_eq!(record.cleanups.get(), 0);
                assert_eq!(record.children.borrow().len(), 3);
                assert!(record.children.borrow().values().all(|c| !c.has_exited()));

                let completion = record.held_fence.borrow_mut().take().unwrap();
                gate.receiver().try_send(completion).unwrap();
                until(|| record.cleanups.get() == 1).await;
                assert!(gate.is_stopped());
                assert!(!gate.is_open());
                assert_eq!(opens.get(), usize::from(!starting));
                assert_eq!(gate.wait_stopped().await.code, Some(code));
                assert_eq!(record.gate_errors.borrow().len(), 1);
                assert_eq!(record.gate_errors.borrow()[0].code, Some(code));
                assert_eq!(record.stops.get(), 1);
                assert_eq!(record.live_children_at_stop.get(), 3);
                assert!(record.children.borrow().values().all(|c| c.has_exited()));
                assert!(
                    record
                        .requests
                        .borrow()
                        .iter()
                        .all(|r| !r.ends_with("/close")),
                    "repair shutdown uses the fast path without owner close requests"
                );
                if let Some(operation) = operation {
                    assert_eq!(operation.await.unwrap_err().code, Some(code));
                }
                supervisor.close(false).await?;
                if let Some(opening) = opening {
                    assert!(opening.await.is_err());
                }
                task.await.unwrap();
            }
        }
        Ok(())
    })
}

#[test]
fn stop_and_cleanup_failures_are_terminal_but_do_not_skip_owners() {
    run(async {
        for (cleanup_fails, stop_fails) in [(true, false), (false, true)] {
            let record = Rc::new(Run::default());
            let copy = record.clone();
            let (supervisor, runner) = Supervisor::new(
                move || {
                    let copy = copy.clone();
                    async move { setup(copy, cleanup_fails, stop_fails, false) }
                },
                options(),
            )?;
            let task = tokio::task::spawn_local(runner.run());
            supervisor.open().await?;
            let error = supervisor.close(false).await.unwrap_err();
            assert_eq!(error.code, Some(Code::SupervisorError));
            assert_eq!(supervisor.close(true).await.unwrap_err(), error);
            assert_eq!(record.cleanups.get(), 1);
            assert!(
                record
                    .children
                    .borrow()
                    .values()
                    .all(|child| child.has_exited())
            );
            task.await.unwrap();
        }
        Ok(())
    })
}

#[test]
fn drain_succeeds_and_failed_graceful_close_still_cleans_up() {
    run(async {
        for close_fails in [false, true] {
            let record = Rc::new(Run::default());
            let copy = record.clone();
            let (supervisor, runner) = Supervisor::new(
                move || {
                    let copy = copy.clone();
                    async move { setup(copy, false, false, close_fails) }
                },
                options(),
            )?;
            let task = tokio::task::spawn_local(runner.run());
            supervisor.open().await?;
            if close_fails {
                let error = supervisor.close(true).await.unwrap_err();
                assert_eq!(error.code, Some(Code::SqliteError));
                assert_eq!(error.message, "injected close failure");
            } else {
                supervisor.drain_cmd().await?;
                supervisor.drain_cmd().await?;
            }
            assert_eq!(record.cleanups.get(), 1);
            assert!(
                record
                    .children
                    .borrow()
                    .values()
                    .all(|child| child.has_exited())
            );
            task.await.unwrap();
        }
        Ok(())
    })
}

#[test]
fn close_during_setup_waits_for_returned_resource_cleanup_without_spawning() {
    run(async {
        let record = Rc::new(Run::default());
        let copy = record.clone();
        let (release_tx, release_rx) = oneshot::channel();
        let mut release = Some(release_rx);
        let entered = Rc::new(Cell::new(false));
        let copy_entered = entered.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let release = release.take().unwrap();
                let copy = copy.clone();
                copy_entered.set(true);
                async move {
                    let _ = release.await;
                    setup(copy, false, false, false)
                }
            },
            options(),
        )?;
        let task = tokio::task::spawn_local(runner.run());
        let opening = supervisor.open();
        until(|| entered.get()).await;
        let closing = supervisor.close(false);
        release_tx.send(()).unwrap();
        closing.await?;
        assert!(opening.await.is_err());
        assert!(record.children.borrow().is_empty());
        assert_eq!(record.cleanups.get(), 1);
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn startup_timeout_cancels_readiness_and_retries() {
    run(async {
        let records = Rc::new(RefCell::new(Vec::<Rc<Run>>::new()));
        let copy = records.clone();
        let attempts = Rc::new(Cell::new(0));
        let count = attempts.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                let first = count.get() == 0;
                count.set(count.get() + 1);
                async move {
                    let record = Rc::new(Run::default());
                    copy.borrow_mut().push(record.clone());
                    let setup = setup(record.clone(), false, false, false)?;
                    if first {
                        Ok(setup.ready(move |children| async move {
                            *record.children.borrow_mut() = children;
                            std::future::pending().await
                        }))
                    } else {
                        Ok(setup)
                    }
                }
            },
            SupervisorOptions {
                startup_timeout: Duration::from_millis(80),
                ..options()
            },
        )?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        assert!(records.borrow().len() >= 2);
        assert_eq!(records.borrow()[0].cleanups.get(), 1);
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn spawn_failure_retries_with_fresh_setup() {
    run(async {
        let records = Rc::new(RefCell::new(Vec::<Rc<Run>>::new()));
        let copy = records.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move {
                    let first = copy.borrow().is_empty();
                    let record = Rc::new(Run::default());
                    copy.borrow_mut().push(record.clone());
                    let mut setup = setup(record, false, false, false)?;
                    if first {
                        setup.children[1] = ChildSpec::new("/nonexistent/monsterft-test-program");
                    }
                    Ok(setup)
                }
            },
            options(),
        )?;
        let errors = Rc::new(RefCell::new(Vec::new()));
        let copy = errors.clone();
        supervisor.on_error(move |e| copy.borrow_mut().push(e.clone()));
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        assert_eq!(records.borrow().len(), 2);
        assert_eq!(records.borrow()[0].cleanups.get(), 1);
        assert!(errors.borrow().iter().any(|e|e.code==Some(Code::SupervisorError)&&e.message.contains("procB spawn")));
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn close_cancels_retry_and_dropped_waiter_does_not_cancel_cleanup() {
    run(async {
        let attempts = Rc::new(Cell::new(0));
        let copy = attempts.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                copy.set(copy.get() + 1);
                async { Err(Error::new(Code::FsError, "setup unavailable")) }
            },
            SupervisorOptions {
                restart_delay: Duration::from_secs(60),
                ..options()
            },
        )?;
        let task = tokio::task::spawn_local(runner.run());
        let opening = supervisor.open();
        until(|| attempts.get() == 1).await;
        drop(supervisor.close(false));
        assert!(opening.await.is_err());
        supervisor.close(true).await?;
        assert_eq!(attempts.get(), 1);
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn automatic_cleanup_failure_prevents_replacement() {
    run(async {
        let record = Rc::new(Run::default());
        let copy = record.clone();
        let attempts = Rc::new(Cell::new(0));
        let count = attempts.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                count.set(count.get() + 1);
                async move { setup(copy, true, false, false) }
            },
            options(),
        )?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        let child = record.children.borrow()[&ChildRole::ProcA].clone();
        child.kill().await?;
        until(|| supervisor.is_stopped()).await;
        assert_eq!(attempts.get(), 1);
        assert!(
            supervisor
                .close(false)
                .await
                .unwrap_err()
                .message
                .contains("cleanup failure")
        );
        assert!(
            record
                .children
                .borrow()
                .values()
                .all(|child| child.has_exited())
        );
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn drain_waits_for_delayed_coordinated_close_after_gate_stops() {
    run(async {
        let record = Rc::new(Run::default());
        record.close_delay.set(Duration::from_millis(20));
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        let gate = supervisor.gate().unwrap();
        let drain = supervisor.drain_cmd();
        until(|| gate.is_stopped()).await;
        assert_eq!(record.cleanups.get(), 0);
        assert!(
            record
                .children
                .borrow()
                .values()
                .all(|child| !child.has_exited())
        );
        drain.await?;
        assert_eq!(record.cleanups.get(), 1);
        assert_eq!(
            record
                .requests
                .borrow()
                .iter()
                .filter(|r| r.ends_with("/close"))
                .count(),
            3
        );
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn listener_panics_preserve_later_diagnostics_and_reentrant_close() {
    run(async {
        let record = Rc::new(Run::default());
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let diagnostics = Rc::new(RefCell::new(Vec::new()));
        supervisor.on_error(|_| panic!("error listener"));
        let copy = diagnostics.clone();
        supervisor.on_error(move |e| copy.borrow_mut().push(e.clone()));
        supervisor.on_open(|_| panic!("open listener"))?;
        let copy = supervisor.clone();
        supervisor.on_open(move |_| {
            drop(copy.close(false));
        })?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        supervisor.close(false).await?;
        task.await.unwrap();
        assert_eq!(record.cleanups.get(), 1);
        assert_eq!(diagnostics.borrow().len(), 1);
        assert_eq!(diagnostics.borrow()[0].code, Some(Code::SupervisorError));
        Ok(())
    })
}

#[test]
fn failed_drain_preserves_original_error_after_cleanup_failure() {
    run(async {
        let record = Rc::new(Run::default());
        *record.drain_error.borrow_mut() =
            Some(Error::new(Code::RepairOutside, "repair blocked drain"));
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, true, false, false) }
            },
            options(),
        )?;
        let diagnostics = Rc::new(RefCell::new(Vec::new()));
        let copy = diagnostics.clone();
        supervisor.on_error(move |e| copy.borrow_mut().push(e.clone()));
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        let error = supervisor.drain_cmd().await.unwrap_err();
        assert_eq!(error.code, Some(Code::RepairOutside));
        assert_eq!(error.message, "repair blocked drain");
        assert_eq!(record.cleanups.get(), 1);
        assert!(record.children.borrow().values().all(|c| c.has_exited()));
        assert_eq!(diagnostics.borrow().len(), 1);
        assert_eq!(diagnostics.borrow()[0].message, "injected cleanup failure");
        task.await.unwrap();
        Ok(())
    })
}

#[test]
fn terminal_cleanup_errors_observe_stopped_and_reentrant_close_keeps_failure() {
    run(async {
        for stop_fails in [false, true] {
            let record = Rc::new(Run::default());
            let copy = record.clone();
            let (supervisor, runner) = Supervisor::new(
                move || {
                    let copy = copy.clone();
                    async move { setup(copy, !stop_fails, stop_fails, false) }
                },
                options(),
            )?;
            let observations = Rc::new(RefCell::new(Vec::new()));
            let copy = observations.clone();
            let reentrant = Rc::new(RefCell::new(None));
            let closing = reentrant.clone();
            let owner = supervisor.clone();
            supervisor.on_error(move |error| {
                copy.borrow_mut()
                    .push((error.message.clone(), owner.is_stopped()));
                if error.message.starts_with("injected") {
                    *closing.borrow_mut() = Some(owner.close(false));
                }
            });
            let closes = Rc::new(Cell::new(0));
            let count = closes.clone();
            supervisor.on_close(move || count.set(count.get() + 1))?;
            let task = tokio::task::spawn_local(runner.run());
            supervisor.open().await?;
            let child = record.children.borrow()[&ChildRole::Apply].clone();
            child.kill().await?;
            task.await.unwrap();
            let failure = {
                let errors = observations.borrow();
                assert_eq!(errors.len(), 2);
                assert!(!errors[0].1, "ordinary retry diagnostics stay nonterminal");
                assert!(errors[1].1, "cleanup diagnostic must observe stopped state");
                errors[1].0.clone()
            };
            let close = reentrant
                .borrow_mut()
                .take()
                .expect("listener requested close");
            assert_eq!(close.await.unwrap_err().message, failure);
            assert_eq!(supervisor.close(true).await.unwrap_err().message, failure);
            assert!(supervisor.open().await.is_err());
            assert_eq!(record.cleanups.get(), 1);
            assert_eq!(closes.get(), 0);
        }
        Ok(())
    })
}

#[test]
fn before_repair_veto_runs_after_reaping_and_cleanup_and_stops_restarts() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let record = Rc::new(Run::default());
        record.fence.set(Some(Code::RepairOutside));
        *record.repair.borrow_mut() = Some(RepairSettings {
            database_path: dir.path().into(),
            repair_pages: 8,
            repair_timeout: 500,
            rpc_timeout: 20,
            retryms: 2,
            rpc_max: 1024,
            rpc_max_bytes: 32 * 1024 * 1024,
        });
        let callbacks = Rc::new(Cell::new(0));
        let calls = callbacks.clone();
        let inspect = record.clone();
        *record.before_repair.borrow_mut() = Some(Rc::new(move |context| {
            assert_eq!(context.reason.code, Some(Code::RepairOutside));
            assert_eq!(inspect.cleanups.get(), 1);
            assert!(
                inspect
                    .children
                    .borrow()
                    .values()
                    .all(|child| child.has_exited())
            );
            calls.set(calls.get() + 1);
            Box::pin(async { Ok(false) })
        }));
        let setups = Rc::new(Cell::new(0));
        let count = setups.clone();
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                count.set(count.get() + 1);
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let task = tokio::task::spawn_local(runner.run());
        let opening = supervisor.open();
        until(|| record.held_fence.borrow().is_some()).await;
        let message = record.held_fence.borrow_mut().take().unwrap();
        record
            .gate
            .borrow()
            .as_ref()
            .unwrap()
            .receiver()
            .try_send(message)
            .unwrap();
        assert_eq!(opening.await.unwrap_err().code, Some(Code::RepairOutside));
        assert_eq!(callbacks.get(), 1);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(setups.get(), 1);
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    });
}

#[test]
fn close_stops_gate_synchronously_preempts_drain_only_when_forced_and_dropped_handle_drains_cleanly()
 {
    run(async {
        // 1. close(false) stops Gate admission synchronously before yielding.
        {
            let record = Rc::new(Run::default());
            let copy = record.clone();
            let (supervisor, runner) = Supervisor::new(
                move || {
                    let copy = copy.clone();
                    async move { setup(copy, false, false, false) }
                },
                options(),
            )?;
            let task = tokio::task::spawn_local(runner.run());
            supervisor.open().await?;
            let gate = supervisor.gate().unwrap();
            let closing = supervisor.close(false);
            assert!(
                !gate.is_open(),
                "close must stop Gate admission synchronously"
            );
            closing.await?;
            task.await.unwrap();
        }

        // 2. close(true) waits for pending drain, while close(false) preempts it.
        for forced in [false, true] {
            let record = Rc::new(Run::default());
            record.close_delay.set(Duration::from_millis(25));
            let copy = record.clone();
            let (supervisor, runner) = Supervisor::new(
                move || {
                    let copy = copy.clone();
                    async move { setup(copy, false, false, false) }
                },
                options(),
            )?;
            let task = tokio::task::spawn_local(runner.run());
            supervisor.open().await?;
            let gate = supervisor.gate().unwrap();
            let drain = supervisor.drain_cmd();
            until(|| gate.is_stopped()).await;
            let close = supervisor.close(!forced);
            if forced {
                close.await?;
                assert_eq!(drain.await.unwrap_err().code, Some(Code::NodeNotOpen));
            } else {
                drain.await?;
                close.await?;
            }
            assert_eq!(record.cleanups.get(), 1);
            task.await.unwrap();
        }

        // 3. Dropping Supervisor handle while draining finishes without spinning.
        {
            let record = Rc::new(Run::default());
            record.close_delay.set(Duration::from_millis(20));
            let copy = record.clone();
            let (supervisor, runner) = Supervisor::new(
                move || {
                    let copy = copy.clone();
                    async move { setup(copy, false, false, false) }
                },
                options(),
            )?;
            let task = tokio::task::spawn_local(runner.run());
            supervisor.open().await?;
            let drain = supervisor.drain_cmd();
            drop(supervisor);
            drain.await?;
            task.await.unwrap();
            assert_eq!(record.cleanups.get(), 1);
        }
        Ok(())
    });
}

#[test]
fn repair_setup_publishes_gate_skips_transport_error_forwarding_and_before_repair_error_observes_stopped()
 {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let records = Rc::new(RefCell::new(Vec::<Rc<Run>>::new()));
        let copy = records.clone();
        let path = dir.path().to_path_buf();
        let calls = Rc::new(Cell::new(0usize));
        let call_count = calls.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                let path = path.clone();
                let call_count = call_count.clone();
                let index = copy.borrow().len();
                async move {
                    let record = Rc::new(Run::default());
                    if index == 0 {
                        record.fence.set(Some(Code::RepairOutside));
                    }
                    *record.repair.borrow_mut() = Some(RepairSettings {
                        database_path: path,
                        repair_pages: 8,
                        repair_timeout: 500,
                        rpc_timeout: 20,
                        retryms: 2,
                        rpc_max: 1024,
                        rpc_max_bytes: 32 * 1024 * 1024,
                    });
                    *record.before_repair.borrow_mut() = Some(Rc::new(move |_| {
                        let n = call_count.get();
                        call_count.set(n + 1);
                        Box::pin(async move {
                            if n == 0 {
                                Ok(true)
                            } else {
                                Err(Error::new(Code::FsError, "before_repair failed"))
                            }
                        })
                    }));
                    copy.borrow_mut().push(record.clone());
                    setup(record, false, false, false)
                }
            },
            options(),
        )?;
        let observed = Rc::new(RefCell::new(Vec::<(String, bool)>::new()));
        let obs = observed.clone();
        let handle = supervisor.clone();
        supervisor.on_error(move |error| {
            obs.borrow_mut()
                .push((error.message.clone(), handle.is_stopped()));
        });
        let task = tokio::task::spawn_local(runner.run());
        let opening = supervisor.open();
        until(|| {
            records
                .borrow()
                .first()
                .is_some_and(|r| r.held_fence.borrow().is_some())
        })
        .await;
        let first = records.borrow()[0].clone();
        let message = first.held_fence.borrow_mut().take().unwrap();
        first
            .gate
            .borrow()
            .as_ref()
            .unwrap()
            .receiver()
            .try_send(message)
            .unwrap();
        // Wait for attempt 1 to enter repair_setup and verify supervisor.gate() is exposed.
        until(|| records.borrow().len() == 2 && supervisor.gate().is_some()).await;
        let second = records.borrow()[1].clone();
        assert!(
            second.children.borrow().is_empty(),
            "repair_setup spawns no owners"
        );
        assert!(
            supervisor.gate().is_some(),
            "supervisor.gate() must be published during repair_setup"
        );
        // Trigger transport failure during repair_setup: must not forward diagnostic,
        // and must enter prepare_auto_repair again (not spawn owners).
        second
            .failed
            .borrow_mut()
            .take()
            .unwrap()
            .send(Err(Error::new(Code::SendError, "transport lost in repair")))
            .unwrap();
        let err = opening.await.unwrap_err();
        assert_eq!(err.code, Some(Code::FsError));
        assert!(second.children.borrow().is_empty());
        assert_eq!(records.borrow().len(), 2);
        {
            let errors = observed.borrow();
            assert_eq!(
                errors.len(),
                1,
                "transport failure during repair_setup must not be forwarded"
            );
            assert_eq!(errors[0].0, "before_repair failed");
            assert!(
                errors[0].1,
                "before_repair error diagnostic must observe stopped state"
            );
        }
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    });
}

#[test]
fn supervisor_off_removes_open_close_and_error_listeners() {
    run(async {
        let record = Rc::new(Run::default());
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let open_count = Rc::new(Cell::new(0usize));
        let close_count = Rc::new(Cell::new(0usize));
        let err_count = Rc::new(Cell::new(0usize));

        let c1 = open_count.clone();
        let o1 = supervisor.on_open(move |_| c1.set(c1.get() + 1))?;
        let c2 = open_count.clone();
        let _o2 = supervisor.on_open(move |_| c2.set(c2.get() + 1))?;
        assert!(supervisor.off(o1));
        assert!(!supervisor.off(o1));

        let k1 = close_count.clone();
        let cl1 = supervisor.on_close(move || k1.set(k1.get() + 1))?;
        let k2 = close_count.clone();
        let _cl2 = supervisor.on_close(move || k2.set(k2.get() + 1))?;
        assert!(supervisor.off(cl1));

        let e1_count = err_count.clone();
        let e1 = supervisor.on_error(move |_| e1_count.set(e1_count.get() + 1));
        assert!(supervisor.off(e1));

        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        assert_eq!(open_count.get(), 1);
        supervisor.close(false).await?;
        task.await.unwrap();
        assert_eq!(close_count.get(), 1);
        assert_eq!(err_count.get(), 0);
        Ok(())
    });
}

#[test]
fn supervisor_retries_single_proc_runtime_repair_corrupt_locally_once_before_online_repair() {
    // 1. One transient single-Proc runtime RepairCorrupt recovers via local restart with 0 before_repair calls.
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let record = Rc::new(Run::default());
        record.tick_interval.set(Duration::from_millis(10));
        record.proc_b_corrupt_ticks.set(1);
        record.create_db_files_on_open.set(true);
        *record.repair.borrow_mut() = Some(RepairSettings {
            database_path: dir.path().join("node"),
            repair_pages: 4,
            repair_timeout: 5_000,
            rpc_timeout: 450,
            retryms: 50,
            rpc_max: 1024,
            rpc_max_bytes: 32 * 1024 * 1024,
        });
        let callbacks = Rc::new(Cell::new(0usize));
        let cb = callbacks.clone();
        *record.before_repair.borrow_mut() = Some(Rc::new(move |_| {
            cb.set(cb.get() + 1);
            Box::pin(async { Ok(false) })
        }));
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let opens = Rc::new(Cell::new(0usize));
        let opened = opens.clone();
        supervisor.on_open(move |_| opened.set(opened.get() + 1))?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        until(|| opens.get() >= 2).await;
        assert_eq!(callbacks.get(), 0);
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    });

    // 2. Repeated runtime Proc RepairCorrupt at the same (term, commit_seq) escalates to before_repair.
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let record = Rc::new(Run::default());
        record.tick_interval.set(Duration::from_millis(10));
        record.proc_b_corrupt_ticks.set(10);
        record.create_db_files_on_open.set(true);
        *record.repair.borrow_mut() = Some(RepairSettings {
            database_path: dir.path().join("node"),
            repair_pages: 4,
            repair_timeout: 5_000,
            rpc_timeout: 450,
            retryms: 50,
            rpc_max: 1024,
            rpc_max_bytes: 32 * 1024 * 1024,
        });
        let callbacks = Rc::new(Cell::new(0usize));
        let cb = callbacks.clone();
        *record.before_repair.borrow_mut() = Some(Rc::new(move |_| {
            cb.set(cb.get() + 1);
            Box::pin(async { Ok(false) })
        }));
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        until(|| supervisor.is_stopped()).await;
        assert_eq!(callbacks.get(), 1);
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    });
}

#[test]
fn supervisor_drains_late_repair_corrupt_when_child_exit_beats_ipc() {
    run(async {
        let record = Rc::new(Run::default());
        record.proc_b_late_open_corrupt.set(true);
        *record.repair.borrow_mut() = Some(RepairSettings {
            database_path: std::path::PathBuf::from("/tmp/monsterft-supervisor-late-corrupt"),
            repair_pages: 4,
            repair_timeout: 5_000,
            rpc_timeout: 450,
            retryms: 50,
            rpc_max: 1024,
            rpc_max_bytes: 32 * 1024 * 1024,
        });
        let callbacks = Rc::new(Cell::new(0usize));
        let cb = callbacks.clone();
        *record.before_repair.borrow_mut() = Some(Rc::new(move |_| {
            cb.set(cb.get() + 1);
            Box::pin(async { Ok(false) })
        }));
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let task = tokio::task::spawn_local(runner.run());
        assert!(supervisor.open().await.is_err());
        until(|| supervisor.is_stopped()).await;
        assert_eq!(callbacks.get(), 1);
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    });
}

#[test]
fn supervisor_clears_first_ever_after_initial_open() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("node");
        let record = Rc::new(Run::default());
        record.create_db_files_on_open.set(true);
        *record.repair.borrow_mut() = Some(RepairSettings {
            database_path: base,
            repair_pages: 8,
            repair_timeout: 5_000,
            rpc_timeout: 450,
            retryms: 50,
            rpc_max: 1024,
            rpc_max_bytes: 32 * 1024 * 1024,
        });
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            options(),
        )?;
        let opens = Rc::new(Cell::new(0usize));
        let opened = opens.clone();
        supervisor.on_open(move |_| opened.set(opened.get() + 1))?;
        let task = tokio::task::spawn_local(runner.run());
        supervisor.open().await?;
        assert_eq!(opens.get(), 1);
        record
            .failed
            .borrow_mut()
            .take()
            .unwrap()
            .send(Err(Error::new(Code::SendError, "child crash")))
            .unwrap();
        until(|| opens.get() >= 2).await;
        assert!(
            supervisor
                .gate()
                .is_some_and(|gate| gate.is_open() && !gate.repair_needed())
        );
        supervisor.close(false).await?;
        task.await.unwrap();
        Ok(())
    });
}

#[test]
fn supervisor_skips_restart_delay_on_first_online_repair() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("node");
        let record = Rc::new(Run::default());
        record.fence.set(Some(Code::RepairOutside));
        *record.repair.borrow_mut() = Some(RepairSettings {
            database_path: base,
            repair_pages: 8,
            repair_timeout: 5_000,
            rpc_timeout: 450,
            retryms: 50,
            rpc_max: 1024,
            rpc_max_bytes: 32 * 1024 * 1024,
        });
        *record.before_repair.borrow_mut() = Some(Rc::new(|_| Box::pin(async { Ok(true) })));
        let setups = Rc::new(Cell::new(0usize));
        let setup_count = setups.clone();
        let copy = record.clone();
        let (supervisor, runner) = Supervisor::new(
            move || {
                setup_count.set(setup_count.get() + 1);
                let copy = copy.clone();
                async move { setup(copy, false, false, false) }
            },
            SupervisorOptions {
                restart_delay: Duration::from_millis(200),
                ..options()
            },
        )?;
        let task = tokio::task::spawn_local(runner.run());
        let opening = supervisor.open();
        until(|| record.held_fence.borrow().is_some()).await;
        let gate = record.gate.borrow().as_ref().unwrap().clone();
        let completion = record.held_fence.borrow_mut().take().unwrap();
        let started = std::time::Instant::now();
        gate.receiver().try_send(completion).unwrap();
        until(|| setups.get() >= 2).await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(160),
            "first online repair skipped restart_delay (elapsed={elapsed:?})"
        );
        supervisor.close(false).await?;
        let _ = opening.await;
        task.await.unwrap();
        Ok(())
    });
}
