use bytes::Bytes;
use monsterft::{
    Value,
    apply::{Apply, ApplyContext, apply_async, apply_sync},
    error::{Code, Error},
    protocol::{Execute, Outcome},
    rusqlite::Connection,
};
use std::{cell::RefCell, rc::Rc};

fn request(seq: i64, items: &[&[u8]]) -> Execute {
    Execute {
        repair_complete: None,
        cid: rpc_id(format!("execute-{seq}")),
        tick_count: seq + 1,
        term: 1,
        seq,
        entry_hash: [seq as u8 + 1; 16],
        items: if seq == 0 {
            None
        } else {
            Some(items.iter().map(|x| Bytes::copy_from_slice(x)).collect())
        },
        match_index: if seq == 0 { None } else { Some(vec![-1; 3]) },
        scrub: None,
        defer_commit: None,
    }
}
fn initialize_locals(path: &std::path::Path) {
    use monsterft::storage::{ProcRole, ProtocolStore};
    for role in ProcRole::ALL {
        let mut store = ProtocolStore::new(role, path).unwrap();
        store.open(&[1; 16]).unwrap();
        store.close().unwrap();
    }
}
fn setup(db: &Connection) -> monsterft::error::Result<Value> {
    db.execute_batch("CREATE TABLE counter(id INTEGER PRIMARY KEY, value INTEGER NOT NULL); INSERT INTO counter VALUES(1,0)")?;
    Ok(Value::Nil)
}

#[tokio::test(flavor = "current_thread")]
async fn startup_lock_is_reported_without_requesting_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let paths = monsterft::storage::database_paths(&path).unwrap();
    let locked = Connection::open(&paths.apply).unwrap();
    locked.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let mut apply = Apply::new("a", &path, apply_sync(|_, _, _| Ok(Value::Nil))).unwrap();
    apply.hello([1; 16]).unwrap();
    let error = apply.open().unwrap_err();
    assert_eq!(error.code, Some(Code::SqliteError));
    assert_eq!(error.sql_code.unwrap() & 0xff, 5);
    assert_eq!(apply.fatal_error().unwrap().code, error.code);
    assert!(apply.is_stopped());
}

#[tokio::test(flavor = "current_thread")]
async fn atomic_receipt_rejections_and_no_reexecution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let warnings = Rc::new(RefCell::new(Vec::new()));
    let warnings2 = warnings.clone();
    let calls = Rc::new(RefCell::new(Vec::new()));
    let calls2 = calls.clone();
    let owner_thread = std::thread::current().id();
    let callback = apply_sync(
        move |db: &Connection, command: Option<&[u8]>, ctx: &ApplyContext| {
            assert_eq!(std::thread::current().id(), owner_thread);
            calls2.borrow_mut().push((ctx.seq, ctx.index));
            let Some(command) = command else {
                return setup(db);
            };
            db.execute("UPDATE counter SET value=value+1", [])?;
            if command == b"reject" {
                return Err(Error {
                    message: "no thanks".into(),
                    code: Some(Code::Other(71)),
                    sql_code: None,
                    stack: Some("shared application stack".into()),
                });
            }
            Ok(db
                .query_row("SELECT value FROM counter", [], |row| row.get::<_, i64>(0))?
                .into())
        },
    );
    let mut apply = Apply::new("one", &path, callback).unwrap();
    apply
        .diagnostics()
        .on_warn(move |e| warnings2.borrow_mut().push(e.clone()));
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let result = apply
        .execute(request(1, &[b"ok", b"reject", b"ok"]))
        .await
        .unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-1"),
            tick_count: 3,
            seq: 1,
            entry_hash: [2; 16],
        })
        .unwrap();
    assert_eq!(result.outcomes[0], Outcome::Fulfilled(1.into()));
    assert_eq!(result.outcomes[2], Outcome::Fulfilled(2.into()));
    let Outcome::Rejected(error) = &result.outcomes[1] else {
        panic!("expected rejection");
    };
    assert_eq!(error.code, Some(Code::Other(71)));
    assert_eq!(error.stack.as_deref(), Some("shared application stack"));
    assert_eq!(warnings.borrow().len(), 1);
    assert!(apply.is_open());
    let db = Connection::open(format!("{}2", path.display())).unwrap();
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        db.query_row("SELECT seq FROM monsterft_meta_apply", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    apply.close().unwrap();
    let mut reopened = Apply::new(
        "one",
        &path,
        apply_sync(|_, _, _| panic!("must not reexecute committed receipt")),
    )
    .unwrap();
    reopened.hello([2; 16]).unwrap();
    reopened.open().unwrap();
    reopened.ready().unwrap();
    assert_eq!(
        reopened
            .execute(request(1, &[b"ok"]))
            .await
            .unwrap_err()
            .code,
        Some(Code::MonsterIllegal)
    );
    assert!(reopened.is_stopped());
}

#[tokio::test(flavor = "current_thread")]
async fn async_callback_is_local_and_stop_prevents_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let local = Rc::new(RefCell::new(0));
    let capture = local.clone();
    let thread = std::thread::current().id();
    let entered = Rc::new(tokio::sync::Notify::new());
    let released = Rc::new(tokio::sync::Notify::new());
    let callback_entered = entered.clone();
    let callback_released = released.clone();
    let callback = apply_async(
        async move |db: &Connection, command: Option<&[u8]>, _: &ApplyContext| {
            if command.is_none() {
                return setup(db);
            }
            db.execute("UPDATE counter SET value=99", [])?;
            callback_entered.notify_one();
            callback_released.notified().await;
            *capture.borrow_mut() += 1;
            assert_eq!(std::thread::current().id(), thread);
            Ok(Value::Nil)
        },
    );
    let mut apply = Apply::new("one", &path, callback).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let stop = apply.stop_handle();
    let order = Rc::new(RefCell::new(Vec::new()));
    let errors = order.clone();
    let closes = order.clone();
    apply.diagnostics().on_error(move |_| {
        assert!(stop.is_stopped());
        errors.borrow_mut().push("error");
    });
    apply
        .diagnostics()
        .on_close(move || closes.borrow_mut().push("close"));
    let stop = apply.stop_handle();
    let execute = apply.execute(request(1, &[b"ok"]));
    let cancel = async {
        entered.notified().await;
        stop.stop();
        released.notify_one();
    };
    let (result, ()) = tokio::join!(execute, cancel);
    assert!(result.is_err());
    assert_eq!(*local.borrow(), 1);
    assert_eq!(*order.borrow(), vec!["close"]);
    let db = Connection::open(format!("{}2", path.display())).unwrap();
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT seq FROM monsterft_meta_apply", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn callback_panic_is_terminal_and_error_precedes_close() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let mut apply = Apply::new(
        "one",
        &path,
        apply_async(
            async |db: &Connection, command: Option<&[u8]>, _: &ApplyContext| {
                if command.is_none() {
                    return setup(db);
                }
                db.execute("UPDATE counter SET value=99", [])?;
                tokio::task::yield_now().await;
                panic!("application panic");
            },
        ),
    )
    .unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let events = Rc::new(RefCell::new(Vec::new()));
    let errors = events.clone();
    let closes = events.clone();
    let stop = apply.stop_handle();
    apply
        .diagnostics()
        .on_error(|_| panic!("first diagnostic listener fails"));
    apply.diagnostics().on_error(move |error| {
        assert!(stop.is_stopped());
        assert!(error.message.contains("application panic"));
        errors.borrow_mut().push("error");
    });
    apply
        .diagnostics()
        .on_close(move || closes.borrow_mut().push("close"));
    assert_eq!(
        apply.execute(request(1, &[b"ok"])).await.unwrap_err().code,
        Some(Code::MonsterIllegal)
    );
    assert_eq!(*events.borrow(), vec!["error", "close"]);
    let db = Connection::open(format!("{}2", path.display())).unwrap();
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn rollback_failure_keeps_original_warning_and_reports_terminal_sqlite_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let mut apply = Apply::new(
        "one",
        &path,
        apply_sync(|db, command, _| {
            if command.is_none() {
                return setup(db);
            }
            db.execute("UPDATE counter SET value=99", [])?;
            db.execute_batch("RELEASE monsterft_item")?;
            Err(Error::new(Code::Other(71), "original callback rejection"))
        }),
    )
    .unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let warnings = Rc::new(RefCell::new(Vec::new()));
    let captured = warnings.clone();
    apply
        .diagnostics()
        .on_warn(move |error| captured.borrow_mut().push(error.clone()));
    let error = apply.execute(request(1, &[b"ok"])).await.unwrap_err();
    assert_eq!(error.code, Some(Code::SqliteError));
    assert!(error.message.contains("DB2 item rollback"));
    assert_eq!(warnings.borrow()[0].message, "original callback rejection");
    assert!(apply.is_stopped());
    let db = Connection::open(format!("{}2", path.display())).unwrap();
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn framed_owner_accepts_close_while_async_callback_waits() {
    use monsterft::{
        local::{LocalReply, Received, StartupRequest},
        rpc::ApplyRequest,
        wire,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let entered = Rc::new(tokio::sync::Notify::new());
    let released = Rc::new(tokio::sync::Notify::new());
    let callback_entered = entered.clone();
    let callback_released = released.clone();
    let apply = Apply::new(
        "one",
        &path,
        apply_async(
            async move |db: &Connection, command: Option<&[u8]>, _: &ApplyContext| {
                if command.is_none() {
                    return setup(db);
                }
                db.execute("UPDATE counter SET value=99", [])?;
                callback_entered.notify_one();
                callback_released.notified().await;
                Ok(Value::Nil)
            },
        ),
    )
    .unwrap();
    let stop = apply.stop_handle();
    let events = Rc::new(RefCell::new(Vec::new()));
    let errors = events.clone();
    let closes = events.clone();
    apply.diagnostics().on_error(move |error| {
        errors
            .borrow_mut()
            .push(format!("error: {}", error.message))
    });
    apply
        .diagnostics()
        .on_close(move || closes.borrow_mut().push("close".into()));
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let (sent, mut replies) = tokio::sync::mpsc::unbounded_channel::<LocalReply>();
    let owner = apply.run(
        rx,
        Box::new(move |to, frame| {
            assert_eq!(to, "gate");
            sent.send(wire::decode_frame(&frame)?).unwrap();
            Ok(())
        }),
    );
    let controller = async {
        for request in [
            StartupRequest::Hello {
                cid: rpc_id("hello"),
                seed: [1; 16],
            },
            StartupRequest::Open {
                cid: rpc_id("open"),
                first_ever: None,
                verify_db1: None,
            },
            StartupRequest::Ready {
                cid: rpc_id("ready"),
            },
        ] {
            tx.send(Received {
                from: "gate".into(),
                frame: wire::encode_frame(&request).unwrap(),
            })
            .await
            .unwrap();
            let reply = replies.recv().await.unwrap();
            assert_eq!(reply.cid(), request.cid());
            if matches!(request, StartupRequest::Ready { .. }) {
                assert!(
                    matches!(
                        reply,
                        LocalReply::Ack {
                            page_count: Some(3),
                            ..
                        }
                    ),
                    "ready carries the initialized DB2 page count"
                );
            }
        }
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&ApplyRequest::Execute {
                execute: request(0, &[]),
            })
            .unwrap(),
        })
        .await
        .unwrap();
        assert_eq!(replies.recv().await.unwrap().cid(), rpc_id("execute-0"));
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&ApplyRequest::Execute {
                execute: request(1, &[b"ok"]),
            })
            .unwrap(),
        })
        .await
        .unwrap();
        entered.notified().await;
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&StartupRequest::Close {
                cid: rpc_id("close"),
            })
            .unwrap(),
        })
        .await
        .unwrap();
        while !stop.is_stopped() {
            tokio::task::yield_now().await;
        }
        assert!(replies.try_recv().is_err());
        released.notify_one();
        assert_eq!(replies.recv().await.unwrap().cid(), rpc_id("close"));
        assert!(replies.recv().await.is_none());
    };
    let (result, ()) = tokio::join!(owner, controller);
    result.unwrap();
    assert_eq!(*events.borrow(), vec!["close"]);
    let db = Connection::open(format!("{}2", path.display())).unwrap();
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        db.query_row("SELECT seq FROM monsterft_meta_apply", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn scrub_returns_page_count_and_hashes_before_its_receipt_without_calling_the_application() {
    use monsterft::{
        dbpage::read_db2_range,
        protocol::{ScrubRange, ScrubResult, digest_cmd, empty_patchset_hash},
        storage,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let calls = Rc::new(RefCell::new(Vec::new()));
    let observed = calls.clone();
    let callback = apply_sync(
        move |db: &Connection, command: Option<&[u8]>, context: &ApplyContext| {
            observed.borrow_mut().push(context.seq);
            if command.is_none() {
                return setup(db);
            }
            db.execute("UPDATE counter SET value=value+1", [])?;
            Ok(Value::Nil)
        },
    );
    let mut apply = Apply::new("one", &path, callback).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let db = Connection::open(storage::database_paths(&path).unwrap().apply).unwrap();
    let page_count = db
        .query_row("PRAGMA page_count", [], |row| row.get::<_, u32>(0))
        .unwrap();
    let range = ScrubRange {
        start: 1,
        count: page_count,
        cycle_end: page_count,
    };
    db.execute_batch("BEGIN").unwrap();
    let expected = read_db2_range(&db, &range, "main").unwrap();
    let mut scrub = request(1, &[]);
    scrub.scrub = Some(range);
    let completion = apply.execute(scrub).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-1"),
            tick_count: 3,
            seq: 1,
            entry_hash: [2; 16],
        })
        .unwrap();
    let [Outcome::Fulfilled(result)] = completion.outcomes.as_slice() else {
        panic!("scrub returns one successful outcome");
    };
    let result: ScrubResult = rmpv::ext::from_value(result.clone()).unwrap();
    assert_eq!(result, expected);
    assert_eq!(calls.borrow().as_slice(), &[0]);
    assert_eq!(completion.patchset_hash, empty_patchset_hash());
    assert_eq!(
        completion.receipt.local_digest,
        Some(digest_cmd(1, 1, &empty_patchset_hash(), &completion.outcomes).unwrap())
    );
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(storage::read_apply(&db).unwrap(), completion.receipt);
    db.execute_batch("BEGIN").unwrap();
    assert_ne!(
        read_db2_range(&db, &range, "main").unwrap().digest,
        expected.digest,
        "the committed scrub receipt was written after its page hash"
    );
    db.execute_batch("ROLLBACK").unwrap();
    let mut next_req = request(2, &[b"application"]);
    next_req.tick_count = 4;
    let next_hash = next_req.entry_hash;
    apply.execute(next_req).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-2"),
            tick_count: 5,
            seq: 2,
            entry_hash: next_hash,
        })
        .unwrap();
    assert_eq!(calls.borrow().as_slice(), &[0, 2]);
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        1
    );
    apply.close().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn generation_and_tick_fences_precede_application_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let mut old = Apply::new(
        "one",
        &path,
        apply_sync(|db, cmd, _| {
            if cmd.is_none() {
                setup(db)
            } else {
                panic!("superseded callback must not execute")
            }
        }),
    )
    .unwrap();
    old.hello([1; 16]).unwrap();
    old.open().unwrap();
    old.ready().unwrap();
    old.execute(request(0, &[])).await.unwrap();
    let mut new = Apply::new("one", &path, apply_sync(|_, _, _| Ok(Value::Nil))).unwrap();
    new.hello([2; 16]).unwrap();
    new.open().unwrap();
    new.ready().unwrap();
    assert_eq!(
        old.execute(request(1, &[b"ok"])).await.unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    new.close().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn active_apply_transaction_blocks_generation_takeover_until_its_receipt_commits() {
    use monsterft::storage;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let entered = Rc::new(tokio::sync::Notify::new());
    let release = Rc::new(tokio::sync::Notify::new());
    let callback_entered = entered.clone();
    let callback_release = release.clone();
    let calls = Rc::new(RefCell::new(Vec::new()));
    let callback_calls = calls.clone();
    let callback = apply_async(
        async move |db: &Connection, command: Option<&[u8]>, ctx: &ApplyContext| {
            callback_calls.borrow_mut().push(ctx.seq);
            if command.is_none() {
                return setup(db);
            }
            assert_eq!(ctx.seq, 1, "stale generation must not reenter the callback");
            db.execute("UPDATE counter SET value=1", [])?;
            assert!(!db.is_autocommit());
            callback_entered.notify_one();
            callback_release.notified().await;
            Ok(Value::Nil)
        },
    );
    let mut old = Apply::new("one", &path, callback).unwrap();
    old.hello([1; 16]).unwrap();
    old.open().unwrap();
    old.ready().unwrap();
    old.execute(request(0, &[])).await.unwrap();
    let paths = storage::database_paths(&path).unwrap();
    let (result, ()) = tokio::join!(old.execute(request(1, &[b"once"])), async {
        entered.notified().await;
        let error = storage::open_apply_database(&path, &[2; 16]).unwrap_err();
        assert_eq!(error.code, Some(Code::SqliteError));
        assert_eq!(error.sql_code, Some(5));
        assert_eq!(
            storage::read_database(&paths.apply, storage::read_apply)
                .unwrap()
                .seq,
            0
        );
        release.notify_one();
    });
    let committed = result.unwrap().receipt;
    assert_eq!(committed.seq, 1);
    old.commit(monsterft::protocol::ApplyTx {
        cid: rpc_id("commit-1"),
        tick_count: 3,
        seq: 1,
        entry_hash: [2; 16],
    })
    .unwrap();
    let replacement = storage::open_apply_database(&path, &[3; 16]).unwrap();
    assert_eq!(storage::read_apply(&replacement).unwrap(), committed);
    let mut req2 = request(2, &[b"must not run"]);
    req2.tick_count = 4;
    assert_eq!(
        old.execute(req2).await.unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    assert_eq!(*calls.borrow(), [0, 1]);
    assert_eq!(
        replacement
            .query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn outcome_encoding_and_digest_exclude_only_shared_stack() {
    use monsterft::{protocol::digest_cmd, wire};
    let err = Error {
        message: "failure".into(),
        code: Some(Code::Other(99)),
        sql_code: Some(3),
        stack: Some("first".into()),
    };
    let a = vec![Outcome::Rejected(err.clone())];
    let mut b = a.clone();
    if let Outcome::Rejected(e) = &mut b[0] {
        e.stack = Some("second".into());
    }
    let patchset_hash = wire::checksum(b"patch");
    assert_eq!(
        digest_cmd(1, 3, &patchset_hash, &a).unwrap(),
        digest_cmd(1, 3, &patchset_hash, &b).unwrap()
    );
    assert_ne!(
        wire::encode_payload(&a).unwrap(),
        wire::encode_payload(&b).unwrap()
    );
    assert_eq!(
        wire::decode_payload::<Vec<Outcome>>(&wire::encode_payload(&a).unwrap()).unwrap(),
        a
    );
}

#[tokio::test(flavor = "current_thread")]
async fn excessively_nested_result_is_an_item_rejection_before_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let callback = apply_sync(|db, command, _| {
        if command.is_none() {
            return setup(db);
        }
        db.execute("UPDATE counter SET value=123", [])?;
        let mut value = Value::Nil;
        for _ in 0..140 {
            value = Value::Array(vec![value]);
        }
        Ok(value)
    });
    let mut apply = Apply::new("one", &path, callback).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let result = apply.execute(request(1, &[b"deep"])).await.unwrap();
    assert!(matches!(&result.outcomes[0],Outcome::Rejected(e) if e.code==Some(Code::ApplyError)));
    assert!(apply.is_open());
    let db = Connection::open(format!("{}2", path.display())).unwrap();
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    apply.close().unwrap();
}

#[test]
fn local_binary_fields_do_not_accept_integer_arrays() {
    use monsterft::{local::StartupRequest, wire};
    let value = Value::Map(vec![
        ("type".into(), "hello".into()),
        ("cid".into(), "one".into()),
        ("seed".into(), Value::Array(vec![1.into(); 16])),
    ]);
    assert!(
        wire::decode_payload::<StartupRequest>(&wire::encode_payload(&value).unwrap()).is_err()
    );
    let value = Value::Map(vec![
        ("seq".into(), 1.into()),
        ("entry_hash".into(), Value::Array(vec![1.into(); 16])),
        ("local_digest".into(), Value::Binary(vec![2; 16])),
    ]);
    assert!(
        wire::decode_payload::<monsterft::storage::Receipt>(&wire::encode_payload(&value).unwrap())
            .is_err()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn warning_listener_failure_stops_before_later_listeners_and_rolls_back() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("node");
    initialize_locals(&path);
    let calls = Rc::new(RefCell::new(0));
    let called = calls.clone();
    let mut apply = Apply::new(
        "a",
        &path,
        apply_sync(move |db, command, _| {
            if command.is_none() {
                return setup(db);
            }
            *called.borrow_mut() += 1;
            db.execute("UPDATE counter SET value=value+1", [])?;
            Err(Error::new(Code::ApplyError, "rejected item"))
        }),
    )
    .unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let events = Rc::new(RefCell::new(Vec::new()));
    apply
        .diagnostics()
        .on_warn(|_| panic!("warning listener failed"));
    let stop = apply.stop_handle();
    let observed = events.clone();
    apply.diagnostics().on_warn(move |_| {
        assert!(stop.is_stopped());
        observed.borrow_mut().push("later warning");
    });
    apply
        .diagnostics()
        .on_error(|_| panic!("error listener failed"));
    let observed = events.clone();
    apply.diagnostics().on_error(move |error| {
        assert!(error.message.contains("warning listener failed"));
        observed.borrow_mut().push("error");
    });
    let observed = events.clone();
    apply
        .diagnostics()
        .on_close(move || observed.borrow_mut().push("close"));
    let error = apply
        .execute(request(1, &[b"first", b"must not run"]))
        .await
        .unwrap_err();
    assert!(error.message.contains("warning listener failed"));
    assert!(apply.is_stopped());
    assert_eq!(*calls.borrow(), 1);
    assert_eq!(*events.borrow(), vec!["error", "later warning", "close"]);
    assert_eq!(apply.fatal_error().unwrap(), &error);
    let db = Connection::open(format!("{}2", path.display())).unwrap();
    assert_eq!(
        db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(monsterft::storage::read_apply(&db).unwrap().seq, 0);
}

fn rpc_id(value: impl AsRef<str>) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.as_ref().bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}

#[tokio::test(flavor = "current_thread")]
async fn startup_sqlite_busy_replies_with_sqlite_error_and_stopped_run_skips_queued_work() {
    use monsterft::{
        local::{LocalReply, Received, SendFrame, StartupRequest},
        wire,
    };
    use tokio::sync::mpsc;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    // Pre-create DB2 and hold an EXCLUSIVE lock so open() hits SQLITE_BUSY.
    let db2_path = format!("{}2", path.display());
    let locker = Connection::open(&db2_path).unwrap();
    locker.execute_batch("BEGIN EXCLUSIVE").unwrap();

    let apply = Apply::new("node", &path, apply_sync(|_, _, _| Ok(Value::Nil))).unwrap();
    let replies = Rc::new(RefCell::new(Vec::<LocalReply>::new()));
    let seen = replies.clone();
    let send: SendFrame = Box::new(move |_to, frame| {
        seen.borrow_mut().push(wire::decode_frame(&frame)?);
        Ok(())
    });
    let (tx, rx) = mpsc::channel(4);
    tx.send(Received {
        from: "gate".into(),
        frame: wire::encode_frame(&StartupRequest::Hello {
            cid: rpc_id("h"),
            seed: [1; 16],
        })
        .unwrap(),
    })
    .await
    .unwrap();
    tx.send(Received {
        from: "gate".into(),
        frame: wire::encode_frame(&StartupRequest::Open {
            cid: rpc_id("o"),
            first_ever: None,
            verify_db1: None,
        })
        .unwrap(),
    })
    .await
    .unwrap();
    let err = apply.run(rx, send).await.unwrap_err();
    assert_eq!(err.code, Some(Code::SqliteError));
    assert!(
        replies.borrow().iter().any(|r| matches!(
            r,
            LocalReply::Err {
                error: Error {
                    code: Some(Code::SqliteError),
                    ..
                },
                ..
            }
        )),
        "startup SQLITE_BUSY must still send LocalReply::Err to Gate, got: {:?}",
        replies.borrow()
    );
    drop(locker);

    // An already-stopped Apply in run() must not process queued messages.
    let path2 = dir.path().join("db-stopped");
    let apply = Apply::new("node", &path2, apply_sync(|_, _, _| Ok(Value::Nil))).unwrap();
    apply.stop_handle().stop();
    let replies = Rc::new(RefCell::new(Vec::<LocalReply>::new()));
    let seen = replies.clone();
    let send: SendFrame = Box::new(move |_to, frame| {
        seen.borrow_mut().push(wire::decode_frame(&frame)?);
        Ok(())
    });
    let (tx, rx) = mpsc::channel(2);
    tx.send(Received {
        from: "gate".into(),
        frame: wire::encode_frame(&StartupRequest::Hello {
            cid: rpc_id("h2"),
            seed: [2; 16],
        })
        .unwrap(),
    })
    .await
    .unwrap();
    apply.run(rx, send).await.unwrap();
    assert!(replies.borrow().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_sqlite_corruption_during_callback_promotes_to_repair_corrupt_without_item_rejection()
 {
    use monsterft::{
        local::{LocalReply, Received, SendFrame},
        rpc::ApplyRequest,
        wire,
    };
    use tokio::sync::mpsc;

    for sql_code in [10i32, 11, 26] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let calls = Rc::new(RefCell::new(0usize));
        let called = calls.clone();
        let mut apply = Apply::new(
            "node",
            &path,
            apply_sync(move |db, command, _| {
                if command.is_none() {
                    return setup(db);
                }
                *called.borrow_mut() += 1;
                db.execute("UPDATE counter SET value=value+1", [])?;
                let mut err = Error::new(
                    Code::SqliteError,
                    format!("injected sqlite corruption {sql_code}"),
                );
                err.sql_code = Some(sql_code);
                Err(err)
            }),
        )
        .unwrap();
        apply.hello([1; 16]).unwrap();
        apply.open().unwrap();
        apply.ready().unwrap();
        apply.execute(request(0, &[])).await.unwrap();
        let replies = Rc::new(RefCell::new(Vec::<LocalReply>::new()));
        let seen = replies.clone();
        let send: SendFrame = Box::new(move |_to, frame| {
            seen.borrow_mut().push(wire::decode_frame(&frame)?);
            Ok(())
        });
        let (tx, rx) = mpsc::channel(4);
        let exec_req = request(1, &[b"first", b"second"]);
        let exec_cid = exec_req.cid;
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&ApplyRequest::Execute { execute: exec_req }).unwrap(),
        })
        .await
        .unwrap();
        let err = apply.run(rx, send).await.unwrap_err();
        assert_eq!(err.code, Some(Code::RepairCorrupt), "sql_code={sql_code}");
        assert_eq!(err.sql_code, Some(sql_code), "sql_code={sql_code}");
        assert_eq!(
            *calls.borrow(),
            1,
            "second item must not run after corruption"
        );
        assert!(
            matches!(
                replies.borrow().last().unwrap(),
                LocalReply::Err {
                    cid,
                    error: Error {
                        code: Some(Code::RepairCorrupt),
                        sql_code: Some(seen_sql),
                        ..
                    },
                    ..
                } if cid == &exec_cid && *seen_sql == sql_code
            ),
            "best-effort ERR reply with RepairCorrupt expected, got: {:?}",
            replies.borrow()
        );
        let db = Connection::open(format!("{}2", path.display())).unwrap();
        assert_eq!(
            db.query_row("SELECT value FROM counter", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0,
            "corrupted batch must roll back"
        );
        assert_eq!(monsterft::storage::read_apply(&db).unwrap().seq, 0);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn fatal_err_reply_and_db2_close_precede_error_listeners() {
    use monsterft::{
        local::{LocalReply, Received, SendFrame, StartupRequest},
        rpc::ApplyRequest,
        wire,
    };
    use tokio::sync::mpsc;

    // 1. Runtime execution failure (RepairCorrupt): DB2 closes & ERR reply sends before on_error.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut apply = Apply::new(
        "node",
        &path,
        apply_sync(move |db, command, _| {
            if command.is_none() {
                return setup(db);
            }
            db.execute("UPDATE counter SET value=value+1", [])?;
            let mut err = Error::new(Code::SqliteError, "corrupt page");
            err.sql_code = Some(11);
            Err(err)
        }),
    )
    .unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();

    let order = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let db2_path = format!("{}2", path.display());
    let seen = order.clone();
    apply.diagnostics().on_error(move |error| {
        assert_eq!(error.code, Some(Code::RepairCorrupt));
        // DB2 write transaction & connection must already be closed before on_error runs.
        let check = Connection::open(&db2_path).unwrap();
        check.execute_batch("BEGIN EXCLUSIVE; ROLLBACK;").unwrap();
        seen.borrow_mut().push("error");
    });
    let seen = order.clone();
    apply
        .diagnostics()
        .on_close(move || seen.borrow_mut().push("close"));
    let seen = order.clone();
    let send: SendFrame = Box::new(move |_to, frame| {
        let reply: LocalReply = wire::decode_frame(&frame)?;
        assert!(matches!(
            reply,
            LocalReply::Err {
                error: Error {
                    code: Some(Code::RepairCorrupt),
                    ..
                },
                ..
            }
        ));
        seen.borrow_mut().push("reply");
        Ok(())
    });
    let (tx, rx) = mpsc::channel(2);
    tx.send(Received {
        from: "gate".into(),
        frame: wire::encode_frame(&ApplyRequest::Execute {
            execute: request(1, &[b"boom"]),
        })
        .unwrap(),
    })
    .await
    .unwrap();
    assert_eq!(
        apply.run(rx, send).await.unwrap_err().code,
        Some(Code::RepairCorrupt)
    );
    assert_eq!(*order.borrow(), vec!["reply", "error", "close"]);

    // 2. Startup failure (Open before Hello): ERR reply sends before on_error.
    let path2 = dir.path().join("db2");
    let apply = Apply::new("node", &path2, apply_sync(|_, _, _| Ok(Value::Nil))).unwrap();
    let order = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let seen = order.clone();
    apply.diagnostics().on_error(move |error| {
        assert_eq!(error.code, Some(Code::MonsterIllegal));
        seen.borrow_mut().push("error");
    });
    let seen = order.clone();
    apply
        .diagnostics()
        .on_close(move || seen.borrow_mut().push("close"));
    let seen = order.clone();
    let send: SendFrame = Box::new(move |_to, frame| {
        let reply: LocalReply = wire::decode_frame(&frame)?;
        assert!(matches!(
            reply,
            LocalReply::Err {
                error: Error {
                    code: Some(Code::MonsterIllegal),
                    ..
                },
                ..
            }
        ));
        seen.borrow_mut().push("reply");
        Ok(())
    });
    let (tx, rx) = mpsc::channel(2);
    tx.send(Received {
        from: "gate".into(),
        frame: wire::encode_frame(&StartupRequest::Open {
            cid: rpc_id("o"),
            first_ever: None,
            verify_db1: None,
        })
        .unwrap(),
    })
    .await
    .unwrap();
    assert_eq!(
        apply.run(rx, send).await.unwrap_err().code,
        Some(Code::MonsterIllegal)
    );
    assert_eq!(*order.borrow(), vec!["reply", "error", "close"]);
}

#[tokio::test(flavor = "current_thread")]
async fn scrub_flushes_pcache_to_detect_disk_flip() {
    use monsterft::{protocol::ScrubRange, storage};
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let callback = apply_sync(|db, command, _| {
        if command.is_none() {
            db.execute_batch("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT) STRICT")?;
            return Ok(Value::Nil);
        }
        let body = "A".repeat(200);
        db.execute("INSERT INTO blobs VALUES (1, ?)", [body])?;
        let len: i64 = db.query_row("SELECT length(body) FROM blobs WHERE id = 1", [], |r| {
            r.get(0)
        })?;
        Ok(len.into())
    });
    let mut apply = Apply::new("one", &path, callback).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();
    let req1 = request(1, &[b"insert"]);
    let hash1 = req1.entry_hash;
    apply.execute(req1).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-1"),
            tick_count: 3,
            seq: 1,
            entry_hash: hash1,
        })
        .unwrap();

    let paths = storage::database_paths(&path).unwrap();
    let (page_size, root_page, page_count): (usize, u32, u32) = {
        let helper = rusqlite::Connection::open(&paths.apply).unwrap();
        let _: (i64, i64, i64) = helper
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        let page_size: i64 = helper
            .query_row("PRAGMA page_size", [], |r| r.get(0))
            .unwrap();
        let root_page: u32 = helper
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name = 'blobs'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let page_count: u32 = helper
            .query_row("PRAGMA page_count", [], |r| r.get(0))
            .unwrap();
        (page_size as usize, root_page, page_count)
    };

    let scrub_req = |seq: i64, start: u32, count: u32| {
        let mut req = request(seq, &[]);
        req.tick_count = seq * 2;
        req.items = Some(vec![]);
        req.scrub = Some(ScrubRange {
            start,
            count,
            cycle_end: page_count,
        });
        req
    };

    let baseline = apply.execute(scrub_req(2, root_page, 1)).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-2"),
            tick_count: 5,
            seq: 2,
            entry_hash: [3; 16],
        })
        .unwrap();

    // Mutate one byte of the blobs row directly on disk in DB2 (bypassing SQLite PCache).
    let raw = std::fs::read(&paths.apply).unwrap();
    let page_start = (root_page as usize - 1) * page_size;
    let needle = vec![b'A'; 100];
    let rel = raw[page_start..page_start + page_size]
        .windows(needle.len())
        .position(|w| w == needle.as_slice())
        .expect("blobs page must be present in main DB2 file");
    let offset = (page_start + rel) as u64;
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&paths.apply)
        .unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(b"B").unwrap();
    file.sync_all().unwrap();

    // Post-flip scrub must flush PCache via PRAGMA shrink_memory and observe the on-disk byte flip.
    let s3 = scrub_req(3, root_page, 1);
    let h3 = s3.entry_hash;
    let after_flip = apply.execute(s3).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-3"),
            tick_count: 7,
            seq: 3,
            entry_hash: h3,
        })
        .unwrap();
    assert_ne!(after_flip.outcomes, baseline.outcomes);

    // Verify DB2 Page 1 is also evicted from PCache (not left pinned inside BEGIN IMMEDIATE).
    let s4 = scrub_req(4, 1, 1);
    let h4 = s4.entry_hash;
    let baseline_p1 = apply.execute(s4).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-4"),
            tick_count: 9,
            seq: 4,
            entry_hash: h4,
        })
        .unwrap();
    let raw_p1 = std::fs::read(&paths.apply).unwrap();
    let schema_needle = b"CREATE TABLE blobs";
    let p1_offset = raw_p1[100..page_size]
        .windows(schema_needle.len())
        .position(|w| w == schema_needle.as_slice())
        .map(|pos| (100 + pos) as u64)
        .expect("sqlite_schema SQL must be present on DB2 Page 1");
    file.seek(SeekFrom::Start(p1_offset)).unwrap();
    file.write_all(b"c").unwrap();
    file.sync_all().unwrap();

    let after_p1_flip = apply.execute(scrub_req(5, 1, 1)).await.unwrap();
    assert_ne!(after_p1_flip.outcomes, baseline_p1.outcomes);
}

#[test]
#[ignore = "subprocess helper for scrub_preserves_sqlite_wal_locks_across_processes"]
fn probe_db2_counter_subprocess() {
    let db_path = std::env::var("MONSTERFT_PROBE_DB2").expect("MONSTERFT_PROBE_DB2");
    let db = Connection::open(db_path).unwrap();
    let value: i64 = db
        .query_row("SELECT value FROM counter", [], |r| r.get(0))
        .unwrap();
    let receipt = monsterft::storage::read_apply(&db).unwrap();
    println!("{value},{}", receipt.seq);
    db.close().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn scrub_preserves_sqlite_wal_locks_across_processes() {
    use monsterft::{protocol::ScrubRange, storage};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node");
    initialize_locals(&path);
    let mut apply = Apply::new(
        "one",
        &path,
        apply_sync(|db, command, _| {
            if command.is_none() {
                return setup(db);
            }
            db.execute("UPDATE counter SET value=value+1", [])?;
            let count: i64 = db.query_row("SELECT value FROM counter", [], |r| r.get(0))?;
            Ok(count.into())
        }),
    )
    .unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    apply.execute(request(0, &[])).await.unwrap();

    let paths = storage::database_paths(&path).unwrap();
    let probe = || -> (i64, i64) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "probe_db2_counter_subprocess",
                "--ignored",
                "--nocapture",
            ])
            .env("MONSTERFT_PROBE_DB2", &paths.apply)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "probe subprocess failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let line = stdout
            .lines()
            .find(|line| line.contains(',') && line.chars().all(|c| c.is_ascii_digit() || c == ','))
            .unwrap_or_else(|| panic!("unexpected probe output: {stdout}"));
        let (value, seq) = line.split_once(',').unwrap();
        (value.parse().unwrap(), seq.parse().unwrap())
    };

    // Execute a scrub command (which triggers Linux posix_fadvise eviction).
    let mut scrub = request(1, &[]);
    scrub.items = Some(vec![]);
    scrub.scrub = Some(ScrubRange {
        start: 1,
        count: 1,
        cycle_end: 4,
    });
    apply.execute(scrub).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-1"),
            tick_count: 3,
            seq: 1,
            entry_hash: [2; 16],
        })
        .unwrap();

    // Another process opens and closes DB2 right after the scrub. If the scrub
    // accidentally released SQLite's POSIX fcntl locks on DB2, the probe's close()
    // would unlink -wal/-shm out from under Apply and hide all subsequent commits.
    assert_eq!(probe(), (0, 1));

    // Commit a new command after the external probe and verify a fresh subprocess
    // immediately observes the committed counter and receipt in WAL.
    let mut inc_req = request(2, &[b"inc"]);
    inc_req.tick_count = 4;
    apply.execute(inc_req).await.unwrap();
    apply
        .commit(monsterft::protocol::ApplyTx {
            cid: rpc_id("commit-2"),
            tick_count: 5,
            seq: 2,
            entry_hash: [3; 16],
        })
        .unwrap();
    assert_eq!(probe(), (1, 2));
}
