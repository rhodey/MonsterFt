use monsterft::{
    error::Code,
    gate::{Gate, GateOptions},
    local::StartupRequest,
    rusqlite::{Connection, OpenFlags},
    wal::{
        DEFAULT_WAL_CHECKPOINT_MS, DEFAULT_WAL_JOURNAL_BYTES, WalCheckpointer,
        configure_managed_wal, wal_checkpoint_interval, wal_journal_bytes,
    },
    wire,
};
use std::{
    cell::RefCell,
    rc::Rc,
    sync::Mutex,
    time::{Duration, Instant},
};

static ENV_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn wal_env_vars_read_and_validate() {
    let _guard = ENV_LOCK.lock().unwrap();
    let prev_ms = std::env::var("FT_WAL_CHECKPOINT_MS").ok();
    let prev_bytes = std::env::var("FT_WAL_JOURNAL_BYTES").ok();
    unsafe {
        std::env::remove_var("FT_WAL_CHECKPOINT_MS");
        std::env::remove_var("FT_WAL_JOURNAL_BYTES");
    }
    assert_eq!(
        wal_checkpoint_interval().unwrap(),
        Duration::from_millis(DEFAULT_WAL_CHECKPOINT_MS as u64)
    );
    assert_eq!(wal_journal_bytes().unwrap(), DEFAULT_WAL_JOURNAL_BYTES);

    unsafe {
        std::env::set_var("FT_WAL_CHECKPOINT_MS", "250");
        std::env::set_var("FT_WAL_JOURNAL_BYTES", "1048576");
    }
    assert_eq!(
        wal_checkpoint_interval().unwrap(),
        Duration::from_millis(250)
    );
    assert_eq!(wal_journal_bytes().unwrap(), 1_048_576);

    for bad in ["0", "-5", "abc", ""] {
        unsafe {
            std::env::set_var("FT_WAL_CHECKPOINT_MS", bad);
            std::env::set_var("FT_WAL_JOURNAL_BYTES", bad);
        }
        assert_eq!(
            wal_checkpoint_interval().unwrap_err().code,
            Some(Code::ArgumentIllegal)
        );
        assert_eq!(
            wal_journal_bytes().unwrap_err().code,
            Some(Code::ArgumentIllegal)
        );
    }

    unsafe {
        match prev_ms {
            Some(v) => std::env::set_var("FT_WAL_CHECKPOINT_MS", v),
            None => std::env::remove_var("FT_WAL_CHECKPOINT_MS"),
        }
        match prev_bytes {
            Some(v) => std::env::set_var("FT_WAL_JOURNAL_BYTES", v),
            None => std::env::remove_var("FT_WAL_JOURNAL_BYTES"),
        }
    }
}

#[test]
fn wal_checkpointer_drains_passively_around_pinned_reader() {
    let _guard = ENV_LOCK.lock().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("managed.db");

    let writer = Connection::open(&db_path).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
        .unwrap();
    configure_managed_wal(&writer).unwrap();
    let auto: i64 = writer
        .query_row("PRAGMA wal_autocheckpoint", [], |r| r.get(0))
        .unwrap();
    let limit: i64 = writer
        .query_row("PRAGMA journal_size_limit", [], |r| r.get(0))
        .unwrap();
    assert_eq!(auto, 0);
    assert_eq!(limit, DEFAULT_WAL_JOURNAL_BYTES as i64);
    writer.execute_batch("CREATE TABLE t(x BLOB);").unwrap();

    // Pin a reader snapshot before writing WAL frames.
    let reader = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let _: i64 = reader
        .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap();

    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    {
        let mut ins = writer.prepare("INSERT INTO t VALUES (?)").unwrap();
        let buf = vec![0xabu8; 4096];
        for _ in 0..64 {
            ins.execute([&buf]).unwrap();
        }
    }
    writer.execute_batch("COMMIT").unwrap();

    let (mut ckpt, mut failed) =
        WalCheckpointer::start(&db_path, Some(Duration::from_millis(25))).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        failed.try_recv().is_err(),
        "pinned reader must not fail checkpointer"
    );

    // Release reader snapshot and verify background passive checkpointing drains the WAL.
    reader.execute_batch("COMMIT").unwrap();
    drop(reader);

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut drained = false;
    while Instant::now() < deadline {
        let (busy, log, checkpointed): (i64, i64, i64) = writer
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap();
        if busy == 0 && log > 0 && log == checkpointed {
            drained = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(drained, "background checkpointer drained WAL after release");
    assert!(failed.try_recv().is_err());

    ckpt.close();
    drop(writer);
}

#[test]
fn wal_checkpointer_converges_and_truncates_post_pin_wal() {
    let _guard = ENV_LOCK.lock().unwrap();
    let prev_bytes = std::env::var("FT_WAL_JOURNAL_BYTES").ok();
    unsafe {
        std::env::set_var("FT_WAL_JOURNAL_BYTES", "1048576");
    }
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("managed.db");
    let wal_path = dir.path().join("managed.db-wal");

    let writer = Connection::open(&db_path).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
        .unwrap();
    configure_managed_wal(&writer).unwrap();
    writer
        .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, x BLOB);")
        .unwrap();

    let (mut ckpt, mut failed) =
        WalCheckpointer::start(&db_path, Some(Duration::from_millis(25))).unwrap();

    // Pin a reader snapshot so WAL grows well beyond 1 MiB.
    let reader = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let _: i64 = reader
        .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap();

    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    {
        let mut ins = writer.prepare("INSERT INTO t VALUES (?, ?)").unwrap();
        let buf = vec![0x22u8; 4096];
        for i in 0..1200i64 {
            ins.execute((i, &buf)).unwrap();
        }
    }
    writer.execute_batch("COMMIT").unwrap();
    assert!(
        std::fs::metadata(&wal_path).unwrap().len() > 1_048_576,
        "pinned WAL grew past 1 MiB limit"
    );

    // Release reader; background PASSIVE converges and writer-side maybe_finish_reset wraps & truncates to 1 MiB.
    reader.execute_batch("COMMIT").unwrap();
    drop(reader);

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut truncated = false;
    let mut next_id = 1200i64;
    let tiny = vec![0x33u8; 64];
    while Instant::now() < deadline {
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        writer
            .prepare_cached("INSERT INTO t VALUES (?, ?)")
            .unwrap()
            .execute((next_id, &tiny))
            .unwrap();
        writer.execute_batch("COMMIT").unwrap();
        next_id += 1;
        ckpt.maybe_finish_reset(&writer).unwrap();
        if std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0) <= 1_048_576 {
            truncated = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    assert!(
        truncated,
        "post-pin WAL drained off-thread, reset, and truncated to journal_size_limit"
    );
    assert!(failed.try_recv().is_err());

    ckpt.close();
    drop(writer);

    unsafe {
        match prev_bytes {
            Some(v) => std::env::set_var("FT_WAL_JOURNAL_BYTES", v),
            None => std::env::remove_var("FT_WAL_JOURNAL_BYTES"),
        }
    }
}

#[test]
fn wal_checkpointer_reports_corrupt_database_failure() {
    let _guard = ENV_LOCK.lock().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let bad_path = dir.path().join("not-a-db.db");
    std::fs::write(&bad_path, b"not a valid sqlite database header!!").unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let (mut ckpt, failed) =
            WalCheckpointer::start(&bad_path, Some(Duration::from_millis(20))).unwrap();
        let err = tokio::time::timeout(Duration::from_secs(3), failed)
            .await
            .expect("checkpointer failure delivered")
            .expect("error sent");
        assert_eq!(err.code, Some(Code::RepairCorrupt));
        ckpt.close();
    });
}

#[test]
fn gate_startup_timeout_validation_and_stage_scoping() {
    let err = Gate::new(
        "a",
        vec!["a".into(), "b".into(), "c".into()],
        Box::new(|_, _| Ok(())),
        Box::new(|_, _| Ok(())),
        GateOptions {
            startup_timeout: Some(Duration::ZERO),
            ..Default::default()
        },
    )
    .err()
    .expect("zero startup_timeout rejected");
    assert_eq!(err.code, Some(Code::ArgumentIllegal));

    // Verify `ready` stays on `local_timeout` (fails when delayed > local_timeout even with large startup_timeout)
    // while `open`, `capture`, `adopt`, `reconcile`, and `close` honor `startup_timeout`.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async {
        // 1. Slow open/capture/adopt/reconcile/close (> local_timeout, < startup_timeout) succeed
        let gate_slot: Rc<RefCell<Option<Gate>>> = Rc::new(RefCell::new(None));
        let slot_c = gate_slot.clone();
        let local_send: monsterft::local::SendFrame = Box::new(move |to, frame| {
            let msg: StartupRequest = match wire::decode_frame(&frame) {
                Ok(m) => m,
                Err(_) => {
                    // OrderedInput (`start`) frame — ACK immediately
                    let val = wire::decode_frame::<monsterft::Value>(&frame)?;
                    let cid = val
                        .as_map()
                        .unwrap()
                        .iter()
                        .find(|(k, _)| k.as_str() == Some("cid"))
                        .unwrap()
                        .1
                        .as_u64()
                        .unwrap();
                    let tick = val
                        .as_map()
                        .unwrap()
                        .iter()
                        .find(|(k, _)| k.as_str() == Some("tickCount"))
                        .unwrap()
                        .1
                        .as_i64()
                        .unwrap();
                    let reply = monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: Some(tick),
                        outputs: Some(Vec::new()),
                        selection: None,
                        state: None,
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: None,
                        append_timeout: None,
                        repair: None,
                    };
                    let g = slot_c.borrow().clone().unwrap();
                    let from = to.to_owned();
                    let rf = wire::encode_frame(&reply)?;
                    tokio::task::spawn_local(async move {
                        let _ = g.on_receive(rf, Some(&from));
                    });
                    return Ok(());
                }
            };
            let g = slot_c.borrow().clone().unwrap();
            let from = to.to_owned();
            let (delay_ms, reply) = match msg {
                StartupRequest::Hello { cid, .. } => (
                    0,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: None,
                        state: None,
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: None,
                        append_timeout: Some(1500),
                        repair: None,
                    },
                ),
                StartupRequest::Open { cid, .. } => (75, monsterft::local::LocalReply::ack(cid)),
                StartupRequest::Capture { cid } => (
                    75,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: Some(monsterft::storage::Capture {
                            state: [0u8; 16],
                            receipt: [0u8; 16],
                            donor: monsterft::storage::ProcRole::A,
                        }),
                        state: None,
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: None,
                        append_timeout: None,
                        repair: None,
                    },
                ),
                StartupRequest::Adopt { cid } => (75, monsterft::local::LocalReply::ack(cid)),
                StartupRequest::Reconcile { cid } => (
                    75,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: None,
                        state: Some([0u8; 16]),
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: None,
                        append_timeout: None,
                        repair: None,
                    },
                ),
                StartupRequest::Ready { cid } => (
                    0,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: None,
                        state: None,
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: Some(4),
                        append_timeout: None,
                        repair: None,
                    },
                ),
                StartupRequest::Close { cid } => (75, monsterft::local::LocalReply::ack(cid)),
            };
            let rf = wire::encode_frame(&reply)?;
            tokio::task::spawn_local(async move {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let _ = g.on_receive(rf, Some(&from));
            });
            Ok(())
        });

        let (gate, driver) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            local_send,
            GateOptions {
                tick_interval: Duration::from_secs(10),
                local_timeout: Duration::from_millis(40),
                apply_timeout: Some(Duration::from_millis(100)),
                startup_timeout: Some(Duration::from_millis(300)),
                ..Default::default()
            },
        )
        .unwrap();
        *gate_slot.borrow_mut() = Some(gate.clone());
        let drv = tokio::task::spawn_local(driver.run());
        gate.open()
            .await
            .expect("slow open/capture/adopt/reconcile succeed under startup_timeout");
        gate.close()
            .await
            .expect("slow close succeeds under startup_timeout");
        drv.abort();
        let _ = drv.await;

        // 2. Slow `ready` (> local_timeout) must fail with LOCAL_TIMEOUT even when startup_timeout is large
        let gate_slot2: Rc<RefCell<Option<Gate>>> = Rc::new(RefCell::new(None));
        let slot2 = gate_slot2.clone();
        let local_send2: monsterft::local::SendFrame = Box::new(move |to, frame| {
            let msg: StartupRequest = wire::decode_frame(&frame)?;
            let g = slot2.borrow().clone().unwrap();
            let from = to.to_owned();
            let (delay_ms, reply) = match msg {
                StartupRequest::Hello { cid, .. } => (
                    0,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: None,
                        state: None,
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: None,
                        append_timeout: Some(1500),
                        repair: None,
                    },
                ),
                StartupRequest::Capture { cid } => (
                    0,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: Some(monsterft::storage::Capture {
                            state: [0u8; 16],
                            receipt: [0u8; 16],
                            donor: monsterft::storage::ProcRole::A,
                        }),
                        state: None,
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: None,
                        append_timeout: None,
                        repair: None,
                    },
                ),
                StartupRequest::Reconcile { cid } => (
                    0,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: None,
                        state: Some([0u8; 16]),
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: None,
                        append_timeout: None,
                        repair: None,
                    },
                ),
                StartupRequest::Ready { cid } => (
                    120,
                    monsterft::local::LocalReply::Ack {
                        cid,
                        tick_count: None,
                        outputs: None,
                        selection: None,
                        state: None,
                        receipt: None,
                        outcomes: None,
                        patchset_hash: None,
                        page_count: Some(4),
                        append_timeout: None,
                        repair: None,
                    },
                ),
                StartupRequest::Open { cid, .. }
                | StartupRequest::Adopt { cid }
                | StartupRequest::Close { cid } => (0, monsterft::local::LocalReply::ack(cid)),
            };
            let rf = wire::encode_frame(&reply)?;
            tokio::task::spawn_local(async move {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let _ = g.on_receive(rf, Some(&from));
            });
            Ok(())
        });

        let (gate2, driver2) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            local_send2,
            GateOptions {
                tick_interval: Duration::from_secs(10),
                local_timeout: Duration::from_millis(40),
                apply_timeout: Some(Duration::from_millis(100)),
                startup_timeout: Some(Duration::from_millis(500)),
                ..Default::default()
            },
        )
        .unwrap();
        *gate_slot2.borrow_mut() = Some(gate2.clone());
        let drv2 = tokio::task::spawn_local(driver2.run());
        let err = gate2
            .open()
            .await
            .expect_err("slow ready must hit local_timeout");
        assert_eq!(err.code, Some(Code::LocalTimeout));
        let _ = gate2.close().await;
        drv2.abort();
        let _ = drv2.await;
    });
}
