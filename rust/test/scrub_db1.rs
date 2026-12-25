use monsterft::{
    error::Code,
    log::{LogEntry, SqliteLog, compute_election_hash, entry_hash},
    repair::scrub_db1::Db1Scrubber,
    storage::{self, MetaRow, ProcRole, ProtocolStore, REPAIR_NONE},
};
use rusqlite::{Connection, params};

fn seed_store(base: &std::path::Path, count: usize) -> ([u8; 16], ProtocolStore) {
    let generation = [7u8; 16];
    let mut store = ProtocolStore::new(ProcRole::A, base, 64).unwrap();
    store.open(&generation).unwrap();
    store
        .db()
        .unwrap()
        .execute_batch("BEGIN IMMEDIATE")
        .unwrap();
    let mut last_seq = -1;
    let mut last_hash = [0u8; 16];
    for i in 0..count {
        let entry = format!("entry-{i}").into_bytes();
        let seq = store
            .log
            .append(&LogEntry { term: 1, entry }, None)
            .unwrap();
        last_seq = seq;
        last_hash = store.log.head_hash;
    }
    if count > 0 {
        let digest = [3u8; 16];
        store
            .update_meta(|row| {
                row.applied_seq = last_seq;
                row.applied_entry_hash = Some(last_hash);
                row.receipt_seq = last_seq;
                row.receipt_entry_hash = Some(last_hash);
                row.applied_local_digest = Some(digest);
                Ok(())
            })
            .unwrap();
        store.bump_rev().unwrap();
    }
    store.db().unwrap().execute_batch("COMMIT").unwrap();
    (generation, store)
}

#[test]
fn db1_scrubber_clean_multi_cycle_and_empty_log() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (generation, mut store) = seed_store(&base, 0);
    let path = store.paths.proc_a.clone();
    store.close().unwrap();

    let mut scrubber = Db1Scrubber::new(&path, Some(generation));
    let step = scrubber.step(4, 1024).unwrap();
    assert!(step.done);
    assert!(step.cycle_complete);
    assert_eq!(step.checked_rows, 0);
    assert_eq!(scrubber.completed_cycles, 1);

    let base2 = dir.path().join("node2");
    let (generation2, mut store2) = seed_store(&base2, 10);
    let path2 = store2.paths.proc_a.clone();
    store2.close().unwrap();

    let mut scrubber2 = Db1Scrubber::new(&path2, Some(generation2));
    let mut total = 0;
    let mut cycles = 0;
    for _ in 0..20 {
        let s = scrubber2.step(3, 64 * 1024).unwrap();
        total += s.checked_rows;
        if s.cycle_complete {
            cycles += 1;
            if cycles == 2 {
                break;
            }
        }
    }
    assert_eq!(cycles, 2);
    assert_eq!(total, 20);
}

#[test]
fn db1_scrubber_detects_interior_log_and_metadata_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (generation, mut store) = seed_store(&base, 8);
    let path = store.paths.proc_a.clone();
    store.close().unwrap();

    // Tamper interior entry payload without updating entry_hash.
    {
        let db = Connection::open(&path).unwrap();
        db.execute("UPDATE raft_log SET entry=X'deadbeef' WHERE seq=3", [])
            .unwrap();
    }
    let mut scrubber = Db1Scrubber::new(&path, Some(generation));
    let mut err = None;
    for _ in 0..10 {
        match scrubber.step(2, 64 * 1024) {
            Ok(_) => {}
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    assert_eq!(err.unwrap().code, Some(Code::LogCorrupt));

    // Re-seed and tamper prev_hash chain while recomputing entry_hash.
    let base2 = dir.path().join("node2");
    let (generation2, mut store2) = seed_store(&base2, 6);
    let path2 = store2.paths.proc_a.clone();
    store2.close().unwrap();
    {
        let db = Connection::open(&path2).unwrap();
        let bad_prev = [0x99u8; 16];
        let entry: Vec<u8> = db
            .query_row("SELECT entry FROM raft_log WHERE seq=2", [], |r| r.get(0))
            .unwrap();
        let new_hash = entry_hash(2, 1, &bad_prev, &entry);
        db.execute(
            "UPDATE raft_log SET prev_hash=?, entry_hash=? WHERE seq=2",
            params![bad_prev.as_slice(), new_hash.as_slice()],
        )
        .unwrap();
    }
    let mut scrubber2 = Db1Scrubber::new(&path2, Some(generation2));
    let mut err2 = None;
    for _ in 0..10 {
        match scrubber2.step(2, 64 * 1024) {
            Ok(_) => {}
            Err(e) => {
                err2 = Some(e);
                break;
            }
        }
    }
    assert_eq!(err2.unwrap().code, Some(Code::LogCorrupt));

    // Re-seed and tamper raft_election.
    let base3 = dir.path().join("node3");
    let (generation3, mut store3) = seed_store(&base3, 4);
    let path3 = store3.paths.proc_a.clone();
    store3.close().unwrap();
    {
        let db = Connection::open(&path3).unwrap();
        db.execute("UPDATE raft_election SET current_term=9 WHERE id=1", [])
            .unwrap();
    }
    let mut scrubber3 = Db1Scrubber::new(&path3, Some(generation3));
    assert_eq!(
        scrubber3.step(2, 64 * 1024).unwrap_err().code,
        Some(Code::LogCorrupt)
    );

    // Re-seed and tamper monsterft_meta.
    let base4 = dir.path().join("node4");
    let (generation4, mut store4) = seed_store(&base4, 4);
    let path4 = store4.paths.proc_a.clone();
    store4.close().unwrap();
    {
        let db = Connection::open(&path4).unwrap();
        db.execute(
            "UPDATE monsterft_meta SET scrub_cmd_count=42 WHERE id=1",
            [],
        )
        .unwrap();
    }
    let mut scrubber4 = Db1Scrubber::new(&path4, Some(generation4));
    assert_eq!(
        scrubber4.step(2, 64 * 1024).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
}

#[test]
fn db1_scrubber_handles_pruning_and_generation_diff() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (generation, mut store) = seed_store(&base, 10);
    let path = store.paths.proc_a.clone();

    let mut scrubber = Db1Scrubber::new(&path, Some(generation));
    let first = scrubber.step(2, 64 * 1024).unwrap();
    assert!(!first.done);

    // Prune past cursor_seq (currently at seq 7).
    {
        store
            .db()
            .unwrap()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap();
        store.log.prune_before(9).unwrap();
        store.bump_rev().unwrap();
        store.db().unwrap().execute_batch("COMMIT").unwrap();
    }
    let second = scrubber.step(2, 64 * 1024).unwrap();
    assert!(second.done);
    assert!(second.cycle_complete);

    // Generation mismatch returns GenerationDiff.
    let mut wrong_generation = Db1Scrubber::new(&path, Some([0x42u8; 16]));
    assert_eq!(
        wrong_generation.step(2, 64 * 1024).unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    store.close().unwrap();
}

#[test]
fn db1_scrubber_verifies_uncommitted_tail_and_raw_row_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (generation, mut store) = seed_store(&base, 3);
    let path = store.paths.proc_a.clone();

    // Append uncommitted entry seq 3.
    {
        store
            .db()
            .unwrap()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap();
        store
            .log
            .append(
                &LogEntry {
                    term: 1,
                    entry: b"tail".to_vec(),
                },
                None,
            )
            .unwrap();
        store.bump_rev().unwrap();
        store.db().unwrap().execute_batch("COMMIT").unwrap();
    }
    store.close().unwrap();

    let mut scrubber = Db1Scrubber::new(&path, Some(generation));
    let s = scrubber.step(10, 64 * 1024).unwrap();
    assert!(s.done);

    // Corrupt uncommitted tail row hash.
    {
        let db = Connection::open(&path).unwrap();
        let bad = [0x11u8; 16];
        db.execute(
            "UPDATE raft_log SET entry_hash=? WHERE seq=3",
            [bad.as_slice()],
        )
        .unwrap();
    }
    let mut scrubber2 = Db1Scrubber::new(&path, Some(generation));
    assert_eq!(
        scrubber2.step(10, 64 * 1024).unwrap_err().code,
        Some(Code::LogCorrupt)
    );

    // Sanity check helper usage for raw election/meta creation.
    let path2 = dir.path().join("raw.db");
    let mut log = SqliteLog::new(&path2, 16).unwrap();
    log.open(|db| storage::create_meta(db, &[9u8; 16])).unwrap();
    let elec_hash = compute_election_hash(2, Some("a"));
    log.db()
        .unwrap()
        .execute(
            "UPDATE raft_election SET current_term=2, voted_for='a', row_hash=? WHERE id=1",
            [elec_hash.as_slice()],
        )
        .unwrap();
    storage::write_meta_row(
        log.db().unwrap(),
        &MetaRow {
            generation: [9u8; 16],
            rev: 1,
            applied_seq: -1,
            applied_entry_hash: None,
            receipt_seq: -1,
            receipt_entry_hash: None,
            repair_state: REPAIR_NONE,
            pending_cmd_seq: None,
            pending_local_digest: None,
            applied_local_digest: None,
            scrub_next_page: 1,
            scrub_cycle_end: 0,
            scrub_cmd_count: 0,
            scrub_page_count: 0,
        },
    )
    .unwrap();
    log.close().unwrap();
    let mut scrubber3 = Db1Scrubber::new(&path2, Some([9u8; 16]));
    assert!(scrubber3.step(10, 64 * 1024).unwrap().done);
}

#[test]
#[ignore]
fn scrub_db1_idle_child() {
    loop {
        std::thread::sleep(std::time::Duration::from_secs(60));
    }
}

fn idle_child_spec() -> monsterft::supervisor::ChildSpec {
    monsterft::supervisor::ChildSpec::new(std::env::current_exe().unwrap()).args([
        "--exact",
        "scrub_db1_idle_child",
        "--ignored",
        "--nocapture",
    ])
}

async fn run_db1_scrub_e2e(corrupt_both: bool) {
    use bytes::Bytes;
    use monsterft::{
        Value,
        apply::{Apply, apply_sync},
        engine::{self, Scrub},
        error::Error,
        gate::{Gate, GateOptions},
        local::{Received, SendFrame},
        proc::{Options as ProcOptions, Proc},
        protocol::State,
        repair::types::RepairOptions,
        supervisor::{Setup, Supervisor, SupervisorOptions},
    };
    use std::{
        cell::{Cell, RefCell},
        collections::BTreeMap,
        rc::Rc,
        time::Duration,
    };
    use tokio::sync::mpsc;

    let dir = tempfile::tempdir().unwrap();
    let ids = vec!["a".to_string(), "b".to_string(), "c".to_string()];
    let routes: Rc<RefCell<BTreeMap<String, Gate>>> = Rc::new(RefCell::new(BTreeMap::new()));
    let before_repair_calls = Rc::new(Cell::new(0usize));
    let before_repair_codes: Rc<RefCell<Vec<Option<Code>>>> = Rc::new(RefCell::new(Vec::new()));
    let opens = Rc::new(Cell::new(0usize));
    let bootstrapped_peers = Rc::new(RefCell::new(std::collections::BTreeSet::new()));
    let a_first_ever = Rc::new(Cell::new(true));

    let make_owners = |id: &str,
                       base: &std::path::Path,
                       gate: &Gate,
                       ids: &[String]|
     -> (
        BTreeMap<String, mpsc::Sender<Received>>,
        Vec<tokio::task::JoinHandle<()>>,
    ) {
        let mut senders = BTreeMap::new();
        let mut handles = Vec::new();
        for role in ProcRole::ALL {
            let (tx, rx) = mpsc::channel(128);
            senders.insert(role.as_str().to_owned(), tx);
            let to_gate = gate.clone();
            let send: SendFrame =
                Box::new(move |_, frame| to_gate.on_receive(frame, Some(role.as_str())));
            let opts = ProcOptions {
                protocol: engine::Options {
                    election_timeout: 500,
                    append_timeout: 3000,
                    keep: None,
                    scrub: Some(Scrub {
                        pages: 4,
                        interval_cmd: 0,
                        interval_ms: 40,
                    }),
                    repair: RepairOptions {
                        pages: 8,
                        timeout: 10_000,
                    },
                    ..Default::default()
                },
                local_timeout: Duration::from_secs(5),
                iter_step: 1024,
            };
            let proc = Proc::new(role, id, ids.to_vec(), send, base, opts).unwrap();
            handles.push(tokio::task::spawn_local(async move {
                let _ = proc.run(rx).await;
            }));
        }
        let (apply_tx, apply_rx) = mpsc::channel(128);
        senders.insert("apply".to_owned(), apply_tx);
        let apply_gate = gate.clone();
        let apply_send: SendFrame =
            Box::new(move |_, frame| apply_gate.on_receive(frame, Some("apply")));
        let apply = Apply::new(
            id,
            base,
            apply_sync(|db, command, _| {
                if command.is_none() {
                    db.execute_batch(
                        "CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, body BLOB)",
                    )?;
                    return Ok(Value::Nil);
                }
                let data = command.unwrap();
                let id: i64 = db
                    .prepare_cached("INSERT INTO items(body) VALUES(?) RETURNING id")?
                    .query_row([data], |r| r.get(0))?;
                Ok(id.into())
            }),
        )
        .unwrap();
        handles.push(tokio::task::spawn_local(async move {
            let _ = apply.run(apply_rx, apply_send).await;
        }));
        (senders, handles)
    };

    // Start peer nodes "b" and "c" directly.
    let mut peer_drivers = Vec::new();
    let mut peer_owners = Vec::new();
    let mut peer_gates = Vec::new();
    for id in ["b", "c"] {
        let base = dir.path().join(id);
        let send_map = Rc::new(RefCell::new(
            BTreeMap::<String, mpsc::Sender<Received>>::new(),
        ));
        let send_map_clone = send_map.clone();
        let local_send: SendFrame = Box::new(move |to, frame| {
            send_map_clone
                .borrow()
                .get(to)
                .ok_or_else(|| Error::new(Code::SendError, "unknown local"))?
                .try_send(Received {
                    from: "gate".into(),
                    frame,
                })
                .map_err(|e| Error::new(Code::SendError, e.to_string()))
        });
        let net = routes.clone();
        let remote_send: SendFrame = Box::new(move |to, frame| {
            if let Some(target) = net.borrow().get(to) {
                let _ = target.on_receive(frame, None);
            }
            Ok(())
        });
        let first_ever = bootstrapped_peers.borrow_mut().insert(id.to_owned());
        let (gate, runner) = Gate::new(
            id,
            ids.clone(),
            remote_send,
            local_send,
            GateOptions {
                first_ever: Some(first_ever),
                local_timeout: Duration::from_secs(5),
                ..Default::default()
            },
        )
        .unwrap();
        let (senders, handles) = make_owners(id, &base, &gate, &ids);
        *send_map.borrow_mut() = senders;
        routes.borrow_mut().insert(id.to_owned(), gate.clone());
        peer_drivers.push(tokio::task::spawn_local(runner.run()));
        peer_owners.extend(handles);
        peer_gates.push(gate);
    }

    // Wrap node "a" in a real Supervisor.
    let a_base = dir.path().join("a");
    let sup_routes = routes.clone();
    let sup_ids = ids.clone();
    let sup_br_calls = before_repair_calls.clone();
    let sup_br_codes = before_repair_codes.clone();
    let sup_first_ever = a_first_ever.clone();
    let (supervisor, sup_runner) = Supervisor::new(
        move || {
            let base = a_base.clone();
            let ids = sup_ids.clone();
            let routes = sup_routes.clone();
            let br_calls = sup_br_calls.clone();
            let br_codes = sup_br_codes.clone();
            let first_ever = sup_first_ever.get();
            sup_first_ever.set(false);
            async move {
                let send_map = Rc::new(RefCell::new(
                    BTreeMap::<String, mpsc::Sender<Received>>::new(),
                ));
                let send_map_clone = send_map.clone();
                let local_send: SendFrame = Box::new(move |to, frame| {
                    send_map_clone
                        .borrow()
                        .get(to)
                        .ok_or_else(|| Error::new(Code::SendError, "unknown local"))?
                        .try_send(Received {
                            from: "gate".into(),
                            frame,
                        })
                        .map_err(|e| Error::new(Code::SendError, e.to_string()))
                });
                let net = routes.clone();
                let remote_send: SendFrame = Box::new(move |to, frame| {
                    if let Some(target) = net.borrow().get(to) {
                        let _ = target.on_receive(frame, None);
                    }
                    Ok(())
                });
                let (gate, runner) = Gate::new(
                    "a",
                    ids.clone(),
                    remote_send,
                    local_send,
                    GateOptions {
                        first_ever: Some(first_ever),
                        local_timeout: Duration::from_secs(5),
                        before_repair: Some(Rc::new(move |ctx| {
                            br_calls.set(br_calls.get() + 1);
                            br_codes.borrow_mut().push(ctx.reason.code);
                            Box::pin(async { Ok(false) })
                        })),
                        ..Default::default()
                    },
                )
                .unwrap();
                let (senders, mut handles) = make_owners("a", &base, &gate, &ids);
                *send_map.borrow_mut() = senders;
                routes.borrow_mut().insert("a".to_owned(), gate.clone());
                handles.push(tokio::task::spawn_local(runner.run()));
                let owned_handles = Rc::new(RefCell::new(handles));
                let cleanup_handles = owned_handles.clone();
                let cleanup_routes = routes.clone();
                let cleanup_gate = gate.clone();
                Ok(Setup::new(
                    gate,
                    [idle_child_spec(), idle_child_spec(), idle_child_spec()],
                )
                .cleanup(move || async move {
                    let _ = cleanup_gate.close().await;
                    for h in cleanup_handles.borrow_mut().drain(..) {
                        h.abort();
                    }
                    cleanup_routes.borrow_mut().remove("a");
                    Ok(())
                }))
            }
        },
        SupervisorOptions {
            restart_delay: Duration::from_millis(50),
            startup_timeout: Duration::from_secs(15),
        },
    )
    .unwrap();
    let opens_clone = opens.clone();
    supervisor
        .on_open(move |_| opens_clone.set(opens_clone.get() + 1))
        .unwrap();
    let sup_task = tokio::task::spawn_local(sup_runner.run());

    let (o1, o2, o3) = tokio::join!(
        supervisor.open(),
        peer_gates[0].open(),
        peer_gates[1].open()
    );
    o1.unwrap();
    o2.unwrap();
    o3.unwrap();

    // Wait for leader election.
    let leader_gate = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            for g in [
                supervisor.gate(),
                Some(peer_gates[0].clone()),
                Some(peer_gates[1].clone()),
            ]
            .into_iter()
            .flatten()
            {
                if g.status().state == State::Leader && g.status().commit_term == g.status().term {
                    return g;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    // Write an 8192-byte marker entry so SQLite stores it on an immutable overflow page,
    // then advance past it with 2 more entries and wait for node "a" to sync.
    let marker = vec![b'S'; 8192];
    let (seq_marker, _) = leader_gate.append(marker.into()).await.unwrap();
    let _ = leader_gate
        .append(Bytes::from_static(b"after-1"))
        .await
        .unwrap();
    let (seq_final, _) = leader_gate
        .append(Bytes::from_static(b"after-2"))
        .await
        .unwrap();
    assert!(seq_final > seq_marker);

    let a_gate = supervisor.gate().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while a_gate.status().commit_seq < seq_final {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    // Wait briefly for SYNC to commit on node "a"'s DB1s.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Checkpoint and flip 1 byte inside the immutable overflow page on disk.
    let a_paths = storage::database_paths(dir.path().join("a")).unwrap();
    let roles_to_corrupt: &[ProcRole] = if corrupt_both {
        &[ProcRole::A, ProcRole::B]
    } else {
        &[ProcRole::B]
    };
    let needle = vec![b'S'; 3000];
    for role in roles_to_corrupt {
        let p = a_paths.proc(*role);
        {
            let db = Connection::open(p).unwrap();
            let _ = db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        }
        let raw = std::fs::read(p).unwrap();
        let off = raw
            .windows(needle.len())
            .position(|w| w == needle.as_slice())
            .expect("8192-byte marker must reside on disk in overflow page");
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(p)
            .unwrap();
        use std::io::{Seek, SeekFrom, Write};
        let pos = (off + 100) as u64;
        f.seek(SeekFrom::Start(pos)).unwrap();
        f.write_all(&[raw[off + 100] ^ 0xff]).unwrap();
        f.sync_all().unwrap();
    }

    if corrupt_both {
        // Both DB1s fail full logical verification -> escalates to before_repair (online repair).
        tokio::time::timeout(Duration::from_secs(15), async {
            while before_repair_calls.get() == 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(before_repair_calls.get(), 1);
        assert_eq!(before_repair_codes.borrow()[0], Some(Code::RepairCorrupt));
    } else {
        // Single corrupt DB1 heals locally from surviving sibling WITHOUT invoking before_repair.
        tokio::time::timeout(Duration::from_secs(15), async {
            while opens.get() < 2 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(before_repair_calls.get(), 0);
        assert!(!storage::corrupt_hint_path(&a_paths.proc_b).exists());
        // Wait for healed node "a" and confirm normal commands still commit cleanly.
        let leader = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                for g in [
                    supervisor.gate(),
                    Some(peer_gates[0].clone()),
                    Some(peer_gates[1].clone()),
                ]
                .into_iter()
                .flatten()
                {
                    if g.is_open() && g.status().state == State::Leader {
                        return g;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let (post_seq, _) = leader
            .append(Bytes::from_static(b"post-heal"))
            .await
            .unwrap();
        assert!(post_seq > seq_final);
    }

    let _ = supervisor.close(false).await;
    let _ = sup_task.await;
    for g in peer_gates {
        let _ = g.close().await;
    }
    for h in peer_drivers {
        h.abort();
    }
    for h in peer_owners {
        h.abort();
    }
}

#[test]
fn db1_scrub_single_proc_overflow_corruption_heals_locally_without_online_repair() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(tokio::task::LocalSet::new().run_until(run_db1_scrub_e2e(false)));
}

#[test]
fn db1_scrub_both_procs_overflow_corruption_escalates_to_online_repair() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(tokio::task::LocalSet::new().run_until(run_db1_scrub_e2e(true)));
}
