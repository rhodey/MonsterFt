use monsterft::{
    Value,
    error::Code,
    repair::{
        db2::RepairDb2,
        pages::{Inventory, RepairImage, packed_group_digest},
        types::{RepairApplyRequest, RepairSession},
    },
    storage::{self, ProcRole, ProtocolStore, Receipt},
};
use std::path::Path;

fn field<'a>(v: &'a Value, name: &str) -> &'a Value {
    &v.as_map()
        .unwrap()
        .iter()
        .find(|(key, _)| key.as_str() == Some(name))
        .unwrap()
        .1
}
fn session(index: u8) -> RepairSession {
    RepairSession {
        target: "c".into(),
        leader: "a".into(),
        attempt: format!("{index:032}"),
        term: 1,
        seq: Some(1),
        hash: Some([index; 16]),
    }
}
fn fixture(base: &Path) -> (rusqlite::Connection, RepairDb2, Receipt) {
    for role in ProcRole::ALL {
        let mut store = ProtocolStore::new(role, base).unwrap();
        store.open(&[1; 16]).unwrap();
        store.close().unwrap();
    }
    let db = storage::open_apply_database(base, &[1; 16]).unwrap();
    db.execute_batch("BEGIN IMMEDIATE; CREATE TABLE items(id INTEGER PRIMARY KEY,v BLOB); INSERT INTO items VALUES(1,zeroblob(1500000))").unwrap();
    let receipt = Receipt {
        seq: 0,
        entry_hash: Some([7; 16]),
        local_digest: Some([8; 16]),
    };
    storage::write_receipt(&db, &receipt).unwrap();
    db.execute_batch("COMMIT").unwrap();
    (db, RepairDb2::new(base.into()), receipt)
}
async fn pin(helper: &RepairDb2, s: &RepairSession, receipt: Receipt, busy: bool) -> Value {
    let dispatch = helper.receive(
        RepairApplyRequest::RepairDb2Pin {
            cid: 1,
            session: s.clone(),
            receipt,
            pages: 8,
        },
        &[1; 16],
        busy,
    );
    match dispatch.reply {
        Some(reply) => reply,
        None => dispatch.completion.unwrap().await.unwrap(),
    }
}
async fn inventory(helper: &RepairDb2, s: &RepairSession) -> Inventory {
    let dispatch = helper.receive(
        RepairApplyRequest::RepairDb2Inventory {
            cid: 2,
            session: s.clone(),
        },
        &[1; 16],
        false,
    );
    assert_eq!(
        field(&dispatch.reply.unwrap(), "accepted").as_bool(),
        Some(true)
    );
    let completed: monsterft::repair::types::RepairInventoryNotice =
        rmpv::ext::from_value(dispatch.completion.unwrap().await.unwrap()).unwrap();
    let reply = completed.reply;
    assert!(reply.error.is_none(), "{:?}", reply.error);
    rmpv::ext::from_value(reply.result.unwrap()).unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn pin_precedes_new_writes_and_inventory_and_reads_share_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (db, helper, receipt) = fixture(&base);
    let s = session(1);
    assert_eq!(
        field(&pin(&helper, &s, receipt, false).await, "type").as_str(),
        Some("ack")
    );
    db.execute_batch("UPDATE items SET v=randomblob(1500000)")
        .unwrap();
    let old = inventory(&helper, &s).await;
    let fresh = RepairImage::pin(storage::database_paths(&base).unwrap().apply, true).unwrap();
    assert_ne!(
        old.hashes,
        fresh.inventory(8, &|| Ok(())).await.unwrap().hashes
    );
    for (group, hash) in old.hashes.iter().enumerate() {
        let dispatch = helper.receive(
            RepairApplyRequest::RepairDb2Read {
                cid: 3,
                session: s.clone(),
                group: group as u32,
            },
            &[1; 16],
            true,
        );
        let reply = match dispatch.reply {
            Some(reply) => reply,
            None => dispatch.completion.unwrap().await.unwrap(),
        };
        let start = field(&reply, "start").as_u64().unwrap() as u32;
        let count = field(&reply, "count").as_u64().unwrap() as u32;
        let kinds = field(&reply, "kinds").as_slice().unwrap();
        let pages = field(&reply, "pages").as_slice().unwrap();
        assert_eq!(start, group as u32 * 8 + 1);
        assert_eq!(
            packed_group_digest(start, count, kinds, pages).unwrap(),
            *hash
        );
    }
    assert_eq!(inventory(&helper, &s).await, old);
    helper.close().unwrap();
    fresh.close().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn receipt_digest_disagreement_is_voted_while_coordinate_mismatch_rejects_pin() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (_db, helper, receipt) = fixture(&base);
    let s = session(1);
    let mut different = receipt.clone();
    different.entry_hash = Some([2; 16]);
    assert_eq!(
        field(&pin(&helper, &s, different, false).await, "code").as_i64(),
        Some(Code::MonsterIllegal.number())
    );
    let mut different = receipt.clone();
    different.local_digest = Some([2; 16]);
    let reply = pin(&helper, &s, different, false).await;
    let actual: Receipt = rmpv::ext::from_value(field(&reply, "receipt").clone()).unwrap();
    assert_eq!(actual, receipt);
    inventory(&helper, &s).await;
    helper.close().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn release_retires_pending_inventory_and_cannot_close_newer_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (_db, helper, receipt) = fixture(&base);
    let old = session(1);
    let new = session(2);
    pin(&helper, &old, receipt.clone(), false).await;
    let dispatch = helper.receive(
        RepairApplyRequest::RepairDb2Inventory {
            cid: 2,
            session: old.clone(),
        },
        &[1; 16],
        false,
    );
    helper.release(&old).unwrap();
    assert_eq!(
        field(&pin(&helper, &old, receipt.clone(), false).await, "code").as_i64(),
        Some(Code::NodeNotOpen.number())
    );
    assert_eq!(
        field(&pin(&helper, &new, receipt, false).await, "type").as_str(),
        Some("ack")
    );
    helper.release(&old).unwrap();
    assert!(
        dispatch.completion.unwrap().await.is_none(),
        "retired inventory sends no result"
    );
    inventory(&helper, &new).await;
    helper.close().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn release_before_pin_and_unfinished_apply_reject_reader_creation() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let (_db, helper, receipt) = fixture(&base);
    let retired = session(1);
    let current = session(2);
    helper.release(&retired).unwrap();
    assert_eq!(
        field(
            &pin(&helper, &retired, receipt.clone(), false).await,
            "code"
        )
        .as_i64(),
        Some(Code::NodeNotOpen.number())
    );
    assert_eq!(
        field(&pin(&helper, &current, receipt.clone(), true).await, "code").as_i64(),
        Some(Code::MonsterIllegal.number())
    );
    assert_eq!(
        field(&pin(&helper, &current, receipt, false).await, "type").as_str(),
        Some("ack")
    );
    helper.close().unwrap();
}

async fn control_releases_reader_during_waiting_callback(close_reader: bool) {
    use bytes::Bytes;
    use monsterft::{
        apply::{Apply, ApplyContext, apply_async},
        local::{Received, StartupRequest},
        protocol::Execute,
        rpc::ApplyRequest,
        wire,
    };
    use std::{rc::Rc, time::Duration};
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("node");
    for role in ProcRole::ALL {
        let mut store = ProtocolStore::new(role, &base).unwrap();
        store.open(&[1; 16]).unwrap();
        store.close().unwrap();
    }
    let entered = Rc::new(tokio::sync::Notify::new());
    let resumed = Rc::new(tokio::sync::Notify::new());
    let callback_entered = entered.clone();
    let callback_resumed = resumed.clone();
    let apply=Apply::new("a",&base,apply_async(async move |db:&rusqlite::Connection,command:Option<&[u8]>,_:&ApplyContext| {
        match command {
            None=>db.execute_batch("CREATE TABLE counter(id INTEGER PRIMARY KEY,value INTEGER);INSERT INTO counter VALUES(1,0)")?,
            Some(b"fast")=>{db.execute("UPDATE counter SET value=1",[])?;},
            _=>{callback_entered.notify_one();callback_resumed.notified().await;},
        }
        Ok(Value::Nil)
    })).unwrap();
    let stop = apply.stop_handle();
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let (sent, mut replies) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let owner = apply.run(
        rx,
        Box::new(move |_, frame| {
            sent.send(wire::decode_frame(&frame)?).unwrap();
            Ok(())
        }),
    );
    let send = |message: Vec<u8>| {
        let tx = tx.clone();
        async move {
            tx.send(Received {
                from: "gate".into(),
                frame: Bytes::from(message),
            })
            .await
            .unwrap();
        }
    };
    let execute = |seq: i64, command: Option<&'static [u8]>| ApplyRequest::Execute {
        execute: Execute {
            cid: (seq + 10) as u64,
            tick_count: seq + 1,
            term: 1,
            seq,
            entry_hash: [seq as u8 + 1; 16],
            items: command.map(|command| vec![Bytes::from_static(command)]),
            match_index: command.map(|_| vec![-1; 3]),
            scrub: None,
            repair_complete: None,
            defer_commit: Some(seq == 2),
        },
    };
    let controller = async {
        for request in [
            StartupRequest::Hello {
                cid: 11,
                seed: [1; 16],
            },
            StartupRequest::Open {
                cid: 12,
                first_ever: None,
                verify_db1: None,
            },
            StartupRequest::Ready { cid: 13 },
        ] {
            send(wire::encode_frame(&request).unwrap().to_vec()).await;
            assert_eq!(
                field(&replies.recv().await.unwrap(), "type").as_str(),
                Some("ack")
            );
        }
        send(wire::encode_frame(&execute(0, None)).unwrap().to_vec()).await;
        replies.recv().await.unwrap();
        let db = rusqlite::Connection::open(storage::database_paths(&base).unwrap().apply).unwrap();
        db.busy_timeout(Duration::ZERO).unwrap();
        let receipt = storage::read_apply(&db).unwrap();
        let s = session(8);
        send(
            wire::encode_frame(&RepairApplyRequest::RepairDb2Pin {
                cid: 1,
                session: s.clone(),
                receipt,
                pages: 8,
            })
            .unwrap()
            .to_vec(),
        )
        .await;
        assert_eq!(
            field(&replies.recv().await.unwrap(), "type").as_str(),
            Some("ack")
        );
        send(
            wire::encode_frame(&execute(1, Some(b"fast")))
                .unwrap()
                .to_vec(),
        )
        .await;
        replies.recv().await.unwrap();
        send(
            wire::encode_frame(&execute(2, Some(b"wait")))
                .unwrap()
                .to_vec(),
        )
        .await;
        entered.notified().await;
        let checkpoint = || {
            db.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
                Ok((row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
            })
            .unwrap()
        };
        let (total, done) = checkpoint();
        assert!(done < total, "old snapshot must hold back checkpoint");
        if close_reader {
            send(
                wire::encode_frame(&StartupRequest::Close { cid: 14 })
                    .unwrap()
                    .to_vec(),
            )
            .await;
            while !stop.is_stopped() {
                tokio::task::yield_now().await;
            }
            assert!(
                replies.try_recv().is_err(),
                "close waits for callback after releasing reader"
            );
        } else {
            send(
                wire::encode_frame(&RepairApplyRequest::RepairDb2Release { cid: 3, session: s })
                    .unwrap()
                    .to_vec(),
            )
            .await;
            assert_eq!(
                field(&replies.recv().await.unwrap(), "type").as_str(),
                Some("ack")
            );
        }
        let (total, done) = checkpoint();
        assert_eq!(done, total, "reader released while callback still waits");
        if !close_reader {
            send(
                wire::encode_frame(&StartupRequest::Close { cid: 14 })
                    .unwrap()
                    .to_vec(),
            )
            .await;
            while !stop.is_stopped() {
                tokio::task::yield_now().await;
            }
        }
        resumed.notify_one();
        assert_eq!(
            field(&replies.recv().await.unwrap(), "cid").as_u64(),
            Some(14)
        );
        assert!(replies.recv().await.is_none());
        // Deferred commit: an interrupted/closed staged CMD rolls back to the last committed receipt (seq 1).
        assert_eq!(storage::read_apply(&db).unwrap().seq, 1);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(owner, controller)
    })
    .await
    .expect("control must progress while callback waits");
    result.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn release_request_closes_reader_while_apply_callback_waits() {
    control_releases_reader_during_waiting_callback(false).await;
}
#[tokio::test(flavor = "current_thread")]
async fn close_request_closes_reader_before_waiting_for_apply_callback() {
    control_releases_reader_during_waiting_callback(true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn damaged_scrub_freelist_returns_repair_error_and_waits_for_gate_shutdown() {
    use monsterft::{
        apply::{Apply, apply_sync},
        protocol::{Execute, ScrubRange},
    };
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("node");
    for role in ProcRole::ALL {
        let mut store = ProtocolStore::new(role, &base).unwrap();
        store.open(&[1; 16]).unwrap();
        store.close().unwrap();
    }
    let mut apply=Apply::new("a",&base,apply_sync(|db,command,_| {
        assert!(command.is_none());
        db.execute_batch("CREATE TABLE scratch(v BLOB);INSERT INTO scratch VALUES(zeroblob(100000));DROP TABLE scratch")?;
        Ok(Value::Nil)
    })).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply.ready().unwrap();
    let setup = Execute {
        cid: 15,
        tick_count: 1,
        term: 1,
        seq: 0,
        entry_hash: [1; 16],
        items: None,
        match_index: None,
        scrub: None,
        repair_complete: None,
        defer_commit: None,
    };
    let receipt = apply.execute(setup).await.unwrap().receipt;
    let db = rusqlite::Connection::open(storage::database_paths(&base).unwrap().apply).unwrap();
    let header: Vec<u8> = db
        .query_row("SELECT data FROM sqlite_dbpage WHERE pgno=1", [], |row| {
            row.get(0)
        })
        .unwrap();
    let trunk = u32::from_be_bytes(header[32..36].try_into().unwrap());
    assert_ne!(trunk, 0);
    let mut page: Vec<u8> = db
        .query_row(
            "SELECT data FROM sqlite_dbpage WHERE pgno=?",
            [trunk],
            |row| row.get(0),
        )
        .unwrap();
    page[4..8].copy_from_slice(&u32::MAX.to_be_bytes());
    db.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)
        .unwrap();
    db.execute(
        "INSERT INTO sqlite_dbpage(pgno,data) VALUES(?,?)",
        rusqlite::params![trunk, page],
    )
    .unwrap();
    let page_count = db
        .query_row("PRAGMA page_count", [], |row| row.get(0))
        .unwrap();
    let scrub = Execute {
        cid: 16,
        tick_count: 2,
        term: 1,
        seq: 1,
        entry_hash: [2; 16],
        items: Some(vec![]),
        match_index: Some(vec![0; 3]),
        scrub: Some(ScrubRange {
            start: 1,
            count: 1,
            cycle_end: page_count,
        }),
        repair_complete: None,
        defer_commit: None,
    };
    let error = apply.execute(scrub).await.unwrap_err();
    assert_eq!(error.code, Some(Code::RepairOutside));
    assert!(
        apply.is_open(),
        "Apply must remain available for Gate-coordinated close"
    );
    assert_eq!(storage::read_apply(&db).unwrap(), receipt);
    db.execute_batch("BEGIN IMMEDIATE;ROLLBACK").unwrap();
    apply.close().unwrap();
}
