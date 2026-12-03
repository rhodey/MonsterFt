use monsterft::{
    error::Code,
    repair::{
        db1::RepairDb1,
        pages::{RepairImage, db1_digest},
        types::RepairSession,
    },
    storage,
};
use rusqlite::Connection;

fn session(attempt: &str) -> RepairSession {
    RepairSession {
        target: "target".into(),
        attempt: format!("{attempt:0>32}"),
        leader: "leader".into(),
        term: 1,
        seq: Some(1),
        hash: Some([1; 16]),
    }
}
fn seed(path: &std::path::Path) -> Connection {
    let db = Connection::open(path).unwrap();
    db.execute_batch(
        "PRAGMA page_size=1024; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; BEGIN IMMEDIATE",
    )
    .unwrap();
    storage::create_meta(&db, &[1; 16]).unwrap();
    db.execute_batch("CREATE TABLE data(id INTEGER PRIMARY KEY,value BLOB)")
        .unwrap();
    for id in 0..100 {
        db.execute(
            "INSERT INTO data VALUES(?,?)",
            rusqlite::params![id, vec![id as u8; 5000]],
        )
        .unwrap();
    }
    db.execute_batch("COMMIT").unwrap();
    db
}

#[tokio::test(flavor = "current_thread")]
async fn preparation_retains_failures_until_ordered_finish() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("missing");
    let helper = RepairDb1::new(&path);
    let session = session("one");
    helper.pin(session.clone()).unwrap();
    assert!(helper.prepare(&session).await);
    assert_eq!(
        helper.finish_prepare().unwrap().unwrap_err().code,
        Some(Code::SqliteError)
    );
    assert!(helper.finish_prepare().is_none());
    helper.release(&session).unwrap();
    assert!(!helper.prepare(&session).await);
}

#[tokio::test(flavor = "current_thread")]
async fn release_suppresses_old_preparation_and_does_not_close_a_new_session() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("db");
    let _db = seed(&path);
    let helper = RepairDb1::new(&path);
    let old = session("old");
    let new = session("new");
    helper.pin(old.clone()).unwrap();
    let pending = helper.prepare(&old);
    helper.release(&old).unwrap();
    helper.pin(new.clone()).unwrap();
    assert!(!pending.await);
    assert!(helper.finish_prepare().is_none());
    assert!(helper.prepare(&new).await);
    assert!(helper.finish_prepare().unwrap().is_ok());
    helper.release(&old).unwrap();
    assert!(helper.read(&new, 1, 1).is_ok());
    helper.release(&new).unwrap();
    helper.pin(new.clone()).unwrap();
    assert!(!helper.prepare(&new).await);
}

#[tokio::test(flavor = "current_thread")]
async fn db1_batches_pin_before_later_writes_and_retry_without_double_hashing() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("db");
    let db = seed(&path);
    let helper = RepairDb1::new(&path);
    let session = session("one");
    helper.pin(session.clone()).unwrap();
    let reference = RepairImage::pin(&path, false).unwrap();
    let expected = db1_digest(&reference, &|| Ok(())).await.unwrap();
    db.execute("INSERT INTO data VALUES(999,?)", [vec![42; 10_000]])
        .unwrap();
    assert!(helper.prepare(&session).await);
    let info = helper.finish_prepare().unwrap().unwrap();
    assert_eq!(info, reference.info());
    let first = helper.read(&session, 1, 7).unwrap();
    assert_eq!(helper.read(&session, 1, 7).unwrap(), first);
    assert_eq!(
        helper.read(&session, 10, 1).unwrap_err().code,
        Some(Code::RpcIllegal)
    );
    let mut start = 8;
    let mut final_digest = None;
    while start <= info.page_count {
        let count = 7.min(info.page_count - start + 1);
        let batch = helper.read(&session, start, count).unwrap();
        assert_eq!(helper.read(&session, start, count).unwrap(), batch);
        if let Some(complete) = batch.complete {
            final_digest = Some(complete.digest);
        }
        start += count;
    }
    assert_eq!(final_digest, Some(expected));
    helper.close().unwrap();
    assert_eq!(
        helper.read(&session, 1, 1).unwrap_err().code,
        Some(Code::RepairFailed)
    );
}
