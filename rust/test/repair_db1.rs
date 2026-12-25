use monsterft::{
    error::Code,
    log::{LogEntry, SqliteLog},
    repair::{db1::RepairDb1, types::RepairSession},
    storage,
};
use rusqlite::Connection;

fn seed_log(
    path: &std::path::Path,
    generation: &[u8; 16],
    count: usize,
) -> (i64, [u8; 16], Vec<[u8; 16]>) {
    let mut log = SqliteLog::new(path, 64).unwrap();
    log.open(|db| storage::create_meta(db, generation)).unwrap();
    log.db().unwrap().execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut hashes = Vec::new();
    for i in 0..count {
        log.append(
            &LogEntry {
                term: 1,
                entry: format!("payload-{i}").into_bytes(),
            },
            None,
        )
        .unwrap();
        hashes.push(log.head_hash);
    }
    log.db().unwrap().execute_batch("COMMIT").unwrap();
    let head_seq = log.seq;
    let head_hash = log.head_hash;
    log.close().unwrap();
    (head_seq, head_hash, hashes)
}

fn session(attempt: &str, seq: i64, hash: [u8; 16]) -> RepairSession {
    RepairSession {
        target: "target".into(),
        attempt: format!("{attempt:0>32}"),
        leader: "leader".into(),
        term: 1,
        seq: Some(seq),
        hash: Some(hash),
    }
}

#[test]
fn pin_serves_verified_descending_slices_across_live_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db1");
    let generation = [5u8; 16];
    let (head_seq, head_hash, hashes) = seed_log(&path, &generation, 6);

    let helper = RepairDb1::new(&path);
    let s = session("one", head_seq, head_hash);
    helper.pin(s.clone(), &generation).unwrap();

    // Live writer prunes rows 0..3 and appends seq 6 after pin.
    {
        let mut live = SqliteLog::new(&path, 64).unwrap();
        live.open(|_| Ok(())).unwrap();
        live.db().unwrap().execute_batch("BEGIN IMMEDIATE").unwrap();
        live.prune_before(4).unwrap();
        live.append(
            &LogEntry {
                term: 2,
                entry: b"after-pin".to_vec(),
            },
            None,
        )
        .unwrap();
        live.db().unwrap().execute_batch("COMMIT").unwrap();
        live.close().unwrap();
    }

    // Pinned snapshot still serves all 6 entries (5 down to 0) cleanly.
    let first = helper.read_log(&s, head_seq, 3, 64 * 1024).unwrap();
    assert!(!first.done);
    assert_eq!(
        first.entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![5, 4, 3]
    );
    assert_eq!(first.entries[0].entry_hash, hashes[5]);

    let second = helper.read_log(&s, 2, 10, 64 * 1024).unwrap();
    assert!(second.done);
    assert_eq!(
        second.entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![2, 1, 0]
    );
    assert_eq!(second.entries[2].entry_hash, hashes[0]);

    // Out-of-range request fails with RpcIllegal.
    assert_eq!(
        helper.read_log(&s, head_seq + 1, 1, 1024).unwrap_err().code,
        Some(Code::RpcIllegal)
    );
    helper.release(&s).unwrap();
    assert_eq!(
        helper.read_log(&s, head_seq, 1, 1024).unwrap_err().code,
        Some(Code::RepairFailed)
    );
}

#[test]
fn pin_and_read_log_reject_wrong_generationeration_and_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db1");
    let generation = [8u8; 16];
    let (head_seq, head_hash, _) = seed_log(&path, &generation, 4);

    let helper = RepairDb1::new(&path);
    let s = session("bad", head_seq, head_hash);
    assert_eq!(
        helper.pin(s.clone(), &[9u8; 16]).unwrap_err().code,
        Some(Code::GenerationDiff)
    );

    helper.pin(s.clone(), &generation).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute("UPDATE raft_log SET entry=X'ff' WHERE seq=1", [])
        .unwrap();
    drop(db);

    // Pinned snapshot still sees the clean pre-tamper view.
    assert!(helper.read_log(&s, head_seq, 10, 64 * 1024).unwrap().done);
    helper.close().unwrap();

    // A new pin and read after tampering detects LogCorrupt.
    let s2 = session("bad2", head_seq, head_hash);
    helper.pin(s2.clone(), &generation).unwrap();
    assert_eq!(
        helper
            .read_log(&s2, head_seq, 10, 64 * 1024)
            .unwrap_err()
            .code,
        Some(Code::LogCorrupt)
    );
}

#[test]
fn read_log_respects_max_bytes_with_at_least_one_entry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db1");
    let generation = [3u8; 16];
    let (head_seq, head_hash, _) = seed_log(&path, &generation, 4);

    let helper = RepairDb1::new(&path);
    let s = session("bytes", head_seq, head_hash);
    helper.pin(s.clone(), &generation).unwrap();

    let slice = helper.read_log(&s, head_seq, 10, 1).unwrap();
    assert_eq!(slice.entries.len(), 1);
    assert!(!slice.done);
    assert_eq!(slice.entries[0].seq, head_seq);
}
