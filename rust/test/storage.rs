use monsterft::{
    error::Code,
    log::{LogEntry, SqliteLog},
    storage::{self, ProcRole, ProtocolStore, Receipt},
};
use rusqlite::{Connection, params};
use std::path::PathBuf;

struct Locals {
    _temp: tempfile::TempDir,
    base: PathBuf,
    stores: [ProtocolStore; 2],
    apply: Connection,
}

impl Locals {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("db");
        let mut stores = ProcRole::ALL.map(|role| ProtocolStore::new(role, &base).unwrap());
        for store in &mut stores {
            store.open(&[1; 16]).unwrap();
        }
        let apply = storage::open_apply_database(&base, &[1; 16]).unwrap();
        Self {
            _temp: temp,
            base,
            stores,
            apply,
        }
    }

    fn append_all(&mut self, term: i64, entry: &[u8]) -> i64 {
        let mut seq = -1;
        for store in &mut self.stores {
            store
                .db()
                .unwrap()
                .execute_batch("BEGIN IMMEDIATE")
                .unwrap();
            seq = store
                .log
                .append(
                    &LogEntry {
                        term,
                        entry: entry.to_vec(),
                    },
                    None,
                )
                .unwrap();
            store.db().unwrap().execute_batch("COMMIT").unwrap();
        }
        seq
    }

    fn receipt(&self, seq: i64, term: i64, entry: &[u8], digest: [u8; 16]) -> Receipt {
        let entry_hash = match self.stores[0].log.get(seq).unwrap() {
            Some(row) => {
                assert_eq!(row.term, term);
                assert_eq!(row.entry, entry);
                row.entry_hash
            }
            None => monsterft::log::entry_hash(seq, term, &monsterft::log::ZERO_HASH, entry),
        };
        let receipt = Receipt {
            seq,
            entry_hash: Some(entry_hash),
            local_digest: Some(digest),
        };
        self.apply.execute_batch("BEGIN IMMEDIATE").unwrap();
        storage::write_receipt(&self.apply, &receipt).unwrap();
        self.apply.execute_batch("COMMIT").unwrap();
        receipt
    }
}

#[test]
fn paths_and_full_sync_are_preserved() {
    let locals = Locals::new();
    let paths = storage::database_paths(&locals.base).unwrap();
    assert!(paths.proc_a.ends_with("db1a"));
    assert!(paths.proc_b.ends_with("db1b"));
    assert!(paths.apply.ends_with("db2"));
    for db in locals
        .stores
        .iter()
        .map(|s| s.db().unwrap())
        .chain(std::iter::once(&locals.apply))
    {
        assert_eq!(
            db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "wal"
        );
        assert_eq!(
            db.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
    }
    assert_eq!(
        storage::database_paths(":memory:").unwrap_err().code,
        Some(Code::ArgumentIllegal)
    );
}

#[test]
fn log_batches_require_owner_transaction_and_rollback_without_partial_rows() {
    let temp = tempfile::tempdir().unwrap();
    let mut log = SqliteLog::new(temp.path().join("log")).unwrap();
    log.open(|_| Ok(())).unwrap();
    let pair = vec![
        LogEntry {
            term: 1,
            entry: b"sync".to_vec(),
        },
        LogEntry {
            term: 1,
            entry: b"cmd".to_vec(),
        },
    ];
    assert_eq!(
        log.append_batch(&pair, None).unwrap_err().code,
        Some(Code::RaftIllegal)
    );
    log.db().unwrap().execute_batch("CREATE TRIGGER fail_second BEFORE INSERT ON raft_log WHEN NEW.seq=1 BEGIN SELECT RAISE(ABORT,'injected'); END; BEGIN IMMEDIATE").unwrap();
    assert!(log.append_batch(&pair, None).is_err());
    log.db()
        .unwrap()
        .execute_batch("ROLLBACK; DROP TRIGGER fail_second")
        .unwrap();
    assert_eq!(
        log.db()
            .unwrap()
            .query_row("SELECT count(*) FROM raft_log", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(log.seq, -1);
    log.db().unwrap().execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(log.append_batch(&pair, None).unwrap(), 0);
    log.db().unwrap().execute_batch("COMMIT").unwrap();
    assert_eq!(log.seq, 1);
    assert_eq!(log.sizes(0, 2).unwrap(), vec![4, 3]);
    assert_eq!(
        log.iter(0)
            .unwrap()
            .collect::<monsterft::error::Result<Vec<_>>>()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn log_reads_validate_relevant_rows_and_gaps() {
    let mut locals = Locals::new();
    locals.append_all(1, b"0");
    locals.append_all(1, b"1");
    locals.append_all(1, b"2");
    let log = &mut locals.stores[0].log;
    log.db()
        .unwrap()
        .execute("DELETE FROM raft_log WHERE seq=1", [])
        .unwrap();
    assert_eq!(log.range(0, 2, 3).unwrap_err().code, Some(Code::LogCorrupt));
    log.db()
        .unwrap()
        .execute("UPDATE raft_log SET term=-1 WHERE seq=2", [])
        .unwrap();
    assert_eq!(log.read_head().unwrap_err().code, Some(Code::LogCorrupt));
}

#[test]
fn replacement_generation_stops_old_owners_and_does_not_change_state_digest() {
    let locals = Locals::new();
    let old = &locals.stores[0];
    let digest = storage::state_digest(&storage::read_state(old.db().unwrap()).unwrap()).unwrap();
    let mut replacement = ProtocolStore::new(ProcRole::A, &locals.base).unwrap();
    replacement.open(&[2; 16]).unwrap();
    assert_eq!(
        old.check_generation().unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    assert_eq!(
        storage::state_digest(&storage::read_state(replacement.db().unwrap()).unwrap()).unwrap(),
        digest
    );
    let replacement_apply = storage::open_apply_database(&locals.base, &[2; 16]).unwrap();
    assert_eq!(
        storage::check_generation(&locals.apply, "monsterft_generation", &[1; 16])
            .unwrap_err()
            .code,
        Some(Code::GenerationDiff)
    );
    storage::check_generation(&replacement_apply, "monsterft_generation", &[2; 16]).unwrap();
}

#[test]
fn db2_generation_is_separate_from_receipts_and_claims_preserve_shared_state() {
    let locals = Locals::new();
    let columns = locals
        .apply
        .prepare("PRAGMA table_info(monsterft_meta_apply)")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(1))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(columns, ["id", "seq", "entry_hash", "local_digest"]);
    let receipt = locals.receipt(0, 1, b"setup", [7; 16]);
    let before = storage::receipt_digest(&receipt).unwrap();
    let db1_generations = locals
        .stores
        .iter()
        .map(|store| {
            store
                .db()
                .unwrap()
                .query_row("SELECT generation FROM monsterft_meta", [], |r| {
                    r.get::<_, Vec<u8>>(0)
                })
                .unwrap()
        })
        .collect::<Vec<_>>();
    let replacement = storage::open_apply_database(&locals.base, &[9; 16]).unwrap();
    assert_eq!(storage::read_apply(&replacement).unwrap(), receipt);
    assert_eq!(
        storage::receipt_digest(&storage::read_apply(&replacement).unwrap()).unwrap(),
        before
    );
    assert_eq!(
        replacement
            .query_row("SELECT generation FROM monsterft_generation", [], |r| r
                .get::<_, Vec<u8>>(0))
            .unwrap(),
        [9; 16]
    );
    for (store, generation) in locals.stores.iter().zip(db1_generations) {
        assert_eq!(
            store
                .db()
                .unwrap()
                .query_row("SELECT generation FROM monsterft_meta", [], |r| r
                    .get::<_, Vec<u8>>(0))
                .unwrap(),
            generation
        );
    }
}

#[test]
fn invalid_db2_generation_rejects_startup_without_reseeding_established_state() {
    for damage in [
        "ALTER TABLE monsterft_generation DROP COLUMN generation",
        "DROP TABLE monsterft_generation",
        "DELETE FROM monsterft_generation",
        "UPDATE monsterft_generation SET generation=zeroblob(16)",
        "PRAGMA ignore_check_constraints=ON; UPDATE monsterft_generation SET generation=zeroblob(15)",
        "CREATE INDEX generation_copy ON monsterft_generation(generation)",
    ] {
        let mut locals = Locals::new();
        locals
            .apply
            .execute_batch("CREATE TABLE items(value TEXT); INSERT INTO items VALUES('preserved')")
            .unwrap();
        locals.apply.execute_batch(damage).unwrap();
        for store in &mut locals.stores {
            store.close().unwrap();
        }
        locals.apply.close().unwrap();
        let paths = storage::database_paths(&locals.base).unwrap();
        let before = std::fs::read(&paths.apply).unwrap();
        assert_eq!(
            storage::open_apply_database(&locals.base, &[2; 16])
                .unwrap_err()
                .code,
            Some(Code::MonsterCorrupt),
            "{damage}"
        );
        assert_eq!(std::fs::read(&paths.apply).unwrap(), before, "{damage}");
    }
}

#[test]
fn db2_pristine_initialization_requires_both_generation_and_receipt_tables() {
    for missing in [
        None,
        Some("monsterft_generation"),
        Some("monsterft_meta_apply"),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("db");
        let paths = storage::database_paths(&base).unwrap();
        let db = Connection::open(&paths.apply).unwrap();
        storage::create_apply(&db, &[1; 16]).unwrap();
        if let Some(table) = missing {
            db.execute_batch(&format!("DROP TABLE {table}")).unwrap();
        }
        db.close().unwrap();
        let mut first = ProtocolStore::new(ProcRole::A, &base).unwrap();
        if missing.is_some() {
            assert_eq!(
                first.open(&[1; 16]).unwrap_err().code,
                Some(Code::MonsterCorrupt)
            );
            assert!(
                !paths.proc_a.exists(),
                "missing metadata is not treated as empty initialization"
            );
        } else {
            first.open(&[1; 16]).unwrap();
            first.close().unwrap();
        }
    }
}

#[test]
fn partial_pristine_initialization_resumes_but_missing_established_local_does_not() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().join("db");
    let mut first = ProtocolStore::new(ProcRole::A, &base).unwrap();
    first.open(&[1; 16]).unwrap();
    storage::check_locals(&storage::database_paths(&base).unwrap()).unwrap();
    first
        .log
        .append(
            &LogEntry {
                term: 1,
                entry: vec![],
            },
            None,
        )
        .unwrap();
    let error = storage::check_locals(&storage::database_paths(&base).unwrap()).unwrap_err();
    assert_eq!(error.code, Some(Code::MonsterCorrupt));
    assert!(error.message.contains("established"));
}

#[test]
fn every_proc_captures_majority_and_outlier_adopts_without_changing_generation() {
    let mut locals = Locals::new();
    locals.append_all(1, b"original");
    locals.stores[0]
        .db()
        .unwrap()
        .execute(
            "UPDATE raft_log SET entry=? WHERE seq=0",
            [b"outlier".as_slice()],
        )
        .unwrap();
    let captures = locals
        .stores
        .iter_mut()
        .map(|store| store.capture().unwrap())
        .collect::<Vec<_>>();
    assert!(
        captures
            .iter()
            .all(|capture| capture.state == captures[0].state)
    );
    assert!(captures.iter().all(|capture| capture.donor == ProcRole::B));
    for store in &mut locals.stores {
        store.adopt().unwrap();
        store.check_generation().unwrap();
    }
    assert_eq!(
        locals.stores[0].log.head.as_deref(),
        Some(b"original".as_slice())
    );
}

#[test]
fn adoption_uses_the_captured_image_after_both_peers_change() {
    let mut locals = Locals::new();
    locals.append_all(1, b"original");
    locals.stores[0]
        .db()
        .unwrap()
        .execute(
            "UPDATE raft_log SET entry=? WHERE seq=0",
            [b"outlier".as_slice()],
        )
        .unwrap();
    let capture = locals.stores[0].capture().unwrap();
    locals.stores[1]
        .db()
        .unwrap()
        .execute(
            "UPDATE raft_log SET entry=? WHERE seq=0",
            [b"changed donor".as_slice()],
        )
        .unwrap();
    locals.stores[0].adopt().unwrap();
    let entry: Vec<u8> = locals.stores[0]
        .db()
        .unwrap()
        .query_row("SELECT entry FROM raft_log WHERE seq=0", [], |r| r.get(0))
        .unwrap();
    assert_eq!(entry, b"original");
    assert_eq!(locals.stores[0].state_digest().unwrap(), capture.state);
    let entry: Vec<u8> = locals.stores[1]
        .db()
        .unwrap()
        .query_row("SELECT entry FROM raft_log WHERE seq=0", [], |r| r.get(0))
        .unwrap();
    assert_eq!(entry, b"changed donor".as_slice());
}

#[test]
fn no_majority_is_never_automatically_adopted() {
    let mut locals = Locals::new();
    locals.append_all(1, b"original");
    for (index, store) in locals.stores.iter().enumerate() {
        store
            .db()
            .unwrap()
            .execute(
                "UPDATE raft_log SET entry=? WHERE seq=0",
                [vec![index as u8]],
            )
            .unwrap();
    }
    for store in &mut locals.stores {
        assert_eq!(
            store.capture().unwrap_err().code,
            Some(Code::MonsterCorrupt)
        );
    }
}

#[test]
fn committed_apply_receipt_imports_after_interrupted_proc_progress() {
    let mut locals = Locals::new();
    locals.append_all(1, b"setup");
    let receipt = locals.receipt(0, 1, b"setup", [3; 16]);
    for store in &mut locals.stores {
        store.capture().unwrap();
    }
    for store in &mut locals.stores {
        store.adopt().unwrap();
        let meta = store.reconcile().unwrap();
        assert_eq!(meta.applied_seq, 0);
        assert_eq!(meta.pending_cmd_seq, None);
        assert_eq!(meta.applied_local_digest, receipt.local_digest);
    }
    locals.append_all(1, b"command");
    let receipt = locals.receipt(1, 1, b"command", [4; 16]);
    for store in &mut locals.stores {
        store.capture().unwrap();
    }
    for store in &mut locals.stores {
        store.adopt().unwrap();
        let meta = store.reconcile().unwrap();
        assert_eq!(meta.applied_seq, 1);
        assert_eq!(meta.pending_cmd_seq, Some(1));
        assert_eq!(meta.applied_local_digest, receipt.local_digest);
    }
}

#[test]
fn cancellation_fence_survives_setup_and_command_receipt_import() {
    for seq in [0, 1] {
        let mut locals = Locals::new();
        locals.append_all(1, b"setup");
        locals.append_all(1, b"command");
        let setup_hash = monsterft::log::entry_hash(0, 1, &monsterft::log::ZERO_HASH, b"setup");
        let cmd_hash = monsterft::log::entry_hash(1, 1, &setup_hash, b"command");
        let db = locals.stores[0].db().unwrap();
        if seq == 1 {
            storage::copy_apply_into(
                db,
                &Receipt {
                    seq: 0,
                    entry_hash: Some(setup_hash),
                    local_digest: Some([0; 16]),
                },
            )
            .unwrap();
        }
        storage::update_meta(db, |row| {
            row.repair_state = storage::REPAIR_NO_REPL;
            Ok(())
        })
        .unwrap();
        assert_eq!(
            storage::read_meta(db).unwrap().repair_state,
            storage::REPAIR_NO_REPL
        );
        let receipt = Receipt {
            seq,
            entry_hash: Some(if seq == 0 { setup_hash } else { cmd_hash }),
            local_digest: Some([7; 16]),
        };
        let meta = storage::reconcile_receipt(db, &receipt).unwrap();
        assert_eq!(meta.applied_seq, seq);
        assert_eq!(meta.pending_cmd_seq, (seq > 0).then_some(seq));
        assert_eq!(meta.repair_state, storage::REPAIR_NO_REPL);
        assert_eq!(storage::reconcile_receipt(db, &receipt).unwrap(), meta);
    }
}

#[test]
fn cancellation_fence_preserves_receipt_identity_gap_and_pending_checks() {
    for fault in ["hash", "gap", "missing", "pending", "no quorum", "outside"] {
        let mut locals = Locals::new();
        locals.append_all(1, b"setup");
        locals.append_all(1, b"command");
        let setup_hash = monsterft::log::entry_hash(0, 1, &monsterft::log::ZERO_HASH, b"setup");
        let cmd_hash = monsterft::log::entry_hash(1, 1, &setup_hash, b"command");
        let db = locals.stores[0].db().unwrap();
        storage::copy_apply_into(
            db,
            &Receipt {
                seq: 0,
                entry_hash: Some(setup_hash),
                local_digest: Some([0; 16]),
            },
        )
        .unwrap();
        let repair = match fault {
            "no quorum" => storage::REPAIR_NO_QUORUM,
            "outside" => storage::REPAIR_OUTSIDE,
            _ => storage::REPAIR_NO_REPL,
        };
        storage::update_meta(db, |row| {
            row.repair_state = repair;
            if fault == "pending" {
                row.pending_cmd_seq = Some(0);
                row.pending_local_digest = Some([0; 16]);
            }
            Ok(())
        })
        .unwrap();
        if fault == "missing" {
            db.execute("DELETE FROM raft_log WHERE seq=1", []).unwrap();
        }
        let receipt = Receipt {
            seq: if fault == "gap" { 2 } else { 1 },
            entry_hash: Some(if fault == "hash" { [9; 16] } else { cmd_hash }),
            local_digest: Some([7; 16]),
        };
        let before = storage::read_meta(db).unwrap();
        assert_eq!(
            storage::reconcile_receipt(db, &receipt).unwrap_err().code,
            Some(Code::MonsterCorrupt),
            "{fault}"
        );
        assert_eq!(storage::read_meta(db).unwrap(), before, "{fault}");
    }
}

#[test]
fn an_initial_cancellation_fence_is_not_pristine_partial_initialization() {
    // Missing DB2 (even with first_ever=true) or both DB1s (with first_ever=false) must fail.
    for (damaged, first_ever) in [(vec![2], true), (vec![0, 1], false)] {
        for empty_schema in [false, true] {
            let mut locals = Locals::new();
            for store in &mut locals.stores {
                storage::update_meta(store.db().unwrap(), |row| {
                    row.repair_state = storage::REPAIR_NO_REPL;
                    Ok(())
                })
                .unwrap();
                store.close().unwrap();
            }
            locals.apply.close().unwrap();
            let paths = storage::database_paths(&locals.base).unwrap();
            let files = [&paths.proc_a, &paths.proc_b, &paths.apply];
            for &index in &damaged {
                std::fs::remove_file(files[index]).unwrap();
                if empty_schema {
                    let db = Connection::open(files[index]).unwrap();
                    db.execute_batch("PRAGMA user_version=1").unwrap();
                    db.close().unwrap();
                }
            }
            let before: Vec<_> = files.iter().map(|path| std::fs::read(path).ok()).collect();
            assert_eq!(
                storage::check_locals_with_first_ever(&paths, first_ever)
                    .unwrap_err()
                    .code,
                Some(Code::MonsterCorrupt)
            );
            for (index, path) in files.iter().enumerate() {
                assert_eq!(std::fs::read(path).ok(), before[index]);
                if index < 2 && !damaged.contains(&index) {
                    storage::read_database(path, |db| {
                        let state = storage::read_state(db)?;
                        assert_eq!(state.meta.repair_state, storage::REPAIR_NO_REPL);
                        assert_eq!(state.meta.applied_seq, -1);
                        assert_eq!(state.election.term, 0);
                        Ok(())
                    })
                    .unwrap();
                }
            }
        }
    }

    // One missing or empty DB1 with fenced sibling + DB2 heals locally and preserves REPAIR_NO_REPL.
    for damaged in 0..2 {
        for empty_schema in [false, true] {
            let mut locals = Locals::new();
            for store in &mut locals.stores {
                storage::update_meta(store.db().unwrap(), |row| {
                    row.repair_state = storage::REPAIR_NO_REPL;
                    Ok(())
                })
                .unwrap();
                store.close().unwrap();
            }
            locals.apply.close().unwrap();
            let paths = storage::database_paths(&locals.base).unwrap();
            let path = paths.proc(ProcRole::ALL[damaged]);
            std::fs::remove_file(path).unwrap();
            if empty_schema {
                let db = Connection::open(path).unwrap();
                db.execute_batch("PRAGMA user_version=1").unwrap();
                db.close().unwrap();
            }
            let next_gen = [7; 16];
            for store in &mut locals.stores {
                store.open(&next_gen).unwrap();
            }
            locals.apply = storage::open_apply_database(&locals.base, &next_gen).unwrap();
            let captures: Vec<_> = locals
                .stores
                .iter_mut()
                .map(|s| s.capture().unwrap())
                .collect();
            assert!(captures.iter().all(|c| c == &captures[0]));
            for store in &mut locals.stores {
                store.adopt().unwrap();
                let meta = store.reconcile().unwrap();
                assert_eq!(meta.repair_state, storage::REPAIR_NO_REPL);
            }
        }
    }
}

#[test]
fn receipt_reconciliation_rejects_skips_and_relevant_corrupt_entries() {
    let mut locals = Locals::new();
    locals.append_all(1, b"setup");
    locals.append_all(1, b"command");
    let setup_hash = monsterft::log::entry_hash(0, 1, &monsterft::log::ZERO_HASH, b"setup");
    let cmd_hash = monsterft::log::entry_hash(1, 1, &setup_hash, b"command");
    let skipped = Receipt {
        seq: 1,
        entry_hash: Some(cmd_hash),
        local_digest: Some([7; 16]),
    };
    let db = locals.stores[0].db().unwrap();
    assert_eq!(
        storage::reconcile_receipt(db, &skipped).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    let setup = Receipt {
        seq: 0,
        entry_hash: Some(setup_hash),
        local_digest: Some([7; 16]),
    };
    db.execute("UPDATE raft_log SET term=-1 WHERE seq=0", [])
        .unwrap();
    assert_eq!(
        storage::reconcile_receipt(db, &setup).unwrap_err().code,
        Some(Code::LogCorrupt)
    );
    db.execute(
        "UPDATE raft_log SET term=1,entry=? WHERE seq=0",
        [b"changed".as_slice()],
    )
    .unwrap();
    assert_eq!(
        storage::reconcile_receipt(db, &setup).unwrap_err().code,
        Some(Code::LogCorrupt)
    );
}

#[test]
fn receipt_cannot_go_backwards_or_be_written_outside_a_transaction() {
    let locals = Locals::new();
    let receipt = Receipt {
        seq: 0,
        entry_hash: Some([3; 16]),
        local_digest: Some([4; 16]),
    };
    assert_eq!(
        storage::write_receipt(&locals.apply, &receipt)
            .unwrap_err()
            .code,
        Some(Code::MonsterIllegal)
    );
    locals.apply.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::write_receipt(&locals.apply, &receipt).unwrap();
    locals.apply.execute_batch("COMMIT").unwrap();
    locals.apply.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        storage::write_receipt(&locals.apply, &receipt)
            .unwrap_err()
            .code,
        Some(Code::SqliteError)
    );
    locals.apply.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn metadata_and_hashes_reject_invalid_stored_values() {
    let locals = Locals::new();
    let db = locals.stores[0].db().unwrap();
    db.execute_batch("PRAGMA ignore_check_constraints=ON")
        .unwrap();
    db.execute(
        "UPDATE monsterft_meta SET generation=? WHERE id=1",
        [vec![0; 16]],
    )
    .unwrap();
    assert_eq!(
        storage::read_meta(db).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    db.execute("UPDATE monsterft_meta SET generation=?,applied_seq=0,applied_entry_hash=?,applied_local_digest=? WHERE id=1",params![vec![1u8;16],vec![3u8;15],vec![4u8;16]]).unwrap();
    assert_eq!(
        storage::read_meta(db).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
}

#[test]
fn receipt_binary_serialization_is_exact_and_checked() {
    let receipt = Receipt {
        seq: 3,
        entry_hash: Some([1; 16]),
        local_digest: Some([2; 16]),
    };
    let encoded = monsterft::wire::encode_payload(&receipt).unwrap();
    let decoded: Receipt = monsterft::wire::decode_payload(&encoded).unwrap();
    assert_eq!(decoded, receipt);
    assert_eq!(encoded.iter().filter(|byte| **byte == 0xc4).count(), 2);
}

#[test]
fn store_open_adopt_digest_and_reconcile_clean_up_on_error() {
    let mut locals = Locals::new();
    // 1. Re-calling open() with a different generation fails with GenerationDiff.
    assert_eq!(
        locals.stores[0].open(&[9; 16]).unwrap_err().code,
        Some(Code::GenerationDiff)
    );

    // 2. Diverge procB by +1 rev from procA, capture, then trigger GenerationDiff in adopt().
    locals.stores[0]
        .db()
        .unwrap()
        .execute_batch("BEGIN IMMEDIATE")
        .unwrap();
    locals.stores[0]
        .log
        .append_batch(
            &[monsterft::log::LogEntry {
                term: 1,
                entry: b"majority".to_vec(),
            }],
            None,
        )
        .unwrap();
    locals.stores[0].bump_rev().unwrap();
    locals.stores[0]
        .db()
        .unwrap()
        .execute_batch("COMMIT")
        .unwrap();
    for store in &mut locals.stores {
        store.capture().unwrap();
    }
    locals.stores[1]
        .db()
        .unwrap()
        .execute(
            "UPDATE monsterft_meta SET generation=? WHERE id=1",
            [&[5u8; 16][..]],
        )
        .unwrap();
    assert_eq!(
        locals.stores[1].adopt().unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    // Retry must not silently skip adoption.
    assert_eq!(
        locals.stores[1].adopt().unwrap_err().code,
        Some(Code::MonsterIllegal)
    );

    // 3. state_digest() and reconcile() roll back open transactions on error.
    assert_eq!(
        locals.stores[1].state_digest().unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    assert!(locals.stores[1].db().unwrap().is_autocommit());
    locals.stores[0].adopt().unwrap();
    locals.stores[0]
        .db()
        .unwrap()
        .execute(
            "UPDATE monsterft_meta SET generation=? WHERE id=1",
            [&[6u8; 16][..]],
        )
        .unwrap();
    assert_eq!(
        locals.stores[0].reconcile().unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    assert!(locals.stores[0].db().unwrap().is_autocommit());

    // 4. Failed open() after log.open() closes cleanly.
    locals.stores[0]
        .db()
        .unwrap()
        .execute_batch(
            "PRAGMA ignore_check_constraints=ON; UPDATE monsterft_meta SET applied_seq=-99 WHERE id=1",
        )
        .unwrap();
    locals.stores[0].close().unwrap();
    assert_eq!(
        locals.stores[0].open(&[7; 16]).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    assert!(!locals.stores[0].log.is_open());
}

#[test]
fn log_sizes_detects_sequence_gaps() {
    let temp = tempfile::tempdir().unwrap();
    let mut log = SqliteLog::new(temp.path().join("log.sqlite")).unwrap();
    log.open(|_| Ok(())).unwrap();
    for i in 0..3 {
        log.append(
            &LogEntry {
                term: (i as i64) + 1,
                entry: vec![i; (i as usize) + 1],
            },
            None,
        )
        .unwrap();
    }
    assert_eq!(log.sizes(0, 10).unwrap(), vec![1, 2, 3]);
    assert_eq!(log.term_at(-1).unwrap(), None);
    assert_eq!(log.term_at(0).unwrap(), Some(1));
    assert_eq!(log.term_at(1).unwrap(), Some(2));
    assert_eq!(log.term_at(2).unwrap(), Some(3));
    assert_eq!(log.term_at(3).unwrap(), None);
    log.db().unwrap().execute_batch("BEGIN").unwrap();
    log.append_batch(
        &[
            LogEntry {
                term: 4,
                entry: vec![4],
            },
            LogEntry {
                term: 5,
                entry: vec![5],
            },
        ],
        None,
    )
    .unwrap();
    log.db().unwrap().execute_batch("COMMIT").unwrap();
    assert_eq!(log.term_at(3).unwrap(), Some(4));
    assert_eq!(log.term_at(4).unwrap(), Some(5));
    log.trim(2).unwrap();
    assert_eq!(log.term_at(1).unwrap(), Some(2));
    assert_eq!(log.term_at(2).unwrap(), Some(3));
    assert_eq!(log.term_at(3).unwrap(), None);
    log.db()
        .unwrap()
        .execute("DELETE FROM raft_log WHERE seq = 1", [])
        .unwrap();
    assert_eq!(log.term_at(1).unwrap(), None);
    assert_eq!(log.sizes(0, 10).unwrap_err().code, Some(Code::LogCorrupt));
    assert_eq!(log.sizes(1, 10).unwrap_err().code, Some(Code::LogCorrupt));
    log.close().unwrap();
}

#[test]
fn copy_apply_into_rejects_initial_negative_receipt_as_corrupt() {
    let locals = Locals::new();
    let initial = Receipt {
        seq: -1,
        entry_hash: None,
        local_digest: None,
    };
    assert_eq!(
        storage::copy_apply_into(locals.stores[0].db().unwrap(), &initial)
            .unwrap_err()
            .code,
        Some(Code::MonsterCorrupt)
    );
}

#[test]
fn db1_and_db2_connections_enforce_defensive_mode_at_runtime() {
    use rusqlite::config::DbConfig;
    let locals = Locals::new();
    let db1 = locals.stores[0].db().unwrap();
    let db2 = &locals.apply;
    for (name, db) in [("DB1", db1), ("DB2", db2)] {
        assert!(
            db.db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE).unwrap(),
            "{name} must enable SQLITE_DBCONFIG_DEFENSIVE at runtime"
        );
        let page1: Vec<u8> = db
            .query_row("SELECT data FROM sqlite_dbpage WHERE pgno = 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert!(
            db.execute("UPDATE sqlite_dbpage SET data = ? WHERE pgno = 1", [&page1])
                .is_err(),
            "{name} must reject raw sqlite_dbpage writes"
        );
    }
}

#[test]
fn reconcile_receipt_rejects_post_pruning_seq_and_entry_hash_corruption() {
    let mut locals = Locals::new();
    let zero = LogEntry {
        term: 1,
        entry: vec![],
    };
    let cmd = LogEntry {
        term: 1,
        entry: b"cmd".to_vec(),
    };
    let tail = LogEntry {
        term: 2,
        entry: vec![],
    };
    let zero_hash =
        monsterft::log::entry_hash(0, zero.term, &monsterft::log::ZERO_HASH, &zero.entry);
    let cmd_hash = monsterft::log::entry_hash(1, cmd.term, &zero_hash, &cmd.entry);
    let local_digest = [7u8; 16];

    for store in &mut locals.stores {
        store.log.append(&zero, None).unwrap();
    }
    let zero_receipt = Receipt {
        seq: 0,
        entry_hash: Some(zero_hash),
        local_digest: Some([0; 16]),
    };
    locals.apply.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::write_receipt(&locals.apply, &zero_receipt).unwrap();
    locals.apply.execute_batch("COMMIT").unwrap();
    for store in &mut locals.stores {
        store.capture().unwrap();
        store.adopt().unwrap();
        store.reconcile().unwrap();
    }

    for store in &mut locals.stores {
        store
            .db()
            .unwrap()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap();
        store
            .log
            .append_batch(
                &[cmd.clone(), tail.clone(), tail.clone(), tail.clone()],
                None,
            )
            .unwrap();
        store.db().unwrap().execute_batch("COMMIT").unwrap();
    }
    let cmd_receipt = Receipt {
        seq: 1,
        entry_hash: Some(cmd_hash),
        local_digest: Some(local_digest),
    };
    locals.apply.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::write_receipt(&locals.apply, &cmd_receipt).unwrap();
    locals.apply.execute_batch("COMMIT").unwrap();
    for store in &mut locals.stores {
        store.capture().unwrap();
        store.adopt().unwrap();
        store.reconcile().unwrap();
    }

    // Advance applied_seq past pruned receipt_seq=1 and prune raft_log below seq=3.
    for store in &mut locals.stores {
        let head4 = store.log.get(4).unwrap().unwrap().entry_hash;
        store
            .update_meta(|row| {
                row.applied_seq = 4;
                row.applied_entry_hash = Some(head4);
                row.pending_cmd_seq = None;
                row.pending_local_digest = None;
                Ok(())
            })
            .unwrap();
        store.log.prune_before(3).unwrap();
    }

    // 1. Legitimate pruned receipt still passes reconciliation.
    let db = locals.stores[0].db().unwrap();
    let meta = storage::reconcile_receipt(db, &cmd_receipt).unwrap();
    assert_eq!(meta.applied_seq, 4);
    assert_eq!(meta.receipt_seq, 1);
    assert_eq!(meta.receipt_entry_hash, Some(cmd_hash));

    // 2. Bit-flip lowering receipt.seq below first.seq (=3) must be caught!
    let lowered_seq = Receipt {
        seq: 0,
        entry_hash: Some(cmd_hash),
        local_digest: Some(local_digest),
    };
    let err = storage::reconcile_receipt(db, &lowered_seq).unwrap_err();
    assert_eq!(err.code, Some(Code::MonsterCorrupt));
    assert_eq!(err.message, "apply receipt sequence does not match");

    // 3. Bit-flip corrupting receipt.entry_hash while receipt.seq < first.seq must be caught!
    let bad_hash = Receipt {
        seq: 1,
        entry_hash: Some([9u8; 16]),
        local_digest: Some(local_digest),
    };
    let err = storage::reconcile_receipt(db, &bad_hash).unwrap_err();
    assert_eq!(err.code, Some(Code::MonsterCorrupt));
    assert_eq!(err.message, "apply receipt entry hash does not match");
}

#[test]
fn partial_empty_or_pristine_files_require_first_ever() {
    // 1. Single 0-byte DB1 file with first_ever = false must be rejected (cannot cold-bootstrap).
    {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("node");
        let paths = storage::database_paths(&base).unwrap();
        std::fs::write(&paths.proc_a, b"").unwrap();
        let err = storage::check_locals_with_first_ever(&paths, false).unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterCorrupt));
        assert!(storage::check_locals_with_first_ever(&paths, true).is_ok());
    }
    // 2. All 3 files present as 0-byte files with first_ever = false must be rejected.
    {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("node");
        let paths = storage::database_paths(&base).unwrap();
        for path in [&paths.proc_a, &paths.proc_b, &paths.apply] {
            std::fs::write(path, b"").unwrap();
        }
        let err = storage::check_locals_with_first_ever(&paths, false).unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterCorrupt));
        assert!(storage::check_locals_with_first_ever(&paths, true).is_ok());
    }
    // 3. Three initialized pristine DB1s + missing DB2 must require first_ever = true,
    //    whereas all 4 initialized pristine DBs succeed with first_ever = false.
    {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("node");
        let paths = storage::database_paths(&base).unwrap();
        let seed = [5u8; 16];
        for role in ProcRole::ALL {
            let mut store = ProtocolStore::new(role, &base).unwrap();
            store.open_with_first_ever(&seed, true).unwrap();
            store.close().unwrap();
        }
        let err = storage::check_locals_with_first_ever(&paths, false).unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterCorrupt));
        assert!(storage::check_locals_with_first_ever(&paths, true).is_ok());
        // Create DB2 with first_ever = true, then verify normal restart with first_ever = false works.
        storage::open_apply_database_with_first_ever(&base, &seed, true)
            .unwrap()
            .close()
            .unwrap();
        assert!(storage::check_locals_with_first_ever(&paths, false).is_ok());
    }
}

#[test]
fn roll_forward_enforces_same_term_voted_for_monotonicity() {
    let cases = [
        (
            "same term changed vote",
            (2, Some("1")),
            (2, Some("2")),
            false,
        ),
        ("same term cleared vote", (2, Some("1")), (2, None), false),
        ("same term cast vote", (2, None), (2, Some("1")), true),
        (
            "higher term changed vote",
            (2, Some("1")),
            (3, Some("2")),
            true,
        ),
    ];
    for (name, (loser_term, loser_vote), (winner_term, winner_vote), ok) in cases {
        let mut locals = Locals::new();
        for store in &mut locals.stores {
            store
                .db()
                .unwrap()
                .execute_batch("BEGIN IMMEDIATE")
                .unwrap();
            store
                .log
                .election(loser_term, loser_vote.map(str::to_owned))
                .unwrap();
            store.db().unwrap().execute_batch("COMMIT").unwrap();
        }
        locals.stores[0]
            .db()
            .unwrap()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap();
        locals.stores[0]
            .log
            .election(winner_term, winner_vote.map(str::to_owned))
            .unwrap();
        locals.stores[0].bump_rev().unwrap();
        locals.stores[0]
            .db()
            .unwrap()
            .execute_batch("COMMIT")
            .unwrap();
        if ok {
            let captures: Vec<_> = locals
                .stores
                .iter_mut()
                .map(|store| store.capture().unwrap())
                .collect();
            assert!(
                captures.iter().all(|c| c.donor == ProcRole::A),
                "{name}: higher rev wins"
            );
            for store in &mut locals.stores {
                store.adopt().unwrap();
            }
            let election = locals.stores[1].log.election.clone();
            assert_eq!(election.term, winner_term, "{name}");
            assert_eq!(election.voted_for.as_deref(), winner_vote, "{name}");
        } else {
            let err = locals.stores[0].capture().unwrap_err();
            assert_eq!(err.code, Some(Code::MonsterCorrupt), "{name}");
            assert!(
                err.message.contains("changed same-term voted_for"),
                "{name}: {}",
                err.message
            );
        }
    }
}
