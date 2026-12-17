use monsterft::{
    dbpage::read_db1_image,
    error::Code,
    log::LogEntry,
    storage::{self, Capture, Digest, ProcRole, ProtocolStore, Receipt},
};
use rusqlite::{Connection, config::DbConfig, params};
use std::path::PathBuf;

struct Locals {
    _temp: tempfile::TempDir,
    base: PathBuf,
    stores: [ProtocolStore; 3],
    apply: Option<Connection>,
}

impl Locals {
    fn new() -> Self {
        Self::with_name(std::ffi::OsStr::new("db"))
    }

    fn with_name(name: &std::ffi::OsStr) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join(name);
        let stores = ProcRole::ALL.map(|role| ProtocolStore::new(role, &base, 2).unwrap());
        let mut locals = Self {
            _temp: temp,
            base,
            stores,
            apply: None,
        };
        locals.open([1; 16]);
        locals
    }

    fn open(&mut self, generation: Digest) {
        for store in &mut self.stores {
            store.open(&generation).unwrap();
        }
        self.apply = Some(storage::open_apply_database(&self.base, &generation).unwrap());
    }

    fn close(&mut self) {
        for store in &mut self.stores {
            store.close().unwrap();
        }
        if let Some(apply) = self.apply.take() {
            apply.close().unwrap();
        }
    }

    fn images(&self) -> [(u32, Digest); 3] {
        std::array::from_fn(|index| {
            storage::read_database(self.stores[index].paths.proc(ProcRole::ALL[index]), |db| {
                let image = read_db1_image(db, "main")?;
                Ok((image.page_count, image.digest))
            })
            .unwrap()
        })
    }

    fn capture(&mut self) -> [Capture; 3] {
        std::array::from_fn(|index| self.stores[index].capture().unwrap())
    }

    fn reconcile(&mut self) -> [Capture; 3] {
        let reports = self.capture();
        for store in &mut self.stores {
            store.adopt().unwrap();
        }
        for store in &mut self.stores {
            store.reconcile().unwrap();
        }
        reports
    }

    fn agree(&self) {
        let images = self.images();
        assert_eq!(images[0], images[1]);
        assert_eq!(images[0], images[2]);
        for store in &self.stores {
            let db = store.db().unwrap();
            assert!(db.is_autocommit());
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
    }
}

fn append(store: &mut ProtocolStore, count: usize, size: usize) {
    let first = store.log.seq + 1;
    let entries = (0..count)
        .map(|offset| LogEntry {
            term: 1,
            entry: vec![((first + offset as i64) % 251 + 1) as u8; size],
        })
        .collect::<Vec<_>>();
    store
        .db()
        .unwrap()
        .execute_batch("BEGIN IMMEDIATE")
        .unwrap();
    store.log.append_batch(&entries, None).unwrap();
    store.db().unwrap().execute_batch("COMMIT").unwrap();
}

fn checkpoint_busy(store: &ProtocolStore) -> i64 {
    store
        .db()
        .unwrap()
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn every_interior_outlier_and_adoption_order_restores_the_complete_image() {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for outlier in 0..3 {
        for order in orders {
            let mut locals = Locals::new();
            for store in &mut locals.stores {
                append(store, 64, 1500);
            }
            locals.stores[outlier]
                .db()
                .unwrap()
                .execute(
                    "UPDATE raft_log SET entry=? WHERE seq=11",
                    [vec![251; 1500]],
                )
                .unwrap();
            let summaries = locals.stores.each_ref().map(|store| {
                storage::state_digest(&storage::read_state(store.db().unwrap()).unwrap()).unwrap()
            });
            assert_eq!(summaries[0], summaries[1]);
            assert_eq!(summaries[0], summaries[2]);
            let donor = usize::from(outlier == 0);
            let before = locals.images();
            assert_ne!(before[outlier].1, before[donor].1);
            let captures = locals.capture();
            for capture in captures {
                assert_eq!(capture.state, before[donor].1);
                assert_eq!(capture.donor, ProcRole::ALL[donor]);
            }
            for index in order {
                locals.stores[index].adopt().unwrap();
            }
            for store in &mut locals.stores {
                store.reconcile().unwrap();
            }
            locals.agree();
            let expected = locals.stores[donor]
                .log
                .iter(0)
                .unwrap()
                .collect::<monsterft::error::Result<Vec<_>>>()
                .unwrap();
            let actual = locals.stores[outlier]
                .log
                .iter(0)
                .unwrap()
                .collect::<monsterft::error::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn ordinary_unused_bytes_participate_in_selection_and_are_restored() {
    let mut locals = Locals::new();
    for store in &mut locals.stores {
        append(store, 1, 32);
    }
    let db = locals.stores[2].db().unwrap();
    let pgno: u32 = db
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='raft_log'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut page: Vec<u8> = db
        .query_row(
            "SELECT data FROM sqlite_dbpage WHERE pgno=?",
            [pgno],
            |row| row.get(0),
        )
        .unwrap();
    let pointer_end = 8 + 2 * usize::from(u16::from_be_bytes([page[3], page[4]]));
    assert_eq!(page[0], 13);
    assert!(pointer_end < usize::from(u16::from_be_bytes([page[5], page[6]])));
    page[pointer_end] ^= 1;
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)
        .unwrap();
    db.execute(
        "UPDATE sqlite_dbpage SET data=? WHERE pgno=?",
        params![page, pgno],
    )
    .unwrap();
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true)
        .unwrap();
    assert_eq!(
        locals.stores[0].log.range(0, 0, 1).unwrap(),
        locals.stores[2].log.range(0, 0, 1).unwrap()
    );
    assert_ne!(locals.images()[0].1, locals.images()[2].1);
    locals.reconcile();
    locals.agree();
}

#[test]
fn replacing_a_different_root_layout_refreshes_warmed_owner_statements() {
    let mut locals = Locals::new();
    for store in &mut locals.stores {
        append(store, 3, 32);
    }
    let root = |store: &ProtocolStore| -> i64 {
        store
            .db()
            .unwrap()
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='raft_log'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    let expected = root(&locals.stores[0]);
    let target = &mut locals.stores[2];
    target.db().unwrap().execute_batch("BEGIN IMMEDIATE;
        ALTER TABLE raft_log RENAME TO displaced_log;
        CREATE TABLE raft_log(seq INTEGER PRIMARY KEY,term INTEGER NOT NULL,entry BLOB NOT NULL) STRICT;
        INSERT INTO raft_log SELECT * FROM displaced_log;
        DROP TABLE displaced_log; COMMIT").unwrap();
    target.log.read_head().unwrap();
    assert_ne!(root(target), expected);
    assert_eq!(target.log.range(0, 2, 3).unwrap().len(), 3);
    locals.reconcile();
    assert_eq!(root(&locals.stores[2]), expected);
    locals.agree();
    for store in &mut locals.stores {
        store.check_generation().unwrap();
        store.log.election(2, Some("leader".into())).unwrap();
        append(store, 4, 32);
        store.log.trim(4).unwrap();
        assert_eq!(store.log.seq, 4);
        assert_eq!(store.log.election.term, 2);
    }
    locals.agree();
}

#[test]
fn every_outlier_can_grow_or_shrink_and_then_reuse_freed_pages() {
    for shrink in [false, true] {
        for outlier in 0..3 {
            let mut locals = Locals::new();
            for (index, store) in locals.stores.iter_mut().enumerate() {
                append(
                    store,
                    if (index == outlier) == shrink { 96 } else { 2 },
                    1500,
                );
            }
            let donor = usize::from(outlier == 0);
            let before = locals.images();
            assert_eq!(before[outlier].0 > before[donor].0, shrink);
            assert_ne!(before[outlier].0, before[donor].0);
            locals.reconcile();
            locals.agree();
            assert_eq!(locals.images()[outlier].0, before[donor].0);
            assert_eq!(locals.stores[outlier].log.seq, locals.stores[donor].log.seq);
            assert_eq!(
                locals.stores[outlier].log.begin,
                locals.stores[donor].log.begin
            );
            for store in &mut locals.stores {
                append(store, 40, 1500);
                store
                    .db()
                    .unwrap()
                    .execute("DELETE FROM raft_log WHERE seq<?", [store.log.seq - 2])
                    .unwrap();
                store.log.read_head().unwrap();
            }
            locals.agree();
            let freed = locals.images()[0].0;
            for store in &mut locals.stores {
                append(store, 20, 1500);
            }
            locals.agree();
            assert_eq!(locals.images()[0].0, freed);
        }
    }
}

#[test]
fn installed_zero_freelist_leaves_preserve_overflow_and_variable_size_allocation() {
    let mut locals = Locals::new();
    for store in &locals.stores {
        store
            .db()
            .unwrap()
            .execute_batch("PRAGMA secure_delete=OFF")
            .unwrap();
    }
    for store in &mut locals.stores[..2] {
        append(store, 96, 1500);
        append(store, 32, 9000);
        store
            .db()
            .unwrap()
            .execute("DELETE FROM raft_log WHERE seq<?", [store.log.seq - 1])
            .unwrap();
        store.log.read_head().unwrap();
    }
    append(&mut locals.stores[2], 2, 32);
    let donor_pages = storage::read_database(&locals.stores[0].log.path, |db| {
        let image = read_db1_image(db, "main")?;
        image
            .pages(db)?
            .filter_map(|page| match page {
                Ok(page) if page.kind == 3 => Some(Ok(page)),
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            })
            .collect::<monsterft::error::Result<Vec<_>>>()
    })
    .unwrap();
    assert!(donor_pages.len() > 1);
    assert!(
        donor_pages
            .iter()
            .any(|page| page.raw.iter().any(|byte| *byte != 0))
    );
    locals.reconcile();
    locals.agree();
    for page in donor_pages {
        let installed: Vec<u8> = locals.stores[2]
            .db()
            .unwrap()
            .query_row(
                "SELECT data FROM sqlite_dbpage WHERE pgno=?",
                [page.pgno],
                |row| row.get(0),
            )
            .unwrap();
        assert!(installed.iter().all(|byte| *byte == 0));
    }
    for round in 0..6 {
        for store in &mut locals.stores {
            append(store, 7, [32, 7000, 1800][round % 3]);
        }
        locals.agree();
    }
}

#[test]
fn unequal_restart_counts_and_wal_checkpoint_schedules_keep_canonical_equality() {
    let mut locals = Locals::new();
    let mut claims = [0; 3];
    for round in 0..24 {
        for (index, store) in locals.stores.iter_mut().enumerate() {
            append(store, 12, 1500);
            if round % 3 == 2 {
                store
                    .db()
                    .unwrap()
                    .execute("DELETE FROM raft_log WHERE seq<?", [store.log.seq - 3])
                    .unwrap();
                store.log.read_head().unwrap();
            }
            if index == 1 || (index == 2 && round % 4 == 0) {
                let mut generation = [0x80 + index as u8; 16];
                generation[..4].copy_from_slice(&(round as u32 + 1).to_be_bytes());
                store.close().unwrap();
                store.open(&generation).unwrap();
                claims[index] += 1;
            }
        }
        locals.close();
        locals.open([round + 2; 16]);
        assert_eq!(checkpoint_busy(&locals.stores[1]), 0);
        if round % 2 == 0 {
            locals.stores[2]
                .db()
                .unwrap()
                .execute_batch("PRAGMA wal_checkpoint(PASSIVE)")
                .unwrap();
        }
        locals.agree();
    }
    assert_eq!(claims.map(|count| count + 24), [24, 48, 30]);
    locals.reconcile();
    locals.agree();
    let previous = locals.images()[0].1;
    locals.close();
    locals.open([0x7f; 16]);
    locals.reconcile();
    locals.agree();
    assert_ne!(locals.images()[0].1, previous);
}

#[test]
fn receipt_import_after_page_adoption_keeps_complete_images_equal() {
    let mut locals = Locals::new();
    for store in &mut locals.stores[..2] {
        append(store, 1, 0);
    }
    let receipt = Receipt {
        seq: 0,
        entry_hash: Some(storage::digest_entry(1, &[])),
        local_digest: Some([0; 16]),
    };
    let apply = locals.apply.as_ref().unwrap();
    apply.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::write_receipt(apply, &receipt).unwrap();
    apply.execute_batch("COMMIT").unwrap();
    locals.reconcile();
    locals.agree();
    assert!(
        locals
            .stores
            .iter()
            .all(|store| store.load().unwrap().applied_seq == 0)
    );
    locals.reconcile();
    locals.agree();
    assert_eq!(
        storage::read_apply(locals.apply.as_ref().unwrap()).unwrap(),
        receipt
    );
}

#[test]
fn recipient_ownership_is_checked_but_later_peer_claims_do_not_replace_the_snapshot() {
    for claimed in 0..3 {
        let mut locals = Locals::new();
        for store in &mut locals.stores[..2] {
            append(store, 12, 1500);
        }
        let captured = locals.stores[2].capture().unwrap();
        let mut replacement = ProtocolStore::new(ProcRole::ALL[claimed], &locals.base, 2).unwrap();
        replacement.open(&[2; 16]).unwrap();
        let claimed_before = locals.images()[claimed];
        if claimed == 2 {
            assert_eq!(
                locals.stores[2].adopt().unwrap_err().code,
                Some(Code::GenerationDiff)
            );
            assert_eq!(locals.images()[2], claimed_before);
            assert_eq!(
                locals.stores[2].reconcile().unwrap_err().code,
                Some(Code::MonsterIllegal)
            );
        } else {
            locals.stores[2].adopt().unwrap();
            assert_eq!(locals.stores[2].page_digest().unwrap(), captured.state);
        }
        assert_eq!(locals.images()[claimed], claimed_before);
        replacement.check_generation().unwrap();
        assert_eq!(checkpoint_busy(&locals.stores[0]), 0);
    }
}

#[test]
fn donor_snapshot_is_released_on_install_close_failure_and_recapture() {
    for action in [
        "adopt",
        "close",
        "failed adopt",
        "recapture",
        "failed recapture",
    ] {
        let mut locals = Locals::new();
        for store in &mut locals.stores[..2] {
            append(store, 12, 1500);
        }
        locals.stores[2].capture().unwrap();
        append(&mut locals.stores[0], 1, 1500);
        assert_eq!(
            checkpoint_busy(&locals.stores[0]),
            1,
            "{action}: capture pins donor"
        );
        match action {
            "adopt" => locals.stores[2].adopt().unwrap(),
            "close" => locals.stores[2].close().unwrap(),
            "failed adopt" => {
                let target = Connection::open(&locals.stores[2].log.path).unwrap();
                target.execute_batch("BEGIN IMMEDIATE").unwrap();
                assert_eq!(
                    locals.stores[2].adopt().unwrap_err().code,
                    Some(Code::SqliteError)
                );
                target.execute_batch("ROLLBACK").unwrap();
            }
            "recapture" => {
                append(&mut locals.stores[1], 1, 1500);
                let capture = locals.stores[2].capture().unwrap();
                locals.stores[2].adopt().unwrap();
                assert_eq!(locals.stores[2].page_digest().unwrap(), capture.state);
                assert_eq!(locals.stores[2].log.seq, 12);
            }
            "failed recapture" => {
                assert_eq!(
                    locals.stores[2].capture().unwrap_err().code,
                    Some(Code::MonsterCorrupt)
                );
                assert_eq!(
                    locals.stores[2].adopt().unwrap_err().code,
                    Some(Code::MonsterIllegal)
                );
            }
            _ => unreachable!(),
        }
        assert_eq!(
            checkpoint_busy(&locals.stores[0]),
            0,
            "{action}: donor reader released"
        );
    }
}

#[test]
fn matching_owners_retain_no_snapshot_or_reconfirm_the_capture() {
    let mut locals = Locals::new();
    for store in &mut locals.stores {
        append(store, 12, 1500);
    }
    let captures = locals.capture();
    append(&mut locals.stores[0], 1, 1500);
    assert_eq!(checkpoint_busy(&locals.stores[0]), 0);
    locals.stores[0].adopt().unwrap();
    assert_eq!(locals.stores[0].log.seq, 12);
    assert_ne!(locals.stores[0].page_digest().unwrap(), captures[0].state);
    // Gate's final reconcile barrier compares the resulting images before start.
}

#[test]
fn three_distinct_interior_histories_have_no_majority_and_change_nothing() {
    let mut locals = Locals::new();
    for (index, store) in locals.stores.iter_mut().enumerate() {
        append(store, 8, 1500);
        store
            .db()
            .unwrap()
            .execute(
                "UPDATE raft_log SET entry=? WHERE seq=2",
                [vec![index as u8 + 10; 1500]],
            )
            .unwrap();
    }
    let before = locals.images();
    assert_ne!(before[0], before[1]);
    assert_ne!(before[0], before[2]);
    assert_ne!(before[1], before[2]);
    for store in &mut locals.stores {
        assert_eq!(
            store.capture().unwrap_err().code,
            Some(Code::MonsterCorrupt)
        );
    }
    assert_eq!(locals.images(), before);
    for store in &locals.stores {
        assert_eq!(checkpoint_busy(store), 0);
    }
}

#[test]
fn a_failed_capture_releases_readers_opened_before_the_failure() {
    let mut locals = Locals::new();
    for store in &mut locals.stores {
        append(store, 12, 1500);
    }
    locals.stores[1]
        .db()
        .unwrap()
        .execute(
            "UPDATE monsterft_meta SET generation=? WHERE id=1",
            [[2u8; 16].as_slice()],
        )
        .unwrap();
    assert_eq!(
        locals.stores[2].capture().unwrap_err().code,
        Some(Code::GenerationDiff)
    );
    for store in &mut locals.stores {
        append(store, 1, 1500);
        assert_eq!(checkpoint_busy(store), 0);
    }
}

#[test]
fn capture_heals_one_damaged_participant_and_refuses_directories_or_two_damaged_copies() {
    for damaged in 0..3 {
        // Directories must never be replaced or bypassed.
        {
            let mut locals = Locals::new();
            for store in &mut locals.stores {
                append(store, 12, 1500);
            }
            locals.stores[damaged].close().unwrap();
            let path = locals.stores[damaged].log.path.clone();
            std::fs::remove_file(&path).unwrap();
            std::fs::create_dir(&path).unwrap();
            let error = locals.stores[(damaged + 1) % 3].capture().unwrap_err();
            assert_eq!(error.code, Some(Code::MonsterCorrupt), "{error}");
            assert!(path.is_dir());
        }

        // One missing, invalid-header, or invalid-freelist DB1 heals locally from 2 agreeing peers.
        for damage in ["missing", "invalid header", "invalid freelist"] {
            let mut locals = Locals::new();
            for store in &mut locals.stores {
                append(store, 12, 1500);
            }
            for store in &mut locals.stores {
                store.close().unwrap();
            }
            let path = locals.stores[damaged].log.path.clone();
            match damage {
                "missing" => std::fs::remove_file(&path).unwrap(),
                "invalid header" => std::fs::write(&path, [0x55; 512]).unwrap(),
                "invalid freelist" => {
                    let mut bytes = std::fs::read(&path).unwrap();
                    bytes[32..36].copy_from_slice(&1u32.to_be_bytes());
                    bytes[36..40].copy_from_slice(&1u32.to_be_bytes());
                    std::fs::write(&path, bytes).unwrap();
                }
                _ => unreachable!(),
            }
            let next_gen = [9; 16];
            for store in &mut locals.stores {
                store.open(&next_gen).unwrap();
            }
            let _ = storage::open_apply_database(&locals.base, &next_gen).unwrap();
            locals.reconcile();
            locals.agree();
            assert_eq!(locals.stores[damaged].log.seq, 11);
            for store in &mut locals.stores {
                append(store, 1, 1500);
                assert_eq!(checkpoint_busy(store), 0);
            }
        }

        // Two damaged DB1s fail without rebuilding from 1 remaining copy.
        for damage in ["missing", "invalid header", "invalid freelist"] {
            let mut locals = Locals::new();
            for store in &mut locals.stores {
                append(store, 12, 1500);
            }
            let second = (damaged + 1) % 3;
            for idx in [damaged, second] {
                locals.stores[idx].close().unwrap();
                let path = locals.stores[idx].log.path.clone();
                match damage {
                    "missing" => std::fs::remove_file(&path).unwrap(),
                    "invalid header" => std::fs::write(&path, [0x55; 512]).unwrap(),
                    "invalid freelist" => {
                        let mut bytes = std::fs::read(&path).unwrap();
                        bytes[32..36].copy_from_slice(&1u32.to_be_bytes());
                        bytes[36..40].copy_from_slice(&1u32.to_be_bytes());
                        std::fs::write(&path, bytes).unwrap();
                    }
                    _ => unreachable!(),
                }
            }
            let error = locals.stores[(damaged + 2) % 3].capture().unwrap_err();
            assert_eq!(error.code, Some(Code::MonsterCorrupt), "{error}");
        }
    }
}

#[test]
fn page_installation_preserves_unicode_database_paths() {
    let mut locals = Locals::with_name(std::ffi::OsStr::new("db-é-'"));
    for store in &mut locals.stores[..2] {
        append(store, 12, 1500);
    }
    locals.reconcile();
    locals.agree();
    assert_eq!(locals.stores[2].log.seq, 11);
}

#[cfg(target_os = "linux")]
#[test]
fn page_installation_preserves_non_utf8_database_path_bytes() {
    use std::os::unix::ffi::OsStringExt;

    let name = std::ffi::OsString::from_vec(b"db-\xff".to_vec());
    let mut locals = Locals::with_name(&name);
    for store in &mut locals.stores[..2] {
        append(store, 12, 1500);
    }
    locals.reconcile();
    locals.agree();
    assert_eq!(locals.stores[2].log.seq, 11);
    let lossy_path = PathBuf::from(locals.stores[2].log.path.to_string_lossy().as_ref());
    assert!(!lossy_path.exists());
}
