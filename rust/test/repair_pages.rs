use monsterft::{
    error::{Code, Error, Result},
    log::{LogEntry, SqliteLog, ZERO_HASH, compute_election_hash, entry_hash},
    repair::{
        pages::*,
        types::{Db1LogEntry, RepairBoundary, ScrubMeta},
    },
    storage::{self, ProcRole},
};
use rusqlite::{Connection, params};
use std::{cell::Cell, path::Path};

fn active() -> Result<()> {
    Ok(())
}
fn assert_integrity(db: &Connection) -> Result<()> {
    let checks = db
        .prepare("PRAGMA integrity_check")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    assert_eq!(checks, vec!["ok".to_owned()]);
    Ok(())
}

fn seed(path: &Path, rows: u32, page_size: u32, mode: u8, blob_size: usize) -> Connection {
    let db = Connection::open(path).unwrap();
    db.execute_batch(&format!("PRAGMA page_size={page_size}; PRAGMA auto_vacuum={mode};
        PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA secure_delete=OFF; BEGIN IMMEDIATE")).unwrap();
    storage::create_apply(&db, &[1; 16]).unwrap();
    db.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY,value BLOB NOT NULL) STRICT")
        .unwrap();
    for i in 0..rows {
        db.execute(
            "INSERT INTO items VALUES(?,?)",
            params![i, vec![i as u8; blob_size]],
        )
        .unwrap();
    }
    db.execute_batch("COMMIT").unwrap();
    db
}
fn claim(path: &Path) {
    let db = Connection::open(path).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::claim_generation(&db, "monsterft_generation", &[2; 16]).unwrap();
    db.execute_batch("COMMIT").unwrap();
}
async fn copy(image: &RepairImage, path: &Path, full: bool, reverse: bool) {
    image.prepare(&active).await.unwrap();
    let mut writer = RepairWriter::open(path, image.info().format(), full).unwrap();
    if reverse {
        for pgno in (1..=image.info().page_count).rev() {
            writer.write(&[image.page(pgno).unwrap()]).unwrap();
        }
    } else {
        let mut start = 1;
        while start <= image.info().page_count {
            let count = 16.min(image.info().page_count - start + 1);
            writer.write(&image.pages(start, count).unwrap()).unwrap();
            start += count;
        }
    }
    writer.finish(image.info().page_count).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn inventory_pins_before_yield_and_groups_match_across_sizes_and_generations() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("donor");
    let db = seed(&path, 300, 1024, 0, 2500);
    let image = RepairImage::pin(&path, true).unwrap();
    let yielded = Cell::new(false);
    let (before, ()) = tokio::join!(image.inventory(8, &active), async {
        yielded.set(true);
    });
    let before = before.unwrap();
    assert!(yielded.get());
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::claim_generation(&db, "monsterft_generation", &[9; 16]).unwrap();
    db.execute("INSERT INTO items VALUES(999,?)", [vec![8; 30_000]])
        .unwrap();
    db.execute_batch("COMMIT").unwrap();
    assert_eq!(image.inventory(8, &active).await.unwrap(), before);
    let later = RepairImage::pin(&path, true).unwrap();
    later.prepare(&active).await.unwrap();
    assert!(later.info().page_count > image.info().page_count);
    let root: u32 = db
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='monsterft_generation'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let original = image.page(root).unwrap();
    assert_eq!(
        repair_group_digest(root, std::slice::from_ref(&original)).unwrap(),
        repair_group_digest(root, &later.pages(root, 1).unwrap()).unwrap()
    );
    let mut ordinary = original.clone();
    ordinary.kind = 0;
    assert_ne!(
        repair_group_digest(root, &[ordinary]).unwrap(),
        repair_group_digest(root, &[original]).unwrap()
    );
    let mut hash = create_repair_group_digest(1, 2);
    hash.update(&image.page(1).unwrap()).unwrap();
    assert_eq!(hash.digest().unwrap_err().code, Some(Code::MonsterCorrupt));
    assert_eq!(
        hash.update(&image.page(3).unwrap()).unwrap_err().code,
        Some(Code::RpcIllegal)
    );
    hash.update(&image.page(2).unwrap()).unwrap();
    assert_eq!(
        hash.digest().unwrap(),
        repair_group_digest(1, &image.pages(1, 2).unwrap()).unwrap()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn retirement_closes_pending_inventory_before_its_next_read() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("donor");
    let _db = seed(&path, 300, 1024, 0, 2500);
    let image = RepairImage::pin(&path, true).unwrap();
    let stopped = Cell::new(false);
    let check = || {
        if stopped.get() {
            Err(Error::new(Code::RepairFailed, "retired"))
        } else {
            Ok(())
        }
    };
    let (result, ()) = tokio::join!(image.inventory(8, &check), async {
        stopped.set(true);
        image.close().unwrap();
    });
    assert_eq!(result.unwrap_err().message, "retired");
    assert_eq!(image.page(1).unwrap_err().code, Some(Code::NodeNotOpen));
}

#[tokio::test(flavor = "current_thread")]
async fn full_copy_recreates_vacuum_format_and_accepts_reverse_page_order() {
    for mode in [0, 1, 2] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("donor");
        let target = temp.path().join("target");
        let db = seed(&path, 30, 1024, mode, 2500);
        db.execute_batch("DELETE FROM items WHERE id>=15").unwrap();
        let image = RepairImage::pin(&path, true).unwrap();
        let expected = image.inventory(7, &active).await.unwrap();
        std::fs::write(&target, b"unreadable old DB2").unwrap();
        copy(&image, &target, true, true).await;
        claim(&target);
        let installed = RepairImage::pin(&target, true).unwrap();
        assert_eq!(installed.inventory(7, &active).await.unwrap(), expected);
        assert_eq!(installed.info().auto_vacuum, mode);
        assert_eq!(
            repair_page_format(&image.page(1).unwrap().canonical).unwrap(),
            image.info().format()
        );
        installed
            .with_db(|db| {
                assert_integrity(db)?;
                assert_eq!(
                    db.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))?,
                    "wal"
                );
                assert_eq!(
                    db.query_row("PRAGMA synchronous", [], |row| row.get::<_, i64>(0))?,
                    2
                );
                Ok(())
            })
            .unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn partial_copy_grows_and_shrinks_and_requires_compatible_cached_format() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("donor");
    let target = temp.path().join("target");
    let db = seed(&path, 5, 1024, 0, 2500);
    let initial = RepairImage::pin(&path, true).unwrap();
    copy(&initial, &target, true, false).await;
    claim(&target);
    initial.close().unwrap();
    db.execute("INSERT INTO items VALUES(99,?)", [vec![11; 80_000]])
        .unwrap();
    let grown = RepairImage::pin(&path, true).unwrap();
    let expected = grown.inventory(4, &active).await.unwrap();
    let old = RepairImage::pin(&target, true).unwrap();
    let prior = old.inventory(4, &active).await.unwrap();
    old.close().unwrap();
    let mut writer = RepairWriter::open(&target, grown.info().format(), false).unwrap();
    let mut writes = 0;
    for (group, hash) in expected.hashes.iter().enumerate() {
        if prior.hashes.get(group) == Some(hash) {
            continue;
        }
        let start = group as u32 * 4 + 1;
        let count = 4.min(grown.info().page_count - start + 1);
        writer.write(&grown.pages(start, count).unwrap()).unwrap();
        writes += count;
    }
    writer.finish(grown.info().page_count).unwrap();
    claim(&target);
    let repaired = RepairImage::pin(&target, true).unwrap();
    assert_eq!(repaired.inventory(4, &active).await.unwrap(), expected);
    assert!(writes <= grown.info().page_count);
    repaired.close().unwrap();
    grown.close().unwrap();
    db.execute_batch("DELETE FROM items; VACUUM").unwrap();
    let small = RepairImage::pin(&path, true).unwrap();
    copy(&small, &target, false, false).await;
    claim(&target);
    let installed = RepairImage::pin(&target, true).unwrap();
    assert_eq!(
        installed.inventory(4, &active).await.unwrap(),
        small.inventory(4, &active).await.unwrap()
    );
    assert!(matches!(
        RepairWriter::open(
            &target,
            PageFormat {
                page_size: 1024,
                auto_vacuum: 1
            },
            false
        ),
        Err(Error {
            code: Some(Code::RepairFailed),
            ..
        })
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn whole_group_exceeds_old_limit_and_uses_64k_pages() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("donor");
    let _db = seed(&path, 300, 65536, 0, 65_000);
    let image = RepairImage::pin(&path, true).unwrap();
    image.prepare(&active).await.unwrap();
    let pages = image.pages(1, 300).unwrap();
    assert_eq!(pages.len(), 300);
    assert!(pages.iter().all(|page| page.canonical.len() == 65536));
    assert_eq!(
        image.inventory(300, &active).await.unwrap().hashes[0],
        repair_group_digest(1, &pages).unwrap()
    );
}

fn write_db1_from_source(source: &Path, target: &Path) {
    let rows: Vec<Db1LogEntry> = storage::read_database(source, |db| {
        let mut stmt = db.prepare(
            "SELECT seq,term,prev_hash,entry,entry_hash FROM raft_log ORDER BY seq DESC",
        )?;
        let list = stmt
            .query_map([], monsterft::log::stored_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(list
            .into_iter()
            .map(|r| Db1LogEntry {
                seq: r.seq,
                term: r.term,
                prev_hash: r.prev_hash,
                entry: r.entry,
                entry_hash: r.entry_hash,
            })
            .collect())
    })
    .unwrap();
    let mut writer = Db1LogWriter::open(target).unwrap();
    writer.write_batch(&rows).unwrap();
    writer.finish().unwrap();
}

#[test]
fn db1_log_writer_streams_rows_and_clears_corrupt_hint() {
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("target");
    let hint = storage::corrupt_hint_path(&target);
    std::fs::write(&hint, b"").unwrap();
    let h0 = entry_hash(0, 1, &ZERO_HASH, b"");
    let h1 = entry_hash(1, 1, &h0, b"cmd");
    let mut writer = Db1LogWriter::open(&target).unwrap();
    assert!(!hint.exists());
    writer
        .write_batch(&[
            Db1LogEntry {
                seq: 1,
                term: 1,
                prev_hash: h0,
                entry: b"cmd".to_vec(),
                entry_hash: h1,
            },
            Db1LogEntry {
                seq: 0,
                term: 1,
                prev_hash: ZERO_HASH,
                entry: vec![],
                entry_hash: h0,
            },
        ])
        .unwrap();
    writer.finish().unwrap();
    assert_eq!(writer.finish().unwrap_err().code, Some(Code::NodeNotOpen));
    let state = storage::read_database(&target, storage::verify_db1_full).unwrap();
    assert_eq!(state.head.unwrap().entry_hash, h1);
}

#[test]
fn reserved_lock_page_is_skipped_and_maximum_count_omits_truncation() {
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("target");
    let mut writer = RepairWriter::open(
        &target,
        PageFormat {
            page_size: 1024,
            auto_vacuum: 0,
        },
        true,
    )
    .unwrap();
    writer
        .write(&[RepairPage {
            pgno: 0x4000_0000 / 1024 + 1,
            kind: 0,
            canonical: vec![0; 1024].into(),
        }])
        .unwrap();
    writer.finish(MAX_PAGE).unwrap();
    assert!(std::fs::metadata(&target).unwrap().len() < 1024 * 1024);
}

#[test]
fn marker_roundtrip_detects_damage_and_is_separate_from_database_files() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path().join("db");
    assert_eq!(read_repair_marker(&base).unwrap(), None);
    let marker = monsterft::Value::from("active attempt");
    write_repair_marker(&base, &marker).unwrap();
    assert_eq!(read_repair_marker(&base).unwrap(), Some(marker));
    std::fs::write(repair_marker_path(&base), b"damaged marker").unwrap();
    assert_eq!(
        read_repair_marker(&base).unwrap_err().code,
        Some(Code::FrameCorrupt)
    );
    remove_repair_marker(&base).unwrap();
    assert_eq!(read_repair_marker(&base).unwrap(), None);
}

#[tokio::test(flavor = "current_thread")]
async fn final_validation_checks_each_db1_all_db2_groups_and_receipt_pairing() {
    let temp = tempfile::tempdir().unwrap();
    let donor = temp.path().join("donor");
    let source_log = temp.path().join("source-log");
    let base = temp.path().join("target");
    let paths = storage::database_paths(&base).unwrap();
    let db2 = seed(&donor, 30, 1024, 0, 2500);
    let zero_hash = entry_hash(0, 1, &ZERO_HASH, &[]);
    let entry = b"repair boundary".to_vec();
    let hash = entry_hash(1, 1, &zero_hash, &entry);
    db2.execute(
        "UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?",
        params![zero_hash.as_slice(), [0u8; 16].as_slice()],
    )
    .unwrap();
    let boundary = RepairBoundary {
        term: 1,
        seq: 1,
        hash,
        receipt: storage::read_apply(&db2).unwrap(),
        scrub_meta: Some(ScrubMeta {
            next_page: 2,
            cycle_end: 5,
        }),
    };
    let mut log = SqliteLog::new(&source_log).unwrap();
    log.open(|db| storage::create_meta(db, &[1; 16])).unwrap();
    log.append(
        &LogEntry {
            term: 1,
            entry: vec![],
        },
        None,
    )
    .unwrap();
    log.append(&LogEntry { term: 1, entry }, None).unwrap();
    log.election(1, Some("leader".into())).unwrap();
    log.close().unwrap();
    let data = RepairImage::pin(&donor, true).unwrap();
    let inventory = data.inventory(8, &active).await.unwrap();
    let manifest = Db2Manifest {
        page_count: inventory.page_count,
        group_pages: 8,
        hashes: inventory.hashes,
    };
    write_repair_marker(&base, &"incomplete").unwrap();
    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }
    copy(&data, &paths.apply, true, false).await;
    let wrong_boundary = RepairBoundary {
        hash: [0; 16],
        ..boundary.clone()
    };
    assert_eq!(
        finalize_repair(&base, &manifest, &wrong_boundary, &active)
            .await
            .unwrap_err()
            .code,
        Some(Code::RepairFailed)
    );
    let damage = Connection::open(&paths.apply).unwrap();
    damage
        .execute("UPDATE items SET value=? WHERE id=0", [vec![42; 2500]])
        .unwrap();
    drop(damage);
    let bad_db2 = finalize_repair(&base, &manifest, &boundary, &active)
        .await
        .unwrap_err();
    assert_eq!(bad_db2.code, Some(Code::RepairFailed));
    assert_eq!(
        bad_db2.message,
        "repair pages: DB2 donation group digest differs"
    );
    assert!(read_repair_marker(&base).unwrap().is_some());
    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }
    copy(&data, &paths.apply, true, false).await;
    assert_eq!(
        finalize_repair(&base, &manifest, &boundary, &active)
            .await
            .unwrap(),
        boundary.receipt
    );
    assert!(read_repair_marker(&base).unwrap().is_some());
    let states: Vec<_> = ProcRole::ALL
        .into_iter()
        .map(|role| storage::read_database(paths.proc(role), storage::read_state).unwrap())
        .collect();
    assert_eq!(states[0].meta.rev, 0);
    assert_eq!(states[0].meta.scrub_next_page, 2);
    assert_eq!(states[0].meta.scrub_cycle_end, 5);
    assert_eq!(
        states[0].meta.scrub_page_count,
        i64::from(manifest.page_count)
    );
    let generations = ProcRole::ALL.map(|role| {
        Connection::open(paths.proc(role))
            .unwrap()
            .query_row("SELECT generation FROM monsterft_meta", [], |row| {
                row.get::<_, Vec<u8>>(0)
            })
            .unwrap()
    });
    assert_eq!(generations[0], generations[1]);
    remove_repair_marker(&base).unwrap();
    assert!(read_repair_marker(&base).unwrap().is_none());
}

#[tokio::test]
async fn preserved_election_handles_two_proc_merge_and_conflicting_votes() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("node");
    let paths = storage::database_paths(&base).unwrap();
    let donor = dir.path().join("donor");
    let db2 = seed(&donor, 10, 4096, 0, 2500);
    let zero_hash = entry_hash(0, 3, &ZERO_HASH, &[]);
    let entry = b"repair boundary".to_vec();
    let hash = entry_hash(1, 3, &zero_hash, &entry);
    db2.execute(
        "UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?",
        params![zero_hash.as_slice(), [0u8; 16].as_slice()],
    )
    .unwrap();
    let boundary = RepairBoundary {
        term: 3,
        seq: 1,
        hash,
        receipt: storage::read_apply(&db2).unwrap(),
        scrub_meta: None,
    };
    drop(db2);

    let source_log = dir.path().join("db1");
    let mut log = SqliteLog::new(&source_log).unwrap();
    log.open(|db| storage::create_meta(db, &[1; 16])).unwrap();
    log.append(
        &LogEntry {
            term: 3,
            entry: vec![],
        },
        None,
    )
    .unwrap();
    log.append(
        &LogEntry {
            term: 3,
            entry: entry.clone(),
        },
        None,
    )
    .unwrap();
    log.election(3, Some("leader".into())).unwrap();
    log.close().unwrap();

    let data = RepairImage::pin(&donor, true).unwrap();
    let inventory = data.inventory(8, &active).await.unwrap();
    let manifest = Db2Manifest {
        page_count: inventory.page_count,
        group_pages: 8,
        hashes: inventory.hashes,
    };

    // 1. Conflicting non-null votes in same term advance term with voted_for = None.
    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }
    for (role, voter) in [(ProcRole::A, "peer-a"), (ProcRole::B, "peer-b")] {
        let db = Connection::open(paths.proc(role)).unwrap();
        let eh = compute_election_hash(4, Some(voter));
        db.execute(
            "UPDATE raft_election SET current_term=4, voted_for=?, row_hash=? WHERE id=1",
            params![voter, eh.as_slice()],
        )
        .unwrap();
    }
    let conflict = read_preserved_election(&base).unwrap();
    assert_eq!(conflict.term, 5);
    assert_eq!(conflict.voted_for, None);

    // 2. Single readable DB1 preserves its election when sibling is unreadable.
    std::fs::write(&paths.proc_b, b"corrupt db1").unwrap();
    let single = read_preserved_election(&base).unwrap();
    assert_eq!(single.term, 4);
    assert_eq!(single.voted_for.as_deref(), Some("peer-a"));

    // 3. Existing marker carries preserved election across mid-install crashes.
    write_repair_marker(
        &base,
        &monsterft::Value::Map(vec![(
            "election".into(),
            monsterft::Value::Map(vec![
                ("term".into(), 4.into()),
                ("votedFor".into(), "peer-e".into()),
            ]),
        )]),
    )
    .unwrap();
    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }
    let from_marker = read_preserved_election(&base).unwrap();
    assert_eq!(from_marker.term, 4);
    assert_eq!(from_marker.voted_for.as_deref(), Some("peer-e"));

    // 4. finalize_repair_with_election restores higher local election into both DB1s.
    copy(&data, &paths.apply, true, false).await;
    finalize_repair_with_election(&base, &manifest, &boundary, Some(&from_marker), &active)
        .await
        .unwrap();
    for role in ProcRole::ALL {
        let state = storage::read_database(paths.proc(role), storage::read_state).unwrap();
        assert_eq!(state.election.term, 4);
        assert_eq!(state.election.voted_for.as_deref(), Some("peer-e"));
    }

    // 5. Lower local election falls back to boundary term with voted_for = None.
    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }
    copy(&data, &paths.apply, true, false).await;
    let older = monsterft::log::Election {
        term: 2,
        voted_for: Some("old-peer".into()),
    };
    finalize_repair_with_election(&base, &manifest, &boundary, Some(&older), &active)
        .await
        .unwrap();
    for role in ProcRole::ALL {
        let state = storage::read_database(paths.proc(role), storage::read_state).unwrap();
        assert_eq!(state.election.term, 3);
        assert_eq!(state.election.voted_for, None);
    }

    // 6. Equal term with local vote preserves local voted_for.
    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }
    copy(&data, &paths.apply, true, false).await;
    let same_term = monsterft::log::Election {
        term: 3,
        voted_for: Some("peer-e".into()),
    };
    finalize_repair_with_election(&base, &manifest, &boundary, Some(&same_term), &active)
        .await
        .unwrap();
    for role in ProcRole::ALL {
        let state = storage::read_database(paths.proc(role), storage::read_state).unwrap();
        assert_eq!(state.election.term, 3);
        assert_eq!(state.election.voted_for.as_deref(), Some("peer-e"));
    }
    remove_repair_marker(&base).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_repair_detects_raw_disk_corruption_on_db1_and_untouched_partial_db2_groups() {
    use std::io::{Seek, SeekFrom, Write};

    let temp = tempfile::tempdir().unwrap();
    let donor = temp.path().join("donor");
    let source_log = temp.path().join("source-log");
    let base = temp.path().join("target");
    let paths = storage::database_paths(&base).unwrap();

    let db2 = seed(&donor, 40, 1024, 0, 2500);
    let zero_hash = entry_hash(0, 1, &ZERO_HASH, &[]);
    let entry = b"repair-boundary-payload-bytes".to_vec();
    let hash = entry_hash(1, 1, &zero_hash, &entry);
    db2.execute(
        "UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?",
        params![zero_hash.as_slice(), [0u8; 16].as_slice()],
    )
    .unwrap();
    let boundary = RepairBoundary {
        term: 1,
        seq: 1,
        hash,
        receipt: storage::read_apply(&db2).unwrap(),
        scrub_meta: None,
    };

    let mut log = SqliteLog::new(&source_log).unwrap();
    log.open(|db| storage::create_meta(db, &[1; 16])).unwrap();
    log.append(
        &LogEntry {
            term: 1,
            entry: vec![],
        },
        None,
    )
    .unwrap();
    log.append(
        &LogEntry {
            term: 1,
            entry: entry.clone(),
        },
        None,
    )
    .unwrap();
    log.election(1, Some("leader".into())).unwrap();
    log.close().unwrap();

    // Seed target DB2 initially, then mutate only the last row on donor so partial repair writes 1 group.
    let initial = RepairImage::pin(&donor, true).unwrap();
    copy(&initial, &paths.apply, true, false).await;
    claim(&paths.apply);
    initial.close().unwrap();
    db2.execute("UPDATE items SET value=? WHERE id=39", [vec![0xaa; 2500]])
        .unwrap();

    let data = RepairImage::pin(&donor, true).unwrap();
    let inventory = data.inventory(8, &active).await.unwrap();
    let manifest = Db2Manifest {
        page_count: inventory.page_count,
        group_pages: 8,
        hashes: inventory.hashes.clone(),
    };

    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }

    // Corrupt a raw byte of `entry` directly on disk in DB1b (bypassing SQLite).
    let raw_db1b = std::fs::read(&paths.proc_b).unwrap();
    let entry_off = raw_db1b
        .windows(entry.len())
        .position(|w| w == entry.as_slice())
        .expect("boundary entry payload must reside in DB1b") as u64;
    {
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&paths.proc_b)
            .unwrap();
        f.seek(SeekFrom::Start(entry_off)).unwrap();
        f.write_all(&[entry[0] ^ 0xff]).unwrap();
        f.sync_all().unwrap();
    }
    let bad_db1 = finalize_repair(&base, &manifest, &boundary, &active)
        .await
        .unwrap_err();
    assert_eq!(bad_db1.code, Some(Code::LogCorrupt));

    // Restore DB1b, run partial DB2 repair for changed groups only, then flip 1 raw byte in an untouched DB2 group on disk.
    write_db1_from_source(&source_log, &paths.proc_b);
    let old = RepairImage::pin(&paths.apply, true).unwrap();
    let prior = old.inventory(8, &active).await.unwrap();
    old.close().unwrap();
    let mut writer = RepairWriter::open(&paths.apply, data.info().format(), false).unwrap();
    let mut untouched_group = None;
    for (group, group_hash) in inventory.hashes.iter().enumerate() {
        if prior.hashes.get(group) == Some(group_hash) {
            if group > 0 && untouched_group.is_none() {
                untouched_group = Some(group as u32);
            }
            continue;
        }
        let start = group as u32 * 8 + 1;
        let count = 8.min(data.info().page_count - start + 1);
        writer.write(&data.pages(start, count).unwrap()).unwrap();
    }
    writer.finish(data.info().page_count).unwrap();

    let untouched_pgno = untouched_group.expect("must have an untouched non-header group") * 8 + 1;
    let byte_off = u64::from(untouched_pgno - 1) * u64::from(data.info().page_size) + 128;
    {
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&paths.apply)
            .unwrap();
        f.seek(SeekFrom::Start(byte_off)).unwrap();
        let mut orig = [0u8; 1];
        std::io::Read::read_exact(&mut f, &mut orig).unwrap();
        f.seek(SeekFrom::Start(byte_off)).unwrap();
        f.write_all(&[orig[0] ^ 0x01]).unwrap();
        f.sync_all().unwrap();
    }

    let bad_db2 = finalize_repair(&base, &manifest, &boundary, &active)
        .await
        .unwrap_err();
    assert_eq!(bad_db2.code, Some(Code::RepairFailed));
    assert_eq!(
        bad_db2.message,
        "repair pages: DB2 donation group digest differs"
    );

    // Re-copy clean DB1a/b and DB2, verify finalize_repair succeeds and leaves zero lingering locks.
    for role in ProcRole::ALL {
        write_db1_from_source(&source_log, paths.proc(role));
    }
    copy(&data, &paths.apply, true, false).await;
    assert_eq!(
        finalize_repair(&base, &manifest, &boundary, &active)
            .await
            .unwrap(),
        boundary.receipt
    );
    for path in [&paths.proc_a, &paths.proc_b, &paths.apply] {
        let check = Connection::open(path).unwrap();
        check.execute_batch("BEGIN EXCLUSIVE; ROLLBACK;").unwrap();
    }
}

#[tokio::test]
async fn target_inventory_matches_strict_inventory_on_healthy_image() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("target.db");
    let db = seed(&path, 40, 4096, 0, 2500);
    let image = RepairImage::pin(&path, true).unwrap();
    let strict = image.inventory(4, &active).await.unwrap();
    let lenient = image.target_inventory(4, &active).await.unwrap();
    assert_eq!(lenient.page_count, strict.page_count);
    assert_eq!(lenient.hashes.len(), strict.hashes.len());
    for (i, hash) in strict.hashes.iter().enumerate() {
        assert_eq!(lenient.hashes[i], Some(*hash));
    }
    drop(image);
    drop(db);
}
