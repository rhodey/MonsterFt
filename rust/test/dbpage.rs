use monsterft::{error, generation, protocol};

// Include the implementation so boundary fixtures can supply a sparse stream to
// the private installer without adding a public API solely for fault injection.
mod dbpage {
    include!("../src/dbpage.rs");

    use rusqlite::{OpenFlags, config::DbConfig, session::Session};
    use std::{
        fs::{self, File, OpenOptions},
        io::{Read, Seek, SeekFrom, Write},
        path::Path,
    };

    fn seed(path: &Path, rows: usize, page_size: u32, table: &str) -> Connection {
        let db = Connection::open(path).unwrap();
        db.execute_batch(&format!(
            "PRAGMA page_size={page_size}; PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0;
             PRAGMA secure_delete=OFF;
             CREATE TABLE generation(id INTEGER PRIMARY KEY, generation BLOB NOT NULL);
             INSERT INTO generation VALUES(1,zeroblob(16));
             CREATE TABLE {table}(id INTEGER PRIMARY KEY,value BLOB);
             CREATE INDEX item_size ON {table}(length(value));
             CREATE TABLE scratch(value BLOB); BEGIN IMMEDIATE;"
        ))
        .unwrap();
        {
            let mut insert = db
                .prepare(&format!("INSERT INTO {table} VALUES(?,?)"))
                .unwrap();
            for i in 0..rows {
                insert
                    .execute(params![i as i64, vec![i as u8; 100 + i % 7 * 300]])
                    .unwrap();
            }
            let mut insert = db.prepare("INSERT INTO scratch VALUES(?)").unwrap();
            for i in 0..16 {
                insert.execute([vec![0x70 + i; 6000]]).unwrap();
            }
        }
        db.execute_batch("DELETE FROM scratch; COMMIT").unwrap();
        db
    }

    fn controller(path: &Path) -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)
            .unwrap();
        db.execute("ATTACH ? AS repair", [path.to_str().unwrap()])
            .unwrap();
        db.execute_batch(
            "PRAGMA repair.journal_mode=WAL; PRAGMA repair.synchronous=FULL;
             PRAGMA repair.wal_autocheckpoint=0; PRAGMA repair.cache_size=5;",
        )
        .unwrap();
        db
    }

    fn image(db: &Connection) -> PageImage {
        db.execute_batch("BEGIN").unwrap();
        let image = read_db1_image(db, "main").unwrap();
        db.execute_batch("ROLLBACK").unwrap();
        image
    }

    fn collected(db: &Connection) -> (PageImage, Vec<Page>) {
        db.execute_batch("BEGIN").unwrap();
        let image = read_db1_image(db, "main").unwrap();
        let pages = image
            .pages(db)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        db.execute_batch("ROLLBACK").unwrap();
        (image, pages)
    }

    fn ordinary_page(db: &Connection, pgno: u32, schema: &str) -> Page {
        let raw: Vec<u8> = db
            .query_row(
                "SELECT data FROM main.sqlite_dbpage WHERE schema=? AND pgno=?",
                params![schema, pgno],
                |row| row.get(0),
            )
            .unwrap();
        let mut canonical = raw.clone();
        if pgno == 1 {
            mask_header(&mut canonical);
        }
        Page {
            pgno,
            kind: if pgno == 1 { HEADER } else { ORDINARY },
            raw,
            canonical,
        }
    }

    fn write_pages(path: &Path, pages: &[(u32, Vec<u8>)]) {
        let db = controller(path);
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        for (pgno, data) in pages {
            db.execute(
                "INSERT INTO main.sqlite_dbpage(pgno,data,schema) VALUES(?,?,'repair')",
                params![pgno, data],
            )
            .unwrap();
        }
        db.execute_batch("COMMIT").unwrap();
        db.close().unwrap();
    }

    fn assert_wal_full(db: &Connection) {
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

    #[test]
    fn bundled_runtime_supports_dbpage_and_session_patchsets_with_defensive_owners() {
        let db = Connection::open_in_memory().unwrap();
        for option in [
            "ENABLE_DBPAGE_VTAB",
            "ENABLE_SESSION",
            "ENABLE_PREUPDATE_HOOK",
        ] {
            assert_eq!(
                db.query_row("SELECT sqlite_compileoption_used(?)", [option], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                1,
                "{option}"
            );
        }
        assert!(db.db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE).unwrap());
        db.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY,value TEXT)")
            .unwrap();
        let mut session = Session::new(&db).unwrap();
        session.attach(Some("items")).unwrap();
        db.execute_batch("BEGIN IMMEDIATE; INSERT INTO items VALUES(1,'value'); COMMIT")
            .unwrap();
        let mut patchset = Vec::new();
        session.patchset_strm(&mut patchset).unwrap();
        assert!(!patchset.is_empty());
        drop(session);
        let header = ordinary_page(&db, 1, "main");
        assert!(
            db.execute(
                "INSERT INTO sqlite_dbpage(pgno,data) VALUES(1,?)",
                [&header.raw]
            )
            .is_err()
        );
        db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)
            .unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        db.execute(
            "INSERT INTO sqlite_dbpage(pgno,data) VALUES(1,?)",
            [&header.raw],
        )
        .unwrap();
        db.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn manifest_binds_complete_typed_pages_and_pins_wal_content() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source");
        let writer = seed(&path, 8, 1024, "items");
        let reader = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        assert_eq!(
            read_db1_image(&reader, "main").unwrap_err().code,
            Some(Code::MonsterIllegal)
        );
        reader.execute_batch("BEGIN").unwrap();
        let before = read_db1_image(&reader, "main").unwrap();
        assert_eq!(
            read_db2_image(&reader, "main").unwrap_err().code,
            Some(Code::MonsterCorrupt),
            "DB2 normalization requires its dedicated generation table"
        );
        assert_eq!(
            read_db2_range(
                &reader,
                &ScrubRange {
                    start: 1,
                    count: 1,
                    cycle_end: before.page_count,
                },
                "main",
            )
            .unwrap_err()
            .code,
            Some(Code::MonsterCorrupt),
            "DB2 range normalization requires its dedicated generation table"
        );
        let pages = before
            .pages(&reader)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(pages.len(), before.page_count as usize);
        let mut encoded = DB1_DOMAIN.to_vec();
        encoded.extend_from_slice(&before.page_size.to_be_bytes());
        encoded.extend_from_slice(&before.page_count.to_be_bytes());
        for (i, page) in pages.iter().enumerate() {
            assert_eq!(page.pgno, i as u32 + 1);
            encoded.extend_from_slice(&page.pgno.to_be_bytes());
            encoded.push(page.kind);
            encoded.extend_from_slice(&page.canonical);
        }
        assert_eq!(
            before.digest,
            xxhash_rust::xxh3::xxh3_128(&encoded).to_be_bytes()
        );
        writer
            .execute(
                "UPDATE items SET value=? WHERE id=1",
                [b"later WAL content".as_slice()],
            )
            .unwrap();
        assert_eq!(
            read_db1_image(&reader, "main").unwrap().digest,
            before.digest
        );
        assert_eq!(
            before
                .pages(&reader)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap(),
            pages
        );
        reader.execute_batch("ROLLBACK").unwrap();
        assert!(matches!(before.pages(&reader), Err(e) if e.code == Some(Code::MonsterIllegal)));
        let committed = image(&reader);
        assert_ne!(committed.digest, before.digest);
        writer
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        assert_eq!(image(&reader).digest, committed.digest);
        assert_wal_full(&writer);
    }

    #[test]
    fn canonicalization_masks_only_header_counters_and_complete_free_leaves() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source");
        let db = seed(&path, 8, 1024, "items");
        let (before, pages) = collected(&db);
        let mut header = pages[0].raw.clone();
        header[24..28].fill(0);
        header[92..96].fill(0);
        assert_eq!(pages[0].kind, HEADER);
        assert_eq!(pages[0].canonical, header);
        let leaves: Vec<_> = pages.iter().filter(|p| p.kind == FREE_LEAF).collect();
        assert!(leaves.len() > 1);
        assert!(leaves.iter().all(|p| p.canonical.iter().all(|v| *v == 0)));
        assert!(
            pages
                .iter()
                .filter(|p| p.kind == ORDINARY)
                .all(|p| p.raw == p.canonical)
        );
        db.close().unwrap();
        write_pages(
            &path,
            &[(leaves[0].pgno, vec![0xa9; before.page_size as usize])],
        );
        let changed = Connection::open(&path).unwrap();
        let (after, after_pages) = collected(&changed);
        assert_ne!(after_pages[leaves[0].pgno as usize - 1].raw, leaves[0].raw);
        assert_eq!(after.digest, before.digest);
        changed.execute_batch("PRAGMA user_version=19").unwrap();
        let changed_header = image(&changed);
        assert_ne!(changed_header.digest, before.digest);
        changed
            .execute("UPDATE generation SET generation=?", [vec![9u8; 16]])
            .unwrap();
        assert_ne!(image(&changed).digest, changed_header.digest);
    }

    #[test]
    fn install_grows_and_truncates_across_schema_changes_then_reopens_in_wal_full() {
        for (source_rows, target_rows, size) in [(180, 1, 1024), (1, 180, 1024), (9, 1, 65536)] {
            let dir = tempfile::tempdir().unwrap();
            let donor = seed(&dir.path().join("donor"), source_rows, size, "items");
            let path = dir.path().join("target");
            let target = seed(&path, target_rows, size, "old_items");
            let old = image(&target);
            target.close().unwrap();
            donor.execute_batch("BEGIN").unwrap();
            let expected = read_db1_image(&donor, "main").unwrap();
            let controller = controller(&path);
            controller.execute_batch("BEGIN IMMEDIATE").unwrap();
            assert_eq!(
                read_db1_image(&controller, "repair").unwrap().digest,
                old.digest
            );
            write_db1_image(&controller, &donor, &expected, "repair").unwrap();
            assert!(!controller.is_autocommit());
            controller.execute_batch("COMMIT").unwrap();
            controller.close().unwrap();
            donor.execute_batch("ROLLBACK").unwrap();
            let reopened = Connection::open(&path).unwrap();
            let installed = image(&reopened);
            assert_eq!(installed.digest, expected.digest);
            assert_eq!(installed.page_count, expected.page_count);
            assert_eq!(
                reopened
                    .query_row("SELECT count(*) FROM items", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                source_rows as i64
            );
            assert!(reopened.prepare("SELECT * FROM old_items").is_err());
            assert_wal_full(&reopened);
            reopened.execute_batch("CREATE TABLE continued(id INTEGER PRIMARY KEY); INSERT INTO continued VALUES(1)").unwrap();
            assert_eq!(
                reopened
                    .query_row("SELECT id FROM continued", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                1
            );
        }
    }

    #[test]
    fn install_uses_the_attached_schema_selected_when_the_image_was_read() {
        let dir = tempfile::tempdir().unwrap();
        let attached_path = dir.path().join("attached");
        let target_path = dir.path().join("target");
        seed(&attached_path, 8, 1024, "items").close().unwrap();
        seed(&target_path, 1, 1024, "old_items").close().unwrap();
        let donor = seed(&dir.path().join("main"), 2, 1024, "unselected_items");
        donor
            .execute(
                "ATTACH ? AS \"selected donor\"",
                [attached_path.to_str().unwrap()],
            )
            .unwrap();
        donor.execute_batch("BEGIN").unwrap();
        let selected = read_db1_image(&donor, "selected donor").unwrap();
        let unselected = read_db1_image(&donor, "main").unwrap();
        assert_ne!(selected.digest, unselected.digest);
        let installer = controller(&target_path);
        installer.execute_batch("BEGIN IMMEDIATE").unwrap();
        write_db1_image(&installer, &donor, &selected, "repair").unwrap();
        installer.execute_batch("COMMIT").unwrap();
        installer.close().unwrap();
        donor.execute_batch("ROLLBACK").unwrap();
        let reopened = Connection::open(&target_path).unwrap();
        assert_eq!(image(&reopened).digest, selected.digest);
        assert_eq!(
            reopened
                .query_row("SELECT count(*) FROM items", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            8
        );
        assert!(reopened.prepare("SELECT * FROM unselected_items").is_err());
        assert!(reopened.prepare("SELECT * FROM old_items").is_err());
    }

    #[test]
    fn streamed_install_keeps_the_captured_donor_after_later_writes_change_allocation() {
        let dir = tempfile::tempdir().unwrap();
        let donor_path = dir.path().join("donor");
        let target_path = dir.path().join("target");
        let writer = seed(&donor_path, 8, 1024, "items");
        seed(&target_path, 1, 1024, "old_items").close().unwrap();
        let reader =
            Connection::open_with_flags(&donor_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let donor = read_db1_image(&reader, "main").unwrap();
        let free_before: u32 = reader
            .query_row("PRAGMA freelist_count", [], |r| r.get(0))
            .unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        writer
            .execute(
                "UPDATE items SET value=? WHERE id=1",
                [b"newer donor value".as_slice()],
            )
            .unwrap();
        for id in 8..100 {
            writer
                .execute(
                    "INSERT INTO items VALUES(?,?)",
                    params![id, vec![id as u8; 6000]],
                )
                .unwrap();
        }
        writer.execute_batch("COMMIT").unwrap();
        let newer = image(&writer);
        assert_ne!(newer.digest, donor.digest);
        assert!(newer.page_count > donor.page_count);
        assert!(
            writer
                .query_row("PRAGMA freelist_count", [], |r| r.get::<_, u32>(0))
                .unwrap()
                < free_before
        );
        let controller = controller(&target_path);
        controller.execute_batch("BEGIN IMMEDIATE").unwrap();
        write_db1_image(&controller, &reader, &donor, "repair").unwrap();
        controller.execute_batch("COMMIT").unwrap();
        controller.close().unwrap();
        reader.execute_batch("ROLLBACK").unwrap();
        let reopened = Connection::open(&target_path).unwrap();
        let installed = image(&reopened);
        assert_eq!(installed.digest, donor.digest);
        assert_eq!(installed.page_count, donor.page_count);
        assert_eq!(
            reopened
                .query_row("SELECT count(*) FROM items", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            8
        );
    }

    #[test]
    fn partial_install_readback_failure_and_truncation_all_roll_back() {
        for fault in ["partial", "readback", "after-truncation"] {
            let dir = tempfile::tempdir().unwrap();
            let donor = seed(&dir.path().join("donor"), 1, 1024, "items");
            let path = dir.path().join("target");
            let target = seed(&path, 180, 1024, "old_items");
            let before = image(&target);
            target.close().unwrap();
            donor.execute_batch("BEGIN").unwrap();
            let expected = read_db1_image(&donor, "main").unwrap();
            let controller = controller(&path);
            assert_eq!(
                write_db1_image(&controller, &donor, &expected, "repair")
                    .unwrap_err()
                    .code,
                Some(Code::MonsterIllegal)
            );
            controller.execute_batch("BEGIN IMMEDIATE").unwrap();
            let mut pass = 0;
            let result = write_image(
                &controller,
                expected.page_size,
                expected.page_count,
                "repair",
                || {
                    pass += 1;
                    let pass = pass;
                    Ok(expected.pages(&donor)?.map(move |page| {
                        let mut page = page?;
                        if pass == 1 && page.pgno == 3 && fault == "partial" {
                            return Err(Error::application("interrupted page install"));
                        }
                        if pass == 2 && page.pgno == 2 && fault == "readback" {
                            *page.canonical.last_mut().unwrap() ^= 1;
                        }
                        Ok(page)
                    }))
                },
            );
            match fault {
                "partial" => assert!(
                    result
                        .unwrap_err()
                        .message
                        .contains("interrupted page install")
                ),
                "readback" => assert!(
                    result
                        .unwrap_err()
                        .message
                        .contains("installed page 2 differs from the donor")
                ),
                _ => result.unwrap(),
            }
            controller.execute_batch("ROLLBACK").unwrap();
            controller.close().unwrap();
            donor.execute_batch("ROLLBACK").unwrap();
            let reopened = Connection::open(&path).unwrap();
            assert_eq!(image(&reopened).digest, before.digest);
            assert_eq!(
                reopened
                    .query_row("SELECT count(*) FROM old_items", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                180
            );
        }
    }

    #[test]
    fn normalized_header_transfer_regenerates_recipient_counters_at_commit() {
        let dir = tempfile::tempdir().unwrap();
        let donor = seed(&dir.path().join("donor"), 8, 1024, "items");
        let path = dir.path().join("target");
        seed(&path, 1, 1024, "old_items").close().unwrap();
        donor.execute_batch("BEGIN").unwrap();
        let expected = read_db1_image(&donor, "main").unwrap();
        let controller = controller(&path);
        controller.execute_batch("BEGIN IMMEDIATE").unwrap();
        write_image(
            &controller,
            expected.page_size,
            expected.page_count,
            "repair",
            || {
                Ok(expected.pages(&donor)?.map(|page| {
                    let mut page = page?;
                    if page.kind == HEADER {
                        page.raw.clone_from(&page.canonical);
                    }
                    Ok(page)
                }))
            },
        )
        .unwrap();
        controller.execute_batch("COMMIT").unwrap();
        controller.close().unwrap();
        let reopened = Connection::open(&path).unwrap();
        let (installed, pages) = collected(&reopened);
        assert_eq!(installed.digest, expected.digest);
        assert_ne!(read_u32(&pages[0].raw, 24), 0);
        assert_eq!(read_u32(&pages[0].raw, 24), read_u32(&pages[0].raw, 92));
    }

    #[test]
    fn unusable_freelists_headers_and_active_page_misclassification_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let source_path = dir.path().join("seed");
        let source = seed(&source_path, 8, 1024, "items");
        let (baseline, pages) = collected(&source);
        let active: u32 = source
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name='items'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        source.close().unwrap();
        let trunk_number = read_u32(&pages[0].raw, 32);
        for fault in [
            "cycle",
            "bounds",
            "duplicate",
            "count",
            "overfull",
            "active",
            "writer-version",
            "reserved",
            "truncated",
        ] {
            let path = dir.path().join(fault);
            fs::copy(&source_path, &path).unwrap();
            let mut header = pages[0].raw.clone();
            let mut trunk = pages[trunk_number as usize - 1].raw.clone();
            let put = |bytes: &mut [u8], offset: usize, value: u32| {
                bytes[offset..offset + 4].copy_from_slice(&value.to_be_bytes())
            };
            match fault {
                "cycle" => put(&mut trunk, 0, trunk_number),
                "bounds" => put(&mut trunk, 8, baseline.page_count + 1),
                "duplicate" => {
                    let first = read_u32(&trunk, 8);
                    put(&mut trunk, 12, first);
                }
                "count" => {
                    let old = read_u32(&header, 36);
                    put(&mut header, 36, old - 1);
                }
                "overfull" => put(&mut trunk, 4, baseline.page_size / 4),
                "active" => put(&mut trunk, 8, active),
                "writer-version" => put(&mut header, 96, 1),
                "reserved" => header[20] = 1,
                _ => {}
            }
            let mut file = OpenOptions::new().write(true).open(&path).unwrap();
            file.write_all(&header).unwrap();
            file.seek(SeekFrom::Start(
                u64::from(trunk_number - 1) * u64::from(baseline.page_size),
            ))
            .unwrap();
            file.write_all(&trunk).unwrap();
            if fault == "truncated" {
                file.set_len(u64::from(baseline.page_size) * 2).unwrap();
            }
            drop(file);
            let damaged =
                Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            damaged.execute_batch("BEGIN").unwrap();
            let error = read_db1_image(&damaged, "main").unwrap_err();
            if fault == "active" {
                assert!(error.message.contains("integrity_check"), "{error}");
            } else {
                assert!(
                    matches!(error.code, Some(Code::MonsterCorrupt | Code::SqliteError)),
                    "{fault}: {error}"
                );
            }
        }
    }

    // A valid sparse database spanning the lock-byte boundary. Page 2 is an
    // empty table; all other usable pages belong to the freelist.
    fn sparse_database(path: &Path, page_size: u32, page_count: u32) -> Vec<u32> {
        let seed = Connection::open(path).unwrap();
        seed.execute_batch(&format!(
            "PRAGMA page_size={page_size}; PRAGMA journal_mode=WAL; CREATE TABLE t(x)"
        ))
        .unwrap();
        seed.close().unwrap();
        let lock_page = 0x4000_0000 / page_size + 1;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut header = vec![0; page_size as usize];
        file.read_exact(&mut header).unwrap();
        header[28..32].copy_from_slice(&page_count.to_be_bytes());
        header[32..36].copy_from_slice(&3u32.to_be_bytes());
        header[36..40]
            .copy_from_slice(&(page_count - 2 - u32::from(page_count >= lock_page)).to_be_bytes());
        file.set_len(u64::from(page_count) * u64::from(page_size))
            .unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&header).unwrap();
        let mut metadata = vec![1, 2];
        let mut trunk = 3;
        while trunk <= page_count {
            let mut bytes = vec![0; page_size as usize];
            let mut next = trunk + 1;
            let mut count = 0u32;
            while count < page_size / 4 - 8 && next <= page_count {
                if next != lock_page {
                    let offset = 8 + 4 * count as usize;
                    bytes[offset..offset + 4].copy_from_slice(&next.to_be_bytes());
                    count += 1;
                }
                next += 1;
            }
            if next == lock_page {
                next += 1;
            }
            bytes[..4].copy_from_slice(&(if next <= page_count { next } else { 0 }).to_be_bytes());
            bytes[4..8].copy_from_slice(&count.to_be_bytes());
            file.seek(SeekFrom::Start(u64::from(trunk - 1) * u64::from(page_size)))
                .unwrap();
            file.write_all(&bytes).unwrap();
            metadata.push(trunk);
            trunk = next;
        }
        if page_count >= lock_page {
            file.seek(SeekFrom::Start(0x4000_0000)).unwrap();
            file.write_all(&[0x5a]).unwrap();
        }
        metadata
    }

    #[test]
    fn reserved_lock_page_is_read_as_zero_and_omitted_only_from_data_writes() {
        for size in [4096, 65536] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let lock_page = 0x4000_0000 / size + 1;
            sparse_database(&path, size, lock_page + 1);
            let controller = controller(&path);
            controller.execute_batch("BEGIN IMMEDIATE").unwrap();
            let mut pages: Vec<_> = [lock_page - 1, lock_page, lock_page + 1]
                .map(|pgno| ordinary_page(&controller, pgno, "repair"))
                .into();
            assert!(pages[1].raw.iter().all(|v| *v == 0));
            for (i, value) in [(0, 0x31), (2, 0x32)] {
                pages[i].raw.fill(value);
                pages[i].canonical.fill(value);
            }
            write_image(&controller, size, lock_page + 1, "repair", || {
                Ok(pages.clone().into_iter().map(Ok))
            })
            .unwrap();
            controller.execute_batch("COMMIT").unwrap();
            controller.close().unwrap();
            let reopened = Connection::open(&path).unwrap();
            assert_eq!(
                reopened
                    .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                    .unwrap(),
                "ok"
            );
            assert_eq!(
                ordinary_page(&reopened, lock_page - 1, "main").raw,
                pages[0].raw
            );
            assert_eq!(
                ordinary_page(&reopened, lock_page + 1, "main").raw,
                pages[2].raw
            );
            assert!(
                ordinary_page(&reopened, lock_page, "main")
                    .raw
                    .iter()
                    .all(|v| *v == 0)
            );
            assert_eq!(
                reopened
                    .query_row("PRAGMA page_count", [], |r| r.get::<_, u32>(0))
                    .unwrap(),
                lock_page + 1
            );
            assert_wal_full(&reopened);
        }
    }

    #[test]
    fn null_truncation_marker_at_reserved_page_still_truncates() {
        for size in [4096, 65536] {
            let dir = tempfile::tempdir().unwrap();
            let donor_path = dir.path().join("donor");
            let path = dir.path().join("target");
            let lock_page = 0x4000_0000 / size + 1;
            let metadata = sparse_database(&donor_path, size, lock_page - 1);
            sparse_database(&path, size, lock_page + 1);
            let donor =
                Connection::open_with_flags(&donor_path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            donor.execute_batch("BEGIN").unwrap();
            let controller = controller(&path);
            controller.execute_batch("BEGIN IMMEDIATE").unwrap();
            write_image(&controller, size, lock_page - 1, "repair", || {
                Ok(metadata
                    .iter()
                    .map(|&pgno| Ok(ordinary_page(&donor, pgno, "main"))))
            })
            .unwrap();
            controller.execute_batch("COMMIT").unwrap();
            controller.close().unwrap();
            let reopened = Connection::open(&path).unwrap();
            assert_eq!(
                reopened
                    .query_row("PRAGMA page_count", [], |r| r.get::<_, u32>(0))
                    .unwrap(),
                lock_page - 1
            );
            assert_eq!(
                reopened
                    .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                    .unwrap(),
                "ok"
            );
            reopened.close().unwrap();
            assert_eq!(fs::metadata(&path).unwrap().len(), 0x4000_0000);
        }
    }

    #[test]
    fn complete_stream_includes_reserved_page_in_canonical_image() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let size = 65536;
        let lock_page = 0x4000_0000 / size + 1;
        sparse_database(&path, size, lock_page + 1);
        let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        db.execute_batch("BEGIN").unwrap();
        let image = read_db1_image(&db, "main").unwrap();
        assert_eq!(image.page_count, lock_page + 1);
        let mut count = 0;
        for page in image.pages(&db).unwrap() {
            let page = page.unwrap();
            count += 1;
            if page.pgno == lock_page {
                assert_eq!(page.kind, ORDINARY);
                assert!(page.raw.iter().all(|v| *v == 0));
                assert_eq!(page.raw, page.canonical);
            }
        }
        assert_eq!(count, image.page_count);
    }

    #[test]
    fn maximum_page_write_omits_an_illegal_truncation_marker() {
        for size in [4096, 65536] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let seed = Connection::open(&path).unwrap();
            seed.execute_batch(&format!(
                "PRAGMA page_size={size}; PRAGMA journal_mode=WAL; CREATE TABLE t(x)"
            ))
            .unwrap();
            seed.close().unwrap();
            let original_size = fs::metadata(&path).unwrap().len();
            let controller = controller(&path);
            controller
                .execute_batch(
                    "PRAGMA repair.cache_size=1; PRAGMA repair.cache_spill=ON; BEGIN IMMEDIATE",
                )
                .unwrap();
            let error = controller
                .execute(
                    "INSERT INTO main.sqlite_dbpage(pgno,data,schema) VALUES(?,NULL,'repair')",
                    [i64::from(MAX_PAGE_COUNT) + 1],
                )
                .unwrap_err();
            assert!(error.to_string().contains("bad page number"));
            let tail = vec![0x6d; size as usize];
            write_image(&controller, size, MAX_PAGE_COUNT, "repair", || {
                Ok(std::iter::once(MAX_PAGE_COUNT).chain(3..=34).map(|pgno| {
                    let raw = if pgno == MAX_PAGE_COUNT {
                        tail.clone()
                    } else {
                        vec![0; size as usize]
                    };
                    Ok(Page {
                        pgno,
                        kind: ORDINARY,
                        canonical: raw.clone(),
                        raw,
                    })
                }))
            })
            .unwrap();
            assert!(!controller.is_autocommit());
            let mut wal = Vec::new();
            File::open(path.with_file_name("db-wal"))
                .unwrap()
                .read_to_end(&mut wal)
                .unwrap();
            let stored = wal[32..]
                .chunks_exact(24 + size as usize)
                .find(|frame| read_u32(frame, 0) == MAX_PAGE_COUNT)
                .unwrap();
            assert_eq!(&stored[24..], tail);
            assert_eq!(fs::metadata(&path).unwrap().len(), original_size);
            controller.execute_batch("ROLLBACK").unwrap();
            controller.close().unwrap();
            let reopened = Connection::open(&path).unwrap();
            assert_eq!(
                reopened
                    .query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                    .unwrap(),
                "ok"
            );
            assert_eq!(
                reopened
                    .query_row("PRAGMA page_count", [], |r| r.get::<_, u32>(0))
                    .unwrap(),
                2
            );
            assert_eq!(fs::metadata(&path).unwrap().len(), original_size);
        }
    }
}
