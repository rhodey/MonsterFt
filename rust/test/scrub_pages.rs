use monsterft::{
    dbpage::{Page, read_db2_image, read_db2_range},
    error::{Code, Result},
    generation::read_generation,
    protocol::{ScrubRange, ScrubResult},
    storage, wire,
};
use rusqlite::{Connection, OpenFlags, config::DbConfig, params};
use std::path::Path;

fn seed(path: &Path) -> Result<Connection> {
    let db = Connection::open(path)?;
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)?;
    db.execute_batch(
        "PRAGMA page_size=1024; PRAGMA journal_mode=WAL;
         PRAGMA synchronous=FULL; PRAGMA secure_delete=OFF; BEGIN IMMEDIATE",
    )?;
    storage::create_apply(&db, &[1; 16])?;
    db.execute_batch(
        "CREATE TABLE a(id INTEGER PRIMARY KEY,value BLOB);
         CREATE TABLE b(id INTEGER PRIMARY KEY,value BLOB);
         INSERT INTO a VALUES(1,zeroblob(200)); INSERT INTO b VALUES(1,zeroblob(200));
         CREATE TABLE bulk(id INTEGER PRIMARY KEY,value BLOB)",
    )?;
    {
        let mut insert = db.prepare("INSERT INTO bulk VALUES(?,?)")?;
        for i in 0..100 {
            insert.execute(params![i, vec![i as u8; 2000]])?;
        }
    }
    db.execute_batch("DELETE FROM bulk WHERE id>=20; COMMIT")?;
    Ok(db)
}

fn count(db: &Connection) -> u32 {
    db.query_row("PRAGMA page_count", [], |row| row.get(0))
        .unwrap()
}

fn root(db: &Connection, table: &str) -> u32 {
    db.query_row(
        "SELECT rootpage FROM sqlite_schema WHERE name=?",
        [table],
        |row| row.get(0),
    )
    .unwrap()
}

fn step(db: &Connection, start: u32, pages: u32) -> ScrubRange {
    ScrubRange {
        start,
        count: pages,
        cycle_end: count(db).max(start + pages - 1),
    }
}

fn range(db: &Connection, selected: &ScrubRange, schema: &str) -> Result<ScrubResult> {
    db.execute_batch("BEGIN")?;
    let result = read_db2_range(db, selected, schema);
    db.execute_batch("ROLLBACK")?;
    result
}

fn page(db: &Connection, pgno: u32) -> Vec<u8> {
    db.query_row(
        "SELECT data FROM sqlite_dbpage WHERE pgno=?",
        [pgno],
        |row| row.get(0),
    )
    .unwrap()
}

fn write_page(db: &Connection, pgno: u32, bytes: &[u8]) -> Result<()> {
    db.execute(
        "INSERT INTO sqlite_dbpage(pgno,data) VALUES(?,?)",
        params![pgno, bytes],
    )?;
    Ok(())
}

fn pages(db: &Connection) -> Result<Vec<Page>> {
    db.execute_batch("BEGIN")?;
    let image = read_db2_image(db, "main")?;
    let result = image.pages(db)?.collect();
    db.execute_batch("ROLLBACK")?;
    result
}

fn expected(db: &Connection, selected: &ScrubRange, pages: &[Page]) -> [u8; 16] {
    let mut encoded = b"monsterft:db2:scrub:v1\0".to_vec();
    for value in [
        1024,
        count(db),
        selected.start,
        selected.count,
        selected.cycle_end,
    ] {
        encoded.extend_from_slice(&value.to_be_bytes());
    }
    for pgno in selected.start..selected.start + selected.count {
        encoded.extend_from_slice(&pgno.to_be_bytes());
        if let Some(page) = pages.iter().find(|page| page.pgno == pgno) {
            encoded.push(page.kind);
            encoded.extend_from_slice(&page.canonical);
        } else {
            encoded.push(4);
            encoded.extend_from_slice(&[0; 1024]);
        }
    }
    wire::checksum(&encoded)
}

#[test]
fn scrub_hashes_the_selected_range_and_receipt_only_when_selected() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("db"))?;
    let selected = step(&db, root(&db, "a"), 2);
    assert_eq!(
        read_db2_range(&db, &selected, "main").unwrap_err().code,
        Some(Code::MonsterIllegal)
    );
    let before = range(&db, &selected, "main")?;
    assert_eq!(before.digest, expected(&db, &selected, &pages(&db)?));
    db.execute("UPDATE b SET value=?", [vec![3; 200]])?;
    let after = range(&db, &selected, "main")?;
    assert_ne!(
        before.digest, after.digest,
        "the second selected page participates"
    );
    let receipt = step(&db, root(&db, "monsterft_meta_apply"), 1);
    let receipt_before = range(&db, &receipt, "main")?;
    db.execute(
        "UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?",
        params![[9u8; 16].as_slice(), [10u8; 16].as_slice()],
    )?;
    assert_eq!(range(&db, &selected, "main")?.digest, after.digest);
    assert_ne!(range(&db, &receipt, "main")?.digest, receipt_before.digest);
    assert_ne!(
        range(
            &db,
            &ScrubRange {
                cycle_end: selected.cycle_end + 1,
                ..selected
            },
            "main"
        )?
        .digest,
        after.digest,
        "cycle boundary participates"
    );
    Ok(())
}

#[test]
fn scrub_does_not_validate_or_scan_unselected_table_pages() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("db"))?;
    let selected = step(&db, root(&db, "a"), 1);
    let before = range(&db, &selected, "main")?;
    let receipt_root = root(&db, "monsterft_meta_apply");
    db.execute_batch("BEGIN IMMEDIATE")?;
    let mut corrupt = page(&db, receipt_root);
    corrupt[0] = 0;
    write_page(&db, receipt_root, &corrupt)?;
    assert_eq!(
        read_db2_range(&db, &selected, "main")?,
        before,
        "unselected receipt contents are neither queried nor integrity-checked"
    );
    assert!(read_db2_image(&db, "main").is_err());
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn scrub_normalizes_generation_counters_and_freelist_leaf_contents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("db"))?;
    let selected = step(&db, 1, count(&db));
    let before = range(&db, &selected, "main")?;
    let leaf = pages(&db)?.iter().find(|page| page.kind == 3).unwrap().pgno;
    for generation in 2..=9 {
        db.execute_batch("BEGIN IMMEDIATE")?;
        storage::claim_generation(&db, "monsterft_generation", &[generation; 16])?;
        db.execute_batch("COMMIT")?;
        if generation % 2 == 0 {
            db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        }
    }
    assert_eq!(range(&db, &selected, "main")?.digest, before.digest);
    db.execute_batch("BEGIN IMMEDIATE")?;
    let mut header = page(&db, 1);
    header[24..28].fill(0x55);
    header[92..96].fill(0x77);
    write_page(&db, 1, &header)?;
    write_page(&db, leaf, &[0x88; 1024])?;
    assert_eq!(
        read_db2_range(&db, &selected, "main")?.digest,
        before.digest
    );
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn scrub_hashes_writer_version_bytes_without_requiring_the_current_version() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("db"))?;
    let selected = step(&db, 1, 1);
    let before = range(&db, &selected, "main")?;
    db.execute_batch("BEGIN IMMEDIATE")?;
    let mut header = page(&db, 1);
    header[99] ^= 1;
    write_page(&db, 1, &header)?;
    assert_ne!(
        read_db2_range(&db, &selected, "main")?.digest,
        before.digest
    );
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn scrub_distinguishes_page_classification_and_rejects_a_freelist_cycle() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("db"))?;
    let mut header = page(&db, 1);
    let trunk = u32::from_be_bytes(header[32..36].try_into().unwrap());
    let mut trunk_data = page(&db, trunk);
    let leaf = u32::from_be_bytes(trunk_data[8..12].try_into().unwrap());
    let selected = step(&db, leaf, 1);
    let before = range(&db, &selected, "main")?;
    db.execute_batch("BEGIN IMMEDIATE")?;
    let free = u32::from_be_bytes(header[36..40].try_into().unwrap());
    header[36..40].copy_from_slice(&(free - 1).to_be_bytes());
    let leaves = u32::from_be_bytes(trunk_data[4..8].try_into().unwrap());
    trunk_data.copy_within(12..8 + leaves as usize * 4, 8);
    trunk_data[4..8].copy_from_slice(&(leaves - 1).to_be_bytes());
    write_page(&db, 1, &header)?;
    write_page(&db, trunk, &trunk_data)?;
    write_page(&db, leaf, &[0; 1024])?;
    assert_ne!(
        read_db2_range(&db, &selected, "main")?.digest,
        before.digest,
        "ordinary zero bytes differ from a normalized free leaf"
    );
    db.execute_batch("ROLLBACK; BEGIN IMMEDIATE")?;
    let mut trunk_data = page(&db, trunk);
    trunk_data[..4].copy_from_slice(&trunk.to_be_bytes());
    write_page(&db, trunk, &trunk_data)?;
    assert_eq!(
        read_db2_range(&db, &selected, "main").unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn scrub_encodes_missing_pages_and_current_page_count() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("db"))?;
    let selected = step(&db, count(&db), 3);
    let before = range(&db, &selected, "main")?;
    assert_eq!(before.digest, expected(&db, &selected, &pages(&db)?));
    assert_ne!(
        before.digest,
        range(
            &db,
            &ScrubRange {
                count: 1,
                ..selected
            },
            "main"
        )?
        .digest
    );
    let unchanged = step(&db, root(&db, "a"), 1);
    let previous = range(&db, &unchanged, "main")?;
    db.execute_batch("INSERT INTO bulk VALUES(1000,zeroblob(400000))")?;
    assert_ne!(
        range(&db, &unchanged, "main")?.digest,
        previous.digest,
        "page-count growth participates outside the selected pages"
    );
    Ok(())
}

#[test]
fn scrub_uses_its_snapshot_and_the_requested_attached_schema() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let writer = seed(&path)?;
    let selected = step(&writer, root(&writer, "a"), 1);
    let reader = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    reader.execute_batch("BEGIN")?;
    let before = read_db2_range(&reader, &selected, "main")?;
    writer.execute("UPDATE a SET value=?", [vec![15; 200]])?;
    assert_eq!(read_db2_range(&reader, &selected, "main")?, before);
    reader.execute_batch("ROLLBACK")?;
    let after = range(&reader, &selected, "main")?;
    assert_ne!(after.digest, before.digest);
    let attached = Connection::open_in_memory()?;
    attached.execute("ATTACH DATABASE ? AS donor", [path.to_str().unwrap()])?;
    assert_eq!(range(&attached, &selected, "donor")?, after);
    assert_eq!(read_generation(&reader, "main")?.generation, [1; 16]);
    assert_eq!(
        writer.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))?,
        "wal"
    );
    assert_eq!(
        writer.query_row("PRAGMA synchronous", [], |row| row.get::<_, i64>(0))?,
        2
    );
    Ok(())
}

#[test]
fn scrub_validates_range_bounds_and_rejects_freelist_generation_root() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("db"))?;
    for bad in [
        ScrubRange {
            start: 0,
            count: 1,
            cycle_end: 1,
        },
        ScrubRange {
            start: 1,
            count: 0,
            cycle_end: 1,
        },
        ScrubRange {
            start: 2,
            count: 2,
            cycle_end: 2,
        },
        ScrubRange {
            start: u32::MAX - 1,
            count: 2,
            cycle_end: u32::MAX,
        },
    ] {
        assert_eq!(
            range(&db, &bad, "main").unwrap_err().code,
            Some(Code::MonsterIllegal)
        );
    }
    let gen_root = read_generation(&db, "main")?.root as u32;
    let header = page(&db, 1);
    let trunk = u32::from_be_bytes(header[32..36].try_into().unwrap());
    assert!(trunk > 1);
    let mut trunk_data = page(&db, trunk);
    trunk_data[8..12].copy_from_slice(&gen_root.to_be_bytes());
    let selected = step(&db, gen_root, 1);
    db.execute_batch("BEGIN IMMEDIATE")?;
    write_page(&db, trunk, &trunk_data)?;
    assert_eq!(
        read_db2_range(&db, &selected, "main").unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn scrub_reads_free_leaf_pages_from_disk_to_surface_io_errors() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let db = seed(&path)?;
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    let header = page(&db, 1);
    let page_size = u64::from(u16::from_be_bytes(header[16..18].try_into().unwrap()));
    let page_count = count(&db);
    let trunk = u32::from_be_bytes(header[32..36].try_into().unwrap());
    let trunk_data = page(&db, trunk);
    let leaf_count = u32::from_be_bytes(trunk_data[4..8].try_into().unwrap()) as usize;
    let max_leaf = (0..leaf_count)
        .map(|i| u32::from_be_bytes(trunk_data[8 + i * 4..12 + i * 4].try_into().unwrap()))
        .max()
        .unwrap();
    // Ensure our target FREE_LEAF is the final page, then truncate that page away on disk.
    assert_eq!(max_leaf, page_count);
    drop(db);
    let file = std::fs::OpenOptions::new().write(true).open(&path)?;
    file.set_len(u64::from(page_count - 1) * page_size)?;
    drop(file);

    let reader = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    reader.execute_batch("BEGIN")?;
    let err = read_db2_range(
        &reader,
        &ScrubRange {
            start: max_leaf,
            count: 1,
            cycle_end: page_count,
        },
        "main",
    )
    .unwrap_err();
    assert!(
        err.is_corruption() || err.code == Some(Code::MonsterCorrupt),
        "truncated FREE_LEAF must fail scrub instead of hashing zeros: {err:?}"
    );
    Ok(())
}
