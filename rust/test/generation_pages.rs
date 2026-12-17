use monsterft::{
    dbpage::{Page, PageImage, read_db1_image, read_db2_image},
    error::{Code, Result},
    generation::{canonical_generation_page, create_generation, read_generation},
    rusqlite::{Connection, OpenFlags, config::DbConfig, params},
    storage, wire,
};
use std::path::Path;

const SEED: [u8; 16] = [1; 16];
const REPLACEMENT: [u8; 16] = [2; 16];

fn seed(path: &Path, page_size: u32) -> Result<Connection> {
    let db = Connection::open(path)?;
    db.execute_batch(&format!(
        "PRAGMA page_size={page_size}; PRAGMA journal_mode=WAL;
         PRAGMA synchronous=FULL; BEGIN IMMEDIATE"
    ))?;
    storage::create_apply(&db, &SEED)?;
    db.execute_batch("COMMIT")?;
    Ok(db)
}

// Only these small fixtures retain page bytes after their transaction closes.
fn snapshot(
    db: &Connection,
    read: fn(&Connection, &str) -> Result<PageImage>,
    schema: &str,
) -> Result<(PageImage, Vec<Page>)> {
    db.execute_batch("BEGIN")?;
    let result = (|| {
        let image = read(db, schema)?;
        let pages = image.pages(db)?.collect::<Result<Vec<_>>>()?;
        Ok((image, pages))
    })();
    db.execute_batch("ROLLBACK")?;
    result
}

fn controller(path: &Path) -> Result<Connection> {
    let db = Connection::open_in_memory()?;
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)?;
    db.execute("ATTACH ? AS repair", [path.to_str().unwrap()])?;
    db.execute_batch("PRAGMA repair.synchronous=FULL")?;
    Ok(db)
}

#[test]
fn db2_generation_is_isolated_and_typed_pages_use_a_separate_domain() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let db = seed(&directory.path().join("db"), 4096)?;
    let columns = db
        .prepare("PRAGMA table_info(monsterft_meta_apply)")?
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    assert_eq!(columns, ["id", "seq", "entry_hash", "local_digest"]);

    let (before, mut pages) = snapshot(&db, read_db2_image, "main")?;
    let generation_page = pages.iter().find(|page| page.kind == 2).unwrap();
    assert_eq!(
        i64::from(generation_page.pgno),
        read_generation(&db, "main")?.root
    );
    assert_eq!(generation_page.raw[0], 13);
    assert_eq!(
        u16::from_be_bytes(generation_page.raw[3..5].try_into().unwrap()),
        1
    );
    let mut encoded = b"monsterft:db2:canonical:v1\0".to_vec();
    encoded.extend_from_slice(&before.page_size.to_be_bytes());
    encoded.extend_from_slice(&before.page_count.to_be_bytes());
    for page in &pages {
        encoded.extend_from_slice(&page.pgno.to_be_bytes());
        encoded.push(page.kind);
        encoded.extend_from_slice(&page.canonical);
    }
    assert_eq!(before.digest, wire::checksum(&encoded));
    let (db1, _) = snapshot(&db, read_db1_image, "main")?;
    db.execute_batch("BEGIN IMMEDIATE")?;
    storage::claim_generation(&db, "monsterft_generation", &REPLACEMENT)?;
    db.execute_batch("COMMIT")?;
    assert_eq!(
        snapshot(&db, read_db2_image, "main")?.0.digest,
        before.digest
    );
    assert_ne!(snapshot(&db, read_db1_image, "main")?.0.digest, db1.digest);

    pages
        .iter_mut()
        .find(|page| page.kind == 2)
        .unwrap()
        .canonical
        .fill(99);
    assert_eq!(
        snapshot(&db, read_db2_image, "main")?.0.digest,
        before.digest,
        "returned bytes cannot modify the cached generation template"
    );
    db.execute(
        "UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?",
        params![vec![3u8; 16], vec![4u8; 16]],
    )?;
    assert_ne!(
        snapshot(&db, read_db2_image, "main")?.0.digest,
        before.digest,
        "the shared receipt remains fully compared"
    );
    Ok(())
}

#[test]
fn generation_schema_singleton_and_leaf_corruption_are_rejected_before_normalization() -> Result<()>
{
    let cases = [
        (
            "index",
            "CREATE INDEX generation_value ON monsterft_generation(generation)",
        ),
        (
            "trigger",
            "CREATE TRIGGER generation_change AFTER UPDATE ON monsterft_generation BEGIN SELECT 1; END",
        ),
        (
            "column",
            "ALTER TABLE monsterft_generation ADD COLUMN extra BLOB",
        ),
        ("missing table", "DROP TABLE monsterft_generation"),
        ("missing row", "DELETE FROM monsterft_generation"),
        (
            "zero generation",
            "UPDATE monsterft_generation SET generation=zeroblob(16)",
        ),
        (
            "generation length",
            "PRAGMA ignore_check_constraints=ON; UPDATE monsterft_generation SET generation=zeroblob(15)",
        ),
        (
            "wrong id",
            "PRAGMA ignore_check_constraints=ON; UPDATE monsterft_generation SET id=2",
        ),
        (
            "extra row",
            "PRAGMA ignore_check_constraints=ON; INSERT INTO monsterft_generation VALUES(2,randomblob(16))",
        ),
    ];
    for (label, sql) in cases {
        let directory = tempfile::tempdir()?;
        let db = seed(&directory.path().join("db"), 4096)?;
        db.execute_batch(sql)?;
        assert_eq!(
            storage::read_apply(&db).unwrap_err().code,
            Some(Code::MonsterCorrupt),
            "{label}"
        );
        assert_eq!(
            snapshot(&db, read_db2_image, "main").unwrap_err().code,
            Some(Code::MonsterCorrupt),
            "{label}"
        );
    }

    let directory = tempfile::tempdir()?;
    let db = seed(&directory.path().join("db"), 4096)?;
    let (_, pages) = snapshot(&db, read_db2_image, "main")?;
    let page = pages.iter().find(|page| page.kind == 2).unwrap();
    let cell = usize::from(u16::from_be_bytes(page.raw[8..10].try_into().unwrap()));
    for (label, offset) in [
        ("leaf kind", 0),
        ("cell count", 4),
        ("cell address", 8),
        ("record header", cell + 2),
        ("generation bytes", page.raw.len() - 1),
    ] {
        let mut damaged = page.raw.clone();
        damaged[offset] ^= 1;
        assert_eq!(
            canonical_generation_page(&damaged, &SEED).unwrap_err().code,
            Some(Code::MonsterCorrupt),
            "{label}"
        );
    }
    Ok(())
}

#[test]
fn each_pinned_snapshot_resolves_its_generation_root_after_relocation() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("moving");
    let writer = Connection::open(&path)?;
    writer.execute_batch(
        "PRAGMA auto_vacuum=FULL; PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL; CREATE TABLE predecessor(id INTEGER PRIMARY KEY)",
    )?;
    create_generation(&writer, &SEED)?;
    let reader = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    assert_eq!(
        read_db2_image(&reader, "main").unwrap_err().code,
        Some(Code::MonsterIllegal)
    );
    reader.execute_batch("BEGIN")?;
    let before = read_db2_image(&reader, "main")?;
    let old_root = read_generation(&reader, "main")?.root;
    writer.execute_batch("DROP TABLE predecessor")?;
    let new_root = read_generation(&writer, "main")?.root;
    assert_ne!(new_root, old_root, "FULL auto-vacuum relocated the root");
    assert_eq!(read_generation(&reader, "main")?.root, old_root);
    assert_eq!(read_db2_image(&reader, "main")?.digest, before.digest);
    let pages = before.pages(&reader)?.collect::<Result<Vec<_>>>()?;
    assert_eq!(
        i64::from(pages.iter().find(|page| page.kind == 2).unwrap().pgno),
        old_root
    );
    reader.execute_batch("ROLLBACK")?;
    assert_eq!(
        before.pages(&reader).err().unwrap().code,
        Some(Code::MonsterIllegal)
    );
    let (after, pages) = snapshot(&reader, read_db2_image, "main")?;
    assert_eq!(
        i64::from(pages.iter().find(|page| page.kind == 2).unwrap().pgno),
        new_root
    );
    let attached = Connection::open_in_memory()?;
    attached.execute("ATTACH ? AS donor", [path.to_str().unwrap()])?;
    assert_eq!(
        snapshot(&attached, read_db2_image, "donor")?.0.digest,
        after.digest
    );
    Ok(())
}

#[test]
fn sqlite_generation_templates_install_atomically_with_a_fresh_generation() -> Result<()> {
    for page_size in [512, 4096, 65536] {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("target");
        let db = seed(&path, page_size)?;
        let (before, pages) = snapshot(&db, read_db2_image, "main")?;
        let page = pages.iter().find(|page| page.kind == 2).unwrap();
        db.close().unwrap();

        let install = controller(&path)?;
        install.execute_batch("BEGIN IMMEDIATE")?;
        install.execute(
            "INSERT INTO sqlite_dbpage(pgno,data,schema) VALUES(?,?,'repair')",
            params![page.pgno, page.canonical],
        )?;
        install.execute_batch("ROLLBACK")?;
        install.close().unwrap();
        let db = Connection::open(&path)?;
        storage::check_generation(&db, "monsterft_generation", &SEED)?;
        assert_eq!(
            snapshot(&db, read_db2_image, "main")?.0.digest,
            before.digest,
            "{page_size}: interruption rolls back the template"
        );
        db.close().unwrap();

        let install = controller(&path)?;
        install.execute_batch("BEGIN IMMEDIATE")?;
        install.execute(
            "INSERT INTO sqlite_dbpage(pgno,data,schema) VALUES(?,?,'repair')",
            params![page.pgno, page.canonical],
        )?;
        assert_eq!(
            read_generation(&install, "repair").err().unwrap().code,
            Some(Code::MonsterCorrupt),
            "a placeholder is not an active generation"
        );
        assert_eq!(
            install.execute(
                "UPDATE repair.monsterft_generation SET generation=? WHERE id=1",
                [REPLACEMENT.as_slice()]
            )?,
            1
        );
        install.execute_batch("COMMIT")?;
        install.close().unwrap();
        let db = Connection::open(&path)?;
        storage::check_generation(&db, "monsterft_generation", &REPLACEMENT)?;
        assert_eq!(
            storage::check_generation(&db, "monsterft_generation", &SEED)
                .unwrap_err()
                .code,
            Some(Code::GenerationDiff)
        );
        assert_eq!(
            snapshot(&db, read_db2_image, "main")?.0.digest,
            before.digest,
            "{page_size}: installed template and fresh generation preserve equality"
        );
        assert_eq!(
            db.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))?,
            "ok"
        );
        assert_eq!(
            db.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))?,
            "wal"
        );
        assert_eq!(
            db.query_row("PRAGMA synchronous", [], |row| row.get::<_, i64>(0))?,
            2
        );
    }
    Ok(())
}

#[test]
fn canonical_generation_page_rejects_corrupt_cell_content_area() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = seed(&dir.path().join("gen"), 4096)?;
    let info = read_generation(&db, "main")?;
    let raw: Vec<u8> = db.query_row(
        "SELECT data FROM sqlite_dbpage WHERE pgno=?",
        [info.root],
        |row| row.get(0),
    )?;
    let mut bad_low = raw.clone();
    bad_low[5..7].copy_from_slice(&0u16.to_be_bytes());
    assert_eq!(
        monsterft::generation::canonical_generation_page(&bad_low, &info.generation)
            .unwrap_err()
            .code,
        Some(Code::MonsterCorrupt)
    );
    let cell = u16::from_be_bytes([raw[8], raw[9]]) as usize;
    for (label, offset) in [
        ("first freeblock hi", 1usize),
        ("first freeblock lo", 2),
        ("content start hi", 5),
        ("content start lo", 6),
        ("fragmented free bytes", 7),
        ("unallocated start", 10),
        ("unallocated end", cell - 1),
    ] {
        let mut damaged = raw.clone();
        damaged[offset] ^= 1;
        assert_eq!(
            monsterft::generation::canonical_generation_page(&damaged, &info.generation)
                .unwrap_err()
                .code,
            Some(Code::MonsterCorrupt),
            "{label}"
        );
    }
    assert_eq!(
        monsterft::generation::canonical_generation_page(&[0u8; 123], &info.generation)
            .unwrap_err()
            .code,
        Some(Code::MonsterCorrupt),
        "invalid page size"
    );
    Ok(())
}
