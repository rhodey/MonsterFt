use crate::{
    error::{Code, Error, Result},
    log::row_error,
};
use rusqlite::Connection;
use std::{cell::RefCell, collections::BTreeMap};

const GENERATION_SQL: &str = "CREATE TABLE monsterft_generation (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  generation BLOB NOT NULL CHECK (length(generation) = 16)
) STRICT";

thread_local! {
    static TEMPLATES: RefCell<BTreeMap<usize, Vec<u8>>> = const { RefCell::new(BTreeMap::new()) };
}

fn corrupt(message: &str) -> Error {
    Error::new(Code::MonsterCorrupt, format!("DB2 generation: {message}"))
}

pub struct GenerationPage {
    pub root: i64,
    pub generation: [u8; 16],
}

pub fn create_generation(db: &Connection, generation: &[u8; 16]) -> Result<()> {
    db.execute_batch(GENERATION_SQL)?;
    db.execute(
        "INSERT INTO monsterft_generation(id, generation) VALUES(1, ?)",
        [generation.as_slice()],
    )?;
    Ok(())
}

pub fn read_generation(db: &Connection, schema: &str) -> Result<GenerationPage> {
    let name = format!("\"{}\"", schema.replace('"', "\"\""));
    let entries = db
        .prepare(&format!(
            "SELECT type, rootpage, sql FROM {name}.sqlite_schema
             WHERE tbl_name = 'monsterft_generation'"
        ))?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if entries.len() != 1
        || entries[0].0 != "table"
        || entries[0].2.as_deref() != Some(GENERATION_SQL)
    {
        return Err(corrupt(
            "generation table schema changed or has indexes/triggers",
        ));
    }
    let mut statement = db.prepare(&format!(
        "SELECT id, generation FROM {name}.monsterft_generation"
    ))?;
    let mut rows = statement.query([])?;
    let row = rows
        .next()?
        .ok_or_else(|| corrupt("generation row is missing or not singleton"))?;
    let fields =
        (|| -> rusqlite::Result<_> { Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)) })()
            .map_err(|error| row_error(error, Code::MonsterCorrupt, "DB2 generation"))?;
    if fields.0 != 1 || rows.next()?.is_some() {
        return Err(corrupt("generation row is missing or not singleton"));
    }
    let generation: [u8; 16] = fields
        .1
        .try_into()
        .map_err(|_| corrupt("generation must be a nonzero 16-byte blob"))?;
    if generation.iter().all(|byte| *byte == 0) {
        return Err(corrupt("generation must be a nonzero 16-byte blob"));
    }
    Ok(GenerationPage {
        root: entries[0].1,
        generation,
    })
}

fn generation_template(page_size: usize) -> Result<Vec<u8>> {
    TEMPLATES.with(|templates| {
        let mut templates = templates.borrow_mut();
        if let Some(template) = templates.get(&page_size) {
            return Ok(template.clone());
        }
        let db = Connection::open_in_memory()?;
        crate::storage::enable_defensive(&db)?;
        db.execute_batch(&format!("PRAGMA page_size = {page_size}"))?;
        // Zero is a deterministic placeholder, rejected by generation checks.
        create_generation(&db, &[0; 16])?;
        let root: i64 = db.query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name = 'monsterft_generation'",
            [],
            |row| row.get(0),
        )?;
        let template: Vec<u8> = db.query_row(
            "SELECT data FROM sqlite_dbpage WHERE pgno = ?",
            [root],
            |row| row.get(0),
        )?;
        templates.insert(page_size, template.clone());
        Ok(template)
    })
}

pub fn canonical_generation_page(raw: &[u8], generation: &[u8; 16]) -> Result<Vec<u8>> {
    // The reserved singleton has a 19-byte payload, rowid 1, and the fixed
    // record header (NULL INTEGER PRIMARY KEY alias, 16-byte BLOB). No overflow.
    let invalid = || corrupt("generation root is not the expected singleton leaf");
    if !(512..=65536).contains(&raw.len()) || !raw.len().is_power_of_two() {
        return Err(invalid());
    }
    let template = generation_template(raw.len())?;
    let cell = u16::from_be_bytes([template[8], template[9]]) as usize;
    let gen_start = cell + 5;
    let gen_end = cell + 21;
    if raw.len() != template.len()
        || gen_end > raw.len()
        || raw[..gen_start] != template[..gen_start]
        || raw[gen_start..gen_end] != generation[..]
        || raw[gen_end..] != template[gen_end..]
    {
        return Err(invalid());
    }
    Ok(template)
}
