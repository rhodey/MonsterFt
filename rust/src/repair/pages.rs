//! Pinned canonical repair pages, durable installation and final validation.
use crate::{
    Value,
    error::{Code, Error, Result},
    generation::{canonical_generation_page, read_generation},
    local,
    log::{Election, validate_election},
    protocol::Hash,
    repair::types::RepairBoundary,
    storage::{self, ProcRole, Receipt},
    wire,
};
use bytes::Bytes;
use rusqlite::{Connection, OpenFlags, OptionalExtension, config::DbConfig, params};
use serde::{Deserialize, Serialize};
use std::{
    cell::RefCell,
    fs,
    io::Write,
    path::{Path, PathBuf},
    rc::Rc,
};
use xxhash_rust::xxh3::Xxh3;

pub const MAX_PAGE: u32 = 0xffff_fffe;
const STEP_PAGES: u32 = 256;
const ORDINARY: u8 = 0;
const HEADER: u8 = 1;
const GENERATION: u8 = 2;
const FREE_LEAF: u8 = 3;
const DB1_DOMAIN: &[u8] = b"monsterft:db1:canonical:v1\0";
const GROUP_DOMAIN: &[u8] = b"monsterft:db2:repair:v1\0";

fn corrupt(message: impl std::fmt::Display) -> Error {
    Error::new(Code::MonsterCorrupt, format!("repair pages: {message}"))
}
fn repair_failed(message: impl std::fmt::Display) -> Error {
    Error::new(Code::RepairFailed, format!("repair pages: {message}"))
}
fn closed() -> Error {
    Error::new(Code::NodeNotOpen, "repair image is closed")
}
fn quoted(schema: &str) -> String {
    format!("\"{}\"", schema.replace('"', "\"\""))
}
fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap())
}
async fn yield_work(check: &dyn Fn() -> Result<()>) -> Result<()> {
    check()?;
    tokio::task::yield_now().await;
    check()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageFormat {
    pub page_size: u32,
    pub auto_vacuum: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageInfo {
    pub page_size: u32,
    pub page_count: u32,
    pub auto_vacuum: u8,
}
impl ImageInfo {
    pub fn format(self) -> PageFormat {
        PageFormat {
            page_size: self.page_size,
            auto_vacuum: self.auto_vacuum,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairPage {
    pub pgno: u32,
    #[serde(rename = "type")]
    pub kind: u8,
    #[serde(deserialize_with = "crate::binary::bytes")]
    pub canonical: Bytes,
}

pub mod hashes {
    use crate::{protocol::Hash, wire::HASH_BYTES};
    use serde::{Deserializer, Serializer, de::Error as _};
    pub fn serialize<S: Serializer>(hashes: &[Hash], serializer: S) -> Result<S::Ok, S::Error> {
        let mut packed = Vec::with_capacity(hashes.len() * HASH_BYTES);
        for hash in hashes {
            packed.extend_from_slice(hash);
        }
        serializer.serialize_bytes(&packed)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Hash>, D::Error> {
        let bytes = crate::binary::bytes(deserializer)?;
        if !bytes.len().is_multiple_of(HASH_BYTES) {
            return Err(D::Error::custom(
                "packed hashes length must be a multiple of 16",
            ));
        }
        Ok(bytes
            .chunks_exact(HASH_BYTES)
            .map(|chunk| chunk.try_into().unwrap())
            .collect())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Inventory {
    pub page_count: u32,
    #[serde(with = "hashes")]
    pub hashes: Vec<Hash>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Db1Complete {
    pub page_count: u32,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub digest: Hash,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Db1Batch {
    pub pages: Vec<RepairPage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete: Option<Db1Complete>,
}

pub fn repair_page_format(header: &[u8]) -> Result<PageFormat> {
    if header.len() < 100 {
        return Err(corrupt("page header is incomplete"));
    }
    let encoded = u16::from_be_bytes(header[16..18].try_into().unwrap());
    let page_size = if encoded == 1 {
        65536
    } else {
        u32::from(encoded)
    };
    if &header[..16] != b"SQLite format 3\0"
        || !(512..=65536).contains(&page_size)
        || !page_size.is_power_of_two()
        || header.len() != page_size as usize
        || header[20] != 0
    {
        return Err(corrupt("unsupported page header, size, or reserved bytes"));
    }
    let auto_vacuum = if u32_at(header, 52) == 0 {
        0
    } else if u32_at(header, 64) == 0 {
        1
    } else {
        2
    };
    Ok(PageFormat {
        page_size,
        auto_vacuum,
    })
}

struct ImageState {
    db: Option<Connection>,
    schema: String,
    header: Vec<u8>,
    leaves: Vec<u8>,
    generation: Option<(u32, Bytes)>,
    prepared: bool,
}

// No database borrow survives a yield. Closing any clone releases the pinned
// connection immediately, including during an unfinished inventory.
#[derive(Clone)]
pub struct RepairImage {
    state: Rc<RefCell<ImageState>>,
    info: ImageInfo,
    db2: bool,
}
impl RepairImage {
    pub fn pin(filename: impl AsRef<Path>, db2: bool) -> Result<Self> {
        let db = Connection::open_with_flags(filename, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        storage::enable_defensive(&db)?;
        db.busy_timeout(std::time::Duration::ZERO)?;
        db.execute_batch("BEGIN")?;
        Self::from_connection(db, db2, "main")
    }

    pub fn from_connection(db: Connection, db2: bool, schema: &str) -> Result<Self> {
        if db.is_autocommit() {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair image requires a transaction",
            ));
        }
        let name = quoted(schema);
        let page_size: u32 =
            db.query_row(&format!("PRAGMA {name}.page_size"), [], |row| row.get(0))?;
        let page_count: u32 =
            db.query_row(&format!("PRAGMA {name}.page_count"), [], |row| row.get(0))?;
        if !(1..=MAX_PAGE).contains(&page_count) {
            return Err(corrupt("invalid page count"));
        }
        let header = read_page(&db, schema, 1, page_size)?;
        let format = repair_page_format(&header)?;
        if format.page_size != page_size {
            return Err(corrupt("page size differs from the header"));
        }
        Ok(Self {
            state: Rc::new(RefCell::new(ImageState {
                db: Some(db),
                schema: schema.to_owned(),
                header,
                leaves: vec![0; page_count.div_ceil(8) as usize],
                generation: None,
                prepared: false,
            })),
            info: ImageInfo {
                page_size,
                page_count,
                auto_vacuum: format.auto_vacuum,
            },
            db2,
        })
    }

    pub fn info(&self) -> ImageInfo {
        self.info
    }

    pub fn with_db<T>(&self, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let state = self.state.borrow();
        let db = state.db.as_ref().ok_or_else(closed)?;
        if db.is_autocommit() {
            return Err(closed());
        }
        read(db)
    }

    fn read(&self, pgno: u32) -> Result<Vec<u8>> {
        let state = self.state.borrow();
        let db = state.db.as_ref().ok_or_else(closed)?;
        if db.is_autocommit() {
            return Err(closed());
        }
        read_page(db, &state.schema, pgno, self.info.page_size)
    }

    pub fn close(&self) -> Result<()> {
        if let Some(db) = self.state.borrow_mut().db.take() {
            db.close().map_err(|(_, error)| Error::from(error))?;
        }
        Ok(())
    }

    pub async fn prepare(&self, check: &dyn Fn() -> Result<()>) -> Result<()> {
        check()?;
        self.with_db(|_| Ok(()))?;
        if self.state.borrow().prepared {
            return Ok(());
        }
        let header = self.state.borrow().header.clone();
        let expected = u32_at(&header, 36);
        if expected >= self.info.page_count {
            return Err(corrupt("freelist count exceeds the image"));
        }
        let mut seen = vec![0u8; self.info.page_count.div_ceil(8) as usize];
        let mut leaves = vec![0u8; seen.len()];
        let mut total = 0u32;
        let mut work = 0u32;
        let mut visit = |pgno: u32, leaf: bool| -> Result<()> {
            if pgno < 2 || pgno > self.info.page_count {
                return Err(corrupt(
                    "freelist contains an invalid, repeated, or cyclic page",
                ));
            }
            let index = ((pgno - 1) >> 3) as usize;
            let mask = 1 << ((pgno - 1) & 7);
            if seen[index] & mask != 0 {
                return Err(corrupt(
                    "freelist contains an invalid, repeated, or cyclic page",
                ));
            }
            seen[index] |= mask;
            if leaf {
                leaves[index] |= mask;
            }
            total += 1;
            Ok(())
        };
        let mut trunk = u32_at(&header, 32);
        while trunk != 0 {
            check()?;
            visit(trunk, false)?;
            let bytes = self.read(trunk)?;
            let count = u32_at(&bytes, 4) as usize;
            if count > (bytes.len() - 8) / 4 {
                return Err(corrupt("freelist trunk is overfull"));
            }
            for index in 0..count {
                visit(u32_at(&bytes, 8 + index * 4), true)?;
            }
            trunk = u32_at(&bytes, 0);
            work += 1;
            if work.is_multiple_of(STEP_PAGES) {
                yield_work(check).await?;
            }
        }
        if total != expected {
            return Err(corrupt("freelist count does not match its graph"));
        }
        check()?;
        let generation = if self.db2 {
            let schema = self.state.borrow().schema.clone();
            let generation = self.with_db(|db| read_generation(db, &schema))?;
            if generation.root <= 1 || generation.root > i64::from(self.info.page_count) {
                return Err(corrupt("generation root is outside the allocated image"));
            }
            let root = generation.root as u32;
            if seen[((root - 1) >> 3) as usize] & (1 << ((root - 1) & 7)) != 0 {
                return Err(corrupt("generation root is outside the allocated image"));
            }
            Some((
                root,
                canonical_generation_page(&self.read(root)?, &generation.generation)?.into(),
            ))
        } else {
            None
        };
        self.with_db(|_| Ok(()))?;
        let mut state = self.state.borrow_mut();
        state.leaves = leaves;
        state.generation = generation;
        state.prepared = true;
        Ok(())
    }

    pub fn page(&self, pgno: u32) -> Result<RepairPage> {
        let state = self.state.borrow();
        if !state.prepared || pgno < 1 || pgno > self.info.page_count {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair page is outside the prepared image",
            ));
        }
        let mut raw = self.read(pgno)?;
        let (kind, canonical) = if pgno == 1 {
            raw[24..28].fill(0);
            raw[92..96].fill(0);
            (HEADER, Bytes::from(raw))
        } else if let Some((_, template)) =
            state.generation.as_ref().filter(|(root, _)| *root == pgno)
        {
            (GENERATION, template.clone())
        } else if state.leaves[((pgno - 1) >> 3) as usize] & (1 << ((pgno - 1) & 7)) != 0 {
            (
                FREE_LEAF,
                Bytes::from(vec![0; self.info.page_size as usize]),
            )
        } else {
            (ORDINARY, Bytes::from(raw))
        };
        Ok(RepairPage {
            pgno,
            kind,
            canonical,
        })
    }

    pub fn pages(&self, start: u32, count: u32) -> Result<Vec<RepairPage>> {
        if start < 1 || u64::from(start) + u64::from(count) > u64::from(self.info.page_count) + 1 {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair range is outside the image",
            ));
        }
        (start..start + count).map(|pgno| self.page(pgno)).collect()
    }

    pub async fn inventory(
        &self,
        group_pages: u32,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Inventory> {
        if !(1..=MAX_PAGE).contains(&group_pages) {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair group size is illegal",
            ));
        }
        self.prepare(check).await?;
        let mut hashes = Vec::new();
        let mut start = 1;
        while start <= self.info.page_count {
            let count = group_pages.min(self.info.page_count - start + 1);
            let mut digest = create_repair_group_digest(start, count);
            for pgno in start..start + count {
                check()?;
                digest.update(&self.page(pgno)?)?;
            }
            hashes.push(digest.digest()?);
            start += count;
            if start <= self.info.page_count {
                yield_work(check).await?;
            }
        }
        check()?;
        Ok(Inventory {
            page_count: self.info.page_count,
            hashes,
        })
    }
}

fn read_page(db: &Connection, schema: &str, pgno: u32, size: u32) -> Result<Vec<u8>> {
    db.prepare_cached("SELECT data FROM main.sqlite_dbpage WHERE schema=? AND pgno=?")?
        .query_row(params![schema, pgno], |row| row.get::<_, Vec<u8>>(0))
        .optional()?
        .filter(|bytes| bytes.len() == size as usize)
        .ok_or_else(|| corrupt(format!("page {pgno} is missing or incorrectly sized")))
}

pub struct PageDigest {
    hash: Xxh3,
    next: u64,
    end: u64,
}
impl PageDigest {
    fn new(domain: &[u8], dimensions: &[u8], start: u32, count: u32) -> Self {
        let mut hash = Xxh3::new();
        hash.update(domain);
        hash.update(dimensions);
        Self {
            hash,
            next: u64::from(start),
            end: u64::from(start) + u64::from(count),
        }
    }
    pub fn update(&mut self, page: &RepairPage) -> Result<()> {
        if u64::from(page.pgno) != self.next || self.next >= self.end || page.kind > FREE_LEAF {
            return Err(Error::new(
                Code::RpcIllegal,
                "repair page tuple is illegal or out of order",
            ));
        }
        self.hash.update(&page.pgno.to_be_bytes());
        self.hash.update(&[page.kind]);
        self.hash.update(&page.canonical);
        self.next += 1;
        Ok(())
    }
    pub fn digest(&self) -> Result<Hash> {
        if self.next != self.end {
            return Err(corrupt("page digest is incomplete"));
        }
        Ok(self.hash.digest128().to_be_bytes())
    }
}
pub fn create_repair_group_digest(start: u32, count: u32) -> PageDigest {
    PageDigest::new(
        GROUP_DOMAIN,
        &[start.to_be_bytes(), count.to_be_bytes()].concat(),
        start,
        count,
    )
}
pub fn repair_group_digest(start: u32, pages: &[RepairPage]) -> Result<Hash> {
    let count = u32::try_from(pages.len()).map_err(|_| corrupt("repair group is too large"))?;
    let mut hash = create_repair_group_digest(start, count);
    for page in pages {
        hash.update(page)?;
    }
    hash.digest()
}
pub fn create_db1_digest(page_size: u32, page_count: u32) -> PageDigest {
    PageDigest::new(
        DB1_DOMAIN,
        &[page_size.to_be_bytes(), page_count.to_be_bytes()].concat(),
        1,
        page_count,
    )
}
pub async fn db1_digest(image: &RepairImage, check: &dyn Fn() -> Result<()>) -> Result<Hash> {
    image.prepare(check).await?;
    let info = image.info();
    let mut hash = create_db1_digest(info.page_size, info.page_count);
    for pgno in 1..=info.page_count {
        check()?;
        hash.update(&image.page(pgno)?)?;
        if pgno.is_multiple_of(STEP_PAGES) {
            yield_work(check).await?;
        }
    }
    hash.digest()
}

pub struct RepairWriter {
    db: Option<Connection>,
    filename: PathBuf,
    page_size: u32,
}
impl RepairWriter {
    pub fn open(filename: impl AsRef<Path>, format: PageFormat, full: bool) -> Result<Self> {
        let filename = filename.as_ref();
        let PageFormat {
            page_size,
            auto_vacuum,
        } = format;
        if !(512..=65536).contains(&page_size) || !page_size.is_power_of_two() || auto_vacuum > 2 {
            return Err(repair_failed("recipient format is illegal"));
        }
        if full {
            for suffix in ["", "-wal", "-shm", "-journal"] {
                remove_file(&suffixed(filename, suffix))?;
            }
            fs::create_dir_all(directory(filename))?;
            let fresh = Connection::open(filename)?;
            storage::enable_defensive(&fresh)?;
            fresh.busy_timeout(std::time::Duration::ZERO)?;
            fresh.execute_batch(&format!("PRAGMA page_size={page_size}; PRAGMA auto_vacuum={auto_vacuum};
                PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; CREATE TABLE monsterft_repair_seed(value);"))?;
            fresh.close().map_err(|(_, error)| Error::from(error))?;
        }
        let db = Connection::open_in_memory()?;
        db.busy_timeout(std::time::Duration::ZERO)?;
        db.set_db_config(DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)?;
        db.execute(
            "ATTACH DATABASE ? AS repair",
            [rusqlite::types::ToSqlOutput::Borrowed(
                rusqlite::types::ValueRef::Text(filename.as_os_str().as_encoded_bytes()),
            )],
        )?;
        let size: u32 = db.query_row("PRAGMA repair.page_size", [], |row| row.get(0))?;
        let mode: u8 = db.query_row("PRAGMA repair.auto_vacuum", [], |row| row.get(0))?;
        if size != page_size || mode != auto_vacuum {
            return Err(repair_failed(
                "recipient page size or auto-vacuum mode differs from the donor",
            ));
        }
        db.execute_batch(
            "PRAGMA repair.journal_mode=OFF; PRAGMA repair.synchronous=OFF; BEGIN IMMEDIATE",
        )?;
        Ok(Self {
            db: Some(db),
            filename: filename.to_path_buf(),
            page_size,
        })
    }
    fn db(&self) -> Result<&Connection> {
        self.db
            .as_ref()
            .ok_or_else(|| Error::new(Code::NodeNotOpen, "repair writer is closed"))
    }
    pub fn write(&self, pages: &[RepairPage]) -> Result<()> {
        let mut write = self.db()?.prepare_cached(
            "INSERT INTO main.sqlite_dbpage(pgno,data,schema) VALUES(?,?,'repair')",
        )?;
        let lock_page = 0x4000_0000 / self.page_size + 1;
        for page in pages {
            if page.pgno < 1
                || page.pgno > MAX_PAGE
                || page.canonical.len() != self.page_size as usize
            {
                return Err(Error::new(Code::RpcIllegal, "repair write page is illegal"));
            }
            if page.pgno != lock_page {
                write.execute(params![page.pgno, page.canonical.as_ref()])?;
            }
        }
        Ok(())
    }
    pub fn finish(&mut self, page_count: u32) -> Result<()> {
        let db = self.db()?;
        if !(1..=MAX_PAGE).contains(&page_count) {
            return Err(Error::new(
                Code::RpcIllegal,
                "repair completion page count is illegal",
            ));
        }
        if page_count < MAX_PAGE {
            db.execute(
                "INSERT INTO main.sqlite_dbpage(pgno,data,schema) VALUES(?,NULL,'repair')",
                [page_count + 1],
            )?;
        }
        db.execute_batch("COMMIT")?;
        db.execute_batch("PRAGMA repair.journal_mode=WAL; PRAGMA repair.synchronous=FULL")?;
        self.close()?;
        fs::File::open(&self.filename)?.sync_all()?;
        sync_directory(&self.filename)
    }
    pub fn close(&mut self) -> Result<()> {
        if let Some(db) = self.db.take() {
            db.close().map_err(|(_, error)| Error::from(error))?;
        }
        Ok(())
    }
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut result = path.as_os_str().to_owned();
    result.push(suffix);
    PathBuf::from(result)
}
fn directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
fn remove_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}
pub fn repair_marker_path(base: impl AsRef<Path>) -> PathBuf {
    suffixed(base.as_ref(), ".repair")
}
fn sync_directory(filename: &Path) -> Result<()> {
    fs::File::open(directory(filename))?.sync_all()?;
    Ok(())
}
pub fn write_repair_marker(base: impl AsRef<Path>, marker: &impl Serialize) -> Result<()> {
    let filename = repair_marker_path(base);
    fs::create_dir_all(directory(&filename))?;
    let temporary = suffixed(&filename, ".tmp");
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary)?;
    file.write_all(&wire::encode_frame(marker)?)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, &filename)?;
    sync_directory(&filename)
}
pub fn read_repair_marker(base: impl AsRef<Path>) -> Result<Option<Value>> {
    match fs::read(repair_marker_path(base)) {
        Ok(bytes) => wire::decode_frame(&bytes).map(Some),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}
pub fn remove_repair_marker(base: impl AsRef<Path>) -> Result<()> {
    let filename = repair_marker_path(base);
    remove_file(&filename)?;
    sync_directory(&filename)
}
fn parse_election_value(value: &Value) -> Option<Election> {
    if value.is_nil() {
        return None;
    }
    let term = local::field(value, "term")?.as_i64()?;
    let voted_for = match local::field(value, "votedFor")? {
        Value::Nil => None,
        Value::String(text) => Some(text.as_str()?.to_owned()),
        _ => return None,
    };
    let election = Election { term, voted_for };
    validate_election(&election, Code::RepairFailed).ok()?;
    Some(election)
}

pub fn read_preserved_election(base: impl AsRef<Path>) -> Option<Election> {
    let base = base.as_ref();
    if let Ok(Some(marker)) = read_repair_marker(base)
        && let Some(value) = local::field(&marker, "election")
    {
        return parse_election_value(value);
    }
    let paths = storage::database_paths(base).ok()?;
    let mut elections = Vec::with_capacity(3);
    for role in ProcRole::ALL {
        if let Ok(state) = storage::read_database(paths.proc(role), storage::read_state) {
            elections.push(state.election);
        }
    }
    for candidate in &elections {
        if elections.iter().filter(|peer| *peer == candidate).count() >= 2 {
            return Some(candidate.clone());
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn evict_cache(filename: &Path) {
    use std::os::fd::AsRawFd;
    for path in [filename.to_path_buf(), suffixed(filename, "-wal")] {
        if let Ok(file) = fs::File::open(&path) {
            let _ = file.sync_all();
            // SAFETY: `file` is an open descriptor to a closed SQLite database or WAL; DONTNEED drops clean cache pages.
            unsafe {
                libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn evict_cache(_filename: &Path) {}

fn claim(
    filename: &Path,
    table: &str,
    generation: &Hash,
    election: Option<&Election>,
) -> Result<()> {
    let db = Connection::open(filename)?;
    storage::enable_defensive(&db)?;
    db.busy_timeout(std::time::Duration::ZERO)?;
    db.execute_batch("PRAGMA synchronous=FULL; BEGIN IMMEDIATE")?;
    storage::claim_generation(&db, table, generation)?;
    if let Some(election) = election {
        let changed = db.execute(
            "UPDATE raft_election SET current_term=?, voted_for=? WHERE id=1",
            params![election.term, election.voted_for],
        )?;
        if changed != 1 {
            return Err(repair_failed("election row is missing"));
        }
    }
    db.execute_batch("COMMIT")?;
    db.close().map_err(|(_, error)| Error::from(error))?;
    Ok(())
}
pub struct Db1Manifest {
    pub page_size: u32,
    pub page_count: u32,
    pub digest: Hash,
}
pub struct Db2Manifest {
    pub page_count: u32,
    pub group_pages: u32,
    pub hashes: Vec<Hash>,
}

pub async fn finalize_repair(
    base: impl AsRef<Path>,
    db1: &Db1Manifest,
    db2: &Db2Manifest,
    boundary: &RepairBoundary,
    check: &dyn Fn() -> Result<()>,
) -> Result<Receipt> {
    finalize_repair_with_election(base, db1, db2, boundary, None, check).await
}

pub async fn finalize_repair_with_election(
    base: impl AsRef<Path>,
    db1: &Db1Manifest,
    db2: &Db2Manifest,
    boundary: &RepairBoundary,
    election: Option<&Election>,
    check: &dyn Fn() -> Result<()>,
) -> Result<Receipt> {
    if let Some(election) = election {
        validate_election(election, Code::RepairFailed)?;
    }
    let paths = storage::database_paths(base)?;
    let mut donated_election = None;
    for role in ProcRole::ALL {
        check()?;
        evict_cache(paths.proc(role));
        let image = RepairImage::pin(paths.proc(role), false)?;
        if image.info().page_count != db1.page_count
            || image.info().page_size != db1.page_size
            || db1_digest(&image, check).await? != db1.digest
        {
            return Err(repair_failed(format!(
                "{} donation digest differs",
                role.as_str()
            )));
        }
        let state_election = image.with_db(|db| {
            let state = storage::read_state(db)?;
            if state.meta.pending_cmd_seq.is_some()
                || state.meta.repair_state != 0
                || state.meta.applied_seq != boundary.seq
                || state.head.as_ref().map(|head| head.seq) != Some(boundary.seq)
                || state.meta.applied_entry_hash != Some(boundary.hash)
                || state
                    .head
                    .as_ref()
                    .map(|head| storage::digest_entry(head.term, &head.entry))
                    != Some(boundary.hash)
            {
                return Err(repair_failed(format!(
                    "{} does not contain the donated repair boundary",
                    role.as_str()
                )));
            }
            Ok(state.election)
        })?;
        donated_election = Some(state_election);
        image.close()?;
    }
    let restored_election = election.filter(|preserved| {
        donated_election.as_ref().is_some_and(|donated| {
            preserved.term > donated.term
                || (preserved.term == donated.term && preserved.voted_for.is_some())
        })
    });
    let mut generation = [0; 16];
    getrandom::fill(&mut generation)
        .map_err(|error| Error::new(Code::FsError, error.to_string()))?;
    for role in ProcRole::ALL {
        check()?;
        claim(
            paths.proc(role),
            "monsterft_meta",
            &generation,
            restored_election,
        )?;
        yield_work(check).await?;
    }
    check()?;
    claim(&paths.apply, "monsterft_generation", &generation, None)?;
    yield_work(check).await?;
    evict_cache(&paths.apply);
    let image = RepairImage::pin(&paths.apply, true)?;
    if image.info().page_count != db2.page_count {
        return Err(repair_failed("DB2 donation page count differs"));
    }
    if image.inventory(db2.group_pages, check).await?.hashes != db2.hashes {
        return Err(repair_failed("DB2 donation group digest differs"));
    }
    check()?;
    let receipt = image.with_db(storage::read_apply)?;
    if receipt != boundary.receipt {
        return Err(repair_failed(
            "DB2 receipt differs from the repair boundary",
        ));
    }
    image.close()?;
    let mut agreed = None;
    for role in ProcRole::ALL {
        check()?;
        evict_cache(paths.proc(role));
        let image = RepairImage::pin(paths.proc(role), false)?;
        let digest = db1_digest(&image, check).await?;
        if agreed.is_some_and(|prior| prior != digest) {
            return Err(repair_failed("DB1 generations do not agree"));
        }
        agreed = Some(digest);
        image.with_db(|db| storage::reconcile_receipt(db, &receipt).map(|_| ()))?;
        image.close()?;
        yield_work(check).await?;
    }
    check()?;
    Ok(receipt)
}
