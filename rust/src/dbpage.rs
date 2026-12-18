use crate::error::{Code, Error, Result};
use crate::generation::{canonical_generation_page, read_generation};
use crate::protocol::{ScrubRange, ScrubResult};
use rusqlite::{Connection, OptionalExtension, Statement, params};
use xxhash_rust::xxh3::Xxh3;

const ORDINARY: u8 = 0;
const HEADER: u8 = 1;
const GENERATION: u8 = 2;
const FREE_LEAF: u8 = 3;
const MISSING: u8 = 4;
const DB1_DOMAIN: &[u8] = b"monsterft:db1:canonical:v1\0";
const DB2_DOMAIN: &[u8] = b"monsterft:db2:canonical:v1\0";
const SCRUB_DOMAIN: &[u8] = b"monsterft:db2:scrub:v1\0";
const MAGIC: &[u8] = b"SQLite format 3\0";
const MAX_PAGE_COUNT: u32 = 0xffff_fffe;

fn quoted(schema: &str) -> String {
    format!("\"{}\"", schema.replace('"', "\"\""))
}

fn corrupt(message: impl std::fmt::Display) -> Error {
    Error::new(
        Code::MonsterCorrupt,
        format!("database page image: {message}"),
    )
}

fn require_transaction(db: &Connection) -> Result<()> {
    if db.is_autocommit() {
        return Err(Error::new(
            Code::MonsterIllegal,
            "database page operation requires a transaction",
        ));
    }
    Ok(())
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn read_page(read: &mut Statement<'_>, schema: &str, pgno: u32, size: u32) -> Result<Vec<u8>> {
    read.query_row(params![schema, pgno], |row| row.get::<_, Vec<u8>>(0))
        .optional()?
        .filter(|bytes| bytes.len() == size as usize)
        .ok_or_else(|| corrupt(format!("page {pgno} is missing or incorrectly sized")))
}

fn free_leaves(
    header: &[u8],
    page_count: u32,
    mut read_page: impl FnMut(u32) -> Result<Vec<u8>>,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let expected = read_u32(header, 36);
    if expected >= page_count {
        return Err(corrupt("freelist count exceeds the image"));
    }
    let mut trunk = read_u32(header, 32);
    // One bit per page in each index; only the leaf index survives validation.
    let mut seen = vec![0u8; page_count.div_ceil(8) as usize];
    let mut leaves = vec![0u8; seen.len()];
    let mut total = 0;
    let mut visit = |pgno: u32, leaf: bool| -> Result<()> {
        if pgno < 2 || pgno > page_count {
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
    while trunk != 0 {
        visit(trunk, false)?;
        let bytes = read_page(trunk)?;
        let count = read_u32(&bytes, 4) as usize;
        if count > (bytes.len() - 8) / 4 {
            return Err(corrupt("freelist trunk is overfull"));
        }
        for i in 0..count {
            visit(read_u32(&bytes, 8 + i * 4), true)?;
        }
        trunk = read_u32(&bytes, 0);
    }
    if total != expected {
        return Err(corrupt("freelist count does not match its graph"));
    }
    Ok((seen, leaves))
}

fn mask_header(bytes: &mut [u8]) {
    bytes[24..28].fill(0);
    bytes[92..96].fill(0);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub pgno: u32,
    pub kind: u8,
    pub raw: Vec<u8>,
    pub canonical: Vec<u8>,
}

// The image retains classification bits, not page contents. The caller keeps
// the same donor transaction open for hashing and every pages() pass.
#[derive(Debug)]
pub struct PageImage {
    pub page_size: u32,
    pub page_count: u32,
    pub digest: [u8; 16],
    schema: String,
    leaves: Vec<u8>,
    generation_page: Option<(u32, Vec<u8>)>,
}

pub struct Pages<'a> {
    image: &'a PageImage,
    read: Statement<'a>,
    next: u32,
}

impl PageImage {
    pub fn pages<'a>(&'a self, db: &'a Connection) -> Result<Pages<'a>> {
        require_transaction(db)?;
        Ok(Pages {
            image: self,
            read: db
                .prepare("SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?")?,
            next: 1,
        })
    }
}

impl Iterator for Pages<'_> {
    type Item = Result<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next > self.image.page_count {
            return None;
        }
        let pgno = self.next;
        self.next += 1;
        let raw = match read_page(
            &mut self.read,
            &self.image.schema,
            pgno,
            self.image.page_size,
        ) {
            Ok(raw) => raw,
            Err(error) => {
                self.next = self.image.page_count + 1;
                return Some(Err(error));
            }
        };
        let (kind, canonical) = if pgno == 1 {
            let mut bytes = raw.clone();
            mask_header(&mut bytes);
            (HEADER, bytes)
        } else if let Some((_, template)) = self
            .image
            .generation_page
            .as_ref()
            .filter(|(root, _)| *root == pgno)
        {
            (GENERATION, template.clone())
        } else if self.image.leaves[((pgno - 1) >> 3) as usize] & (1 << ((pgno - 1) & 7)) != 0 {
            (FREE_LEAF, vec![0; self.image.page_size as usize])
        } else {
            (ORDINARY, raw.clone())
        };
        Some(Ok(Page {
            pgno,
            kind,
            raw,
            canonical,
        }))
    }
}

fn image_digest(domain: &[u8], image: &PageImage, db: &Connection) -> Result<[u8; 16]> {
    let mut hash = Xxh3::new();
    hash.update(domain);
    hash.update(&image.page_size.to_be_bytes());
    hash.update(&image.page_count.to_be_bytes());
    for page in image.pages(db)? {
        let page = page?;
        hash.update(&page.pgno.to_be_bytes());
        hash.update(&[page.kind]);
        hash.update(&page.canonical);
    }
    Ok(hash.digest128().to_be_bytes())
}

fn read_image(db: &Connection, schema: &str, db2: bool) -> Result<PageImage> {
    require_transaction(db)?;
    let name = quoted(schema);
    let page_size: i64 = db.query_row(&format!("PRAGMA {name}.page_size"), [], |row| row.get(0))?;
    let page_count: i64 =
        db.query_row(&format!("PRAGMA {name}.page_count"), [], |row| row.get(0))?;
    if !(512..=65536).contains(&page_size)
        || (page_size & (page_size - 1)) != 0
        || !(1..=i64::from(MAX_PAGE_COUNT)).contains(&page_count)
    {
        return Err(corrupt("invalid page size or count"));
    }
    let page_size = page_size as u32;
    let page_count = page_count as u32;
    let mut read =
        db.prepare("SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?")?;
    let header = read_page(&mut read, schema, 1, page_size)?;
    let encoded_size = u16::from_be_bytes(header[16..18].try_into().unwrap());
    let header_size = if encoded_size == 1 {
        65536
    } else {
        u32::from(encoded_size)
    };
    if &header[..16] != MAGIC || header_size != page_size || header[20] != 0 {
        return Err(corrupt(
            "unsupported database header or reserved page bytes",
        ));
    }
    if read_u32(&header, 96) != rusqlite::version_number() as u32 {
        return Err(corrupt(
            "writing SQLite version differs from the current build",
        ));
    }
    let (seen, leaves) = free_leaves(&header, page_count, |pgno| {
        read_page(&mut read, schema, pgno, page_size)
    })?;
    // Graph bounds alone cannot detect a free list that also names an active page.
    let checks = db
        .prepare(&format!("PRAGMA {name}.integrity_check"))?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if checks.len() != 1 || checks[0] != "ok" {
        return Err(corrupt(format!(
            "integrity_check failed: {}",
            checks.join("; ")
        )));
    }
    let generation_page = if db2 {
        let generation = read_generation(db, schema)?;
        if generation.root <= 1 || generation.root > i64::from(page_count) {
            return Err(corrupt("generation root is outside the image"));
        }
        let root = generation.root as u32;
        if seen[((root - 1) >> 3) as usize] & (1 << ((root - 1) & 7)) != 0 {
            return Err(corrupt("generation root is outside the image"));
        }
        let template = canonical_generation_page(
            &read_page(&mut read, schema, root, page_size)?,
            &generation.generation,
        )?;
        Some((root, template))
    } else {
        None
    };
    let mut image = PageImage {
        page_size,
        page_count,
        digest: [0; 16],
        schema: schema.to_owned(),
        leaves,
        generation_page,
    };
    image.digest = image_digest(if db2 { DB2_DOMAIN } else { DB1_DOMAIN }, &image, db)?;
    Ok(image)
}

pub fn read_db1_image(db: &Connection, schema: &str) -> Result<PageImage> {
    read_image(db, schema, false)
}

pub fn read_db2_image(db: &Connection, schema: &str) -> Result<PageImage> {
    read_image(db, schema, true)
}

// Scrubs read only their selected pages plus schema, generation and freelist
// metadata. The caller keeps its Apply transaction open until hashing finishes.
pub fn read_db2_range(db: &Connection, range: &ScrubRange, schema: &str) -> Result<ScrubResult> {
    require_transaction(db)?;
    if range.start < 1
        || range.count < 1
        || range.cycle_end > MAX_PAGE_COUNT
        || u64::from(range.start) + u64::from(range.count) - 1 > u64::from(range.cycle_end)
    {
        return Err(Error::new(Code::MonsterIllegal, "scrub range is illegal"));
    }
    let name = quoted(schema);
    let page_size: i64 = db.query_row(&format!("PRAGMA {name}.page_size"), [], |row| row.get(0))?;
    let page_count: i64 =
        db.query_row(&format!("PRAGMA {name}.page_count"), [], |row| row.get(0))?;
    if !(512..=65536).contains(&page_size)
        || (page_size & (page_size - 1)) != 0
        || !(1..=i64::from(MAX_PAGE_COUNT)).contains(&page_count)
    {
        return Err(corrupt("invalid page size or count"));
    }
    let page_size = page_size as u32;
    let page_count = page_count as u32;
    let mut read =
        db.prepare("SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?")?;
    let mut header = read_page(&mut read, schema, 1, page_size)?;
    let encoded_size = u16::from_be_bytes(header[16..18].try_into().unwrap());
    let header_size = if encoded_size == 1 {
        65536
    } else {
        u32::from(encoded_size)
    };
    if &header[..16] != MAGIC || header_size != page_size || header[20] != 0 {
        return Err(corrupt(
            "unsupported database header or reserved page bytes",
        ));
    }
    let (seen, leaves) = free_leaves(&header, page_count, |pgno| {
        read_page(&mut read, schema, pgno, page_size)
    })?;
    let generation = read_generation(db, schema)?;
    if generation.root <= 1 || generation.root > i64::from(page_count) {
        return Err(corrupt("generation root is outside the image"));
    }
    let root = generation.root as u32;
    if seen[((root - 1) >> 3) as usize] & (1 << ((root - 1) & 7)) != 0 {
        return Err(corrupt("generation root is outside the image"));
    }
    let template = canonical_generation_page(
        &read_page(&mut read, schema, root, page_size)?,
        &generation.generation,
    )?;
    let mut hash = Xxh3::new();
    hash.update(SCRUB_DOMAIN);
    for dimension in [
        page_size,
        page_count,
        range.start,
        range.count,
        range.cycle_end,
    ] {
        hash.update(&dimension.to_be_bytes());
    }
    mask_header(&mut header);
    let zero = vec![0; page_size as usize];
    for offset in 0..range.count {
        let pgno = range.start + offset;
        let raw;
        let (kind, canonical) = if pgno > page_count {
            (MISSING, zero.as_slice())
        } else if pgno == 1 {
            (HEADER, header.as_slice())
        } else if pgno == root {
            (GENERATION, template.as_slice())
        } else if leaves[((pgno - 1) >> 3) as usize] & (1 << ((pgno - 1) & 7)) != 0 {
            let _ = read_page(&mut read, schema, pgno, page_size)?;
            (FREE_LEAF, zero.as_slice())
        } else {
            raw = read_page(&mut read, schema, pgno, page_size)?;
            (ORDINARY, raw.as_slice())
        };
        hash.update(&pgno.to_be_bytes());
        hash.update(&[kind]);
        hash.update(canonical);
    }
    Ok(ScrubResult {
        page_count,
        digest: hash.digest128().to_be_bytes(),
    })
}

// Use an in-memory main database controlling an attached recipient. The caller
// checks generation before these writes, commits immediately after them, and
// closes/reopens the recipient before interpreting its new schema through SQL.
pub fn write_db1_image(
    controller: &Connection,
    donor: &Connection,
    image: &PageImage,
    schema: &str,
) -> Result<()> {
    write_image(
        controller,
        image.page_size,
        image.page_count,
        schema,
        || image.pages(donor),
    )
}

fn write_image<I: Iterator<Item = Result<Page>>>(
    controller: &Connection,
    page_size: u32,
    page_count: u32,
    schema: &str,
    mut pages: impl FnMut() -> Result<I>,
) -> Result<()> {
    require_transaction(controller)?;
    let name = quoted(schema);
    let recipient_size: u32 =
        controller.query_row(&format!("PRAGMA {name}.page_size"), [], |row| row.get(0))?;
    if recipient_size != page_size {
        return Err(corrupt("recipient page size differs from the donor"));
    }
    let original_count: u32 =
        controller.query_row(&format!("PRAGMA {name}.page_count"), [], |row| row.get(0))?;
    let mut insert = controller
        .prepare("INSERT INTO main.sqlite_dbpage(pgno, data, schema) VALUES (?, ?, ?)")?;
    let mut read =
        controller.prepare("SELECT data FROM main.sqlite_dbpage WHERE schema = ? AND pgno = ?")?;
    let lock_page = 0x4000_0000 / page_size + 1;
    for page in pages()? {
        let page = page?;
        // DBPAGE synthesizes zeros for the reserved lock-byte page but rejects writes.
        if page.pgno == lock_page {
            continue;
        }
        let bytes = if page.kind == HEADER {
            &page.raw
        } else {
            &page.canonical
        };
        insert.execute(params![page.pgno, bytes, schema])?;
    }
    // A later DBPAGE write would cancel this pending truncation. At SQLite's
    // maximum page count no larger recipient exists, and N+1 is illegal.
    if page_count < MAX_PAGE_COUNT {
        insert.execute(params![page_count + 1, Option::<Vec<u8>>::None, schema])?;
    }
    // DBPAGE reads stop at the B-tree's original page count until commit. The
    // caller verifies the complete image after reopening, including grown pages.
    // Donor classification avoids reading the recipient's new schema/freelist.
    for page in pages()? {
        let page = page?;
        if page.pgno > original_count {
            break;
        }
        let mut bytes = read_page(&mut read, schema, page.pgno, page_size)?;
        if page.kind == FREE_LEAF {
            continue;
        }
        if page.kind == HEADER {
            mask_header(&mut bytes);
        }
        if bytes != page.canonical {
            return Err(corrupt(format!(
                "installed page {} differs from the donor",
                page.pgno
            )));
        }
    }
    Ok(())
}
