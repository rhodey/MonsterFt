use bytes::Bytes;
use monsterft::{
    Value,
    apply::{Apply, ApplyContext, SyncApply, apply_sync},
    dbpage::{Page, read_db2_image},
    error::{Code, Error, Result},
    protocol::{ApplyCompletion, Execute, Outcome},
    storage::{self, DatabasePaths, Digest, ProcRole, ProtocolStore, Receipt},
    wire,
};
use rusqlite::{Connection, OpenFlags, params};
use serde::{Deserialize, Serialize};
use std::{cell::RefCell, collections::BTreeSet, path::PathBuf, rc::Rc};

#[derive(Serialize, Deserialize)]
struct Command {
    index: i64,
    fail: bool,
}

fn callback(db: &Connection, command: Option<&[u8]>, _: &ApplyContext) -> Result<Value> {
    let Some(command) = command else {
        db.execute_batch(
            "CREATE TABLE items(id INTEGER PRIMARY KEY,k INTEGER NOT NULL,v BLOB NOT NULL);
             CREATE INDEX items_k ON items(k);
             CREATE TABLE labels(k TEXT PRIMARY KEY,v BLOB) WITHOUT ROWID;
             CREATE TABLE history(id INTEGER PRIMARY KEY AUTOINCREMENT,v TEXT);
             CREATE TABLE scratch(id INTEGER PRIMARY KEY,v BLOB);",
        )?;
        return Ok(Value::Nil);
    };
    let Command { index, fail } = serde_json::from_slice(command).unwrap();
    if fail {
        db.execute_batch("UPDATE items SET v=zeroblob(15000)")?;
        return Err(Error::new(Code::Other(123), "rollback item"));
    }
    let value = vec![(index % 251) as u8; (300 + index % 7 * 1300) as usize];
    db.execute(
        "INSERT INTO items VALUES(?,?,?) ON CONFLICT(id)
         DO UPDATE SET k=excluded.k,v=excluded.v",
        params![index % 48, index * 13 % 11, value],
    )?;
    db.execute(
        "INSERT OR REPLACE INTO labels VALUES(?,?)",
        params![format!("key-{}", index % 29), value],
    )?;
    db.execute(
        "INSERT INTO history(v) VALUES(?)",
        [format!("command-{index}")],
    )?;
    if index % 3 == 0 {
        db.execute("DELETE FROM items WHERE id=?", [(index + 7) % 48])?;
    }
    if index % 12 == 0 {
        let mut insert = db.prepare("INSERT INTO scratch VALUES(?,?)")?;
        for id in 0..24 {
            insert.execute(params![id, vec![(index % 251) as u8; 5000]])?;
        }
        db.execute_batch("DELETE FROM scratch")?;
    }
    Ok(index.into())
}

type Callback = Box<dyn FnMut(&Connection, Option<&[u8]>, &ApplyContext) -> Result<Value>>;

struct Member {
    base: PathBuf,
    id: String,
    paths: DatabasePaths,
    generations: Vec<Digest>,
    errors: Rc<RefCell<Vec<Error>>>,
    apply: Option<Apply<SyncApply<Callback>>>,
    before: Rc<RefCell<Option<Digest>>>,
    tick: i64,
}

impl Member {
    fn new(base: PathBuf, id: &str) -> Self {
        Self {
            paths: storage::database_paths(&base).unwrap(),
            base,
            id: id.into(),
            generations: Vec::new(),
            errors: Rc::new(RefCell::new(Vec::new())),
            apply: None,
            before: Rc::new(RefCell::new(None)),
            tick: 0,
        }
    }

    fn open(&mut self) -> Result<()> {
        self.close()?;
        let generation =
            wire::checksum(format!("generation:{}:{}", self.id, self.generations.len()).as_bytes());
        self.generations.push(generation);
        for role in ProcRole::ALL {
            let mut store = ProtocolStore::new(role, &self.base, 1024)?;
            store.open(&generation)?;
            store.close()?;
        }
        let mut configured = false;
        let before = self.before.clone();
        let callback: Callback = Box::new(move |db, data, context| {
            if !configured {
                db.execute_batch(
                    "PRAGMA wal_autocheckpoint=0; PRAGMA secure_delete=OFF;
                     PRAGMA cache_size=50; PRAGMA cache_spill=ON;",
                )?;
                assert_eq!(
                    db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))?,
                    "wal"
                );
                assert_eq!(
                    db.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?,
                    2
                );
                configured = true;
            }
            if context.index == 0 {
                // Apply has already checked generation and holds its transaction.
                // Compare this connection's preceding checkpoint with a fresh reader.
                *before.borrow_mut() = Some(read_db2_image(db, "main")?.digest);
            }
            callback(db, data, context)
        });
        let mut apply = Apply::new(&self.id, &self.base, apply_sync(callback))?;
        let errors = self.errors.clone();
        apply
            .diagnostics()
            .on_error(move |error| errors.borrow_mut().push(error.clone()));
        apply.hello(generation)?;
        apply.open()?;
        apply.ready()?;
        self.apply = Some(apply);
        Ok(())
    }

    async fn execute(&mut self, seq: i64, index: i64) -> Result<ApplyCompletion> {
        self.tick += 1;
        let items = if seq == 0 {
            None
        } else {
            let mut items = vec![
                serde_json::to_vec(&Command { index, fail: false })
                    .unwrap()
                    .into(),
            ];
            if index % 5 == 0 {
                items.push(
                    serde_json::to_vec(&Command { index, fail: true })
                        .unwrap()
                        .into(),
                );
            }
            Some(items)
        };
        let entry_hash = monsterft::log::entry_hash(
            seq,
            7,
            &monsterft::log::ZERO_HASH,
            format!("entry:{seq}").as_bytes(),
        );
        let completion = self
            .apply
            .as_mut()
            .unwrap()
            .execute(Execute {
                repair_complete: None,
                scrub: None,
                cid: rpc_id(format!("execute-{}", self.tick)),
                tick_count: self.tick,
                term: 7,
                seq,
                entry_hash,
                items,
                match_index: (seq != 0).then(|| vec![0, 0, seq - 1]),
                defer_commit: Some(seq > 0),
            })
            .await?;
        if seq > 0 {
            self.tick += 1;
            self.apply
                .as_mut()
                .unwrap()
                .commit(monsterft::protocol::ApplyTx {
                    cid: rpc_id(format!("commit-{}", self.tick)),
                    tick_count: self.tick,
                    seq,
                    entry_hash,
                })?;
        }
        Ok(completion)
    }

    fn checkpoint(&self, mode: &str) -> Result<()> {
        let db = Connection::open(&self.paths.apply)?;
        db.execute_batch(&format!("PRAGMA wal_checkpoint({mode})"))?;
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        if let Some(mut apply) = self.apply.take() {
            apply.close()?;
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct PageFrame<'a> {
    pgno: u32,
    #[serde(rename = "type")]
    kind: u8,
    #[serde(with = "serde_bytes")]
    data: &'a [u8],
}

struct Snapshot {
    digest: Digest,
    receipt: Receipt,
    pages: Vec<Page>,
    frames: Vec<Bytes>,
}

// Only these small test fixtures retain pages after their transaction closes.
fn snapshot(member: &Member) -> Result<Snapshot> {
    let db = Connection::open_with_flags(&member.paths.apply, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.execute_batch("BEGIN")?;
    let image = read_db2_image(&db, "main")?;
    let pages = image.pages(&db)?.collect::<Result<Vec<_>>>()?;
    let receipt = storage::read_apply(&db)?;
    let frames = pages
        .iter()
        .map(|page| {
            wire::encode_frame(&PageFrame {
                pgno: page.pgno,
                kind: page.kind,
                data: &page.canonical,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    db.execute_batch("ROLLBACK")?;
    Ok(Snapshot {
        digest: image.digest,
        receipt,
        pages,
        frames,
    })
}

fn agree(members: &[Member], seq: i64) -> Result<Vec<Snapshot>> {
    let views = members.iter().map(snapshot).collect::<Result<Vec<_>>>()?;
    for view in &views[1..] {
        assert_eq!(view.digest, views[0].digest, "canonical DB2 at seq {seq}");
        assert_eq!(
            view.receipt, views[0].receipt,
            "shared receipt at seq {seq}"
        );
        assert_eq!(
            view.frames, views[0].frames,
            "canonical page RPC bytes and checksums at seq {seq}"
        );
    }
    Ok(views)
}

#[tokio::test(flavor = "current_thread")]
async fn production_db2_pages_match_through_unequal_restarts_rollback_and_receipt_widths()
-> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut members: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|id| Member::new(directory.path().join(id), id))
        .collect();
    for member in &mut members {
        member.open()?;
        member.execute(0, 0).await?;
    }
    let mut views = agree(&members, 0)?;
    let roots: Vec<_> = views
        .iter()
        .map(|view| view.pages.iter().find(|page| page.kind == 2).unwrap().pgno)
        .collect();
    assert_eq!(roots, vec![roots[0]; 3]);
    assert_ne!(
        views[0].pages[roots[0] as usize - 1].raw,
        views[1].pages[roots[1] as usize - 1].raw,
        "raw generation pages contain different local generations"
    );
    let widths = [
        255,
        256,
        32767,
        32768,
        65535,
        65536,
        8388607,
        8388608,
        2147483647,
        2147483648,
        140737488355327,
        140737488355328,
        72057594037927935,
        72057594037927936,
        4611686018427387904,
        i64::MAX,
    ];
    let mut previous_free = BTreeSet::new();
    let mut saw_free = false;
    let mut reused_free = false;
    for (offset, seq) in (1..=160).chain(widths).enumerate() {
        let index = offset as i64 + 1;
        if index % 7 == 0 {
            members[1].open()?;
        }
        if index % 11 == 0 {
            members[2].open()?;
        }
        let mut expected = vec![Outcome::Fulfilled(index.into())];
        if index % 5 == 0 {
            expected.push(Outcome::Rejected(Error::new(
                Code::Other(123),
                "rollback item",
            )));
        }
        let mut digests = Vec::new();
        for (member, previous) in members.iter_mut().zip(&views) {
            let reply = member.execute(seq, index).await?;
            assert_eq!(
                reply.outcomes, expected,
                "same success and rollback outcomes at {seq}"
            );
            digests.push(reply.receipt.local_digest);
            assert_eq!(
                *member.before.borrow(),
                Some(previous.digest),
                "the Apply transaction and previous fresh reader see the same checkpoint"
            );
        }
        assert_eq!(digests, vec![digests[0]; 3], "session digests at {seq}");
        if index % 13 == 0 {
            members[1].checkpoint("TRUNCATE")?;
        }
        if index % 17 == 0 {
            members[2].checkpoint("FULL")?;
        }
        views = agree(&members, seq)?;
        let free: BTreeSet<_> = views[0]
            .pages
            .iter()
            .filter(|page| page.kind == 3)
            .map(|page| page.pgno)
            .collect();
        saw_free |= !free.is_empty();
        reused_free |= views[0]
            .pages
            .iter()
            .any(|page| page.kind == 0 && previous_free.contains(&page.pgno));
        previous_free = free;
    }
    assert_eq!(
        members
            .iter()
            .map(|member| member.generations.len() - 1)
            .collect::<Vec<_>>(),
        [0, 25, 16]
    );
    assert!(saw_free, "the workload created freelist leaf pages");
    assert!(reused_free, "later commands reused earlier freelist leaves");
    for (member, view) in members.iter_mut().zip(&views) {
        assert!(member.errors.borrow().is_empty());
        assert_eq!(view.receipt.seq, i64::MAX);
        assert!(
            !view.pages.iter().any(|page| page.kind != 2
                && member.generations.iter().any(|generation| page
                    .raw
                    .windows(generation.len())
                    .any(|bytes| bytes == generation))),
            "no current or prior local generation leaked onto shared pages"
        );
        member.close()?;
    }
    Ok(())
}

fn rpc_id(value: impl AsRef<str>) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.as_ref().bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}
