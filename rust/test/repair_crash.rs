use monsterft::{
    error::{Code, Result},
    log::{LogEntry, SqliteLog},
    repair::{pages::*, types::RepairBoundary},
    storage::{self, ProcRole},
    wire,
};
use rusqlite::{Connection, params};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}
fn active() -> Result<()> {
    Ok(())
}
fn assert_integrity(db: &Connection) {
    let checks: Vec<String> = db
        .prepare("PRAGMA integrity_check")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(checks, vec!["ok".to_owned()]);
}
fn seed(directory: &Path) {
    let db = Connection::open(directory.join("donor-db2")).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; BEGIN IMMEDIATE")
        .unwrap();
    storage::create_apply(&db, &[1; 16]).unwrap();
    db.execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY,value BLOB NOT NULL) STRICT")
        .unwrap();
    db.execute("INSERT INTO items VALUES(1,?)", [vec![42; 100 * 1024]])
        .unwrap();
    db.execute(
        "UPDATE monsterft_meta_apply SET seq=0,entry_hash=?,local_digest=?",
        params![
            storage::digest_entry(1, &[]).as_slice(),
            [0u8; 16].as_slice()
        ],
    )
    .unwrap();
    db.execute_batch("COMMIT").unwrap();
    drop(db);
    let entry = b"repair boundary".to_vec();
    let hash = storage::digest_entry(1, &entry);
    let mut log = SqliteLog::new(directory.join("donor-db1"), 2).unwrap();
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
    log.db()
        .unwrap()
        .execute(
            "UPDATE monsterft_meta SET applied_seq=1,applied_entry_hash=?,receipt_seq=0,receipt_entry_hash=?,applied_local_digest=?",
            params![
                hash.as_slice(),
                storage::digest_entry(1, &[]).as_slice(),
                [0u8; 16].as_slice()
            ],
        )
        .unwrap();
    log.close().unwrap();
}
struct Donation {
    db1: RepairImage,
    db2: RepairImage,
    one: Db1Manifest,
    two: Db2Manifest,
    boundary: RepairBoundary,
}
impl Donation {
    async fn open(directory: &Path) -> Self {
        let db1 = RepairImage::pin(directory.join("donor-db1"), false).unwrap();
        let db2 = RepairImage::pin(directory.join("donor-db2"), true).unwrap();
        let inventory = db2.inventory(8, &active).await.unwrap();
        let boundary = RepairBoundary {
            seq: 1,
            hash: storage::digest_entry(1, b"repair boundary"),
            receipt: db2.with_db(storage::read_apply).unwrap(),
        };
        let one = Db1Manifest {
            page_size: db1.info().page_size,
            page_count: db1.info().page_count,
            digest: db1_digest(&db1, &active).await.unwrap(),
        };
        let two = Db2Manifest {
            page_count: inventory.page_count,
            group_pages: 8,
            hashes: inventory.hashes,
        };
        Self {
            db1,
            db2,
            one,
            two,
            boundary,
        }
    }
    async fn copy(&self, base: &Path, phase: &str, signal: &dyn Fn(&str)) {
        let paths = storage::database_paths(base).unwrap();
        write_repair_marker(base, &"installation in progress").unwrap();
        signal("marker");
        for (index, role) in ProcRole::ALL.into_iter().enumerate() {
            let mut writer =
                RepairWriter::open(paths.proc(role), self.db1.info().format(), true).unwrap();
            writer
                .write(&self.db1.pages(1, self.one.page_count).unwrap())
                .unwrap();
            if index == 0 {
                signal("db1_a_uncommitted");
            }
            writer.finish(self.one.page_count).unwrap();
            signal(["db1_a_commit", "db1_b_commit", "db1_c_commit"][index]);
        }
        let mut writer = RepairWriter::open(&paths.apply, self.db2.info().format(), true).unwrap();
        let mut start = 1;
        while start <= self.two.page_count {
            let count = 8.min(self.two.page_count - start + 1);
            writer
                .write(&self.db2.pages(start, count).unwrap())
                .unwrap();
            signal("db2_uncommitted");
            start += count;
        }
        writer.finish(self.two.page_count).unwrap();
        signal("db2_commit");
        let check = || {
            if phase.starts_with("generation_") {
                let a = generation(&paths.proc_a, "monsterft_meta");
                if a != [1; 16] {
                    if generation(&paths.proc_b, "monsterft_meta") == [1; 16] {
                        signal("generation_a");
                    }
                    if generation(&paths.apply, "monsterft_generation") == a {
                        signal("generation_all");
                    }
                }
            }
            Ok(())
        };
        finalize_repair(base, &self.one, &self.two, &self.boundary, &check)
            .await
            .unwrap();
        signal("validated");
        remove_repair_marker(base).unwrap();
        signal("marker_removed");
    }
}
fn generation(path: &Path, table: &str) -> Vec<u8> {
    Connection::open(path)
        .unwrap()
        .query_row(&format!("SELECT generation FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}
fn assert_completed(base: &Path, donation: &Donation) {
    let paths = storage::database_paths(base).unwrap();
    assert!(read_repair_marker(base).unwrap().is_none());
    let apply = Connection::open(&paths.apply).unwrap();
    assert_integrity(&apply);
    assert_eq!(
        storage::read_apply(&apply).unwrap(),
        donation.boundary.receipt
    );
    let data: Vec<u8> = apply
        .query_row("SELECT value FROM items WHERE id=1", [], |row| row.get(0))
        .unwrap();
    assert_eq!(data, vec![42; 100 * 1024]);
    let token = generation(&paths.apply, "monsterft_generation");
    assert_ne!(token, [1; 16]);
    for role in ProcRole::ALL {
        let db = Connection::open(paths.proc(role)).unwrap();
        assert_integrity(&db);
        assert_eq!(
            storage::read_meta(&db).unwrap().applied_seq,
            donation.boundary.seq
        );
        assert_eq!(generation(paths.proc(role), "monsterft_meta"), token);
    }
}

#[test]
fn crash_child() {
    let Some(directory) = std::env::var_os("MONSTERFT_REPAIR_CRASH_DIR") else {
        return;
    };
    let directory = PathBuf::from(directory);
    let phase = std::env::var("MONSTERFT_REPAIR_CRASH_PHASE").unwrap();
    let signal = |point: &str| {
        if point == phase {
            let tmp = directory.join("child-ready.tmp");
            fs::write(&tmp, point).unwrap();
            fs::rename(&tmp, directory.join("child-ready")).unwrap();
            loop {
                std::thread::park();
            }
        }
    };
    runtime().block_on(async {
        let donation = Donation::open(&directory).await;
        donation
            .copy(&directory.join("target"), &phase, &signal)
            .await;
    });
    panic!("requested interruption point was not reached: {phase}");
}

struct ChildGuard(Option<std::process::Child>);
impl ChildGuard {
    fn as_mut(&mut self) -> &mut std::process::Child {
        self.0.as_mut().unwrap()
    }
    fn take(&mut self) -> std::process::Child {
        self.0.take().unwrap()
    }
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn killed_processes_leave_a_marker_until_the_complete_pair_is_validated() {
    for phase in [
        "marker",
        "db1_a_uncommitted",
        "db1_a_commit",
        "db1_b_commit",
        "db1_c_commit",
        "db2_uncommitted",
        "db2_commit",
        "generation_a",
        "generation_all",
        "validated",
        "marker_removed",
    ] {
        let directory = tempfile::tempdir().unwrap();
        seed(directory.path());
        let mut child = ChildGuard(Some(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "crash_child", "--nocapture"])
                .env("MONSTERFT_REPAIR_CRASH_DIR", directory.path())
                .env("MONSTERFT_REPAIR_CRASH_PHASE", phase)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        ));
        let ready = directory.path().join("child-ready");
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() {
            if let Some(status) = child.as_mut().try_wait().unwrap() {
                panic!("child exited before {phase}: {status}");
            }
            if Instant::now() >= deadline {
                panic!("child did not reach {phase}");
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(fs::read_to_string(&ready).unwrap(), phase);
        let mut child = child.take();
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        let base = directory.path().join("target");
        assert_eq!(
            read_repair_marker(&base).unwrap().is_none(),
            phase == "marker_removed",
            "{phase}"
        );
        runtime().block_on(async {
            let donation = Donation::open(directory.path()).await;
            if phase == "marker_removed" {
                assert_completed(&base, &donation);
            }
            // Recovery always overwrites the interrupted pair before clearing the marker.
            donation.copy(&base, "", &|_| {}).await;
            assert_completed(&base, &donation);
        });
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_checksummed_bad_page_commits_then_fails_final_install_validation() {
    let directory = tempfile::tempdir().unwrap();
    seed(directory.path());
    let donation = Donation::open(directory.path()).await;
    let base = directory.path().join("target");
    let paths = storage::database_paths(&base).unwrap();
    write_repair_marker(&base, &"installation in progress").unwrap();
    for role in ProcRole::ALL {
        let mut writer =
            RepairWriter::open(paths.proc(role), donation.db1.info().format(), true).unwrap();
        writer
            .write(&donation.db1.pages(1, donation.one.page_count).unwrap())
            .unwrap();
        writer.finish(donation.one.page_count).unwrap();
    }
    let mut writer = RepairWriter::open(&paths.apply, donation.db2.info().format(), true).unwrap();
    let mut changed = false;
    for start in (1..=donation.two.page_count).step_by(8) {
        let mut pages = donation
            .db2
            .pages(start, 8.min(donation.two.page_count - start + 1))
            .unwrap();
        if !changed {
            for page in &mut pages {
                if let Some(offset) = page
                    .canonical
                    .windows(256)
                    .position(|bytes| bytes == [42; 256])
                {
                    let mut bytes = page.canonical.to_vec();
                    bytes[offset] = 43;
                    page.canonical = bytes.into();
                    changed = true;
                    break;
                }
            }
        }
        let frame = wire::encode_frame(&pages).unwrap();
        let delivered: Vec<RepairPage> = wire::decode_frame(&frame).unwrap();
        writer.write(&delivered).unwrap();
    }
    assert!(changed);
    writer.finish(donation.two.page_count).unwrap();
    assert_integrity(&Connection::open(&paths.apply).unwrap());
    let error = finalize_repair(
        &base,
        &donation.one,
        &donation.two,
        &donation.boundary,
        &active,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, Some(Code::RepairFailed));
    assert_eq!(
        error.message,
        "repair pages: DB2 donation group digest differs"
    );
    assert!(read_repair_marker(&base).unwrap().is_some());
}
