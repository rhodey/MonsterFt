use monsterft::{
    log::LogEntry,
    storage::{self, ProcRole, ProtocolStore, Receipt},
};
use rusqlite::{Connection, params};
use std::path::PathBuf;

const FIELDS: [&str; 4] = [
    "scrub_next_page",
    "scrub_cycle_end",
    "scrub_cmd_count",
    "scrub_page_count",
];

fn progress(db: &Connection) -> [i64; 4] {
    let meta = storage::read_meta(db).unwrap();
    [
        meta.scrub_next_page,
        meta.scrub_cycle_end,
        meta.scrub_cmd_count,
        meta.scrub_page_count,
    ]
}

fn update(db: &Connection, values: [i64; 4]) {
    storage::update_meta(db, |row| {
        row.scrub_next_page = values[0];
        row.scrub_cycle_end = values[1];
        row.scrub_cmd_count = values[2];
        row.scrub_page_count = values[3];
        Ok(())
    })
    .unwrap();
}

struct Locals {
    _temp: tempfile::TempDir,
    base: PathBuf,
    stores: Vec<ProtocolStore>,
    apply: Option<Connection>,
}

impl Locals {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let mut locals = Self {
            base: temp.path().join("db"),
            _temp: temp,
            stores: vec![],
            apply: None,
        };
        locals.open();
        locals
    }

    fn open(&mut self) {
        self.stores = ProcRole::ALL
            .into_iter()
            .map(|role| {
                let mut store = ProtocolStore::new(role, &self.base, 1024).unwrap();
                store.open(&[1; 16]).unwrap();
                store
            })
            .collect();
        self.apply = Some(storage::open_apply_database(&self.base, &[1; 16]).unwrap());
    }

    fn close(&mut self) {
        for store in &mut self.stores {
            store.close().unwrap();
        }
        self.stores.clear();
        if let Some(db) = self.apply.take() {
            db.close().unwrap();
        }
    }

    fn reopen(&mut self) {
        self.close();
        self.open();
    }

    fn reconcile(&mut self) -> Vec<storage::Meta> {
        for store in &mut self.stores {
            store.capture().unwrap();
        }
        for store in &mut self.stores {
            store.adopt().unwrap();
        }
        self.stores
            .iter_mut()
            .map(|store| store.reconcile().unwrap())
            .collect()
    }
}

impl Drop for Locals {
    fn drop(&mut self) {
        self.close();
    }
}

#[test]
fn scrub_progress_survives_reopening_and_removal_of_historical_commands() {
    let mut locals = Locals::new();
    for store in &mut locals.stores {
        assert_eq!(progress(store.db().unwrap()), [1, 0, 0, 0]);
        store
            .db()
            .unwrap()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap();
        store
            .log
            .append_batch(
                &[
                    LogEntry {
                        term: 1,
                        entry: vec![],
                    },
                    LogEntry {
                        term: 1,
                        entry: b"old scrub command".to_vec(),
                    },
                    LogEntry {
                        term: 1,
                        entry: b"old scrub SYNC".to_vec(),
                    },
                ],
                None,
            )
            .unwrap();
        update(store.db().unwrap(), [65, 1000, 19, 1200]);
        store
            .db()
            .unwrap()
            .execute_batch("COMMIT; DELETE FROM raft_log WHERE seq<2")
            .unwrap();
        store.log.read_head().unwrap();
    }
    locals.reopen();
    for store in &locals.stores {
        assert_eq!(store.log.begin, 2);
        assert_eq!(progress(store.db().unwrap()), [65, 1000, 19, 1200]);
    }
}

#[test]
fn scrub_progress_participates_in_state_digest_and_logical_copy() {
    let locals = Locals::new();
    let donor = locals.stores[0].db().unwrap();
    let target = locals.stores[1].db().unwrap();
    update(donor, [1, 10, 0, 0]);
    let before = storage::state_digest(&storage::read_state(donor).unwrap()).unwrap();
    for field in FIELDS {
        donor.execute_batch("BEGIN IMMEDIATE").unwrap();
        storage::update_meta(donor, |row| {
            match field {
                "scrub_next_page" => row.scrub_next_page += 1,
                "scrub_cycle_end" => row.scrub_cycle_end += 1,
                "scrub_cmd_count" => row.scrub_cmd_count += 1,
                "scrub_page_count" => row.scrub_page_count += 1,
                _ => unreachable!(),
            }
            Ok(())
        })
        .unwrap();
        assert_ne!(
            storage::state_digest(&storage::read_state(donor).unwrap()).unwrap(),
            before,
            "{field}"
        );
        donor.execute_batch("ROLLBACK").unwrap();
    }
    update(donor, [49, 500, 20, 900]);
    target.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::claim_generation(target, "monsterft_meta", &[2u8; 16]).unwrap();
    target.execute_batch("COMMIT").unwrap();
    let selected = storage::state_digest(&storage::read_state(donor).unwrap()).unwrap();
    target.execute_batch("BEGIN IMMEDIATE").unwrap();
    storage::copy_db1_into(target, donor, &selected).unwrap();
    target.execute_batch("COMMIT").unwrap();
    assert_eq!(progress(target), progress(donor));
    assert_eq!(
        storage::state_digest(&storage::read_state(target).unwrap()).unwrap(),
        selected
    );
    storage::check_generation(target, "monsterft_meta", &[2; 16]).unwrap();
}

#[test]
fn local_dbpage_reconciliation_repairs_an_outlier_scrub_cursor() {
    let mut locals = Locals::new();
    update(locals.stores[0].db().unwrap(), [33, 80, 9, 120]);
    locals.stores[0].bump_rev().unwrap();
    update(locals.stores[1].db().unwrap(), [17, 60, 2, 60]);
    for store in &mut locals.stores {
        assert_eq!(store.capture().unwrap().donor, ProcRole::A);
    }
    for store in &mut locals.stores {
        store.adopt().unwrap();
    }
    assert_eq!(progress(locals.stores[1].db().unwrap()), [33, 80, 9, 120]);
    locals.reopen();
    assert_eq!(progress(locals.stores[1].db().unwrap()), [33, 80, 9, 120]);
}

#[test]
fn recovered_apply_receipt_preserves_unfinished_scrub_progress() {
    let mut locals = Locals::new();
    let setup = LogEntry {
        term: 1,
        entry: vec![],
    };
    let scrub = LogEntry {
        term: 1,
        entry: b"pending scrub command".to_vec(),
    };
    for store in &mut locals.stores {
        store
            .db()
            .unwrap()
            .execute_batch("BEGIN IMMEDIATE")
            .unwrap();
        store
            .log
            .append_batch(&[setup.clone(), scrub.clone()], None)
            .unwrap();
        let setup_hash =
            monsterft::log::entry_hash(0, setup.term, &monsterft::log::ZERO_HASH, &setup.entry);
        let scrub_hash = monsterft::log::entry_hash(1, scrub.term, &setup_hash, &scrub.entry);
        storage::copy_apply_into(
            store.db().unwrap(),
            &Receipt {
                seq: 0,
                entry_hash: Some(setup_hash),
                local_digest: Some([0; 16]),
            },
        )
        .unwrap();
        update(store.db().unwrap(), [25, 100, 15, 130]);
        store.db().unwrap().execute_batch("COMMIT").unwrap();
        let _ = scrub_hash;
    }
    let setup_hash =
        monsterft::log::entry_hash(0, setup.term, &monsterft::log::ZERO_HASH, &setup.entry);
    let scrub_hash = monsterft::log::entry_hash(1, scrub.term, &setup_hash, &scrub.entry);
    locals
        .apply
        .as_ref()
        .unwrap()
        .execute(
            "UPDATE monsterft_meta_apply SET seq=1,entry_hash=?,local_digest=?",
            params![scrub_hash.as_slice(), [3u8; 16].as_slice()],
        )
        .unwrap();
    let restored = locals.reconcile();
    assert!(
        restored
            .iter()
            .all(|meta| meta.applied_seq == 1 && meta.pending_cmd_seq == Some(1))
    );
    assert!(
        locals
            .stores
            .iter()
            .all(|store| progress(store.db().unwrap()) == [25, 100, 15, 130])
    );
    locals.reopen();
    assert!(
        locals
            .reconcile()
            .iter()
            .all(|meta| meta.pending_cmd_seq == Some(1))
    );
    assert!(
        locals
            .stores
            .iter()
            .all(|store| progress(store.db().unwrap()) == [25, 100, 15, 130])
    );
}
