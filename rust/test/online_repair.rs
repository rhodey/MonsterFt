use bytes::Bytes;
use futures_util::future::join_all;
use monsterft::{
    Value,
    apply::{Apply, ApplyContext, apply_async},
    engine,
    error::{Code, Error, Result},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{Received, SendFrame},
    proc::{Options, Proc},
    protocol::{Envelope, State},
    repair::{
        pages::{RepairImage, read_repair_marker},
        target::PreparedRepair,
        types::{RepairOptions, RepairStatus},
    },
    rpc::{Rpc, RpcEnvelope},
    storage::{self, ProcRole},
    wire,
};
use rusqlite::Connection;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    rc::Rc,
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    task::{JoinHandle, LocalSet},
    time::{sleep, timeout},
};

fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(key, _)| key.as_str() == Some(name))
        .map(|(_, value)| value)
}
fn string(value: &Value, name: &str) -> Option<String> {
    field(value, name)?.as_str().map(str::to_owned)
}

#[derive(Clone, Debug)]
struct Traffic {
    from: String,
    to: String,
    kind: String,
    group: Option<u64>,
    count: Option<u64>,
    pages: Option<usize>,
    status: Option<RepairStatus>,
}
#[derive(Default)]
struct Network {
    routes: BTreeMap<String, Gate>,
    history: Vec<Traffic>,
    requests: BTreeMap<u64, String>,
    drop_ack: BTreeSet<String>,
    dropped: BTreeSet<String>,
    drop_requests: BTreeSet<String>,
}
struct Node {
    gate: Gate,
    driver: JoinHandle<()>,
    owners: Vec<JoinHandle<Result<()>>>,
    synced: watch::Receiver<i64>,
}
type RepairChecks = Rc<RefCell<Vec<(String, Option<Code>)>>>;

struct Cluster {
    ids: Vec<String>,
    directory: PathBuf,
    nodes: BTreeMap<String, Node>,
    network: Rc<RefCell<Network>>,
    errors: Rc<RefCell<Vec<(String, String, Error)>>>,
    disagree: Rc<RefCell<Option<String>>>,
    pages: u32,
    allow_repair: Rc<Cell<bool>>,
    repair_checks: RepairChecks,
    bootstrapped: BTreeSet<String>,
}
fn enqueue(tx: &mpsc::Sender<Received>, frame: Bytes) -> Result<()> {
    tx.try_send(Received {
        from: "gate".into(),
        frame,
    })
    .map_err(|error| Error::new(Code::SendError, error.to_string()))
}
impl Cluster {
    fn new(directory: &Path, count: usize, pages: u32) -> Self {
        let mut cluster = Self {
            ids: (0..count)
                .map(|index| char::from(b'a' + index as u8).to_string())
                .collect(),
            directory: directory.to_owned(),
            nodes: BTreeMap::new(),
            network: Rc::new(RefCell::new(Network::default())),
            errors: Rc::new(RefCell::new(Vec::new())),
            disagree: Rc::new(RefCell::new(None)),
            pages,
            allow_repair: Rc::new(Cell::new(true)),
            repair_checks: Rc::new(RefCell::new(Vec::new())),
            bootstrapped: BTreeSet::new(),
        };
        for id in cluster.ids.clone() {
            let node = cluster.make_node(&id);
            cluster.nodes.insert(id, node);
        }
        cluster
    }
    fn base(&self, id: &str) -> PathBuf {
        self.directory.join(id)
    }
    fn make_node(&mut self, id: &str) -> Node {
        let first_ever = self.bootstrapped.insert(id.to_owned());
        let mut senders = BTreeMap::new();
        let mut receivers = BTreeMap::new();
        for role in ["procA", "procB", "apply"] {
            let (tx, rx) = mpsc::channel(256);
            senders.insert(role.to_owned(), tx);
            receivers.insert(role.to_owned(), rx);
        }
        let network = self.network.clone();
        let sender = id.to_owned();
        let remote: SendFrame = Box::new(move |to, frame| {
            let decoded: Value = wire::decode_frame(&frame)?;
            let message = field(&decoded, "message").unwrap();
            let kind = string(message, "type").unwrap();
            let cid = field(message, "cid").and_then(Value::as_u64);
            let mut state = network.borrow_mut();
            if let Some(cid) = cid
                && kind != "ack"
                && kind != "err"
            {
                state.requests.insert(cid, kind.clone());
            }
            let status = if field(message, "db2").is_some() {
                rmpv::ext::from_value(message.clone()).ok()
            } else {
                None
            };
            state.history.push(Traffic {
                from: sender.clone(),
                to: to.to_owned(),
                kind: kind.clone(),
                group: field(message, "group").and_then(Value::as_u64),
                count: field(message, "count").and_then(Value::as_u64),
                pages: field(message, "pages")
                    .and_then(Value::as_array)
                    .map(Vec::len),
                status,
            });
            if kind == "ack"
                && let Some(request) = cid.and_then(|cid| state.requests.get(&cid).cloned())
                && state.drop_ack.remove(&request)
            {
                state.dropped.insert(request);
                return Ok(());
            }
            if state.drop_requests.contains(&kind) {
                return Ok(());
            }
            let destination = state.routes.get(to).cloned();
            drop(state);
            if let Some(gate) = destination {
                gate.on_receive(frame, None)?;
            }
            Ok(())
        });
        let local: SendFrame = Box::new(move |to, frame| enqueue(senders.get(to).unwrap(), frame));
        let allowed = self.allow_repair.clone();
        let repair_checks = self.repair_checks.clone();
        let (gate, runner) = Gate::new(
            id,
            self.ids.clone(),
            remote,
            local,
            GateOptions {
                local_timeout: Duration::from_secs(6),
                before_repair: Some(Rc::new(move |context| {
                    repair_checks
                        .borrow_mut()
                        .push((context.id, context.reason.code));
                    let allowed = allowed.get();
                    Box::pin(async move { Ok(allowed) })
                })),
                first_ever: Some(first_ever),
                ..Default::default()
            },
        )
        .unwrap();
        let (sync_tx, synced) = watch::channel(-1);
        gate.on(EventKind::Sync, move |event| {
            if let GateEvent::Sync { cmd_seq, .. } = event {
                sync_tx.send_replace(*cmd_seq);
            }
        })
        .unwrap();
        let errors = self.errors.clone();
        let own = id.to_owned();
        gate.on_error(move |error| {
            errors
                .borrow_mut()
                .push((own.clone(), "gate".into(), error.clone()))
        });
        self.network
            .borrow_mut()
            .routes
            .insert(id.to_owned(), gate.clone());
        let base = self.base(id);
        let mut owners = Vec::new();
        for role in ProcRole::ALL {
            let to_gate = gate.clone();
            let send: SendFrame =
                Box::new(move |_, frame| to_gate.on_receive(frame, Some(role.as_str())));
            let protocol = engine::Options {
                election_timeout: Duration::from_secs(3),
                append_timeout: Duration::from_secs(8),
                keep: None,
                scrub: None,
                repair: Some(RepairOptions {
                    pages: self.pages,
                    timeout: Duration::from_secs(30),
                }),
                ..Default::default()
            };
            let proc = Proc::new(
                role,
                id,
                self.ids.clone(),
                send,
                &base,
                Options {
                    protocol,
                    local_timeout: Duration::from_secs(6),
                },
            )
            .unwrap();
            let errors = self.errors.clone();
            let own = id.to_owned();
            proc.diagnostics.on_error(move |error| {
                errors
                    .borrow_mut()
                    .push((own.clone(), role.as_str().into(), error.clone()))
            });
            owners.push(tokio::task::spawn_local(
                proc.run(receivers.remove(role.as_str()).unwrap()),
            ));
        }
        let disagree = self.disagree.clone();
        let own = id.to_owned();
        let callback = apply_async(
            async move |db: &Connection, data: Option<&[u8]>, _: &ApplyContext| {
                if let Some(data) = data {
                    db.execute("INSERT INTO items(value) VALUES(?)", [data])?;
                    if disagree.borrow().as_ref() == Some(&own) {
                        return Ok(Value::from("different result"));
                    }
                    Ok(Value::from(data.len() as u64))
                } else {
                    db.execute_batch(
                        "CREATE TABLE items(id INTEGER PRIMARY KEY,value BLOB NOT NULL) STRICT",
                    )?;
                    db.execute("INSERT INTO items(value) VALUES(?)", [vec![42; 64 * 1024]])?;
                    Ok(Value::Nil)
                }
            },
        );
        let apply = Apply::new(id, &base, callback).unwrap();
        let errors = self.errors.clone();
        let own = id.to_owned();
        apply.diagnostics().on_error(move |error| {
            errors
                .borrow_mut()
                .push((own.clone(), "apply".into(), error.clone()))
        });
        let to_gate = gate.clone();
        let send: SendFrame = Box::new(move |_, frame| to_gate.on_receive(frame, Some("apply")));
        owners.push(tokio::task::spawn_local(
            apply.run(receivers.remove("apply").unwrap(), send),
        ));
        Node {
            gate,
            driver: tokio::task::spawn_local(runner.run()),
            owners,
            synced,
        }
    }
    fn leader(&self) -> Gate {
        self.nodes
            .values()
            .find(|node| node.gate.is_open() && node.gate.status().state == State::Leader)
            .expect("a live leader")
            .gate
            .clone()
    }
    async fn open(&self) {
        let result = timeout(Duration::from_secs(20), async {
            for result in join_all(self.nodes.values().map(|node| node.gate.open())).await {
                result?;
            }
            for node in self.nodes.values() {
                node.gate.await_leader(true).await?;
            }
            Ok::<_, Error>(())
        })
        .await;
        assert!(
            matches!(result, Ok(Ok(()))),
            "open {result:?}; errors {:?}",
            self.errors.borrow()
        );
    }
    async fn settled(&self, seq: i64) {
        timeout(Duration::from_secs(15), async {
            for node in self.nodes.values().filter(|node| node.gate.is_open()) {
                let mut sync = node.synced.clone();
                sync.wait_for(|seen| *seen >= seq).await.unwrap();
            }
        })
        .await
        .unwrap_or_else(|_| panic!("SYNC {seq}; errors {:?}", self.errors.borrow()));
    }
    async fn fence_follower(&self) -> String {
        let leader = self.leader();
        let target = self
            .ids
            .iter()
            .find(|id| id.as_str() != leader.id())
            .unwrap()
            .clone();
        *self.disagree.borrow_mut() = Some(target.clone());
        let (seq, _) = leader
            .append(Bytes::from_static(b"fence target"))
            .await
            .unwrap();
        timeout(Duration::from_secs(10), async {
            while !self.nodes[&target].gate.repair_needed() {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
        *self.disagree.borrow_mut() = None;
        self.settled(seq).await;
        target
    }
    async fn stop_node(&mut self, id: &str) -> Gate {
        let node = self.nodes.remove(id).unwrap();
        let closed = timeout(Duration::from_secs(8), node.gate.close())
            .await
            .unwrap();
        if let Err(error) = closed {
            assert_eq!(
                error.code,
                Some(Code::SendError),
                "cleanup after a failed startup"
            );
        }
        // Supervisor also kills the old generation. An idle repair Gate has never
        // greeted its owners, and a failed startup may already have lost one.
        for owner in node.owners {
            owner.abort();
            match owner.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => assert_eq!(error.code, Some(Code::RepairCorrupt)),
                Err(error) => assert!(error.is_cancelled()),
            }
        }
        self.network.borrow_mut().routes.remove(id);
        node.driver.abort();
        node.gate
    }
    async fn retire(&mut self, id: &str) -> PreparedRepair {
        self.stop_node(id)
            .await
            .prepare_auto_repair()
            .await
            .unwrap()
            .unwrap()
    }
    async fn repair(&mut self, id: &str, prepared: PreparedRepair) -> Gate {
        let node = self.make_node(id);
        let gate = node.gate.clone();
        self.nodes.insert(id.to_owned(), node);
        let result = timeout(Duration::from_secs(35), gate.repair(prepared)).await;
        assert!(
            matches!(result, Ok(Ok(()))),
            "repair {result:?}; errors {:?}; recent {:?}",
            self.errors.borrow(),
            self.network
                .borrow()
                .history
                .iter()
                .rev()
                .take(12)
                .collect::<Vec<_>>()
        );
        gate
    }
    fn rows(&self, id: &str) -> Vec<Vec<u8>> {
        Connection::open(storage::database_paths(self.base(id)).unwrap().apply)
            .unwrap()
            .prepare("SELECT value FROM items ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }
    async fn close(mut self) {
        for result in join_all(self.nodes.values().map(|node| node.gate.close())).await {
            result.unwrap();
        }
        for (_, node) in std::mem::take(&mut self.nodes) {
            for owner in node.owners {
                owner.await.unwrap().unwrap();
            }
            node.driver.abort();
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn partial_db2_full_db1_repair_survives_lost_acks_and_rejoins_normal_replication() {
    partial_db2_full_db1_repair(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn partial_db2_full_db1_repair_rejoins_after_a_term_change_before_activation() {
    partial_db2_full_db1_repair(true).await;
}

async fn partial_db2_full_db1_repair(change_term: bool) {
    LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new(temp.path(), 3, 2);
            cluster.open().await;
            let (seq, _) = cluster
                .leader()
                .append(Bytes::from(vec![7; 32 * 1024]))
                .await
                .unwrap();
            cluster.settled(seq).await;
            let target = cluster.fence_follower().await;
            let prepared = cluster.retire(&target).await;
            assert_eq!(prepared.context.reason.code, Some(Code::RepairOutside));
            let paths = storage::database_paths(cluster.base(&target)).unwrap();
            let old_generation: Vec<u8> = Connection::open(&paths.apply)
                .unwrap()
                .query_row("SELECT generation FROM monsterft_generation", [], |row| {
                    row.get(0)
                })
                .unwrap();
            Connection::open(&paths.apply)
                .unwrap()
                .execute(
                    "UPDATE items SET value=? WHERE id=3",
                    [b"damage target".as_slice()],
                )
                .unwrap();
            cluster.network.borrow_mut().drop_ack = [
                "repair_read_db1",
                "repair_read_db2",
                "repair_installed",
                "repair_release",
            ]
            .map(str::to_owned)
            .into();
            let gate = cluster.repair(&target, prepared).await;
            assert!(!gate.is_open());
            assert!(read_repair_marker(cluster.base(&target)).unwrap().is_none());
            let status = cluster
                .network
                .borrow()
                .history
                .iter()
                .find(|message| message.to == target && message.status.is_some())
                .unwrap()
                .status
                .clone()
                .unwrap();
            let reads = cluster
                .network
                .borrow()
                .history
                .iter()
                .filter(|message| message.from == target && message.kind == "repair_read_db2")
                .count();
            assert!(reads > 0);
            assert!(reads < status.db2.hashes.len());
            let installed = RepairImage::pin(&paths.apply, true).unwrap();
            assert_eq!(
                installed.inventory(2, &|| Ok(())).await.unwrap().hashes,
                status.db2.hashes
            );
            installed.close().unwrap();
            let generation: Vec<u8> = Connection::open(&paths.apply)
                .unwrap()
                .query_row("SELECT generation FROM monsterft_generation", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_ne!(generation, old_generation);
            for role in ProcRole::ALL {
                let db = Connection::open(paths.proc(role)).unwrap();
                assert_eq!(
                    storage::read_meta(&db).unwrap().applied_seq,
                    status.boundary.seq
                );
                assert_eq!(
                    db.query_row("SELECT generation FROM monsterft_meta", [], |row| row
                        .get::<_, Vec<u8>>(0))
                        .unwrap(),
                    generation
                );
            }
            if change_term {
                // A later-term vote request retires the donor before the target
                // can send its installed notification. Recovery then uses Raft.
                let donor = cluster.nodes[&status.session.leader].gate.clone();
                let from = cluster
                    .ids
                    .iter()
                    .find(|id| *id != &target && id.as_str() != donor.id())
                    .unwrap()
                    .clone();
                donor
                    .on_receive(
                        wire::encode_frame(&Envelope {
                            to: donor.id().to_owned(),
                            message: RpcEnvelope {
                                from,
                                rpc: Rpc::VoteRequest {
                                    term: donor.status().term + 1,
                                    term_p: status.session.term,
                                    seq_p: status.boundary.seq,
                                },
                            },
                        })
                        .unwrap(),
                        None,
                    )
                    .unwrap();
                timeout(Duration::from_secs(10), async {
                    while donor.status().term <= status.session.term {
                        sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
            }
            gate.open().await.unwrap();
            timeout(Duration::from_secs(15), async {
                // A term change releases readers without the old session's
                // installed/release exchanges, so those ACKs may never exist.
                while !cluster.network.borrow().drop_ack.is_empty()
                    && cluster
                        .nodes
                        .values()
                        .all(|node| node.gate.status().term <= status.session.term)
                {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "missing repair ACK drops {:?}; errors {:?}; status {:?}",
                    cluster.network.borrow().drop_ack,
                    cluster.errors.borrow(),
                    cluster
                        .nodes
                        .values()
                        .map(|node| (node.gate.id(), node.gate.status()))
                        .collect::<Vec<_>>()
                )
            });
            timeout(Duration::from_secs(15), gate.await_leader(true))
                .await
                .unwrap()
                .unwrap();
            let (seq, _) = gate
                .append(Bytes::from_static(b"after repair"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            let expected = cluster.rows(cluster.leader().id());
            assert_eq!(cluster.rows(&target), expected);
            assert_eq!(expected.len(), 4);
            assert!(!gate.repair_needed());
            let dropped = cluster.network.borrow().dropped.clone();
            assert!(dropped.contains("repair_read_db1"));
            assert!(dropped.contains("repair_read_db2"));
            if change_term {
                assert!(gate.status().term > status.session.term);
                assert_eq!(dropped.len(), 2, "old-session ACKs are unnecessary");
            } else if gate.status().term == status.session.term {
                assert_eq!(dropped.len(), 4, "all ACK losses occur in the same term");
            }
            cluster.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn five_members_relay_winning_follower_groups_and_nominate_the_dissenting_leader() {
    LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new(temp.path(), 5, 16);
            cluster.open().await;
            let (seq, _) = cluster
                .leader()
                .append(Bytes::from(vec![42; 128 * 1024]))
                .await
                .unwrap();
            cluster.settled(seq).await;
            let leader = cluster.leader();
            let old_leader = leader.id().to_owned();
            let target = cluster.fence_follower().await;
            let prepared = cluster.retire(&target).await;
            let paths = storage::database_paths(cluster.base(&target)).unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let path = PathBuf::from(format!("{}{}", paths.apply.display(), suffix));
                let _ = std::fs::remove_file(path);
            }
            let leader_db = Connection::open(
                storage::database_paths(cluster.base(&old_leader))
                    .unwrap()
                    .apply,
            )
            .unwrap();
            leader_db
                .execute("UPDATE items SET value=? WHERE id=1", [vec![33; 64 * 1024]])
                .unwrap();
            drop(leader_db);
            cluster
                .network
                .borrow_mut()
                .drop_ack
                .insert("repair_fetch".into());
            let gate = cluster.repair(&target, prepared).await;
            assert_eq!(cluster.rows(&target)[0], vec![42; 64 * 1024]);
            assert!(read_repair_marker(cluster.base(&target)).unwrap().is_none());
            {
                let network = cluster.network.borrow();
                let fetches: Vec<_> = network
                    .history
                    .iter()
                    .filter(|message| message.from == old_leader && message.kind == "repair_fetch")
                    .collect();
                assert!(!fetches.is_empty());
                assert!(network.dropped.contains("repair_fetch"));
                let first = fetches[0];
                assert!(
                    fetches
                        .iter()
                        .skip(1)
                        .any(|later| later.to == first.to && later.group != first.group),
                    "a timed-out provider must remain eligible for the next group"
                );
                assert!(
                    fetches
                        .iter()
                        .all(|message| message.group.is_some() && message.count.is_none())
                );
                assert!(
                    network
                        .history
                        .iter()
                        .any(|message| message.to == target && message.pages == Some(16))
                );
            }
            gate.open().await.unwrap();
            let (seq, _) = leader
                .append(Bytes::from_static(b"after initial repair"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            timeout(Duration::from_secs(15), async {
                while !leader.repair_needed() {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("leader nomination; errors {:?}", cluster.errors.borrow()));
            let prepared = cluster.retire(&old_leader).await;
            timeout(Duration::from_secs(15), async {
                while !cluster
                    .nodes
                    .values()
                    .any(|node| node.gate.is_open() && node.gate.status().state == State::Leader)
                {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let repaired_leader = cluster.repair(&old_leader, prepared).await;
            repaired_leader.open().await.unwrap();
            let (seq, _) = cluster
                .leader()
                .append(Bytes::from_static(b"after both repairs"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            let expected = cluster.rows(cluster.leader().id());
            assert_eq!(expected.len(), 5);
            for id in &cluster.ids {
                assert_eq!(cluster.rows(id), expected);
                assert!(!cluster.nodes[id].gate.repair_needed());
            }
            cluster.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn unreadable_db1_startup_obeys_callback_and_preserves_partial_db2_repair() {
    LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new(temp.path(), 3, 4);
            cluster.open().await;
            let leader = cluster.leader();
            let target = cluster
                .ids
                .iter()
                .find(|id| id.as_str() != leader.id())
                .unwrap()
                .clone();
            let (seq, _) = leader
                .append(Bytes::from_static(b"before restart"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            cluster.stop_node(&target).await;
            let paths = storage::database_paths(cluster.base(&target)).unwrap();
            // One unreadable DB1 heals locally without invoking online repair.
            std::fs::write(&paths.proc_b, b"unreadable DB1").unwrap();
            let healed_node = cluster.make_node(&target);
            let healed_gate = healed_node.gate.clone();
            cluster.nodes.insert(target.clone(), healed_node);
            timeout(Duration::from_secs(10), healed_gate.open())
                .await
                .unwrap()
                .unwrap();
            assert!(!healed_gate.repair_needed());
            assert!(cluster.repair_checks.borrow().is_empty());

            // Two unreadable DB1s fail startup and enter online repair while preserving partial DB2 copy.
            cluster.stop_node(&target).await;
            std::fs::write(&paths.proc_a, b"unreadable DB1").unwrap();
            std::fs::write(&paths.proc_b, b"unreadable DB1").unwrap();
            let node = cluster.make_node(&target);
            let gate = node.gate.clone();
            cluster.nodes.insert(target.clone(), node);
            let error = timeout(Duration::from_secs(10), gate.open())
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, Some(Code::RepairCorrupt));
            assert!(gate.repair_needed());
            let gate = cluster.stop_node(&target).await;
            cluster.allow_repair.set(false);
            assert!(gate.prepare_auto_repair().await.unwrap().is_none());
            cluster.allow_repair.set(true);
            let prepared = gate.prepare_auto_repair().await.unwrap().unwrap();
            assert_eq!(prepared.context.reason.code, Some(Code::RepairCorrupt));
            let repaired = cluster.repair(&target, prepared).await;
            let status = cluster
                .network
                .borrow()
                .history
                .iter()
                .find(|traffic| traffic.to == target && traffic.status.is_some())
                .unwrap()
                .status
                .clone()
                .unwrap();
            let reads = cluster
                .network
                .borrow()
                .history
                .iter()
                .filter(|traffic| traffic.from == target && traffic.kind == "repair_read_db2")
                .count();
            assert!(
                reads < status.db2.hashes.len(),
                "an unreadable DB1 must not force full DB2 copying"
            );
            assert_eq!(cluster.rows(&target), cluster.rows(leader.id()));
            assert!(read_repair_marker(cluster.base(&target)).unwrap().is_none());
            assert_eq!(
                cluster.repair_checks.borrow().as_slice(),
                [
                    (target.clone(), Some(Code::RepairCorrupt)),
                    (target.clone(), Some(Code::RepairCorrupt))
                ]
            );
            repaired.open().await.unwrap();
            let (seq, _) = leader
                .append(Bytes::from_static(b"after startup repair"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            assert_eq!(cluster.rows(&target), cluster.rows(leader.id()));
            cluster.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn interrupted_install_leaves_marker_and_retry_replaces_the_partial_pair() {
    LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new(temp.path(), 3, 4);
            cluster.open().await;
            let target = cluster.fence_follower().await;
            let mut prepared = cluster.retire(&target).await;
            let paths = storage::database_paths(cluster.base(&target)).unwrap();
            Connection::open(&paths.apply)
                .unwrap()
                .execute(
                    "UPDATE items SET value=? WHERE id=2",
                    [b"damaged".as_slice()],
                )
                .unwrap();
            prepared.deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            cluster
                .network
                .borrow_mut()
                .drop_requests
                .insert("repair_read_db2".into());
            let node = cluster.make_node(&target);
            let gate = node.gate.clone();
            cluster.nodes.insert(target.clone(), node);
            let error = timeout(Duration::from_secs(20), gate.repair(prepared))
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, Some(Code::RepairTimeout));
            assert!(read_repair_marker(cluster.base(&target)).unwrap().is_some());
            assert!(
                cluster
                    .network
                    .borrow()
                    .history
                    .iter()
                    .any(|message| message.from == target && message.kind == "repair_read_db2"),
                "history: {:?}",
                cluster.network.borrow().history
            );
            timeout(Duration::from_secs(8), async {
                while !cluster
                    .network
                    .borrow()
                    .history
                    .iter()
                    .any(|message| message.kind == "repair_release")
                {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let gate = cluster.stop_node(&target).await;
            cluster.network.borrow_mut().drop_requests.clear();
            // A new startup sees the durable marker before touching the partially installed pair.
            let node = cluster.make_node(&target);
            let reopened = node.gate.clone();
            cluster.nodes.insert(target.clone(), node);
            let error = reopened.open().await.unwrap_err();
            assert_eq!(error.code, Some(Code::RepairOutside));
            assert!(error.message.contains("requires retry"));
            let prepared = cluster.retire(&target).await;
            assert!(gate.repair_needed());
            let repaired = cluster.repair(&target, prepared).await;
            assert!(read_repair_marker(cluster.base(&target)).unwrap().is_none());
            repaired.open().await.unwrap();
            let leader = cluster.leader();
            let (seq, _) = leader
                .append(Bytes::from_static(b"after retry"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            assert_eq!(cluster.rows(&target), cluster.rows(leader.id()));
            cluster.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn online_repair_preserves_higher_local_two_of_three_election() {
    LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new(temp.path(), 3, 2);
            cluster.open().await;
            let leader = cluster.leader();
            let leader_term = leader.status().term;
            let target = cluster
                .ids
                .iter()
                .find(|id| id.as_str() != leader.id())
                .unwrap()
                .clone();
            let (seq, _) = leader
                .append(Bytes::from_static(b"before term preservation"))
                .await
                .unwrap();
            cluster.settled(seq).await;

            let base = cluster.base(&target).to_path_buf();
            let paths = storage::database_paths(&base).unwrap();
            cluster.stop_node(&target).await;
            let preserved_term = leader_term + 1;
            for role in [ProcRole::A, ProcRole::B] {
                let db = Connection::open(paths.proc(role)).unwrap();
                let hash = monsterft::log::compute_election_hash(preserved_term, Some("other-peer"));
                db.execute(
                    "UPDATE raft_election SET current_term=?, voted_for='other-peer', row_hash=? WHERE id=1",
                    rusqlite::params![preserved_term, hash.as_slice()],
                )
                .unwrap();
            }
            std::fs::write(&paths.apply, b"unreadable DB2").unwrap();
            let failed = cluster.make_node(&target);
            let failed_gate = failed.gate.clone();
            cluster.nodes.insert(target.clone(), failed);
            let err = failed_gate.open().await.unwrap_err();
            assert_eq!(err.code, Some(Code::RepairCorrupt));
            let prepared = cluster.retire(&target).await;
            let repaired = cluster.repair(&target, prepared).await;
            for role in ProcRole::ALL {
                let state = storage::read_database(paths.proc(role), storage::read_state).unwrap();
                assert_eq!(state.election.term, preserved_term);
                assert_eq!(state.election.voted_for.as_deref(), Some("other-peer"));
            }
            repaired.open().await.unwrap();
            assert!(repaired.status().term >= preserved_term);
            timeout(Duration::from_secs(10), async {
                loop {
                    if cluster.ids.iter().any(|id| {
                        cluster.nodes.get(id).is_some_and(|n| {
                            n.gate.status().state == State::Leader
                                && n.gate.status().term >= preserved_term
                        })
                    }) {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            let leader = cluster.leader();
            let (seq, _) = leader
                .append(Bytes::from_static(b"after term preservation"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            assert_eq!(cluster.rows(&target), cluster.rows(leader.id()));
            cluster.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn online_repair_recovers_blank_disk_replacement() {
    LocalSet::new()
        .run_until(async {
            let temp = tempfile::tempdir().unwrap();
            let mut cluster = Cluster::new(temp.path(), 3, 2);
            cluster.open().await;
            let leader = cluster.leader();
            let target = cluster
                .ids
                .iter()
                .find(|id| id.as_str() != leader.id())
                .unwrap()
                .clone();
            let (seq, _) = leader
                .append(Bytes::from_static(b"before blank wipe"))
                .await
                .unwrap();
            cluster.settled(seq).await;

            // Stop target and wipe all 3 local database files (plus sidecars).
            let base = cluster.base(&target).to_path_buf();
            let paths = storage::database_paths(&base).unwrap();
            cluster.stop_node(&target).await;
            for path in [&paths.proc_a, &paths.proc_b, &paths.apply] {
                for suffix in ["", "-wal", "-shm", ".corrupt"] {
                    let mut raw = path.as_os_str().to_os_string();
                    raw.push(suffix);
                    let _ = std::fs::remove_file(raw);
                }
            }

            // Restarting with default first_ever=false refuses cold bootstrap and repairs online.
            let restarted = cluster.make_node(&target);
            let restarted_gate = restarted.gate.clone();
            cluster.nodes.insert(target.clone(), restarted);
            let err = restarted_gate.open().await.unwrap_err();
            assert_eq!(err.code, Some(Code::RepairOutside));
            assert!(restarted_gate.repair_needed());

            let prepared = cluster.retire(&target).await;
            let repaired = cluster.repair(&target, prepared).await;
            repaired.open().await.unwrap();

            let leader = cluster.leader();
            let (seq, _) = leader
                .append(Bytes::from_static(b"after blank wipe"))
                .await
                .unwrap();
            cluster.settled(seq).await;
            assert_eq!(cluster.rows(&target), cluster.rows(leader.id()));
            assert_eq!(cluster.rows(&target).len(), 3);
            cluster.close().await;
        })
        .await;
}
