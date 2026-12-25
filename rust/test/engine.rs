use bytes::Bytes;
use monsterft::{
    Value,
    engine::{Context, Engine, Options, Retention, Task},
    error::{Code, Result},
    executor::Executor,
    protocol::{ApplyCompletion, Entry, Event, Outcome, State},
    rpc::{ApplyRequest, ClientReply, Diagnostic, Output, OutputMessage, Rpc, RpcEnvelope},
    storage::{self, ProcRole, ProtocolStore, Receipt},
    wire,
};
use std::collections::{BTreeMap, VecDeque};
use tempfile::TempDir;

fn options() -> Options {
    Options {
        keep: None,
        scrub: None,
        ..Default::default()
    }
}

#[test]
fn startup_distinguishes_missing_monster_references_from_invalid_log_rows() -> Result<()> {
    for (rows, code, message) in [
        (None, Code::MonsterCorrupt, "applied entry is missing"),
        (
            Some((2, 1, monsterft::log::ZERO_HASH, vec![])),
            Code::MonsterCorrupt,
            "pending CMD entry is missing",
        ),
        (
            Some((2, -1, monsterft::log::ZERO_HASH, vec![])),
            Code::LogCorrupt,
            "stored log term must be >= 0",
        ),
    ] {
        let dir = tempfile::tempdir()?;
        let mut store = ProtocolStore::new(ProcRole::A, dir.path().join("node"))?;
        store.open(&[1; 16])?;
        store.update_meta(|row| {
            row.applied_seq = 2;
            row.applied_entry_hash = Some([0; 16]);
            row.receipt_seq = 1;
            row.receipt_entry_hash = Some([0; 16]);
            row.applied_local_digest = Some([0; 16]);
            row.pending_cmd_seq = Some(1);
            row.pending_local_digest = Some([0; 16]);
            Ok(())
        })?;
        if let Some((seq, term, prev_hash, entry)) = rows {
            let entry_hash = monsterft::log::entry_hash(seq, term, &prev_hash, &entry);
            store.db()?.execute(
                "INSERT INTO raft_log(seq,term,prev_hash,entry,entry_hash) VALUES(?,?,?,?,?)",
                rusqlite::params![
                    seq,
                    term,
                    prev_hash.as_slice(),
                    entry.as_slice(),
                    entry_hash.as_slice()
                ],
            )?;
        }
        let error = Engine::new(
            "a".into(),
            vec!["a".into(), "b".into(), "c".into()],
            [1; 16],
            options(),
            &store,
        )
        .err()
        .expect("invalid persisted state must reject startup");
        assert_eq!(error.code, Some(code));
        assert_eq!(error.message, message);
    }
    for (entry, expected) in [
        (
            Entry::Sync {
                cmd_seq: 1,
                quorum: true,
                agree: vec!["a".into(), "b".into()],
                disagree: vec![],
                digest: Some([0; 16]),
            },
            "pending CMD entry is not CMD",
        ),
        (
            Entry::Cmd {
                match_index: vec![9, 0, 0],
                items: vec![Bytes::from_static(b"x")],
                scrub: None,
                repair_complete: None,
            },
            "CMD entry items or matchIndex is corrupt",
        ),
    ] {
        let dir = tempfile::tempdir()?;
        let mut store = ProtocolStore::new(ProcRole::A, dir.path().join("node"))?;
        store.open(&[1; 16])?;
        store.update_meta(|row| {
            row.applied_seq = 2;
            row.applied_entry_hash = Some([0; 16]);
            row.receipt_seq = 1;
            row.receipt_entry_hash = Some([0; 16]);
            row.applied_local_digest = Some([0; 16]);
            row.pending_cmd_seq = Some(1);
            row.pending_local_digest = Some([0; 16]);
            Ok(())
        })?;
        let h2 = monsterft::log::entry_hash(2, 1, &monsterft::log::ZERO_HASH, &[]);
        store.db()?.execute(
            "INSERT INTO raft_log(seq,term,prev_hash,entry,entry_hash) VALUES(2,1,?,x'',?)",
            rusqlite::params![monsterft::log::ZERO_HASH.as_slice(), h2.as_slice()],
        )?;
        let bytes = wire::encode_payload(&entry)?;
        let h1 = monsterft::log::entry_hash(1, 1, &monsterft::log::ZERO_HASH, &bytes);
        store.db()?.execute(
            "INSERT INTO raft_log(seq,term,prev_hash,entry,entry_hash) VALUES(1,1,?,?,?)",
            rusqlite::params![
                monsterft::log::ZERO_HASH.as_slice(),
                bytes.as_slice(),
                h1.as_slice()
            ],
        )?;
        let error = Engine::new(
            "a".into(),
            vec!["a".into(), "b".into(), "c".into()],
            [1; 16],
            options(),
            &store,
        )
        .err()
        .expect("invalid pending CMD entry must reject startup");
        assert_eq!(error.code, Some(Code::MonsterCorrupt));
        assert_eq!(error.message, expected);
    }
    Ok(())
}

struct Node {
    engine: Engine,
    store: ProtocolStore,
    executor: Executor<Task>,
    tick: i64,
    clock: u64,
    events: Vec<Event>,
    results: Vec<ClientReply>,
    diagnostics: Vec<Diagnostic>,
    executed: Vec<i64>,
    repair1: monsterft::repair::db1::RepairDb1,
}
impl Node {
    fn new(base: &std::path::Path, id: &str, members: &[String], opts: Options) -> Result<Self> {
        let mut store = ProtocolStore::new(ProcRole::A, base)?;
        store.open(&[1; 16])?;
        let mut peer = ProtocolStore::new(ProcRole::B, base)?;
        peer.open(&[1; 16])?;
        peer.close()?;
        drop(storage::open_apply_database(base, &[1; 16])?);
        store.capture()?;
        store.adopt()?;
        store.reconcile()?;
        let repair1 = monsterft::repair::db1::RepairDb1::new(store.paths.proc(ProcRole::A));
        let engine = Engine::new(id.into(), members.to_vec(), [1; 16], opts, &store)?;
        Ok(Self {
            engine,
            store,
            executor: Executor::new(),
            tick: 0,
            clock: 0,
            events: vec![],
            results: vec![],
            diagnostics: vec![],
            executed: vec![],
            repair1,
        })
    }
    fn input(&mut self, task: Task) -> Result<Vec<Output>> {
        if self.engine.fatal_error().is_some() {
            return Ok(Vec::new());
        }
        self.tick += 1;
        self.store.db()?.execute_batch("BEGIN IMMEDIATE")?;
        self.store.check_generation()?;
        let mut outputs = Vec::new();
        let repair1 = &self.repair1;
        let mut context = (
            &mut self.engine,
            &mut self.store,
            &mut outputs,
            &mut self.diagnostics,
            self.tick,
        );
        let result = self.executor.run(
            self.clock,
            task,
            &mut context,
            |(engine, store, outputs, diagnostics, tick), executor, task| {
                engine.dispatch(
                    task,
                    &mut Context {
                        store,
                        executor,
                        outputs,
                        diagnostics,
                        tick_count: *tick,
                        repair1,
                    },
                )
            },
            |(engine, store, outputs, diagnostics, tick), executor| {
                engine.change(&mut Context {
                    store,
                    executor,
                    outputs,
                    diagnostics,
                    tick_count: *tick,
                    repair1,
                })
            },
        );
        if let Err(error) = result {
            self.store.db()?.execute_batch("ROLLBACK")?;
            return Err(error);
        }
        self.store.db()?.execute_batch("COMMIT")?;
        Ok(outputs)
    }
}
struct Cluster {
    _temp: TempDir,
    nodes: BTreeMap<String, Node>,
    queue: VecDeque<(String, Output)>,
    history: Vec<(String, Output)>,
    digest_mode: u8,
    drop_final_commits: bool,
}
impl Cluster {
    fn new(opts: Options) -> Result<Self> {
        Self::with_members(opts, 3)
    }
    fn with_members(opts: Options, count: usize) -> Result<Self> {
        let temp = tempfile::tempdir()?;
        let mut nodes = BTreeMap::new();
        let members: Vec<String> = (1..=count).map(|n| n.to_string()).collect();
        for id in &members {
            nodes.insert(
                id.clone(),
                Node::new(&temp.path().join(id), id, &members, opts.clone())?,
            );
        }
        Ok(Self {
            _temp: temp,
            nodes,
            queue: VecDeque::new(),
            history: vec![],
            digest_mode: 0,
            drop_final_commits: false,
        })
    }
    fn input(&mut self, id: &str, task: Task) -> Result<()> {
        let outputs = self.nodes.get_mut(id).unwrap().input(task)?;
        self.queue
            .extend(outputs.into_iter().map(|o| (id.into(), o)));
        Ok(())
    }
    fn start(&mut self) -> Result<()> {
        for id in self.nodes.keys().cloned().collect::<Vec<_>>() {
            self.input(&id, Task::Start { page_count: 3 })?;
        }
        self.input("1", Task::Election)?;
        self.pump()?;
        assert_eq!(self.nodes["1"].engine.state, State::Leader);
        assert_eq!(self.nodes["1"].engine.applied_seq, 0);
        Ok(())
    }
    fn submit(&mut self, id: &str, client: &str, values: &[&[u8]]) -> Result<()> {
        self.input(
            id,
            Task::Submit {
                client_id: client_key(client),
                items: values.iter().map(|x| Bytes::copy_from_slice(x)).collect(),
            },
        )
    }
    fn pump(&mut self) -> Result<()> {
        let mut steps = 0;
        while let Some((from, output)) = self.queue.pop_front() {
            steps += 1;
            assert!(steps < 10000, "protocol queue must quiesce");
            self.deliver(from, output)?;
        }
        Ok(())
    }
    fn pump_without_outcomes_from(&mut self, senders: &[&str]) -> Result<usize> {
        let mut dropped = 0;
        let mut steps = 0;
        while let Some((from, output)) = self.queue.pop_front() {
            steps += 1;
            assert!(steps < 10000);
            if senders.contains(&from.as_str())
                && matches!(
                    &output.message,
                    OutputMessage::Cluster(RpcEnvelope {
                        rpc: Rpc::MonsterOutcome { .. },
                        ..
                    })
                )
            {
                self.history.push((from, output));
                dropped += 1;
            } else {
                self.deliver(from, output)?;
            }
        }
        Ok(dropped)
    }
    fn deliver(&mut self, from: String, output: Output) -> Result<()> {
        self.history.push((from.clone(), output.clone()));
        if self.drop_final_commits
            && matches!(
                &output.message,
                OutputMessage::Cluster(RpcEnvelope {
                    rpc: Rpc::Append { commit_seq, .. },
                    ..
                }) if *commit_seq >= 2
            )
        {
            return Ok(());
        }
        if self.drop_final_commits
            && matches!(
                &output.message,
                OutputMessage::Cluster(RpcEnvelope {
                    rpc: Rpc::Commit { seq, .. },
                    ..
                }) if *seq >= 2
            )
        {
            return Ok(());
        }
        match output.message {
            OutputMessage::Cluster(envelope) => {
                self.input(
                    &output.to,
                    Task::Receive {
                        from: envelope.from.clone(),
                        message: wire::decode_payload(&wire::encode_payload(&envelope)?)?,
                    },
                )?;
            }
            OutputMessage::Apply(ApplyRequest::Commit { tx }) => {
                self.input(
                    &from,
                    Task::ApplyCommit {
                        cid: tx.cid,
                        tick_count: tx.tick_count,
                    },
                )?;
            }
            OutputMessage::Apply(ApplyRequest::Rollback { tx }) => {
                self.input(
                    &from,
                    Task::ApplyRollback {
                        cid: tx.cid,
                        tick_count: tx.tick_count,
                    },
                )?;
            }
            OutputMessage::Apply(ApplyRequest::Execute { execute }) => {
                let node = self.nodes.get_mut(&from).unwrap();
                if node.executed.contains(&execute.seq) {
                    let meta = node.store.load()?;
                    assert!(
                        meta.pending_cmd_seq == Some(execute.seq) && meta.receipt_seq < execute.seq,
                        "only an uncommitted Crash A pending CMD may replay"
                    );
                } else {
                    node.executed.push(execute.seq);
                }
                let outcomes = execute
                    .items
                    .as_ref()
                    .map(|items| {
                        items
                            .iter()
                            .map(|item| Outcome::Fulfilled(Value::Binary(item.to_vec())))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                let patchset_hash = if execute.seq == 0 {
                    [0; 16]
                } else if self.digest_mode == 1 && from == "3" {
                    [3; 16]
                } else if self.digest_mode == 2 {
                    [from.as_bytes()[0]; 16]
                } else if self.digest_mode == 3 && from == "1" {
                    [1; 16]
                } else {
                    wire::checksum(&execute.seq.to_le_bytes())
                };
                let digest = if execute.seq == 0 {
                    [0; 16]
                } else {
                    monsterft::protocol::digest_cmd(
                        execute.term,
                        execute.seq,
                        &patchset_hash,
                        &outcomes,
                    )?
                };
                self.input(
                    &from,
                    Task::Apply(ApplyCompletion {
                        cid: execute.cid,
                        tick_count: execute.tick_count,
                        receipt: Receipt {
                            seq: execute.seq,
                            entry_hash: Some(execute.entry_hash),
                            local_digest: Some(digest),
                        },
                        outcomes,
                        patchset_hash,
                    }),
                )?;
            }
            OutputMessage::Event(event) => self.nodes.get_mut(&from).unwrap().events.push(event),
            OutputMessage::Client(reply) => self.nodes.get_mut(&from).unwrap().results.push(reply),
            OutputMessage::Notice(_) => panic!("Gate notices are produced by Proc, not Engine"),
            OutputMessage::Repair(_) => panic!("repair is not initiated in this command fixture"),
        }
        Ok(())
    }
    fn entries(&self, id: &str) -> Result<Vec<Entry>> {
        self.nodes[id]
            .store
            .log
            .iter(0)?
            .filter_map(|r| match r {
                Ok(r) if !r.entry.is_empty() => Some(wire::decode_payload(&r.entry)),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            })
            .collect()
    }
}

#[test]
fn queued_fifo_batches_pair_sync_and_cmd_and_keep_events_ordered() -> Result<()> {
    let mut c = Cluster::new(Options {
        election_timeout: std::time::Duration::from_millis(100),
        ..options()
    })?;
    c.start()?;
    c.submit("1", "a", &[b"a"])?;
    c.submit("1", "b", &[b"b", b"c"])?;
    c.submit("1", "c", &[b"d"])?;
    c.pump()?;
    for id in ["1", "2", "3"] {
        assert_eq!(c.nodes[id].executed, [0, 1, 3, 5]);
        assert_eq!(c.nodes[id].engine.applied_seq, 6);
    }
    let seqs: Vec<_> = c.nodes["1"]
        .results
        .iter()
        .map(|r| match r {
            ClientReply::Ack {
                result: Some(r), ..
            } => r.cmd_seq,
            _ => panic!("expected CMD result"),
        })
        .collect();
    assert_eq!(seqs, [1, 3, 5]);
    assert!(c.history.iter().any(|(_,o)|matches!(&o.message,OutputMessage::Cluster(RpcEnvelope{rpc:Rpc::Append{data:Some(data),..},..}) if data.len()==2&&matches!(wire::decode_payload::<Entry>(&data[0].entry),Ok(Entry::Sync{..}))&&matches!(wire::decode_payload::<Entry>(&data[1].entry),Ok(Entry::Cmd{..})))));
    let entries = c.entries("1")?;
    assert_eq!(entries.len(), 6);
    if let Entry::Cmd { match_index, .. } = &entries[2] {
        assert_eq!(match_index[0], 2);
        assert!(match_index[1..].iter().all(|s| *s <= 1));
    } else {
        panic!("second CMD missing")
    }
    let events: Vec<_> = c.nodes["1"]
        .events
        .iter()
        .filter_map(|e| match e {
            Event::Cmd { cmd_seq, .. } => Some(("cmd", *cmd_seq)),
            Event::Sync { sync_seq, .. } => Some(("sync", *sync_seq)),
            _ => None,
        })
        .collect();
    assert_eq!(
        events,
        [
            ("cmd", 1),
            ("sync", 2),
            ("cmd", 3),
            ("sync", 4),
            ("cmd", 5),
            ("sync", 6)
        ]
    );
    Ok(())
}

#[test]
fn forwarded_commands_and_replication_limits_preserve_pair_semantics() -> Result<()> {
    let mut c = Cluster::new(Options {
        rpc_max: 1,
        ..options()
    })?;
    c.start()?;
    c.submit("2", "forwarded", &[b"a"])?;
    c.pump()?;
    assert!(
        matches!(&c.nodes["2"].results[0], ClientReply::Ack { client_id, result: Some(result) } if *client_id == client_key("forwarded") && result.cmd_seq == 1)
    );
    c.submit("1", "b", &[b"b"])?;
    c.submit("1", "c", &[b"c"])?;
    c.pump()?;
    assert_eq!(c.nodes["1"].executed, [0, 1, 3, 5]);
    assert!(c.history.iter().all(|(_,o)|!matches!(&o.message,OutputMessage::Cluster(RpcEnvelope{rpc:Rpc::Append{data:Some(data),..},..}) if data.len()>1)));
    Ok(())
}

#[test]
fn drain_rejects_backlog_and_finishes_standalone_sync() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.submit("1", "a", &[b"a"])?;
    c.submit("1", "b", &[b"b"])?;
    // Let CMD commit and begin Apply before accepting drain.
    while !c
        .queue
        .iter()
        .any(|(id, o)| id == "1" && matches!(o.message, OutputMessage::Apply(_)))
    {
        let (from, o) = c.queue.pop_front().unwrap();
        match o.message {
            OutputMessage::Cluster(e) => c.input(
                &o.to,
                Task::Receive {
                    from: e.from.clone(),
                    message: wire::decode_payload(&wire::encode_payload(&e)?)?,
                },
            )?,
            OutputMessage::Event(e) => c.nodes.get_mut(&from).unwrap().events.push(e),
            _ => panic!("unexpected output before Apply"),
        }
    }
    c.input(
        "1",
        Task::Drain {
            client_id: client_key("drain"),
        },
    )?;
    c.pump()?;
    assert_eq!(c.nodes["1"].executed, [0, 1]);
    assert!(c.nodes["1"].results.iter().any(|r| matches!(r, ClientReply::Err { client_id, error } if *client_id == client_key("b") && error.code == Some(Code::Draining))));
    assert!(
        c.nodes["1"]
            .results
            .iter()
            .any(|r| matches!(r, ClientReply::Ack { client_id, result: None } if *client_id == client_key("drain")))
    );
    assert_eq!(c.nodes["1"].engine.applied_seq, 2);
    assert_eq!(c.entries("1")?.len(), 2);
    Ok(())
}

#[test]
fn dissenting_follower_commits_fence_and_stops_before_next_cmd() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.digest_mode = 1;
    c.submit("1", "a", &[b"a"])?;
    c.submit("1", "b", &[b"b"])?;
    c.pump()?;
    assert_eq!(
        c.nodes["3"].engine.fatal_error().unwrap().code,
        Some(Code::RepairOutside)
    );
    assert_eq!(
        c.nodes["3"].store.load()?.repair_state,
        storage::REPAIR_OUTSIDE
    );
    assert_eq!(c.nodes["3"].executed, [0, 1]);
    assert_eq!(c.nodes["1"].executed, [0, 1, 3]);
    Ok(())
}

#[test]
fn no_quorum_and_dissenting_leader_are_terminal_repair_decisions() -> Result<()> {
    for mode in [2, 3] {
        let mut c = Cluster::new(options())?;
        c.start()?;
        c.digest_mode = mode;
        c.submit("1", "a", &[b"a"])?;
        c.submit("1", "b", &[b"b"])?;
        c.pump()?;
        if mode == 2 {
            assert_eq!(
                c.nodes["1"].engine.fatal_error().unwrap().code,
                Some(Code::RepairNoQuorum)
            );
            assert_eq!(
                c.nodes["1"].store.load()?.repair_state,
                storage::REPAIR_NO_QUORUM
            );
            assert!(c.nodes["1"].diagnostics.is_empty());
            assert_eq!(c.entries("1")?.len(), 2);
        } else {
            assert_eq!(
                c.nodes["1"].engine.fatal_error().unwrap().code,
                Some(Code::RepairOutside)
            );
            assert_eq!(
                c.nodes["1"].store.load()?.repair_state,
                storage::REPAIR_OUTSIDE
            );
            assert_eq!(c.entries("1")?.len(), 1);
        }
    }
    Ok(())
}

#[test]
fn early_no_quorum_result_does_not_close_before_sync_commits() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.digest_mode = 2;
    c.submit("1", "impossible", &[b"a"])?;
    let mut withheld = Vec::new();
    while let Some((from, output)) = c.queue.pop_front() {
        let carries_sync = matches!(
            &output.message,
            OutputMessage::Cluster(RpcEnvelope { rpc: Rpc::Append { data: Some(data), .. }, .. })
                if data.iter().any(|row| matches!(wire::decode_payload::<Entry>(&row.entry), Ok(Entry::Sync { quorum: false, .. })))
        );
        if carries_sync {
            withheld.push((from, output));
        } else {
            c.deliver(from, output)?;
        }
    }
    assert_eq!(withheld.len(), 2);
    assert!(
        c.nodes["1"].results.iter().any(|reply| matches!(reply,
        ClientReply::Err { client_id, error }
            if *client_id == client_key("impossible") && error.code == Some(Code::RepairNoQuorum)))
    );
    assert!(c.nodes["1"].engine.fatal_error().is_none());
    assert_eq!(c.nodes["1"].engine.commit_seq, 1);
    assert_eq!(c.nodes["1"].store.log.seq, 2);
    assert_eq!(
        c.nodes["1"].store.load()?.repair_state,
        storage::REPAIR_NONE
    );
    c.queue.extend(withheld);
    c.pump()?;
    assert_eq!(
        c.nodes["1"].engine.fatal_error().unwrap().code,
        Some(Code::RepairNoQuorum)
    );
    assert_eq!(c.nodes["1"].store.load()?.applied_seq, 2);
    Ok(())
}

#[test]
fn no_quorum_successor_elections_fence_majority_without_final_commit_notifications() -> Result<()> {
    for count in [3, 5] {
        let mut c = Cluster::with_members(options(), count)?;
        c.start()?;
        c.digest_mode = 2;
        c.drop_final_commits = true;
        c.submit("1", "impossible", &[b"a"])?;
        let quorum = count / 2 + 1;
        // Initially only a minimal quorum receives the SYNC. Successors must
        // repair ordinary log lag as well as establish inherited commitment.
        let mut dropped = 0;
        while let Some((from, output)) = c.queue.pop_front() {
            let excluded = output.to.parse::<usize>().is_ok_and(|id| id > quorum);
            if from == "1"
                && excluded
                && matches!(
                    &output.message,
                    OutputMessage::Cluster(RpcEnvelope { rpc: Rpc::Append { data: Some(data), .. }, .. })
                        if data.iter().any(|row| matches!(wire::decode_payload::<Entry>(&row.entry), Ok(Entry::Sync { quorum: false, .. })))
                )
            {
                dropped += 1;
            } else {
                c.deliver(from, output)?;
            }
        }
        assert_eq!(dropped, count - quorum);
        assert_eq!(c.nodes[&count.to_string()].store.log.seq, 1);
        for fenced in 1..=quorum {
            let id = fenced.to_string();
            if fenced > 1 {
                assert_eq!(c.nodes[&id].engine.commit_seq, 1);
                c.input(&id, Task::Election)?;
                c.pump()?;
            }
            let node = &c.nodes[&id];
            assert_eq!(
                node.engine.fatal_error().unwrap().code,
                Some(Code::RepairNoQuorum)
            );
            assert_eq!(node.store.load()?.repair_state, storage::REPAIR_NO_QUORUM);
            assert_eq!(node.store.load()?.applied_seq, 2);
            assert_eq!(node.executed, [0, 1]);
            assert_eq!(
                c.nodes
                    .values()
                    .filter(|node| node.engine.fatal_error().is_some())
                    .count(),
                fenced
            );
            assert!(c.history.iter().any(|(_, output)| matches!(
                &output.message,
                OutputMessage::Cluster(RpcEnvelope { rpc: Rpc::Append { commit_seq, .. }, .. }) if *commit_seq >= 2
            ) || matches!(
                &output.message,
                OutputMessage::Cluster(RpcEnvelope { rpc: Rpc::Commit { seq, .. }, .. }) if *seq >= 2
            )), "final SYNC commit notifications are attempted but dropped by the transport");
        }
        for node in c
            .nodes
            .values()
            .filter(|node| node.engine.fatal_error().is_none())
        {
            assert_eq!(node.engine.commit_seq, 1);
            assert_eq!(node.store.load()?.repair_state, storage::REPAIR_NONE);
            assert_eq!(node.executed, [0, 1]);
        }
        // The remaining minority cannot elect another leader.
        c.input(&count.to_string(), Task::Election)?;
        c.pump()?;
        assert_ne!(c.nodes[&count.to_string()].engine.state, State::Leader);
    }
    Ok(())
}

#[test]
fn malformed_votes_appends_and_acks_do_not_advance_terms() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    let term = c.nodes["1"].engine.term;
    let value = Value::Map(vec![
        ("type".into(), "vote".into()),
        ("term".into(), 99.into()),
        ("voteGranted".into(), "wrong".into()),
    ]);
    c.input(
        "1",
        Task::Receive {
            from: "2".into(),
            message: value,
        },
    )?;
    assert_eq!(c.nodes["1"].engine.term, term);
    let value = Value::Map(vec![
        ("type".into(), "append".into()),
        ("term".into(), 99.into()),
        ("cid".into(), 77u64.into()),
    ]);
    c.input(
        "1",
        Task::Receive {
            from: "2".into(),
            message: value,
        },
    )?;
    assert_eq!(c.nodes["1"].engine.term, term);
    assert!(c.queue.iter().any(|(_,o)|matches!(&o.message,OutputMessage::Cluster(RpcEnvelope{rpc:Rpc::Err{cid,error,..},..}) if *cid==77&&error.code==Some(Code::RpcIllegal))));
    let value = Value::Map(vec![
        ("type".into(), "err".into()),
        ("cid".into(), 78u64.into()),
        ("term".into(), 1.into()),
        ("message".into(), "backtrack".into()),
        ("code".into(), Code::ReplBacktrack.number().into()),
        ("sqlCode".into(), Value::Nil),
        ("logSeq".into(), "bad hint".into()),
    ]);
    assert!(matches!(Rpc::parse(value)?, Rpc::Err { log_seq: None, .. }));
    Ok(())
}

#[test]
fn apply_identity_is_bound_to_captured_execution_tick() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.submit("1", "a", &[b"a"])?;
    while !c
        .queue
        .iter()
        .any(|(id, o)| id == "1" && matches!(o.message, OutputMessage::Apply(_)))
    {
        let (from, o) = c.queue.pop_front().unwrap();
        match o.message {
            OutputMessage::Cluster(e) => c.input(
                &o.to,
                Task::Receive {
                    from: e.from.clone(),
                    message: wire::decode_payload(&wire::encode_payload(&e)?)?,
                },
            )?,
            OutputMessage::Event(e) => c.nodes.get_mut(&from).unwrap().events.push(e),
            _ => panic!(),
        }
    }
    let execute = c
        .queue
        .iter()
        .find_map(|(id, o)| match &o.message {
            OutputMessage::Apply(ApplyRequest::Execute { execute }) if id == "1" => {
                Some(execute.clone())
            }
            _ => None,
        })
        .unwrap();
    let error = c
        .nodes
        .get_mut("1")
        .unwrap()
        .input(Task::Apply(ApplyCompletion {
            cid: execute.cid,
            tick_count: execute.tick_count + 1,
            receipt: Receipt {
                seq: execute.seq,
                entry_hash: Some(execute.entry_hash),
                local_digest: Some([1; 16]),
            },
            outcomes: vec![Outcome::Fulfilled(Value::Nil)],
            patchset_hash: monsterft::protocol::empty_patchset_hash(),
        }))
        .unwrap_err();
    assert_eq!(error.code, Some(Code::MonsterIllegal));
    assert_eq!(c.nodes["1"].store.load()?.applied_seq, 0);
    Ok(())
}

#[test]
fn early_outcomes_decide_without_queries_when_leader_apply_finishes() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.submit("1", "slow-leader", &[b"a"])?;
    let mut held = None;
    let mut steps = 0;
    // Followers finish and announce before the leader's own Apply completion.
    while let Some((from, output)) = c.queue.pop_front() {
        steps += 1;
        assert!(steps < 10000);
        if from == "1"
            && matches!(&output.message,
                OutputMessage::Apply(ApplyRequest::Execute { execute }) if execute.seq == 1)
        {
            assert!(held.replace((from, output)).is_none());
        } else {
            c.deliver(from, output)?;
        }
    }
    assert_eq!(c.nodes["1"].executed, [0]);
    assert_eq!(c.nodes["2"].executed, [0, 1]);
    assert_eq!(c.nodes["3"].executed, [0, 1]);
    assert!(c.nodes["1"].results.is_empty());
    assert_eq!(
        c.history
            .iter()
            .filter(|(_, output)| matches!(
                &output.message,
                OutputMessage::Cluster(RpcEnvelope {
                    rpc: Rpc::MonsterOutcome { cmd_seq: 1, .. },
                    ..
                })
            ))
            .count(),
        2
    );

    let (from, output) = held.expect("leader Apply request was held");
    c.deliver(from, output)?;
    assert_eq!(
        c.queue
            .iter()
            .filter(|(from, output)| from == "1"
                && matches!(
                    &output.message,
                    OutputMessage::Cluster(RpcEnvelope {
                        rpc: Rpc::MonsterOutcomeRequest { cmd_seq: 1 },
                        ..
                    })
                ))
            .count(),
        0
    );
    c.pump()?;
    assert_eq!(c.nodes["1"].results.len(), 1);
    assert!(matches!(&c.nodes["1"].results[0], ClientReply::Ack {
        result: Some(result), .. } if result.cmd_seq == 1));
    for node in c.nodes.values() {
        assert_eq!(node.engine.applied_seq, 2);
        assert_eq!(node.executed, [0, 1]);
        assert_eq!(node.clock, 0, "agreement required no retry timer");
    }
    Ok(())
}

#[test]
fn local_and_forwarded_commands_need_no_queries_when_announcements_arrive() -> Result<()> {
    for caller in ["1", "2"] {
        let mut c = Cluster::new(options())?;
        c.start()?;
        for client in ["first", "second"] {
            c.submit(caller, client, &[b"a"])?;
            c.pump()?;
        }
        assert_eq!(c.nodes[caller].results.len(), 2);
        assert!(c.history.iter().all(|(_, output)| !matches!(
            &output.message,
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::MonsterOutcomeRequest { .. },
                ..
            })
        )));
        for node in c.nodes.values() {
            assert_eq!(node.engine.applied_seq, 4);
            assert_eq!(node.executed, [0, 1, 3]);
            assert_eq!(node.clock, 0);
        }
    }
    Ok(())
}

#[test]
fn lost_announcements_query_only_missing_reports_on_the_existing_retry() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.digest_mode = 1; // Node 3 disagrees, so node 2's missing report is needed.
    c.submit("1", "retry", &[b"a"])?;
    assert_eq!(c.pump_without_outcomes_from(&["2"])?, 1);
    assert!(c.nodes["1"].results.is_empty());
    assert_eq!(c.nodes["1"].store.log.seq, 1);
    c.nodes.get_mut("1").unwrap().clock = 149;
    c.input("1", Task::Tick)?;
    c.pump()?;
    assert!(c.nodes["1"].results.is_empty());
    c.nodes.get_mut("1").unwrap().clock = 150;
    c.input("1", Task::Tick)?;
    let requested: Vec<_> = c
        .queue
        .iter()
        .filter_map(|(_, output)| match &output.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::MonsterOutcomeRequest { cmd_seq: 1 },
                ..
            }) => Some(output.to.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(requested, ["2"]);
    c.pump()?;
    assert_eq!(c.nodes["1"].results.len(), 1);
    assert_eq!(c.nodes["1"].engine.applied_seq, 2);
    c.nodes.get_mut("1").unwrap().clock = 300;
    c.input("1", Task::Tick)?;
    c.pump()?;
    assert_eq!(
        c.history
            .iter()
            .filter(|(_, output)| matches!(
                &output.message,
                OutputMessage::Cluster(RpcEnvelope {
                    rpc: Rpc::MonsterOutcomeRequest { .. },
                    ..
                })
            ))
            .count(),
        1,
        "agreement cancels the retry"
    );
    Ok(())
}

#[test]
fn inherited_commands_query_immediately_after_restart_or_leadership_change() -> Result<()> {
    for restart in [false, true] {
        let mut c = Cluster::new(options())?;
        c.start()?;
        c.submit("1", "inherited", &[b"a"])?;
        assert_eq!(c.pump_without_outcomes_from(&["2", "3"])?, 2);
        assert!(c.nodes["1"].results.is_empty());
        let leader = if restart {
            let node = c.nodes.get_mut("1").unwrap();
            node.engine = Engine::new(
                "1".into(),
                vec!["1".into(), "2".into(), "3".into()],
                [1; 16],
                options(),
                &node.store,
            )?;
            node.executor = Executor::new();
            c.input("1", Task::Start { page_count: 3 })?;
            "1"
        } else {
            "2"
        };
        c.input(leader, Task::Election)?;
        c.pump()?;
        assert_eq!(c.nodes[leader].engine.state, State::Leader);
        assert_eq!(
            c.history
                .iter()
                .filter(|(from, output)| from == leader
                    && matches!(
                        &output.message,
                        OutputMessage::Cluster(RpcEnvelope {
                            rpc: Rpc::MonsterOutcomeRequest { cmd_seq: 1 },
                            ..
                        })
                    ))
                .count(),
            2
        );
        for node in c.nodes.values() {
            assert_eq!(node.engine.applied_seq, 3);
            assert_eq!(
                node.executed,
                [0, 1],
                "committed Apply work is not repeated"
            );
            assert_eq!(node.clock, 0, "recovery requires no retry tick");
        }
    }
    Ok(())
}

#[test]
fn retention_does_not_prune_between_pending_cmd_and_sync() -> Result<()> {
    let mut c = Cluster::new(Options {
        keep: Some(Retention {
            target: 2,
            trigger: 5,
        }),
        ..options()
    })?;
    c.start()?;
    for round in 0..5 {
        c.submit("1", &format!("{round}"), &[b"a"])?;
        c.pump()?;
    }
    for id in ["1", "2", "3"] {
        assert_eq!(c.nodes[id].engine.applied_seq, 10);
        assert!(c.nodes[id].store.log.begin >= 7);
        assert_eq!(c.nodes[id].store.load()?.pending_cmd_seq, None);
    }
    Ok(())
}

#[test]
fn failed_pair_insertion_rolls_back_both_entries_and_caller_output() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.nodes["1"].store.db()?.execute_batch("CREATE TRIGGER fail_pair BEFORE INSERT ON raft_log WHEN NEW.seq=3 BEGIN SELECT RAISE(ABORT,'injected pair failure'); END;")?;
    c.submit("1", "a", &[b"a"])?;
    c.submit("1", "b", &[b"b"])?;
    let error = c.pump().unwrap_err();
    assert_eq!(error.code, Some(Code::SqliteError));
    let seq: i64 =
        c.nodes["1"]
            .store
            .db()?
            .query_row("SELECT max(seq) FROM raft_log", [], |row| row.get(0))?;
    assert_eq!(seq, 1);
    assert_eq!(c.nodes["1"].store.log.seq, 1);
    assert!(
        c.nodes["1"].results.is_empty(),
        "the preceding result buffered before insertion must not escape the failed input"
    );
    Ok(())
}

#[test]
fn leadership_loss_settles_old_command_once_and_stale_replies_do_not_revive_it() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.submit("1", "a", &[b"a"])?;
    c.submit("1", "b", &[b"b"])?;
    let value = wire::decode_payload(&wire::encode_payload(&RpcEnvelope {
        from: "2".into(),
        rpc: Rpc::Vote {
            term: 99,
            vote_granted: false,
            term_p: -1,
            seq_p: -1,
        },
    })?)?;
    c.input(
        "1",
        Task::Receive {
            from: "2".into(),
            message: value,
        },
    )?;
    c.pump()?;
    assert_eq!(c.nodes["1"].engine.state, State::Follower);
    assert_eq!(c.nodes["1"].engine.term, 99);
    assert_eq!(c.nodes["1"].results.len(), 2);
    assert!(
        c.nodes["1"]
            .results
            .iter()
            .all(|r| matches!(r,ClientReply::Err{error,..} if error.code==Some(Code::NotLeader)))
    );
    assert_eq!(c.nodes["1"].executed, [0]);
    Ok(())
}

#[test]
fn malformed_correlated_ack_does_not_settle_request_or_advance_term() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.submit("1", "a", &[b"a"])?;
    let cid = c
        .queue
        .iter()
        .find_map(|(from, o)| match &o.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append {
                    cid, data: Some(_), ..
                },
                ..
            }) if from == "1" && o.to == "2" => Some(*cid),
            _ => None,
        })
        .unwrap();
    let value = wire::decode_payload(&wire::encode_payload(&RpcEnvelope {
        from: "2".into(),
        rpc: Rpc::Ack {
            cid,
            term: 100,
            seq: None,
            cmd_seq: Some(7),
            results: Some(vec![]),
        },
    })?)?;
    c.input(
        "1",
        Task::Receive {
            from: "2".into(),
            message: value,
        },
    )?;
    assert_eq!(c.nodes["1"].engine.term, 1);
    c.pump()?;
    assert!(
        matches!(&c.nodes["1"].results[0],ClientReply::Ack{result:Some(result),..} if result.cmd_seq==1)
    );
    Ok(())
}

#[test]
fn follower_cannot_replace_a_committed_entry() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    c.submit("1", "a", &[b"a"])?;
    c.pump()?;
    let before = c.nodes["2"].store.log.range(1, 1, 1)?;
    let rpc = RpcEnvelope {
        from: "1".into(),
        rpc: Rpc::Append {
            cid: 79,
            term: 1,
            term_p: 1,
            seq_p: 0,
            commit_seq: 2,
            repl_cancelled: None,
            data: Some(vec![monsterft::log::LogEntry {
                term: 1,
                entry: vec![99],
            }]),
        },
    };
    let message = wire::decode_payload(&wire::encode_payload(&rpc)?)?;
    let error = c
        .nodes
        .get_mut("2")
        .unwrap()
        .input(Task::Receive {
            from: "1".into(),
            message,
        })
        .unwrap_err();
    assert_eq!(error.code, Some(Code::RaftIllegal));
    assert_eq!(c.nodes["2"].store.log.range(1, 1, 1)?, before);
    Ok(())
}

#[test]
fn repeated_final_status_does_not_emit_change_and_candidates_have_no_followers() -> Result<()> {
    let mut c = Cluster::new(options())?;
    c.start()?;
    assert!(
        c.nodes["1"]
            .events
            .iter()
            .filter_map(|e| match e {
                Event::Change { status } if status.state == State::Candidate => Some(status),
                _ => None,
            })
            .all(|s| s.followers.is_empty())
    );
    c.nodes.get_mut("1").unwrap().events.clear();
    c.input("1", Task::Tick)?;
    c.pump()?;
    assert!(c.nodes["1"].events.is_empty());
    Ok(())
}

#[test]
fn fractional_derived_deadlines_round_up_instead_of_firing_early() -> Result<()> {
    let mut c = Cluster::new(Options {
        election_timeout: std::time::Duration::from_millis(11),
        ..options()
    })?;
    c.start()?;
    c.history.clear();
    c.nodes.get_mut("1").unwrap().clock = 3;
    c.input("1", Task::Tick)?;
    c.pump()?;
    assert!(!c.history.iter().any(|(from, o)| from == "1"
        && matches!(
            &o.message,
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append { .. },
                ..
            })
        )));
    c.nodes.get_mut("1").unwrap().clock = 4;
    c.input("1", Task::Tick)?;
    c.pump()?;
    assert!(c.history.iter().any(|(from, o)| from == "1"
        && matches!(
            &o.message,
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append { data: None, .. },
                ..
            })
        )));
    let mut c = Cluster::new(Options {
        election_timeout: std::time::Duration::from_millis(101),
        ..options()
    })?;
    c.start()?;
    c.submit("1", "a", &[b"a"])?;
    let cid = c
        .queue
        .iter()
        .find_map(|(from, o)| match &o.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append {
                    cid, data: Some(_), ..
                },
                ..
            }) if from == "1" && o.to == "2" => Some(*cid),
            _ => None,
        })
        .unwrap();
    c.queue.clear();
    let error = RpcEnvelope {
        from: "2".into(),
        rpc: Rpc::Err {
            cid,
            term: 1,
            error: monsterft::error::Error::new(Code::AppendTimeout, "retry"),
            log_seq: None,
        },
    };
    c.input(
        "1",
        Task::Receive {
            from: "2".into(),
            message: wire::decode_payload(&wire::encode_payload(&error)?)?,
        },
    )?;
    c.queue.clear();
    c.nodes.get_mut("1").unwrap().clock = 10;
    c.input("1", Task::Tick)?;
    assert!(c.queue.is_empty());
    c.nodes.get_mut("1").unwrap().clock = 11;
    c.input("1", Task::Tick)?;
    assert!(c.queue.iter().any(|(_, o)| matches!(
        &o.message,
        OutputMessage::Cluster(RpcEnvelope {
            rpc: Rpc::Append { data: Some(_), .. },
            ..
        })
    )));
    Ok(())
}

// Only remote messages consume simulated time. SQLite and local Apply still use
// the ordinary fixture, so the measurement excludes filesystem/CPU scheduling.
struct DelayedNetwork {
    cluster: Cluster,
    pending: BTreeMap<(u64, u64), (String, Output)>,
    now: u64,
    order: u64,
    delay: u64,
    link_delays: BTreeMap<(String, String), u64>,
    result_times: Vec<u64>,
}
impl DelayedNetwork {
    fn new(delay: u64) -> Result<Self> {
        let mut cluster = Cluster::new(Options {
            election_timeout: std::time::Duration::from_secs(10),
            append_timeout: std::time::Duration::from_secs(10),
            ..options()
        })?;
        cluster.start()?;
        cluster.history.clear();
        Ok(Self {
            cluster,
            pending: BTreeMap::new(),
            now: 0,
            order: 0,
            delay,
            link_delays: BTreeMap::new(),
            result_times: Vec::new(),
        })
    }
    fn submit(&mut self, index: usize) -> Result<()> {
        self.cluster.nodes.get_mut("1").unwrap().clock = self.now;
        self.cluster
            .submit("1", &format!("latency-{index}"), &[b"value"])
    }
    fn outputs(&mut self) -> Result<()> {
        while let Some((from, output)) = self.cluster.queue.pop_front() {
            if matches!(output.message, OutputMessage::Cluster(_)) {
                self.order += 1;
                let delay = self
                    .link_delays
                    .get(&(from.clone(), output.to.clone()))
                    .copied()
                    .unwrap_or(self.delay);
                self.pending
                    .insert((self.now + delay, self.order), (from, output));
            } else {
                self.cluster.nodes.get_mut(&from).unwrap().clock = self.now;
                if matches!(output.message, OutputMessage::Client(_)) {
                    self.result_times.push(self.now);
                }
                self.cluster.deliver(from, output)?;
            }
        }
        Ok(())
    }
    fn next_message(&mut self) -> Result<bool> {
        let Some(((at, _), (from, output))) = self.pending.pop_first() else {
            return Ok(false);
        };
        self.now = at;
        self.cluster.nodes.get_mut(&output.to).unwrap().clock = self.now;
        self.cluster.deliver(from, output)?;
        Ok(true)
    }
    fn until_results(&mut self, count: usize) -> Result<()> {
        for _ in 0..10_000 {
            self.outputs()?;
            if self.result_times.len() >= count {
                return Ok(());
            }
            assert!(
                self.next_message()?,
                "request has no remaining network progress"
            );
        }
        panic!("delayed protocol must complete");
    }
    fn settle(&mut self) -> Result<()> {
        for _ in 0..10_000 {
            self.outputs()?;
            if !self.next_message()? {
                return Ok(());
            }
        }
        panic!("delayed protocol must quiesce");
    }
    fn replication_requests(&self) -> usize {
        self.cluster.history.iter().filter(|(from, output)| from == "1" && matches!(&output.message, OutputMessage::Cluster(RpcEnvelope { rpc:Rpc::Append { data:Some(data),.. }, .. }) if !data.is_empty())).count()
    }
    fn paired_requests(&self) -> usize {
        self.cluster.history.iter().filter(|(from, output)| from == "1" && matches!(&output.message, OutputMessage::Cluster(RpcEnvelope { rpc:Rpc::Append { data:Some(data),.. }, .. }) if data.len()==2 && matches!(wire::decode_payload::<Entry>(&data[0].entry),Ok(Entry::Sync{..})) && matches!(wire::decode_payload::<Entry>(&data[1].entry),Ok(Entry::Cmd{..})))).count()
    }
}

#[test]
fn fixed_network_latency_measures_the_replication_round_saved_by_pairing() -> Result<()> {
    const COMMANDS: usize = 12;
    const DELAY: u64 = 25;
    let mut serial = DelayedNetwork::new(DELAY)?;
    for index in 0..COMMANDS {
        serial.submit(index)?;
        serial.until_results(index + 1)?;
    }
    serial.settle()?;
    let mut backlog = DelayedNetwork::new(DELAY)?;
    for index in 0..COMMANDS {
        backlog.submit(index)?;
    }
    backlog.until_results(COMMANDS)?;
    backlog.settle()?;

    for network in [&serial, &backlog] {
        for node in network.cluster.nodes.values() {
            assert_eq!(node.engine.applied_seq, (COMMANDS * 2) as i64);
            assert_eq!(
                node.executed,
                (0..=COMMANDS)
                    .map(|i| if i == 0 { 0 } else { (i * 2 - 1) as i64 })
                    .collect::<Vec<_>>()
            );
            assert!(node.diagnostics.is_empty());
        }
        assert_eq!(network.cluster.nodes["1"].results.len(), COMMANDS);
        for (index, reply) in network.cluster.nodes["1"].results.iter().enumerate() {
            assert!(
                matches!(reply, ClientReply::Ack { client_id, result: Some(result) } if *client_id == client_key(&format!("latency-{index}")) && result.cmd_seq == (index * 2 + 1) as i64 && result.results == vec![Outcome::Fulfilled(Value::Binary(b"value".to_vec()))])
            );
        }
    }
    eprintln!(
        "25ms one-way network; {COMMANDS} commands: serial results={:?}, settled={}ms, data APPENDs={}; backlog results={:?}, settled={}ms, data APPENDs={}, paired APPENDs={}",
        serial.result_times,
        serial.now,
        serial.replication_requests(),
        backlog.result_times,
        backlog.now,
        backlog.replication_requests(),
        backlog.paired_requests()
    );
    assert_eq!(serial.result_times[0], 4 * DELAY);
    assert_eq!(backlog.result_times[0], 4 * DELAY);
    assert!(
        serial
            .result_times
            .windows(2)
            .all(|times| times[1] - times[0] == 6 * DELAY)
    );
    assert!(
        backlog
            .result_times
            .windows(2)
            .all(|times| times[1] - times[0] == 4 * DELAY)
    );
    assert_eq!(serial.replication_requests(), COMMANDS * 4);
    assert_eq!(backlog.replication_requests(), (COMMANDS + 1) * 2);
    assert_eq!(serial.paired_requests(), 0);
    assert_eq!(backlog.paired_requests(), (COMMANDS - 1) * 2);
    assert_eq!(
        serial.replication_requests() - backlog.replication_requests(),
        (COMMANDS - 1) * 2
    );
    // Exactly one network round trip per eligible pair; this assertion is about
    // the virtual message schedule, never elapsed wall-clock time.
    assert_eq!(
        serial.result_times[COMMANDS - 1] - backlog.result_times[COMMANDS - 1],
        (COMMANDS as u64 - 1) * DELAY * 2
    );
    Ok(())
}

// The 2-of-3 quorum can use the nearer follower. Parallel RPCs to the farther
// follower do not add their RTT to the network-only command critical path.
#[test]
fn network_floor_uses_fast_quorum_path_and_excludes_final_sync_from_first_reply() -> Result<()> {
    const COMMANDS: usize = 8;
    const FAST_ONE_WAY: u64 = 25;
    for backlog in [false, true] {
        let mut network = DelayedNetwork::new(FAST_ONE_WAY)?;
        network.link_delays.insert(("1".into(), "3".into()), 100);
        network.link_delays.insert(("3".into(), "1".into()), 100);
        for index in 0..COMMANDS {
            network.submit(index)?;
            if !backlog {
                network.until_results(index + 1)?;
            }
        }
        network.until_results(COMMANDS)?;
        assert_eq!(network.result_times[0], 4 * FAST_ONE_WAY);
        let interval = if backlog { 4 } else { 6 } * FAST_ONE_WAY;
        assert!(
            network
                .result_times
                .windows(2)
                .all(|times| times[1] - times[0] == interval)
        );
        let last_reply = *network.result_times.last().unwrap();
        network.settle()?;
        assert!(
            network.now > last_reply,
            "final SYNC still needs replication after caller completion"
        );
        for node in network.cluster.nodes.values() {
            assert_eq!(node.engine.applied_seq, (COMMANDS * 2) as i64);
        }
    }
    Ok(())
}

fn rpc_id(value: impl AsRef<str>) -> String {
    format!("{:0<32}", value.as_ref())
}
fn client_key(value: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}

#[test]
fn raft_rejects_mismatched_vote_sentinels_future_entry_terms_and_preserves_vote_reply_deadline()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let members = vec!["a".into(), "b".into(), "c".into()];
    let mut node = Node::new(
        &dir.path().join("node"),
        "a",
        &members,
        Options {
            election_timeout: std::time::Duration::from_millis(150),
            ..options()
        },
    )?;
    node.input(Task::Start { page_count: 1 })?;

    // #3: Mismatched empty-log sentinels in vote_request are rejected without advancing term.
    for (term_p, seq_p) in [(10_i64, -1_i64), (-1, 0)] {
        let msg = Value::Map(vec![
            ("type".into(), "vote_request".into()),
            ("term".into(), 10.into()),
            ("termP".into(), term_p.into()),
            ("seqP".into(), seq_p.into()),
        ]);
        let outputs = node.input(Task::Receive {
            from: "b".into(),
            message: msg,
        })?;
        assert_eq!(node.engine.term, 0);
        assert!(outputs.iter().any(|out| matches!(
            &out.message,
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Vote {
                    term: 0,
                    vote_granted: false,
                    term_p: -1,
                    seq_p: -1,
                },
                ..
            })
        )));
    }

    // #6: append data entries with term > message term are rejected with RPC_ILLEGAL.
    let cid = 80u64;
    let bad_append = Value::Map(vec![
        ("type".into(), "append".into()),
        ("cid".into(), cid.into()),
        ("term".into(), 2.into()),
        ("termP".into(), (-1).into()),
        ("seqP".into(), (-1).into()),
        ("commitSeq".into(), (-1).into()),
        (
            "data".into(),
            Value::Array(vec![Value::Map(vec![
                ("term".into(), 3.into()),
                ("entry".into(), Value::Binary(b"future".to_vec())),
            ])]),
        ),
    ]);
    let outputs = node.input(Task::Receive {
        from: "b".into(),
        message: bad_append,
    })?;
    assert_eq!(node.engine.term, 0);
    assert_eq!(node.store.log.seq, -1);
    assert!(outputs.iter().any(|out| matches!(
        &out.message,
        OutputMessage::Cluster(RpcEnvelope {
            rpc: Rpc::Err {
                cid: reply_cid,
                error,
                ..
            },
            ..
        }) if reply_cid == &cid && error.code == Some(Code::RpcIllegal)
    )));

    // #4: Higher-term vote reply preserves the existing election deadline on a follower.
    node.clock = 149;
    let vote_reply = Value::Map(vec![
        ("type".into(), "vote".into()),
        ("term".into(), 6.into()),
        ("voteGranted".into(), false.into()),
        ("termP".into(), (-1).into()),
        ("seqP".into(), (-1).into()),
    ]);
    node.input(Task::Receive {
        from: "c".into(),
        message: vote_reply,
    })?;
    assert_eq!(node.engine.term, 6);
    assert_eq!(node.engine.state, State::Follower);
    // Max election timeout is 150 + 29 = 179; if deadline was preserved it fires by 179.
    // If reset at t=149, it would not fire until >= 299.
    node.clock = 180;
    let outputs = node.input(Task::Tick)?;
    assert_eq!(node.engine.term, 7);
    assert_eq!(node.engine.state, State::Candidate);
    assert!(outputs.iter().any(|out| matches!(
        &out.message,
        OutputMessage::Cluster(RpcEnvelope {
            rpc: Rpc::VoteRequest { term: 7, .. },
            ..
        })
    )));
    Ok(())
}

#[test]
fn check_commit_skips_offline_followers_and_caps_inflight_heartbeats() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let members = vec!["a".into(), "b".into(), "c".into()];
    let mut node = Node::new(
        &dir.path().join("node"),
        "a",
        &members,
        Options {
            election_timeout: std::time::Duration::from_millis(150),
            ..options()
        },
    )?;
    node.input(Task::Start { page_count: 1 })?;
    node.clock = 10_000;
    let election = node.input(Task::Tick)?;
    let (term, term_p, seq_p) = election
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc:
                    Rpc::VoteRequest {
                        term,
                        term_p,
                        seq_p,
                    },
                ..
            }) => Some((*term, *term_p, *seq_p)),
            _ => None,
        })
        .unwrap();
    let elected = node.input(Task::Receive {
        from: "b".into(),
        message: Value::Map(vec![
            ("type".into(), "vote".into()),
            ("term".into(), term.into()),
            ("voteGranted".into(), true.into()),
            ("termP".into(), term_p.into()),
            ("seqP".into(), seq_p.into()),
        ]),
    })?;
    let noop_cid_b = elected
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append {
                    cid, data: Some(_), ..
                },
                ..
            }) if out.to == "b" => Some(*cid),
            _ => None,
        })
        .unwrap();
    let noop_cid_c = elected
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append {
                    cid, data: Some(_), ..
                },
                ..
            }) if out.to == "c" => Some(*cid),
            _ => None,
        })
        .unwrap();
    let count_hb = |outputs: &[Output], to: &str| {
        outputs
            .iter()
            .filter(|out| {
                out.to == to
                    && matches!(
                        &out.message,
                        OutputMessage::Cluster(RpcEnvelope {
                            rpc: Rpc::Append { data: None, .. },
                            ..
                        })
                    )
            })
            .count()
    };
    let count_commit = |outputs: &[Output], to: &str, expected: i64| {
        outputs
            .iter()
            .filter(|out| {
                out.to == to
                    && matches!(
                        &out.message,
                        OutputMessage::Cluster(RpcEnvelope {
                            rpc: Rpc::Commit { seq, .. },
                            ..
                        }) if *seq == expected
                    )
            })
            .count()
    };
    // Commit seq 0 via b: non-cancelled followers receive one-way Commit (0 heartbeats).
    let commit0 = node.input(Task::Receive {
        from: "b".into(),
        message: Value::Map(vec![
            ("type".into(), "ack".into()),
            ("cid".into(), noop_cid_b.into()),
            ("term".into(), term.into()),
            ("seq".into(), 0.into()),
        ]),
    })?;
    assert_eq!(count_commit(&commit0, "b", 0), 1);
    assert_eq!(count_commit(&commit0, "c", 0), 1);
    assert_eq!(count_hb(&commit0, "b"), 0);
    assert_eq!(count_hb(&commit0, "c"), 0);

    // Complete setup Apply.
    let exec0 = commit0
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Apply(ApplyRequest::Execute { execute }) => Some(execute.clone()),
            _ => None,
        })
        .unwrap();
    node.input(Task::Apply(ApplyCompletion {
        cid: exec0.cid,
        tick_count: exec0.tick_count,
        receipt: Receipt {
            seq: 0,
            entry_hash: Some(exec0.entry_hash),
            local_digest: Some([0; 16]),
        },
        outcomes: vec![],
        patchset_hash: [0; 16],
    }))?;

    // Cancel replication for c with REPL_FORGOT, then commit 5 commands via b:
    // live cancelled c is capped at 4 in-flight commit heartbeats while b keeps getting Commit.
    node.input(Task::Receive {
        from: "c".into(),
        message: Value::Map(vec![
            ("type".into(), "ack".into()),
            ("cid".into(), noop_cid_c.into()),
            ("term".into(), term.into()),
            ("seq".into(), 0.into()),
        ]),
    })?;
    let mut c_heartbeats = 0;
    let mut cancelled_c = false;
    for index in 0..5 {
        let submitted = node.input(Task::Submit {
            client_id: (index + 1) as u64,
            items: vec![Bytes::from_static(b"one")],
        })?;
        let cmd_cid = submitted
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Cluster(RpcEnvelope {
                    rpc:
                        Rpc::Append {
                            cid, data: Some(_), ..
                        },
                    ..
                }) if out.to == "b" => Some(*cid),
                _ => None,
            })
            .unwrap();
        if !cancelled_c {
            let cmd_cid_c = submitted
                .iter()
                .find_map(|out| match &out.message {
                    OutputMessage::Cluster(RpcEnvelope {
                        rpc:
                            Rpc::Append {
                                cid, data: Some(_), ..
                            },
                        ..
                    }) if out.to == "c" => Some(*cid),
                    _ => None,
                })
                .unwrap();
            node.input(Task::Receive {
                from: "c".into(),
                message: Value::Map(vec![
                    ("type".into(), "err".into()),
                    ("cid".into(), cmd_cid_c.into()),
                    ("term".into(), term.into()),
                    ("code".into(), Code::ReplForgot.number().into()),
                    ("message".into(), "pruned".into()),
                ]),
            })?;
            cancelled_c = true;
        }
        let cmd_seq = (index * 2 + 1) as i64;
        let commit_cmd = node.input(Task::Receive {
            from: "b".into(),
            message: Value::Map(vec![
                ("type".into(), "ack".into()),
                ("cid".into(), cmd_cid.into()),
                ("term".into(), term.into()),
                ("seq".into(), cmd_seq.into()),
            ]),
        })?;
        assert_eq!(count_commit(&commit_cmd, "b", cmd_seq), 1);
        assert_eq!(count_hb(&commit_cmd, "b"), 0);
        c_heartbeats += count_hb(&commit_cmd, "c");
        let exec = commit_cmd
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Apply(ApplyRequest::Execute { execute }) => Some(execute.clone()),
                _ => None,
            })
            .unwrap();
        let outcomes = vec![Outcome::Fulfilled(Value::Nil)];
        let patchset_hash = monsterft::protocol::empty_patchset_hash();
        let digest =
            monsterft::protocol::digest_cmd(exec.term, cmd_seq, &patchset_hash, &outcomes)?;
        node.input(Task::Apply(ApplyCompletion {
            cid: exec.cid,
            tick_count: exec.tick_count,
            receipt: Receipt {
                seq: cmd_seq,
                entry_hash: Some(exec.entry_hash),
                local_digest: Some(digest),
            },
            outcomes,
            patchset_hash,
        }))?;
        let decided = node.input(Task::Receive {
            from: "b".into(),
            message: Value::Map(vec![
                ("type".into(), "monster_outcome".into()),
                ("cmdSeq".into(), cmd_seq.into()),
                ("digest".into(), Value::Binary(digest.to_vec())),
            ]),
        })?;
        let commit_tx = decided
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Apply(ApplyRequest::Commit { tx }) => Some(tx.clone()),
                _ => None,
            })
            .unwrap();
        node.input(Task::ApplyCommit {
            cid: commit_tx.cid,
            tick_count: commit_tx.tick_count,
        })?;
        let sync_cid = decided
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Cluster(RpcEnvelope {
                    rpc:
                        Rpc::Append {
                            cid, data: Some(_), ..
                        },
                    ..
                }) if out.to == "b" => Some(*cid),
                _ => None,
            })
            .unwrap();
        let sync_seq = cmd_seq + 1;
        let commit_sync = node.input(Task::Receive {
            from: "b".into(),
            message: Value::Map(vec![
                ("type".into(), "ack".into()),
                ("cid".into(), sync_cid.into()),
                ("term".into(), term.into()),
                ("seq".into(), sync_seq.into()),
            ]),
        })?;
        assert_eq!(count_commit(&commit_sync, "b", sync_seq), 1);
        assert_eq!(count_hb(&commit_sync, "b"), 0);
        c_heartbeats += count_hb(&commit_sync, "c");
    }
    assert_eq!(
        c_heartbeats, 4,
        "live cancelled silent c is capped at 4 commit heartbeats across 10 commits"
    );
    // Periodic heartbeat still probes c even at the commit-heartbeat cap.
    node.clock += 45;
    let periodic = node.input(Task::Tick)?;
    assert_eq!(
        count_hb(&periodic, "c"),
        1,
        "periodic heartbeat still probes c"
    );
    Ok(())
}

#[test]
fn short_cid_malformed_rpcs_do_not_reply_overlapping_sync_rejected_and_leader_scrub_fence_steps_down()
-> Result<()> {
    // #3: Entry::validate rejects overlapping agree and disagree lists.
    let nodes = vec!["a".into(), "b".into(), "c".into()];
    let overlap = Entry::Sync {
        cmd_seq: 1,
        quorum: true,
        agree: vec!["a".into(), "b".into()],
        disagree: vec!["a".into()],
        digest: Some([0; 16]),
    };
    let err = overlap.validate(&nodes, 2, 2).unwrap_err();
    assert_eq!(err.code, Some(Code::MonsterCorrupt));

    // #1: Short CID (< 32 chars) on malformed append / fwd_cmd warns locally without replying Rpc::Err.
    let dir = tempfile::tempdir()?;
    let mut node = Node::new(
        &dir.path().join("node"),
        "a",
        &nodes,
        Options {
            election_timeout: std::time::Duration::from_millis(150),
            scrub: Some(monsterft::engine::Scrub {
                pages: 1,
                interval: std::time::Duration::from_secs(60),
            }),
            ..options()
        },
    )?;
    node.input(Task::Start { page_count: 1 })?;
    for kind in ["append", "fwd_cmd"] {
        let diag_before = node.diagnostics.len();
        let outputs = node.input(Task::Receive {
            from: "b".into(),
            message: Value::Map(vec![
                ("type".into(), kind.into()),
                ("cid".into(), "short".into()),
                ("term".into(), 1.into()),
            ]),
        })?;
        assert!(
            !outputs.iter().any(|out| matches!(
                &out.message,
                OutputMessage::Cluster(RpcEnvelope {
                    rpc: Rpc::Err { .. },
                    ..
                })
            )),
            "{kind} with short cid must not emit an invalid Rpc::Err"
        );
        assert!(node.diagnostics.len() > diag_before);
    }

    // #2: Leader hitting scrub REPAIR_OUTSIDE steps down and replies NOT_LEADER to queued fwd_cmd.
    node.clock = 10_000;
    let election = node.input(Task::Tick)?;
    let (term, term_p, seq_p) = election
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc:
                    Rpc::VoteRequest {
                        term,
                        term_p,
                        seq_p,
                    },
                ..
            }) => Some((*term, *term_p, *seq_p)),
            _ => None,
        })
        .unwrap();
    let elected = node.input(Task::Receive {
        from: "b".into(),
        message: Value::Map(vec![
            ("type".into(), "vote".into()),
            ("term".into(), term.into()),
            ("voteGranted".into(), true.into()),
            ("termP".into(), term_p.into()),
            ("seqP".into(), seq_p.into()),
        ]),
    })?;
    let noop_cid = elected
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append {
                    cid, data: Some(_), ..
                },
                ..
            }) if out.to == "b" => Some(*cid),
            _ => None,
        })
        .unwrap();
    let commit0 = node.input(Task::Receive {
        from: "b".into(),
        message: Value::Map(vec![
            ("type".into(), "ack".into()),
            ("cid".into(), noop_cid.into()),
            ("term".into(), term.into()),
            ("seq".into(), 0.into()),
        ]),
    })?;
    let exec0 = commit0
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Apply(ApplyRequest::Execute { execute }) => Some(execute.clone()),
            _ => None,
        })
        .unwrap();
    let setup_done = node.input(Task::Apply(ApplyCompletion {
        cid: exec0.cid,
        tick_count: exec0.tick_count,
        receipt: Receipt {
            seq: 0,
            entry_hash: Some(exec0.entry_hash),
            local_digest: Some([0; 16]),
        },
        outcomes: vec![],
        patchset_hash: [0; 16],
    }))?;
    // Leader immediately scheduled the initial scrub CMD at seq 1.
    let scrub_append_cid = setup_done
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc: Rpc::Append {
                    cid, data: Some(_), ..
                },
                ..
            }) if out.to == "b" => Some(*cid),
            _ => None,
        })
        .unwrap();
    let scrub_committed = node.input(Task::Receive {
        from: "b".into(),
        message: Value::Map(vec![
            ("type".into(), "ack".into()),
            ("cid".into(), scrub_append_cid.into()),
            ("term".into(), term.into()),
            ("seq".into(), 1.into()),
        ]),
    })?;
    let scrub_exec = scrub_committed
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Apply(ApplyRequest::Execute { execute }) => Some(execute.clone()),
            _ => None,
        })
        .unwrap();
    let fwd_cid = 81u64;
    node.input(Task::Receive {
        from: "b".into(),
        message: Value::Map(vec![
            ("type".into(), "fwd_cmd".into()),
            ("cid".into(), fwd_cid.into()),
            ("term".into(), term.into()),
            (
                "items".into(),
                Value::Array(vec![Value::Binary(b"queued".to_vec())]),
            ),
        ]),
    })?;
    let fenced = node.input(Task::ApplyError {
        cid: scrub_exec.cid,
        tick_count: scrub_exec.tick_count,
        error: monsterft::error::Error::new(
            Code::RepairOutside,
            "freelist count does not match its graph",
        ),
    })?;
    assert_eq!(node.engine.state, State::Follower);
    assert!(fenced.iter().any(|out| matches!(
        &out.message,
        OutputMessage::Cluster(RpcEnvelope {
            rpc: Rpc::Err { cid, error, .. },
            ..
        }) if out.to == "b" && cid == &fwd_cid && error.code == Some(Code::NotLeader)
    )));
    assert_eq!(
        node.engine.fatal_error().and_then(|e| e.code),
        Some(Code::RepairOutside)
    );
    Ok(())
}

#[test]
fn scrub_meta_rejects_inconsistent_cycle_bounds() -> Result<()> {
    let base = monsterft::storage::Meta {
        rev: 0,
        applied_seq: 0,
        applied_entry_hash: Some([1; 16]),
        receipt_seq: 0,
        receipt_entry_hash: Some([1; 16]),
        repair_state: 0,
        pending_cmd_seq: None,
        pending_local_digest: None,
        applied_local_digest: Some([0; 16]),
        scrub_next_page: 1,
        scrub_cycle_end: 0,
        scrub_page_count: 4,
    };
    base.validate()?;
    let mut bad_zero = base.clone();
    bad_zero.scrub_next_page = 2;
    assert_eq!(
        bad_zero.validate().unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    let mut bad_past = base;
    bad_past.scrub_cycle_end = 4;
    bad_past.scrub_next_page = 5;
    assert_eq!(
        bad_past.validate().unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    Ok(())
}

#[test]
fn repair_begin_rejects_seq_zero_and_pending_cmd() -> Result<()> {
    let nodes: Vec<String> = ["a", "b", "c"].into_iter().map(String::from).collect();
    let begin_entry = monsterft::wire::encode_payload(&Entry::RepairBegin {
        session: monsterft::repair::types::RepairSession {
            target: "c".into(),
            attempt: rpc_id("bad-boundary"),
            leader: "a".into(),
            term: 1,
            seq: None,
            hash: None,
        },
        repair_pages: 2,
    })?;
    // seq 0 repair_begin
    {
        let dir = tempfile::tempdir()?;
        let mut node = Node::new(&dir.path().join("node"), "b", &nodes, options())?;
        node.input(Task::Start { page_count: 4 })?;
        let err = node
            .input(Task::Receive {
                from: "a".into(),
                message: Value::Map(vec![
                    ("type".into(), "append".into()),
                    ("cid".into(), 1u64.into()),
                    ("term".into(), 1.into()),
                    ("seqP".into(), (-1).into()),
                    ("termP".into(), (-1).into()),
                    ("commitSeq".into(), 0.into()),
                    (
                        "data".into(),
                        Value::Array(vec![Value::Map(vec![
                            ("term".into(), 1.into()),
                            ("entry".into(), Value::Binary(begin_entry.clone())),
                        ])]),
                    ),
                ]),
            })
            .unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterCorrupt));
    }
    // repair_begin while CMD is pending
    {
        let dir = tempfile::tempdir()?;
        let mut node = Node::new(&dir.path().join("node"), "b", &nodes, options())?;
        node.input(Task::Start { page_count: 4 })?;
        let setup = node.input(Task::Receive {
            from: "a".into(),
            message: Value::Map(vec![
                ("type".into(), "append".into()),
                ("cid".into(), 2u64.into()),
                ("term".into(), 1.into()),
                ("seqP".into(), (-1).into()),
                ("termP".into(), (-1).into()),
                ("commitSeq".into(), 0.into()),
                (
                    "data".into(),
                    Value::Array(vec![Value::Map(vec![
                        ("term".into(), 1.into()),
                        ("entry".into(), Value::Binary(vec![])),
                    ])]),
                ),
            ]),
        })?;
        let exec0 = setup
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Apply(ApplyRequest::Execute { execute }) => Some(execute.clone()),
                _ => None,
            })
            .unwrap();
        node.input(Task::Apply(ApplyCompletion {
            cid: exec0.cid,
            tick_count: exec0.tick_count,
            receipt: Receipt {
                seq: 0,
                entry_hash: Some(exec0.entry_hash),
                local_digest: Some([0; 16]),
            },
            outcomes: vec![],
            patchset_hash: [0; 16],
        }))?;
        let cmd_entry = monsterft::wire::encode_payload(&Entry::Cmd {
            items: vec![Bytes::from_static(b"item")],
            match_index: vec![0, 0, 0],
            scrub: None,
            repair_complete: None,
        })?;
        let cmd_out = node.input(Task::Receive {
            from: "a".into(),
            message: Value::Map(vec![
                ("type".into(), "append".into()),
                ("cid".into(), 3u64.into()),
                ("term".into(), 1.into()),
                ("seqP".into(), 0.into()),
                ("termP".into(), 1.into()),
                ("commitSeq".into(), 1.into()),
                (
                    "data".into(),
                    Value::Array(vec![Value::Map(vec![
                        ("term".into(), 1.into()),
                        ("entry".into(), Value::Binary(cmd_entry)),
                    ])]),
                ),
            ]),
        })?;
        let exec1 = cmd_out
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Apply(ApplyRequest::Execute { execute }) => Some(execute.clone()),
                _ => None,
            })
            .unwrap();
        let outcomes = vec![Outcome::Fulfilled(Value::String("ok".into()))];
        let patchset_hash = monsterft::protocol::empty_patchset_hash();
        let digest = monsterft::protocol::digest_cmd(exec1.term, 1, &patchset_hash, &outcomes)?;
        node.input(Task::Apply(ApplyCompletion {
            cid: exec1.cid,
            tick_count: exec1.tick_count,
            receipt: Receipt {
                seq: 1,
                entry_hash: Some(exec1.entry_hash),
                local_digest: Some(digest),
            },
            outcomes,
            patchset_hash,
        }))?;
        let err = node
            .input(Task::Receive {
                from: "a".into(),
                message: Value::Map(vec![
                    ("type".into(), "append".into()),
                    ("cid".into(), 4u64.into()),
                    ("term".into(), 1.into()),
                    ("seqP".into(), 1.into()),
                    ("termP".into(), 1.into()),
                    ("commitSeq".into(), 2.into()),
                    (
                        "data".into(),
                        Value::Array(vec![Value::Map(vec![
                            ("term".into(), 1.into()),
                            ("entry".into(), Value::Binary(begin_entry)),
                        ])]),
                    ),
                ]),
            })
            .unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterCorrupt));
    }
    Ok(())
}

#[test]
fn repair_input_validates_result_payloads() -> Result<()> {
    use monsterft::repair::types::{RepairInput, RepairResult, RepairSession};
    let session = RepairSession {
        target: "c".into(),
        attempt: rpc_id("attempt"),
        leader: "a".into(),
        term: 1,
        seq: Some(2),
        hash: Some([9; 16]),
    };
    let make = |result| RepairResult {
        cid: 10,
        session: session.clone(),
        result: Some(result),
        error: None,
    };
    let make_ack_frame = |extra: Vec<(Value, Value)>| {
        let mut fields = vec![
            ("type".into(), "ack".into()),
            ("cid".into(), 1.into()),
            (
                "session".into(),
                monsterft::wire::decode_payload(
                    &monsterft::wire::encode_payload(&session).unwrap(),
                )
                .unwrap(),
            ),
        ];
        fields.extend(extra);
        monsterft::wire::encode_frame(&Value::Map(fields)).unwrap()
    };
    let make_inv_frame = |result: Value| {
        monsterft::wire::encode_frame(&monsterft::repair::types::RepairInventoryNotice {
            kind: "repair_db2_inventory_result".into(),
            reply: make(result),
        })
        .unwrap()
    };
    // Non-map read result / missing pages must fail with RpcIllegal instead of panicking later.
    let bad_read = RepairInput::RepairDb2ReadResult {
        frame: make_ack_frame(vec![("pages".into(), Value::Integer(1.into()))]),
    };
    assert_eq!(
        bad_read.validate().unwrap_err().code,
        Some(Code::RpcIllegal)
    );
    // Read result with illegal page number / kind.
    let bad_page = RepairInput::RepairDb2ReadResult {
        frame: make_ack_frame(vec![(
            "pages".into(),
            Value::Array(vec![Value::Map(vec![
                ("pgno".into(), 0.into()),
                ("type".into(), 0.into()),
                ("canonical".into(), Value::Binary(vec![0; 4])),
            ])]),
        )]),
    };
    assert_eq!(
        bad_page.validate().unwrap_err().code,
        Some(Code::RpcIllegal)
    );
    // Pin result with zero pageCount or negative receipt seq.
    let bad_pin = RepairInput::RepairDb2PinResult {
        frame: make_ack_frame(vec![
            ("pageSize".into(), 4096.into()),
            ("pageCount".into(), 0.into()),
            ("autoVacuum".into(), 0.into()),
            (
                "receipt".into(),
                Value::Map(vec![
                    ("seq".into(), 0.into()),
                    ("entry_hash".into(), Value::Binary(vec![1; 16])),
                    ("local_digest".into(), Value::Binary(vec![2; 16])),
                ]),
            ),
        ]),
    };
    assert_eq!(bad_pin.validate().unwrap_err().code, Some(Code::RpcIllegal));
    // Inventory result with zero pageCount.
    let bad_inv = RepairInput::RepairDb2InventoryResult {
        frame: make_inv_frame(Value::Map(vec![
            ("pageCount".into(), 0.into()),
            ("hashes".into(), Value::Binary(vec![])),
        ])),
    };
    assert_eq!(bad_inv.validate().unwrap_err().code, Some(Code::RpcIllegal));
    // Tampered frame checksum must fail with FrameCorrupt.
    let mut tampered = make_ack_frame(vec![]).to_vec();
    *tampered.last_mut().unwrap() ^= 0xff;
    let bad_checksum = RepairInput::RepairDb2ReleaseResult {
        frame: tampered.into(),
    };
    assert_eq!(
        bad_checksum.validate().unwrap_err().code,
        Some(Code::FrameCorrupt)
    );
    Ok(())
}

#[test]
fn repair_fetch_malformed_ack_fails_over_to_next_provider() -> Result<()> {
    use monsterft::repair::{
        RepairTask,
        pages::ImageInfo,
        types::{
            DecodedRepairInput, PinInfo, RepairMessage, RepairOptions, RepairReport, RepairResult,
            RepairSession,
        },
    };
    let nodes: Vec<String> = ["a", "b", "c", "d", "e"]
        .into_iter()
        .map(String::from)
        .collect();
    let dir = tempfile::tempdir()?;
    let mut node = Node::new(
        &dir.path().join("node"),
        "a",
        &nodes,
        Options {
            repair: Some(RepairOptions {
                pages: 2,
                timeout: std::time::Duration::from_secs(1),
            }),
            ..options()
        },
    )?;
    node.input(Task::Start { page_count: 2 })?;
    node.clock = 10_000;
    let election = node.input(Task::Tick)?;
    let (term, term_p, seq_p) = election
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Cluster(RpcEnvelope {
                rpc:
                    Rpc::VoteRequest {
                        term,
                        term_p,
                        seq_p,
                    },
                ..
            }) => Some((*term, *term_p, *seq_p)),
            _ => None,
        })
        .unwrap();
    let mut elected = Vec::new();
    for peer in ["b", "c"] {
        elected = node.input(Task::Receive {
            from: peer.into(),
            message: Value::Map(vec![
                ("type".into(), "vote".into()),
                ("term".into(), term.into()),
                ("voteGranted".into(), true.into()),
                ("termP".into(), term_p.into()),
                ("seqP".into(), seq_p.into()),
            ]),
        })?;
    }
    let mut commit0 = Vec::new();
    for peer in ["b", "c"] {
        let cid = elected
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Cluster(RpcEnvelope {
                    rpc:
                        Rpc::Append {
                            cid, data: Some(_), ..
                        },
                    ..
                }) if out.to == peer => Some(*cid),
                _ => None,
            })
            .unwrap();
        commit0 = node.input(Task::Receive {
            from: peer.into(),
            message: Value::Map(vec![
                ("type".into(), "ack".into()),
                ("cid".into(), cid.into()),
                ("term".into(), term.into()),
                ("seq".into(), 0.into()),
            ]),
        })?;
    }
    let exec0 = commit0
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Apply(ApplyRequest::Execute { execute }) => Some(execute.clone()),
            _ => None,
        })
        .unwrap();
    let receipt = Receipt {
        seq: 0,
        entry_hash: Some(exec0.entry_hash),
        local_digest: Some([0; 16]),
    };
    node.input(Task::Apply(ApplyCompletion {
        cid: exec0.cid,
        tick_count: exec0.tick_count,
        receipt: receipt.clone(),
        outcomes: vec![],
        patchset_hash: [0; 16],
    }))?;
    let encode_msg = |msg: &RepairMessage| {
        monsterft::wire::decode_payload::<Value>(&monsterft::wire::encode_payload(msg).unwrap())
            .unwrap()
    };
    let req_out = node.input(Task::Receive {
        from: "e".into(),
        message: encode_msg(&RepairMessage::RepairRequest {
            cid: 100,
            term,
            attempt: rpc_id("fetch-failover"),
            repair_pages: 2,
        }),
    })?;
    let mut committed = Vec::new();
    for peer in ["b", "c"] {
        let cid = req_out
            .iter()
            .find_map(|out| match &out.message {
                OutputMessage::Cluster(RpcEnvelope {
                    rpc:
                        Rpc::Append {
                            cid, data: Some(_), ..
                        },
                    ..
                }) if out.to == peer => Some(*cid),
                _ => None,
            })
            .unwrap();
        committed = node.input(Task::Receive {
            from: peer.into(),
            message: Value::Map(vec![
                ("type".into(), "ack".into()),
                ("cid".into(), cid.into()),
                ("term".into(), term.into()),
                ("seq".into(), 1.into()),
            ]),
        })?;
    }
    let (pin_cid, session) = committed
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Repair(val)
                if out.to == "apply"
                    && monsterft::rpc::field(val, "type").and_then(Value::as_str)
                        == Some("repair_db2_pin") =>
            {
                let cid = monsterft::rpc::field(val, "cid")
                    .and_then(Value::as_u64)
                    .unwrap();
                let session: RepairSession =
                    rmpv::ext::from_value(monsterft::rpc::field(val, "session").unwrap().clone())
                        .unwrap();
                Some((cid, session))
            }
            _ => None,
        })
        .unwrap();
    // Pin DB1 snapshot on the test node's repair1 reader.
    let gen_bytes = [1u8; 16];
    node.repair1.pin(session.clone(), &gen_bytes)?;
    let info = ImageInfo {
        page_size: 4096,
        page_count: 2,
        auto_vacuum: 0,
    };
    let pinned = node.input(Task::Repair(RepairTask::Input(
        DecodedRepairInput::RepairDb2PinResult {
            reply: RepairResult {
                cid: pin_cid,
                session: session.clone(),
                result: Some(
                    monsterft::wire::decode_payload(
                        &monsterft::wire::encode_payload(&PinInfo {
                            info,
                            receipt: receipt.clone(),
                        })
                        .unwrap(),
                    )
                    .unwrap(),
                ),
                error: None,
            },
        },
    )))?;
    let inv_cid = pinned
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Repair(val)
                if out.to == "apply"
                    && monsterft::rpc::field(val, "type").and_then(Value::as_str)
                        == Some("repair_db2_inventory") =>
            {
                monsterft::rpc::field(val, "cid").and_then(Value::as_u64)
            }
            _ => None,
        })
        .unwrap();
    node.input(Task::Repair(RepairTask::Input(
        DecodedRepairInput::RepairDb2InventoryResult {
            reply: RepairResult {
                cid: inv_cid,
                session: session.clone(),
                result: Some(Value::Map(vec![
                    ("pageCount".into(), 2.into()),
                    ("hashes".into(), Value::Binary(vec![9; 16])),
                ])),
                error: None,
            },
        },
    )))?;
    for (idx, peer) in ["b", "c", "d"].into_iter().enumerate() {
        node.input(Task::Receive {
            from: peer.into(),
            message: encode_msg(&RepairMessage::RepairPinned {
                cid: 200 + idx as u64,
                session: session.clone(),
                receipt: receipt.clone(),
                page_count: 2,
            }),
        })?;
        node.input(Task::Receive {
            from: peer.into(),
            message: encode_msg(&RepairMessage::RepairReport {
                cid: 300 + idx as u64,
                session: session.clone(),
                report: Some(RepairReport {
                    info,
                    receipt: receipt.clone(),
                    hashes: vec![[1; 16]],
                }),
                error: None,
            }),
        })?;
    }
    let read_out = node.input(Task::Receive {
        from: "e".into(),
        message: encode_msg(&RepairMessage::RepairReadDb2 {
            cid: 400,
            session: session.clone(),
            group: 0,
        }),
    })?;
    let fetch_b_cid = read_out
        .iter()
        .find_map(|out| match &out.message {
            OutputMessage::Repair(val)
                if out.to == "b"
                    && monsterft::rpc::field(val, "type").and_then(Value::as_str)
                        == Some("repair_fetch") =>
            {
                monsterft::rpc::field(val, "cid").and_then(Value::as_u64)
            }
            _ => None,
        })
        .unwrap();
    // Provider b replies with an ACK missing `pages`; leader should warn and fail over to c.
    let failover = node.input(Task::Receive {
        from: "b".into(),
        message: Value::Map(vec![
            ("type".into(), "ack".into()),
            ("cid".into(), fetch_b_cid.into()),
            ("term".into(), term.into()),
        ]),
    })?;
    assert!(failover.iter().any(|out| matches!(
        &out.message,
        OutputMessage::Repair(val)
            if out.to == "c"
                && monsterft::rpc::field(val, "type").and_then(Value::as_str) == Some("repair_fetch")
    )));
    assert!(!failover.iter().any(|out| out.to == "e"));
    // DB1 reads with out-of-range toSeq are rejected with RpcIllegal.
    let db1_bad = node.input(Task::Receive {
        from: "e".into(),
        message: encode_msg(&RepairMessage::RepairReadDb1 {
            cid: 500,
            session: session.clone(),
            to_seq: session.seq.unwrap() + 5,
            max_entries: 10,
            max_bytes: 1024,
        }),
    })?;
    assert!(db1_bad.iter().any(|out| matches!(
        &out.message,
        OutputMessage::Cluster(env)
            if out.to == "e"
                && matches!(&env.rpc, Rpc::Err { error, .. } if error.code == Some(Code::RpcIllegal))
    )));
    Ok(())
}

#[test]
fn one_way_commit_advances_followers_without_ack_and_rejects_bad_cluster_cids() -> Result<()> {
    let nodes = vec!["a".into(), "b".into(), "c".into()];
    let dir = tempfile::tempdir()?;
    let mut b = Node::new(&dir.path().join("b"), "b", &nodes, options())?;
    b.input(Task::Start { page_count: 4 })?;

    // Reject cid == 0 and string cid on cluster RPCs without replying or mutating term.
    for bad_cid in [
        Value::from(0u64),
        Value::String(rpc_id("string-cid").into()),
    ] {
        let out = b.input(Task::Receive {
            from: "a".into(),
            message: Value::Map(vec![
                ("type".into(), "append".into()),
                ("cid".into(), bad_cid.clone()),
                ("term".into(), 5.into()),
                ("seqP".into(), (-1).into()),
                ("termP".into(), (-1).into()),
                ("commitSeq".into(), (-1).into()),
                ("replCancelled".into(), false.into()),
            ]),
        })?;
        assert!(out.is_empty(), "invalid cid must not reply");
        assert_eq!(b.engine.term, 0);
        let err = Rpc::parse(Value::Map(vec![
            ("type".into(), "fwd_cmd".into()),
            ("cid".into(), bad_cid),
            ("term".into(), 1.into()),
            ("items".into(), Value::Array(vec![Value::Binary(vec![1])])),
        ]))
        .unwrap_err();
        assert_eq!(err.code, Some(Code::RpcIllegal));
    }

    // Invalid Commit (negative seq) is rejected by Rpc::parse.
    let err = Rpc::parse(Value::Map(vec![
        ("type".into(), "commit".into()),
        ("term".into(), 1.into()),
        ("seq".into(), (-1).into()),
    ]))
    .unwrap_err();
    assert_eq!(err.code, Some(Code::RpcIllegal));

    // Append uncommitted entry seq 0 from leader a in term 1.
    let stored = b.input(Task::Receive {
        from: "a".into(),
        message: Value::Map(vec![
            ("type".into(), "append".into()),
            ("cid".into(), 1u64.into()),
            ("term".into(), 1.into()),
            ("seqP".into(), (-1).into()),
            ("termP".into(), (-1).into()),
            ("commitSeq".into(), (-1).into()),
            (
                "data".into(),
                Value::Array(vec![Value::Map(vec![
                    ("term".into(), 1.into()),
                    ("entry".into(), Value::Binary(vec![])),
                ])]),
            ),
        ]),
    })?;
    assert!(stored.iter().any(|out| matches!(
        &out.message,
        OutputMessage::Cluster(RpcEnvelope {
            rpc: Rpc::Ack { cid: 1, seq: Some(0), .. },
            ..
        }) if out.to == "a"
    )));
    assert_eq!(b.engine.commit_seq, -1);

    // Wrong leader, wrong term, or future seq Commit is ignored silently.
    for (from, term, seq) in [("c", 1, 0), ("a", 2, 0), ("a", 1, 1)] {
        let ignored = b.input(Task::Receive {
            from: from.into(),
            message: Value::Map(vec![
                ("type".into(), "commit".into()),
                ("term".into(), term.into()),
                ("seq".into(), seq.into()),
            ]),
        })?;
        assert!(ignored.is_empty());
        assert_eq!(b.engine.commit_seq, -1);
    }

    // Valid one-way Commit advances commit_seq and schedules Apply without sending any Ack.
    let committed = b.input(Task::Receive {
        from: "a".into(),
        message: Value::Map(vec![
            ("type".into(), "commit".into()),
            ("term".into(), 1.into()),
            ("seq".into(), 0.into()),
        ]),
    })?;
    assert_eq!(b.engine.commit_seq, 0);
    assert!(committed.iter().all(|out| out.to != "a"));
    assert!(committed.iter().any(|out| matches!(
        &out.message,
        OutputMessage::Apply(ApplyRequest::Execute { execute }) if execute.seq == 0
    )));
    Ok(())
}
