mod telemetry;

use futures_util::{StreamExt, stream::FuturesUnordered};
use monsterft::{
    Value,
    apply::{Apply, apply_sync},
    error::{Code, Error, Result},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{COMPONENTS, Received, SendFrame},
    net::{
        ipc::{IpcEndpoint, IpcNamespace, IpcOptions, cleanup_namespace},
        lifeline::{LifetimePipe, ParentLifetime},
        tcpcluster::{TcpCluster, TcpOptions, TcpPeer},
    },
    proc::{Options as ProcOptions, Proc},
    storage::{self, ProcRole},
    supervisor::{ChildSpec, Setup, Supervisor, SupervisorOptions},
};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::fd::RawFd,
    path::{Path, PathBuf},
    rc::Rc,
    time::{Duration, Instant},
};
use telemetry::{LatencySummary, Telemetry};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{mpsc, oneshot},
    task::LocalSet,
};

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
#[unsafe(export_name = "malloc_conf")]
pub static MALLOC_CONF: &[u8] =
    b"narenas:1,background_thread:false,dirty_decay_ms:30000,muzzy_decay_ms:30000,tcache_max:262144\0";

const NODES: [&str; 3] = ["1", "2", "3"];

fn error(message: impl Into<String>) -> Error {
    Error::new(Code::MonsterIllegal, message)
}
fn io_error(e: std::io::Error) -> Error {
    Error::new(Code::SendError, e.to_string())
}
fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(value).map_err(|e| error(e.to_string()))?;
    let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
    fs::write(&tmp, bytes)?;
    fs::rename(tmp, path)?;
    Ok(())
}
fn endpoints(role: &str) -> (String, String) {
    (format!("gate-{role}"), format!("{role}-gate"))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Config {
    data_dir: PathBuf,
    run_dir: PathBuf,
    base_port: u16,
    hosts: [String; 3],
    #[serde(default)]
    first_ever: bool,
    /// Optional workload mode on leader: "none" | "localized" | "uniform"
    #[serde(default = "default_workload")]
    workload: String,
    #[serde(default = "default_target_batches_per_sec")]
    target_batches_per_sec: u64,
    #[serde(default = "default_batch_size")]
    batch_size: usize,
    #[serde(default = "default_window")]
    window: usize,
    #[serde(default = "default_num_rows")]
    num_rows: u64,
    #[serde(default)]
    repair_timeout_ms: Option<u64>,
    #[serde(default)]
    append_timeout_ms: Option<u64>,
    #[serde(default = "default_ipc_poll_us")]
    ipc_poll_us: u64,
    /// If true, node is expected to complete a repair and reopen before writing repaired.json.
    #[serde(default)]
    expect_repair: bool,
}
fn default_workload() -> String {
    "none".into()
}
fn default_target_batches_per_sec() -> u64 {
    100
}
fn default_batch_size() -> usize {
    100
}
fn default_window() -> usize {
    4
}
fn default_num_rows() -> u64 {
    1
}
fn default_ipc_poll_us() -> u64 {
    60
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    LocalSet::new().run_until(dispatch()).await
}

async fn dispatch() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("seed") if args.len() == 3 => {
            let db2 = Path::new(&args[1]);
            let size_mib: u64 = args[2].parse().map_err(|_| error("invalid size_mib"))?;
            seed_db2(db2, size_mib)
        }
        Some("corrupt") if args.len() == 3 => {
            let base = Path::new(&args[1]);
            let group: u32 = args[2].parse().map_err(|_| error("invalid group"))?;
            corrupt_one_group(base, group)
        }
        Some("wipe") if args.len() == 2 => wipe_node(Path::new(&args[1])),
        Some("inspect") if args.len() == 2 => inspect_node(Path::new(&args[1])),
        Some("node") if args.len() == 3 && NODES.contains(&args[1].as_str()) => {
            let config: Config =
                serde_json::from_slice(&fs::read(&args[2])?).map_err(|e| error(e.to_string()))?;
            run_node(args[1].clone(), config).await
        }
        Some(role @ ("procA" | "procB" | "apply")) => run_child(role, &args[1..]).await,
        _ => Err(error(
            "usage: monsterft-repair-bench <seed|corrupt|wipe|inspect|node|procA|procB|apply> ...",
        )),
    }
}

fn fill_blob(id: u64, buf: &mut [u8]) {
    let mut x = id
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(0xBF58_476D_1CE4_E5B9);
    for chunk in buf.chunks_exact_mut(8) {
        x ^= x >> 30;
        x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^= x >> 31;
        chunk.copy_from_slice(&x.to_le_bytes());
    }
}

fn seed_db2(db2_path: &Path, size_mib: u64) -> Result<()> {
    let started = Instant::now();
    let conn = Connection::open(db2_path)?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = OFF;
         PRAGMA cache_size = -131072;
         PRAGMA temp_store = MEMORY;",
    )?;
    let page_size = conn.query_row("PRAGMA page_size", [], |r| r.get::<_, i64>(0))? as u64;
    let target_pages = (size_mib * 1024 * 1024).div_ceil(page_size);
    let mut next_id: u64 = conn.query_row("SELECT COALESCE(MAX(id), 0) FROM kv", [], |r| {
        r.get::<_, i64>(0)
    })? as u64
        + 1;
    // 3,900-byte BLOB fits cleanly in one 4,096-byte leaf page with zero overflow pages.
    let mut blob = vec![0u8; 3_900];
    loop {
        let current_pages = conn.query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0))? as u64;
        if current_pages >= target_pages {
            break;
        }
        let remaining = target_pages - current_pages;
        let batch = remaining.min(25_000);
        conn.execute_batch("BEGIN IMMEDIATE")?;
        {
            let mut stmt =
                conn.prepare_cached("INSERT INTO kv (id, tag, val) VALUES (?1, 0, ?2)")?;
            for _ in 0..batch {
                fill_blob(next_id, &mut blob);
                stmt.execute(rusqlite::params![next_id as i64, blob.as_slice()])?;
                next_id += 1;
            }
        }
        conn.execute_batch("COMMIT")?;
    }
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA synchronous = FULL;")?;
    let final_pages = conn.query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0))? as u64;
    let rows: i64 = conn.query_row("SELECT COUNT(*) FROM kv", [], |r| r.get(0))?;
    let meta = fs::metadata(db2_path)?;
    let report = serde_json::json!({
        "db2": db2_path,
        "rows": rows,
        "page_size": page_size,
        "page_count": final_pages,
        "groups_1024": final_pages.div_ceil(1024),
        "bytes": meta.len(),
        "elapsed_secs": started.elapsed().as_secs_f64(),
    });
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
    Ok(())
}

fn corrupt_one_group(base: &Path, group: u32) -> Result<()> {
    let paths = storage::database_paths(base)?;
    let conn = Connection::open(&paths.apply)?;
    let page_size = conn.query_row("PRAGMA page_size", [], |r| r.get::<_, i64>(0))? as u64;
    let page_count = conn.query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0))? as u64;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    drop(conn);

    let start_pg = (u64::from(group) * 1024 + 1).max(2);
    let end_pg = (u64::from(group + 1) * 1024).min(page_count);
    if start_pg > page_count {
        return Err(error(format!(
            "group {group} exceeds page_count {page_count}"
        )));
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&paths.apply)?;
    let mut page = vec![0u8; page_size as usize];
    let mut flipped_pg = None;
    for pg in start_pg..=end_pg {
        let offset = (pg - 1) * page_size;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut page)?;
        // SQLite leaf table B-tree page (type 0x0d): bytes around 2048 are safely inside the 3,900 B BLOB.
        if page[0] == 0x0d {
            page[2048] ^= 0x01;
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(&page)?;
            file.sync_all()?;
            flipped_pg = Some(pg);
            break;
        }
    }
    let flipped_pg =
        flipped_pg.ok_or_else(|| error(format!("no leaf page found in group {group}")))?;

    // Fence DB1a/b with REPAIR_OUTSIDE (10019) so Gate enters online repair immediately on boot.
    for db1 in [&paths.proc_a, &paths.proc_b] {
        let c = Connection::open(db1)?;
        c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; BEGIN IMMEDIATE;")?;
        monsterft::storage::update_meta(&c, |row| {
            row.repair_state = Code::RepairOutside.number();
            Ok(())
        })?;
        c.execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE);")?;
    }
    println!(
        "{}",
        serde_json::json!({
            "corrupted_group": group,
            "flipped_pgno": flipped_pg,
            "page_count": page_count,
        })
    );
    Ok(())
}

fn wipe_node(base: &Path) -> Result<()> {
    let paths = storage::database_paths(base)?;
    for path in [&paths.proc_a, &paths.proc_b, &paths.apply] {
        for suffix in ["", "-wal", "-shm", "-journal", ".corrupt"] {
            let mut p = path.as_os_str().to_os_string();
            p.push(suffix);
            let _ = fs::remove_file(p);
        }
    }
    let mut marker = base.as_os_str().to_os_string();
    marker.push(".repair");
    let _ = fs::remove_file(marker);
    println!("{}", serde_json::json!({ "wiped": base }));
    Ok(())
}

fn inspect_node(base: &Path) -> Result<()> {
    let paths = storage::database_paths(base)?;
    let conn = Connection::open(&paths.apply)?;
    let page_count = conn.query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0))? as u64;
    let rows: i64 = conn.query_row("SELECT COUNT(*) FROM kv", [], |r| r.get(0))?;
    let tag_sum: i64 = conn.query_row("SELECT COALESCE(SUM(tag), 0) FROM kv", [], |r| r.get(0))?;
    let counter: i64 = conn.query_row("SELECT n FROM counter WHERE id = 1", [], |r| r.get(0))?;
    let receipt = storage::read_apply(&conn)?;
    let db2_bytes = fs::metadata(&paths.apply)?.len();
    let db1_bytes = fs::metadata(&paths.proc_a)?.len();
    let wal_bytes = fs::metadata(format!("{}-wal", paths.apply.display()))
        .map(|m| m.len())
        .unwrap_or(0);
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "page_count": page_count,
            "rows": rows,
            "tag_sum": tag_sum,
            "counter": counter,
            "receipt_seq": receipt.seq,
            "db2_bytes": db2_bytes,
            "db1_bytes": db1_bytes,
            "wal_bytes": wal_bytes,
        }))
        .unwrap()
    );
    Ok(())
}

fn peers(config: &Config) -> Result<BTreeMap<String, TcpPeer>> {
    NODES
        .iter()
        .enumerate()
        .map(|(i, id)| {
            Ok((
                (*id).to_owned(),
                TcpPeer {
                    host: config.hosts[i].clone(),
                    port: config.base_port + i as u16,
                },
            ))
        })
        .collect()
}

async fn setup_attempt(
    id: String,
    config: Config,
    telemetry: Telemetry,
    last_sync: Rc<Cell<i64>>,
) -> Result<Setup> {
    let attempt_num = telemetry.record_attempt();
    let directory = tempfile::Builder::new()
        .prefix("mft-rep-")
        .tempdir_in("/tmp")?;
    let mut entropy = [0u8; 8];
    getrandom::fill(&mut entropy).map_err(|e| error(e.to_string()))?;
    let namespace = IpcNamespace {
        directory: directory.path().to_owned(),
        prefix: format!(
            "mftr{}_",
            entropy
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        ),
    };
    let mut tcp = TcpCluster::open(&id, peers(&config)?, TcpOptions::default()).await?;
    let tcp_sender = tcp.sender();
    let warn_tel = telemetry.clone();
    tcp.on_error(move |e| warn_tel.record_warn(format!("tcp: {e}")));

    let database_path = config.data_dir.join(&id);
    let fence_file = config.run_dir.join(format!("fence-{id}"));
    let construction = (|| -> Result<_> {
        let mut endpoints_vec = Vec::new();
        let mut senders = BTreeMap::new();
        let mut child_fds = BTreeMap::new();
        for role in COMPONENTS {
            let (out_name, in_name) = endpoints(role);
            let (ep, fds) = IpcEndpoint::parent(
                &out_name,
                &in_name,
                IpcOptions {
                    namespace: Some(namespace.clone()),
                    ..IpcOptions::default()
                },
            )?;
            child_fds.insert(role, fds);
            senders.insert(role.to_owned(), ep.sender());
            endpoints_vec.push((role, ep));
        }
        let lifetime = LifetimePipe::new()?;
        let exe = std::env::current_exe()?;
        let mut children = Vec::new();
        for role in COMPONENTS {
            let args = vec![
                OsString::from(&id),
                database_path.as_os_str().to_owned(),
                namespace.directory.as_os_str().to_owned(),
                OsString::from(&namespace.prefix),
                OsString::from("3"),
                OsString::from(
                    config
                        .repair_timeout_ms
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "default".into()),
                ),
                OsString::from(
                    config
                        .append_timeout_ms
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "default".into()),
                ),
                fence_file.as_os_str().to_owned(),
            ];
            let mut spec = ChildSpec::new(&exe)
                .args(args)
                .fd_mapping(lifetime.child_reader()?, 3);
            for (idx, fd) in child_fds.remove(role).unwrap().into_iter().enumerate() {
                spec = spec.fd_mapping(fd, 4 + idx as i32);
            }
            children.push(spec);
        }
        let children: [ChildSpec; 3] = children
            .try_into()
            .map_err(|_| error("expected three child roles"))?;
        let remote = tcp_sender.clone();
        let send_tel = telemetry.clone();
        let send: SendFrame = Box::new(move |to, frame| {
            send_tel.on_send(&frame);
            let delivered = remote.send(to, frame).map_err(io_error)?;
            if !delivered {
                send_tel.record_dropped();
            }
            Ok(())
        });
        let local = senders.clone();
        let local_send: SendFrame = Box::new(move |to, frame| {
            local
                .get(to)
                .ok_or_else(|| Error::new(Code::SendError, "unknown local destination"))?
                .send(frame)
                .map_err(io_error)
        });
        let br_tel = telemetry.clone();
        let (gate, driver) = Gate::new(
            &id,
            NODES.iter().map(|n| (*n).to_owned()).collect(),
            send,
            local_send,
            GateOptions {
                first_ever: Some(config.first_ever && attempt_num == 1),
                // Generous bench ceiling so slow crash-WAL boots complete and report actual latency vs defaults.
                startup_timeout: Some(Duration::from_secs(600)),
                before_repair: Some(Rc::new(move |_ctx| {
                    br_tel.record_before_repair();
                    Box::pin(async { Ok(true) })
                })),
                ..Default::default()
            },
        )?;
        let err_tel = telemetry.clone();
        gate.on_error(move |e| err_tel.record_error(format!("gate: {e}")));
        let warn_gate_tel = telemetry.clone();
        gate.on_warn(move |e| warn_gate_tel.record_warn(format!("gate warn: {e}")));
        let sync_cell = last_sync.clone();
        gate.on(EventKind::Sync, move |ev| {
            if let GateEvent::Sync {
                cmd_seq, quorum, ..
            } = ev
                && *quorum
            {
                sync_cell.set(*cmd_seq);
            }
        })?;
        Ok((endpoints_vec, senders, lifetime, children, gate, driver))
    })();

    let (endpoints_vec, senders, lifetime, children, gate, driver) = match construction {
        Ok(res) => res,
        Err(e) => {
            let _ = tcp.close().await;
            let _ = cleanup_namespace(&namespace);
            let _ = directory.close();
            return Err(e);
        }
    };

    let stopping = Rc::new(Cell::new(false));
    let (failed, mut failure) = mpsc::unbounded_channel::<Error>();
    let mut readiness = Vec::new();
    let mut pumps = Vec::new();
    for (role, mut ep) in endpoints_vec {
        let (tx_r, rx_r) = oneshot::channel();
        readiness.push(rx_r);
        let gate_c = gate.clone();
        let failed_c = failed.clone();
        let stopping_c = stopping.clone();
        pumps.push(tokio::task::spawn_local(async move {
            if let Err(e) = ep.ready().await {
                let err = io_error(e);
                let _ = tx_r.send(Err(err.clone()));
                if !stopping_c.get() {
                    let _ = failed_c.send(err);
                }
                return;
            }
            let _ = tx_r.send(Ok(()));
            loop {
                match ep.recv().await {
                    Ok(frame) => {
                        if let Err(e) = gate_c.on_receive(frame, Some(role)) {
                            if !stopping_c.get() {
                                let _ = failed_c.send(e);
                            }
                            break;
                        }
                    }
                    Err(e) => {
                        if !stopping_c.get() {
                            let _ = failed_c.send(io_error(e));
                        }
                        break;
                    }
                }
            }
        }));
    }
    let gate_tcp = gate.clone();
    let recv_tel = telemetry.clone();
    let stopping_tcp = stopping.clone();
    let failed_tcp = failed.clone();
    let tcp_task = tokio::task::spawn_local(async move {
        loop {
            match tcp.recv().await {
                Ok(Some(frame)) => {
                    recv_tel.on_recv(&frame);
                    if let Err(e) = gate_tcp.on_receive(frame, None) {
                        if !stopping_tcp.get() {
                            let _ = failed_tcp.send(e);
                        }
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    if !stopping_tcp.get() {
                        let _ = failed_tcp.send(io_error(e));
                    }
                    break;
                }
            }
        }
        tcp
    });
    let driver_task = tokio::task::spawn_local(driver.run());
    drop(failed);

    Ok(Setup::new(gate, children)
        .ready(move |_| async move {
            for r in readiness {
                r.await.map_err(|_| error("IPC readiness dropped"))??;
            }
            Ok(())
        })
        .failed(async move {
            Err(failure
                .recv()
                .await
                .unwrap_or_else(|| error("transport tasks ended")))
        })
        .stop(move || {
            stopping.set(true);
            tcp_sender.stop();
            for sender in senders.values() {
                sender.stop();
            }
            Ok(())
        })
        .cleanup(move || async move {
            for p in pumps {
                let _ = p.await;
            }
            if let Ok(mut tcp) = tcp_task.await {
                let _ = tcp.close().await;
            }
            driver_task.abort();
            let _ = driver_task.await;
            drop(lifetime);
            let _ = cleanup_namespace(&namespace);
            let _ = directory.close();
            Ok(())
        }))
}

async fn run_node(id: String, config: Config) -> Result<()> {
    fs::create_dir_all(&config.data_dir)?;
    fs::create_dir_all(&config.run_dir)?;
    let telemetry = Telemetry::new(&id);
    let last_sync = Rc::new(Cell::new(-1i64));
    let open_count = Rc::new(Cell::new(0u64));
    let current_gate: Rc<RefCell<Option<Gate>>> = Rc::new(RefCell::new(None));

    let f_id = id.clone();
    let f_cfg = config.clone();
    let f_tel = telemetry.clone();
    let f_sync = last_sync.clone();
    let (supervisor, driver) = Supervisor::new(
        move || setup_attempt(f_id.clone(), f_cfg.clone(), f_tel.clone(), f_sync.clone()),
        SupervisorOptions {
            // Generous bench ceiling so slow startups finish and report actual duration vs 60 s default.
            startup_timeout: Duration::from_secs(600),
            ..Default::default()
        },
    )?;
    let err_tel = telemetry.clone();
    supervisor.on_error(move |e| {
        eprintln!("[repair] node supervisor error: {e}");
        err_tel.record_error(format!("supervisor: {e}"));
    });
    let open_tel = telemetry.clone();
    let open_cnt = open_count.clone();
    let open_gate = current_gate.clone();
    supervisor.on_open(move |g| {
        open_tel.record_open();
        let n = open_cnt.get() + 1;
        open_cnt.set(n);
        *open_gate.borrow_mut() = Some(g.clone());
        eprintln!(
            "[repair] node {} opened (#{n}) at {:.1} ms (seq={}, commit={})",
            g.id(),
            open_tel.now_ms(),
            g.status().seq,
            g.status().commit_seq
        );
    })?;

    // Background WAL size sampler (500 ms) on DB2-wal
    let wal_path = PathBuf::from(format!(
        "{}-wal",
        storage::database_paths(config.data_dir.join(&id))?
            .apply
            .display()
    ));
    let wal_tel = telemetry.clone();
    let wal_task = tokio::task::spawn_local(async move {
        loop {
            if let Ok(m) = fs::metadata(&wal_path) {
                wal_tel.record_wal_bytes(m.len());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    let driver_task = tokio::task::spawn_local(driver.run());
    let mut terminate = signal(SignalKind::terminate())?;
    let work = serve_node(
        &id,
        &config,
        &supervisor,
        &telemetry,
        &last_sync,
        &open_count,
        &current_gate,
    );
    let result = tokio::select! {
        r = work => r,
        _ = terminate.recv() => Ok(()),
        r = tokio::signal::ctrl_c() => { r?; Ok(()) },
    };
    wal_task.abort();
    let _ = wal_task.await;
    let snap = telemetry.snapshot();
    let _ = write_json(&config.run_dir.join(format!("telemetry-{id}.json")), &snap);
    if let Err(e) = &result {
        let _ = write_json(
            &config.run_dir.join(format!("failed-{id}.json")),
            &serde_json::json!({"id": id, "error": e.to_string(), "telemetry": snap}),
        );
    }
    let close = supervisor.close(result.is_ok()).await;
    let _ = driver_task.await;
    result.and(close)
}

async fn serve_node(
    id: &str,
    config: &Config,
    supervisor: &Supervisor,
    telemetry: &Telemetry,
    last_sync: &Rc<Cell<i64>>,
    open_count: &Rc<Cell<u64>>,
    current_gate: &Rc<RefCell<Option<Gate>>>,
) -> Result<()> {
    supervisor.open().await?;
    let gate = supervisor
        .gate()
        .ok_or_else(|| error("supervisor missing Gate"))?;
    gate.await_leader(true).await?;
    let status = gate.status();
    write_json(
        &config.run_dir.join(format!("ready-{id}.json")),
        &serde_json::json!({
            "id": id,
            "leader": status.leader,
            "term": status.term,
            "seq": status.seq,
            "commit_seq": status.commit_seq,
            "open_count": open_count.get(),
            "telemetry": telemetry.snapshot(),
        }),
    )?;

    // Wait for either `go.json` (start active workload / ping) or `stop`
    let mut workload_handle = None;
    let workload_stats: Rc<RefCell<Option<serde_json::Value>>> = Rc::new(RefCell::new(None));
    let mut ping_done = false;
    let mut synced_written = false;
    let mut repaired_written = false;
    let mut reopen_target_seq: Option<i64> = None;
    let mut fence_armed_seen = false;
    loop {
        if config.run_dir.join("stop").exists() {
            break;
        }
        // If `ping` control file appears and we are leader, submit 1 PING command and record ping-done.json
        if !ping_done && config.run_dir.join("ping").exists() {
            let g = current_gate
                .borrow()
                .clone()
                .unwrap_or_else(|| gate.clone());
            if g.is_open() && g.status().leader.as_deref() == Some(id) {
                let (cmd_seq, _) = g.append(bytes::Bytes::from_static(b"PING")).await?;
                ping_done = true;
                write_json(
                    &config.run_dir.join("ping-done.json"),
                    &serde_json::json!({
                        "leader": id,
                        "cmd_seq": cmd_seq,
                    }),
                )?;
            }
        }
        // If `wait-sync.json` appears with `{"cmd_seq": N}`, write `synced-{id}.json` once our local Apply has synced >= N
        if !synced_written
            && config.run_dir.join("wait-sync.json").exists()
            && let Ok(raw) = fs::read_to_string(config.run_dir.join("wait-sync.json"))
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(target_seq) = val.get("cmd_seq").and_then(|v| v.as_i64())
            && last_sync.get() >= target_seq
        {
            let g = current_gate
                .borrow()
                .clone()
                .unwrap_or_else(|| gate.clone());
            synced_written = true;
            write_json(
                &config.run_dir.join(format!("synced-{id}.json")),
                &serde_json::json!({
                    "id": id,
                    "target_seq": target_seq,
                    "last_sync": last_sync.get(),
                    "commit_seq": g.status().commit_seq,
                    "elapsed_ms": telemetry.now_ms(),
                }),
            )?;
        }
        // If `fence-<id>` appeared, record timestamp for telemetry
        if !fence_armed_seen && config.run_dir.join(format!("fence-{id}")).exists() {
            fence_armed_seen = true;
            telemetry.record_fence_injected();
        }
        // If `go.json` exists and we are leader and workload != "none", launch background load generator
        if workload_handle.is_none()
            && config.workload != "none"
            && config.run_dir.join("go.json").exists()
        {
            let g = current_gate
                .borrow()
                .clone()
                .unwrap_or_else(|| gate.clone());
            if g.is_open() && g.status().leader.as_deref() == Some(id) {
                let cfg = config.clone();
                let stats_out = workload_stats.clone();
                let tel_c = telemetry.clone();
                workload_handle = Some(tokio::task::spawn_local(async move {
                    let s = run_live_workload(g, cfg, tel_c).await;
                    *stats_out.borrow_mut() = Some(s);
                }));
            }
        }
        // If this node completed a live repair (open_count >= 2), write repaired.json once caught up
        if config.expect_repair && !repaired_written && open_count.get() >= 2 {
            let g = current_gate
                .borrow()
                .clone()
                .unwrap_or_else(|| gate.clone());
            if g.is_open() {
                let commit = g.status().commit_seq;
                let target = *reopen_target_seq.get_or_insert(commit.max(1));
                if last_sync.get() >= target {
                    repaired_written = true;
                    write_json(
                        &config.run_dir.join(format!("repaired-{id}.json")),
                        &serde_json::json!({
                            "id": id,
                            "open_count": open_count.get(),
                            "commit_seq": commit,
                            "last_sync": last_sync.get(),
                            "telemetry": telemetry.snapshot(),
                        }),
                    )?;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if let Some(h) = workload_handle {
        let _ = h.await;
    }
    if let Some(stats) = workload_stats.borrow().as_ref() {
        write_json(&config.run_dir.join(format!("workload-{id}.json")), stats)?;
    }
    write_json(
        &config.run_dir.join(format!("telemetry-{id}.json")),
        &telemetry.snapshot(),
    )?;
    Ok(())
}

async fn run_live_workload(gate: Gate, config: Config, telemetry: Telemetry) -> serde_json::Value {
    let mut rng: u64 = 0xDEAD_BEEF_CAFE_BABEu64;
    let mut next_rand = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let batch_interval = if config.target_batches_per_sec > 0 {
        Duration::from_secs_f64(1.0 / config.target_batches_per_sec as f64)
    } else {
        Duration::ZERO
    };
    let mut in_flight = FuturesUnordered::new();
    let mut submitted_batches = 0u64;
    let mut completed_batches = 0u64;
    let mut failed_batches = 0u64;
    let mut latencies_ms = Vec::new();
    let started = Instant::now();
    let mut next_tick = started;
    let stop_file = config.run_dir.join("stop-load");
    let stop_all = config.run_dir.join("stop");

    let make_batch = |tag_base: u64, next_rand: &mut dyn FnMut() -> u64| -> Vec<bytes::Bytes> {
        let mut cmds = Vec::with_capacity(config.batch_size);
        for j in 0..config.batch_size {
            let key = if config.workload == "localized" {
                (next_rand() % 1_000.min(config.num_rows.max(1))) + 1
            } else {
                (next_rand() % config.num_rows.max(1)) + 1
            };
            let mut buf = [0u8; 17];
            buf[0] = b'U';
            buf[1..9].copy_from_slice(&key.to_le_bytes());
            buf[9..17].copy_from_slice(&(tag_base + j as u64).to_le_bytes());
            cmds.push(bytes::Bytes::copy_from_slice(&buf));
        }
        cmds
    };

    loop {
        if stop_file.exists() || stop_all.exists() || !gate.is_open() {
            break;
        }
        while in_flight.len() < config.window {
            let now = Instant::now();
            if now < next_tick {
                break;
            }
            next_tick = (next_tick + batch_interval).max(now);
            let tag_base = submitted_batches * config.batch_size as u64 + 1;
            let batch = make_batch(tag_base, &mut next_rand);
            submitted_batches += 1;
            let g = gate.clone();
            let t_sub = Instant::now();
            in_flight.push(async move {
                let res = g.append_batch(batch).await;
                (t_sub.elapsed().as_secs_f64() * 1000.0, res)
            });
        }
        tokio::select! {
            Some((lat_ms, res)) = in_flight.next(), if !in_flight.is_empty() => {
                match res {
                    Ok(_) => {
                        completed_batches += 1;
                        latencies_ms.push(lat_ms);
                    }
                    Err(e) => {
                        failed_batches += 1;
                        telemetry.record_warn(format!("workload batch err: {e}"));
                    }
                }
            }
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(next_tick)) => {}
        }
    }
    while let Some((lat_ms, res)) = in_flight.next().await {
        match res {
            Ok(_) => {
                completed_batches += 1;
                latencies_ms.push(lat_ms);
            }
            Err(e) => {
                failed_batches += 1;
                telemetry.record_warn(format!("workload drain err: {e}"));
            }
        }
    }
    let elapsed_secs = started.elapsed().as_secs_f64();
    let total_cmds = completed_batches * config.batch_size as u64;
    serde_json::json!({
        "workload": config.workload,
        "elapsed_secs": elapsed_secs,
        "submitted_batches": submitted_batches,
        "completed_batches": completed_batches,
        "failed_batches": failed_batches,
        "completed_commands": total_cmds,
        "commands_per_sec": total_cmds as f64 / elapsed_secs.max(0.001),
        "batch_latency": LatencySummary::from_samples(&latencies_ms),
    })
}

async fn run_child(role: &str, args: &[String]) -> Result<()> {
    if args.len() != 8 || !NODES.contains(&args[0].as_str()) {
        return Err(error("invalid child arguments"));
    }
    let id = args[0].clone();
    let database_path = PathBuf::from(&args[1]);
    let namespace = IpcNamespace {
        directory: args[2].clone().into(),
        prefix: args[3].clone(),
    };
    let parent_fd: RawFd = args[4]
        .parse()
        .map_err(|_| error("invalid parent descriptor"))?;
    let parent = unsafe { ParentLifetime::from_inherited(parent_fd) }?;
    let (to_child, to_gate) = endpoints(role);
    let mut ipc = unsafe {
        IpcEndpoint::from_inherited(
            &to_child,
            &to_gate,
            IpcOptions {
                namespace: Some(namespace),
                ..Default::default()
            },
            4,
        )
    }?;
    let sender = ipc.sender();
    let local_send: SendFrame = Box::new(move |_, frame| sender.send(frame).map_err(io_error));
    let (tx, rx) = mpsc::channel(64);
    ipc.ready().await?;
    let network = async {
        loop {
            tx.try_send(Received {
                from: "gate".into(),
                frame: ipc.recv().await?,
            })
            .map_err(|e| error(e.to_string()))?;
        }
        #[allow(unreachable_code)]
        Ok::<(), Error>(())
    };
    let owner: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>>>> = if role == "apply"
    {
        let fence_path = PathBuf::from(&args[7]);
        let last_check = RefCell::new(Instant::now() - Duration::from_secs(1));
        let callback = apply_sync(move |db, command, _| {
            let Some(cmd) = command else {
                db.execute_batch(
                    "CREATE TABLE counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL) STRICT;
                     INSERT INTO counter VALUES (1, 0);
                     CREATE TABLE kv (id INTEGER PRIMARY KEY, tag INTEGER NOT NULL, val BLOB NOT NULL) STRICT;",
                )?;
                return Ok(Value::Nil);
            };
            if cmd.len() == 17 && cmd[0] == b'U' {
                let key = u64::from_le_bytes(cmd[1..9].try_into().unwrap()) as i64;
                let mut tag = u64::from_le_bytes(cmd[9..17].try_into().unwrap()) as i64;
                // Check fence trigger file at most every 50 ms so there is zero hot-path overhead.
                let now = Instant::now();
                let should_check =
                    now.duration_since(*last_check.borrow()) >= Duration::from_millis(50);
                if should_check {
                    *last_check.borrow_mut() = now;
                    if fence_path.exists() {
                        let _ = fs::remove_file(&fence_path);
                        tag ^= 0x5555_5555;
                    }
                }
                db.prepare_cached("UPDATE kv SET tag = ?1 WHERE id = ?2")?
                    .execute(rusqlite::params![tag, key])?;
                return Ok(Value::from(tag));
            }
            let n: i64 = db
                .prepare_cached("UPDATE counter SET n = n + 1 WHERE id = 1 RETURNING n")?
                .query_row([], |r| r.get(0))?;
            Ok(Value::from(n))
        });
        let apply = Apply::new(&id, database_path, callback)?;
        apply.diagnostics().on_error(move |e| {
            eprintln!("{id}/apply: {e}");
            std::process::exit(1);
        });
        Box::pin(async move {
            apply.run(rx, local_send).await?;
            std::future::pending().await
        })
    } else {
        let proc_role = match role {
            "procA" => ProcRole::A,
            "procB" => ProcRole::B,
            _ => return Err(error("invalid proc role")),
        };
        let mut options = ProcOptions::default();
        if args[5] != "default" {
            let ms = args[5]
                .parse()
                .map_err(|_| error("invalid repair timeout"))?;
            if let Some(repair) = options.protocol.repair.as_mut() {
                repair.timeout = Duration::from_millis(ms);
            }
        }
        if args[6] != "default" {
            let ms = args[6]
                .parse()
                .map_err(|_| error("invalid append timeout"))?;
            options.protocol.append_timeout = Duration::from_millis(ms);
        }
        let proc = Proc::new(
            proc_role,
            &id,
            NODES.iter().map(|n| (*n).into()).collect(),
            local_send,
            database_path,
            options,
        )?;
        let mut repair_exit = false;
        proc.diagnostics.on_error(move |e| {
            eprintln!("{id}/{}: {e}", proc_role.as_str());
            if matches!(
                e.code,
                Some(Code::RepairNoQuorum | Code::RepairOutside | Code::RepairNoRepl)
            ) {
                if !repair_exit {
                    repair_exit = true;
                    tokio::task::spawn_local(async {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        std::process::exit(1);
                    });
                }
            } else {
                std::process::exit(1);
            }
        });
        Box::pin(async move {
            proc.run(rx).await?;
            std::future::pending().await
        })
    };
    tokio::select! {
        r = owner => r,
        r = network => r,
        r = parent.closed() => { r?; Err(error("supervisor parent exited")) },
    }
}
