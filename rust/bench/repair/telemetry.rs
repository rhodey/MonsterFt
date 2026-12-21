use monsterft::{Value, wire};
use serde::Serialize;
use std::{cell::RefCell, collections::BTreeMap, rc::Rc, time::Instant};

#[derive(Clone, Debug, Default, Serialize)]
pub struct LatencySummary {
    pub count: usize,
    pub total_ms: f64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

impl LatencySummary {
    pub fn from_samples(samples: &[f64]) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        let mut sorted = samples.to_vec();
        sorted.sort_by(f64::total_cmp);
        let total_ms: f64 = sorted.iter().sum();
        let pct = |p: f64| {
            let idx = ((sorted.len() as f64) * p).ceil() as usize;
            sorted[idx.saturating_sub(1).min(sorted.len() - 1)]
        };
        Self {
            count: sorted.len(),
            total_ms,
            mean_ms: total_ms / sorted.len() as f64,
            p50_ms: pct(0.50),
            p95_ms: pct(0.95),
            p99_ms: pct(0.99),
            max_ms: *sorted.last().unwrap_or(&0.0),
        }
    }
}

#[derive(Default)]
struct InFlight {
    kind: String,
    sent_ms: f64,
}

#[derive(Default)]
struct Inner {
    node_id: String,
    t0: Option<Instant>,
    attempts: u64,
    open_events_ms: Vec<f64>,
    before_repair_ms: Vec<f64>,
    fence_injected_ms: Option<f64>,

    // Wire-level repair phase markers (ms since node start)
    first_discover_ms: Option<f64>,
    first_request_ms: Option<f64>,
    first_status_req_ms: Option<f64>,
    status_ready_ms: Option<f64>,
    status_ready_bytes: usize,

    db1_first_req_ms: Option<f64>,
    db1_last_reply_ms: Option<f64>,
    db1_bytes: u64,
    db1_rpc_ms: Vec<f64>,

    db2_first_req_ms: Option<f64>,
    db2_last_reply_ms: Option<f64>,
    db2_bytes: u64,
    db2_rpc_ms: Vec<f64>,
    db2_write_ms: Vec<f64>,
    db2_groups_requested: u64,
    db2_distinct_groups: std::collections::BTreeSet<u64>,
    last_db2_reply_for_write_ms: Option<f64>,

    repair_installed_req_ms: Option<f64>,
    repair_installed_ack_ms: Option<f64>,
    repair_cancel_count: u64,

    // Donor-side markers
    donor_repair_report_recv_ms: Vec<f64>,
    donor_repair_fetch_req_count: u64,
    donor_wal_peak_bytes: u64,

    in_flight: BTreeMap<u64, InFlight>,
    last_small_req_kind: Option<(String, f64)>,

    warnings: Vec<String>,
    errors: Vec<String>,
    dropped_frames: u64,
}

#[derive(Clone)]
pub struct Telemetry(Rc<RefCell<Inner>>);

impl Telemetry {
    pub fn new(node_id: &str) -> Self {
        Self(Rc::new(RefCell::new(Inner {
            node_id: node_id.to_owned(),
            t0: Some(Instant::now()),
            ..Inner::default()
        })))
    }

    pub fn now_ms(&self) -> f64 {
        self.0
            .borrow()
            .t0
            .map(|t0| t0.elapsed().as_secs_f64() * 1000.0)
            .unwrap_or(0.0)
    }

    pub fn record_attempt(&self) -> u64 {
        let mut inner = self.0.borrow_mut();
        inner.attempts += 1;
        inner.attempts
    }

    pub fn record_open(&self) {
        let ms = self.now_ms();
        self.0.borrow_mut().open_events_ms.push(ms);
    }

    pub fn record_before_repair(&self) {
        let ms = self.now_ms();
        let mut inner = self.0.borrow_mut();
        inner.before_repair_ms.push(ms);
        eprintln!(
            "[repair] node {} before_repair at {:.1} ms",
            inner.node_id, ms
        );
    }

    pub fn record_fence_injected(&self) {
        let ms = self.now_ms();
        self.0.borrow_mut().fence_injected_ms = Some(ms);
    }

    pub fn record_wal_bytes(&self, bytes: u64) {
        let mut inner = self.0.borrow_mut();
        if bytes > inner.donor_wal_peak_bytes {
            inner.donor_wal_peak_bytes = bytes;
        }
    }

    pub fn record_warn(&self, msg: String) {
        let ms = self.now_ms();
        let mut inner = self.0.borrow_mut();
        if inner.warnings.len() < 200 {
            inner.warnings.push(format!("[{ms:.1}ms] {msg}"));
        }
    }

    pub fn record_error(&self, msg: String) {
        let ms = self.now_ms();
        let mut inner = self.0.borrow_mut();
        if inner.errors.len() < 200 {
            inner.errors.push(format!("[{ms:.1}ms] {msg}"));
        }
    }

    pub fn record_dropped(&self) {
        self.0.borrow_mut().dropped_frames += 1;
    }

    /// Observe an outbound TCP frame without ever decoding large (> 2 KiB) payloads.
    pub fn on_send(&self, frame: &[u8]) {
        if frame.len() > 2_048 {
            return;
        }
        let Ok(value) = wire::decode_frame::<Value>(frame) else {
            return;
        };
        let Some(msg) = map_field(&value, "message") else {
            return;
        };
        let Some(kind) = map_field(msg, "type").and_then(Value::as_str) else {
            return;
        };
        if !kind.starts_with("repair_") {
            return;
        }
        let cid = map_field(msg, "cid").and_then(Value::as_u64);
        let ms = self.now_ms();
        let mut inner = self.0.borrow_mut();
        match kind {
            "repair_discover" => {
                inner.first_discover_ms.get_or_insert(ms);
            }
            "repair_request" => {
                inner.first_request_ms.get_or_insert(ms);
            }
            "repair_status" => {
                inner.first_status_req_ms.get_or_insert(ms);
                inner.last_small_req_kind = Some((kind.to_owned(), ms));
            }
            "repair_read_db1" => {
                inner.db1_first_req_ms.get_or_insert(ms);
                inner.last_small_req_kind = Some((kind.to_owned(), ms));
            }
            "repair_read_db2" => {
                if let Some(prev_reply) = inner.last_db2_reply_for_write_ms.take() {
                    inner.db2_write_ms.push((ms - prev_reply).max(0.0));
                }
                inner.db2_first_req_ms.get_or_insert(ms);
                inner.db2_groups_requested += 1;
                if let Some(group) = map_field(msg, "group").and_then(Value::as_u64) {
                    inner.db2_distinct_groups.insert(group);
                }
                inner.last_small_req_kind = Some((kind.to_owned(), ms));
            }
            "repair_installed" => {
                inner.repair_installed_req_ms.get_or_insert(ms);
                inner.last_small_req_kind = Some((kind.to_owned(), ms));
            }
            "repair_cancel" => {
                inner.repair_cancel_count += 1;
            }
            "repair_fetch" => {
                inner.donor_repair_fetch_req_count += 1;
            }
            _ => {}
        }
        if let Some(cid) = cid {
            inner.in_flight.insert(
                cid,
                InFlight {
                    kind: kind.to_owned(),
                    sent_ms: ms,
                },
            );
        }
    }

    /// Observe an inbound TCP frame. Large (> 2 KiB) frames are matched in O(1) without decoding!
    pub fn on_recv(&self, frame: &[u8]) {
        let len = frame.len();
        let ms = self.now_ms();
        if len > 2_048 {
            let mut inner = self.0.borrow_mut();
            if let Some((ref kind, sent_ms)) = inner.last_small_req_kind.clone() {
                match kind.as_str() {
                    "repair_status" => {
                        if inner.status_ready_ms.is_none() {
                            inner.status_ready_ms = Some(ms);
                            inner.status_ready_bytes = len;
                            eprintln!(
                                "[repair] node {} status ready at {:.1} ms ({} B)",
                                inner.node_id, ms, len
                            );
                        }
                        inner.last_small_req_kind = None;
                        return;
                    }
                    "repair_read_db1" => {
                        inner.db1_last_reply_ms = Some(ms);
                        inner.db1_bytes += len as u64;
                        inner.db1_rpc_ms.push((ms - sent_ms).max(0.0));
                        inner.last_small_req_kind = None;
                        return;
                    }
                    "repair_read_db2" => {
                        inner.db2_last_reply_ms = Some(ms);
                        inner.db2_bytes += len as u64;
                        inner.db2_rpc_ms.push((ms - sent_ms).max(0.0));
                        inner.last_db2_reply_for_write_ms = Some(ms);
                        inner.last_small_req_kind = None;
                        let n = inner.db2_rpc_ms.len();
                        if n.is_multiple_of(500) {
                            let elapsed_s =
                                ((ms - inner.db2_first_req_ms.unwrap_or(ms)) / 1000.0).max(0.001);
                            let mib = inner.db2_bytes as f64 / (1024.0 * 1024.0);
                            eprintln!(
                                "[repair] node {} db2 groups={} ({:.1} MiB) rate={:.1} MiB/s last_rpc={:.1}ms",
                                inner.node_id,
                                n,
                                mib,
                                mib / elapsed_s,
                                ms - sent_ms
                            );
                        }
                        return;
                    }
                    _ => {}
                }
            }
            // Large inbound frame on a donor (likely repair_report ~400 KiB or repair_fetch reply).
            if inner.donor_repair_report_recv_ms.len() < 16 {
                inner.donor_repair_report_recv_ms.push(ms);
            }
            return;
        }
        let Ok(value) = wire::decode_frame::<Value>(frame) else {
            return;
        };
        let Some(msg) = map_field(&value, "message") else {
            return;
        };
        let Some(kind) = map_field(msg, "type").and_then(Value::as_str) else {
            return;
        };
        if kind != "ack" && kind != "err" {
            return;
        }
        let Some(cid) = map_field(msg, "cid").and_then(Value::as_u64) else {
            return;
        };
        let mut inner = self.0.borrow_mut();
        if let Some(req) = inner.in_flight.remove(&cid) {
            if kind == "ack" {
                match req.kind.as_str() {
                    "repair_status" => {
                        if map_field(msg, "db2").is_some() && inner.status_ready_ms.is_none() {
                            inner.status_ready_ms = Some(ms);
                            inner.status_ready_bytes = len;
                        }
                    }
                    "repair_read_db1" => {
                        inner.db1_last_reply_ms = Some(ms);
                        inner.db1_bytes += len as u64;
                        inner.db1_rpc_ms.push((ms - req.sent_ms).max(0.0));
                    }
                    "repair_read_db2" => {
                        inner.db2_last_reply_ms = Some(ms);
                        inner.db2_bytes += len as u64;
                        inner.db2_rpc_ms.push((ms - req.sent_ms).max(0.0));
                        inner.last_db2_reply_for_write_ms = Some(ms);
                    }
                    "repair_installed" => {
                        inner.repair_installed_ack_ms.get_or_insert(ms);
                    }
                    _ => {}
                }
            } else {
                let err_code = map_field(msg, "code").and_then(Value::as_i64);
                let err_msg = map_field(msg, "message")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let note = format!(
                    "rpc err for {} (cid={cid}): code={err_code:?} {err_msg}",
                    req.kind
                );
                if inner.warnings.len() < 200 {
                    inner.warnings.push(format!("[{ms:.1}ms] {note}"));
                }
            }
        }
    }

    pub fn snapshot(&self) -> serde_json::Value {
        let inner = self.0.borrow();
        let db1_dur_ms = match (inner.db1_first_req_ms, inner.db1_last_reply_ms) {
            (Some(a), Some(b)) => Some((b - a).max(0.0)),
            _ => None,
        };
        let db2_dur_ms = match (inner.db2_first_req_ms, inner.db2_last_reply_ms) {
            (Some(a), Some(b)) => Some((b - a).max(0.0)),
            _ => None,
        };
        let finalize_and_reopen_ms = match (
            inner.db2_last_reply_ms.or(inner.db1_last_reply_ms),
            inner
                .repair_installed_req_ms
                .or_else(|| inner.open_events_ms.last().copied()),
        ) {
            (Some(a), Some(b)) if b >= a => Some(b - a),
            _ => None,
        };
        let total_repair_ms = match (
            inner
                .before_repair_ms
                .first()
                .copied()
                .or(inner.first_discover_ms),
            inner.open_events_ms.last().copied(),
        ) {
            (Some(a), Some(b)) if b >= a => Some(b - a),
            _ => None,
        };
        let inventory_and_pin_ms = match (inner.first_request_ms, inner.status_ready_ms) {
            (Some(a), Some(b)) if b >= a => Some(b - a),
            _ => None,
        };
        serde_json::json!({
            "node": inner.node_id,
            "attempts": inner.attempts,
            "open_events_ms": inner.open_events_ms,
            "before_repair_ms": inner.before_repair_ms,
            "fence_injected_ms": inner.fence_injected_ms,
            "first_discover_ms": inner.first_discover_ms,
            "first_request_ms": inner.first_request_ms,
            "first_status_req_ms": inner.first_status_req_ms,
            "status_ready_ms": inner.status_ready_ms,
            "status_ready_bytes": inner.status_ready_bytes,
            "inventory_and_pin_ms": inventory_and_pin_ms,
            "db1_first_req_ms": inner.db1_first_req_ms,
            "db1_last_reply_ms": inner.db1_last_reply_ms,
            "db1_dur_ms": db1_dur_ms,
            "db1_bytes": inner.db1_bytes,
            "db1_rpc": LatencySummary::from_samples(&inner.db1_rpc_ms),
            "db2_first_req_ms": inner.db2_first_req_ms,
            "db2_last_reply_ms": inner.db2_last_reply_ms,
            "db2_dur_ms": db2_dur_ms,
            "db2_bytes": inner.db2_bytes,
            "db2_groups_requested": inner.db2_groups_requested,
            "db2_distinct_groups": inner.db2_distinct_groups.len(),
            "db2_rpc": LatencySummary::from_samples(&inner.db2_rpc_ms),
            "db2_write": LatencySummary::from_samples(&inner.db2_write_ms),
            "finalize_and_reopen_ms": finalize_and_reopen_ms,
            "repair_installed_req_ms": inner.repair_installed_req_ms,
            "repair_installed_ack_ms": inner.repair_installed_ack_ms,
            "repair_cancel_count": inner.repair_cancel_count,
            "total_repair_ms": total_repair_ms,
            "donor_repair_report_recv_ms": inner.donor_repair_report_recv_ms,
            "donor_repair_fetch_req_count": inner.donor_repair_fetch_req_count,
            "donor_wal_peak_bytes": inner.donor_wal_peak_bytes,
            "dropped_frames": inner.dropped_frames,
            "warnings": inner.warnings,
            "errors": inner.errors,
        })
    }
}

fn map_field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    let entries = value.as_map()?;
    entries
        .iter()
        .find_map(|(k, v)| (k.as_str() == Some(key)).then_some(v))
}
