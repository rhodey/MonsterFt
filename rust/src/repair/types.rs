//! Repair messages and configuration shared by the existing owners.
use super::pages::ImageInfo;
use crate::{
    Value,
    engine::duration_ms,
    error::{Code, Error, Result},
    protocol::Hash,
    storage::Receipt,
};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RepairOptions {
    pub pages: u32,
    pub timeout: Duration,
}
impl Default for RepairOptions {
    fn default() -> Self {
        Self {
            pages: 1_024,
            timeout: Duration::from_secs(3_600),
        }
    }
}
impl RepairOptions {
    pub fn validate(&self) -> Result<()> {
        const MESSAGE: &str = "repairPages and repairTimeout must both be positive or both zero";
        if self.pages == 0 && self.timeout.is_zero() {
            return Ok(());
        }
        if self.pages == 0 || self.pages > 0xffff_fffe {
            return Err(Error::new(Code::ArgumentIllegal, MESSAGE));
        }
        duration_ms(self.timeout, 1, MESSAGE)?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepairSettings {
    pub database_path: PathBuf,
    pub repair_pages: u32,
    pub repair_timeout: u64,
    pub rpc_timeout: u64,
    pub retryms: u64,
    pub rpc_max: usize,
    pub rpc_max_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairSession {
    pub target: String,
    pub attempt: String,
    pub leader: String,
    pub term: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::storage::optional_digest"
    )]
    pub hash: Option<Hash>,
}
impl RepairSession {
    pub fn key(&self) -> (String, String, String, i64) {
        (
            self.target.clone(),
            self.attempt.clone(),
            self.leader.clone(),
            self.term,
        )
    }
    pub fn same_attempt(&self, other: &Self) -> bool {
        self.target == other.target
            && self.attempt == other.attempt
            && self.leader == other.leader
            && self.term == other.term
    }
    pub fn same_session(&self, other: &Self) -> bool {
        self.same_attempt(other)
            && self.seq.is_some()
            && self.hash.is_some()
            && self.seq == other.seq
            && self.hash == other.hash
    }
    pub fn validate(&self, full: bool) -> Result<()> {
        if self.target.is_empty()
            || self.leader.is_empty()
            || !is_attempt(&self.attempt)
            || self.term < 0
            || self.seq.is_some() != self.hash.is_some()
            || self.seq.is_some_and(|seq| seq < 0)
            || (full && self.seq.is_none())
        {
            return Err(Error::new(Code::RpcIllegal, "repair session is illegal"));
        }
        Ok(())
    }
}
pub type AttemptKey = (String, String, String, i64);
pub fn is_attempt(attempt: &str) -> bool {
    attempt.len() >= 32
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScrubMeta {
    pub next_page: u32,
    pub cycle_end: u32,
}
impl ScrubMeta {
    pub fn validate(&self) -> Result<()> {
        if !(1..=0xffff_fffe).contains(&self.next_page)
            || self.cycle_end > 0xffff_fffe
            || (self.cycle_end == 0 && self.next_page != 1)
            || (self.cycle_end > 0 && self.next_page > self.cycle_end)
        {
            return Err(Error::new(Code::RpcIllegal, "repair scrubMeta is illegal"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepairBoundary {
    pub term: i64,
    pub seq: i64,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub hash: Hash,
    pub receipt: Receipt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scrub_meta: Option<ScrubMeta>,
}
impl RepairBoundary {
    pub fn validate(&self) -> Result<()> {
        if self.term < 0 || self.seq < 0 || self.receipt.seq < 0 {
            return Err(Error::new(Code::RpcIllegal, "repair boundary is illegal"));
        }
        self.receipt
            .validate()
            .map_err(|e| e.with_code(Code::RpcIllegal))?;
        if let Some(scrub_meta) = &self.scrub_meta {
            scrub_meta.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Db1LogEntry {
    pub seq: i64,
    pub term: i64,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub prev_hash: Hash,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::vec"
    )]
    pub entry: Vec<u8>,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub entry_hash: Hash,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Db1LogSlice {
    pub entries: Vec<Db1LogEntry>,
    pub done: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairReport {
    #[serde(flatten)]
    pub info: ImageInfo,
    pub receipt: Receipt,
    #[serde(with = "super::pages::hashes")]
    pub hashes: Vec<Hash>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PinInfo {
    #[serde(flatten)]
    pub info: ImageInfo,
    pub receipt: Receipt,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Db2Info {
    #[serde(flatten)]
    pub info: ImageInfo,
    pub repair_pages: u32,
    #[serde(with = "super::pages::hashes")]
    pub hashes: Vec<Hash>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairStatus {
    pub session: RepairSession,
    pub boundary: RepairBoundary,
    pub db2: Db2Info,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairResult {
    pub cid: u64,
    pub session: RepairSession,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Error>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairIdentity {
    pub cid: u64,
    pub session: RepairSession,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InventoryResult {
    pub page_count: u32,
    #[serde(with = "super::pages::hashes")]
    pub hashes: Vec<Hash>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairInventoryNotice {
    #[serde(rename = "type")]
    pub kind: String,
    pub reply: RepairResult,
}
impl RepairInventoryNotice {
    pub fn validate(&self) -> Result<()> {
        if self.kind != "repair_db2_inventory_result" {
            return Err(Error::new(
                Code::RpcIllegal,
                "DB2 repair inventory result type is illegal",
            ));
        }
        validate_repair_result(&self.reply, RepairKind::Inventory)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RepairKind {
    Pin,
    Inventory,
    Read,
    Release,
}

fn validate_repair_result(reply: &RepairResult, kind: RepairKind) -> Result<()> {
    let full = kind != RepairKind::Release;
    if reply.cid < 1 || reply.result.is_some() == reply.error.is_some() {
        return Err(Error::new(Code::RpcIllegal, "repair completion is illegal"));
    }
    reply.session.validate(full)?;
    if let Some(value) = &reply.result {
        if !value.is_map() {
            return Err(Error::new(Code::RpcIllegal, "repair result is illegal"));
        }
        match kind {
            RepairKind::Pin => {
                let info: PinInfo = crate::local::decode_value(value.clone())?;
                validate_info(&info.info)?;
                if info.receipt.seq < 0 {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "repair pin receipt is illegal",
                    ));
                }
                info.receipt
                    .validate()
                    .map_err(|e| e.with_code(Code::RpcIllegal))?;
            }
            RepairKind::Inventory => {
                let result: InventoryResult = crate::local::decode_value(value.clone())?;
                if !(1..=0xffff_fffe).contains(&result.page_count) {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "repair inventory pageCount is illegal",
                    ));
                }
            }
            RepairKind::Read => {
                validate_packed_pages(value)?;
            }
            RepairKind::Release => {}
        }
    }
    Ok(())
}

fn decode_repair_apply_frame(frame: &[u8], kind: RepairKind) -> Result<RepairResult> {
    let payload = crate::wire::verify_frame(frame)?;
    let message: Value =
        crate::wire::decode_payload(payload).map_err(|e| e.with_code(Code::RpcIllegal))?;
    let msg_kind = crate::local::kind(&message)?;
    let reply = if kind == RepairKind::Inventory && msg_kind == "repair_db2_inventory_result" {
        let notice: RepairInventoryNotice = crate::local::decode_value(message)?;
        notice.reply
    } else {
        let cid = crate::local::field(&message, "cid")
            .and_then(Value::as_u64)
            .filter(|cid| *cid >= 1)
            .ok_or_else(|| Error::new(Code::RpcIllegal, "repair completion cid is illegal"))?;
        let session: RepairSession = crate::local::decode_value(
            crate::local::field(&message, "session")
                .ok_or_else(|| Error::new(Code::RpcIllegal, "repair completion session missing"))?
                .clone(),
        )?;
        match msg_kind {
            "ack" => {
                if kind == RepairKind::Inventory {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "repair inventory ack cannot complete inventory",
                    ));
                }
                let Value::Map(fields) = message else {
                    return Err(Error::new(Code::RpcIllegal, "repair ack is illegal"));
                };
                RepairResult {
                    cid,
                    session,
                    error: None,
                    result: Some(Value::Map(
                        fields
                            .into_iter()
                            .filter(|(k, _)| {
                                !matches!(k.as_str(), Some("type" | "cid" | "session"))
                            })
                            .collect(),
                    )),
                }
            }
            "err" => {
                let error = crate::local::decode_value(
                    crate::local::field(&message, "error")
                        .unwrap_or(&message)
                        .clone(),
                )?;
                RepairResult {
                    cid,
                    session,
                    error: Some(error),
                    result: None,
                }
            }
            _ => {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "Apply repair response is illegal",
                ));
            }
        }
    };
    validate_repair_result(&reply, kind)?;
    Ok(reply)
}

#[derive(Clone, Debug)]
pub enum DecodedRepairInput {
    RepairDb2PinResult { reply: RepairResult },
    RepairDb2InventoryResult { reply: RepairResult },
    RepairDb2ReadResult { reply: RepairResult },
    RepairDb2ReleaseResult { reply: RepairResult },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairInput {
    RepairDb2PinResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
    RepairDb2InventoryResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
    RepairDb2ReadResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
    RepairDb2ReleaseResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
}
impl RepairInput {
    pub fn decode(&self) -> Result<DecodedRepairInput> {
        match self {
            Self::RepairDb2PinResult { frame } => Ok(DecodedRepairInput::RepairDb2PinResult {
                reply: decode_repair_apply_frame(frame, RepairKind::Pin)?,
            }),
            Self::RepairDb2InventoryResult { frame } => {
                Ok(DecodedRepairInput::RepairDb2InventoryResult {
                    reply: decode_repair_apply_frame(frame, RepairKind::Inventory)?,
                })
            }
            Self::RepairDb2ReadResult { frame } => Ok(DecodedRepairInput::RepairDb2ReadResult {
                reply: decode_repair_apply_frame(frame, RepairKind::Read)?,
            }),
            Self::RepairDb2ReleaseResult { frame } => {
                Ok(DecodedRepairInput::RepairDb2ReleaseResult {
                    reply: decode_repair_apply_frame(frame, RepairKind::Release)?,
                })
            }
        }
    }
    pub fn validate(&self) -> Result<()> {
        self.decode().map(|_| ())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairApplyRequest {
    RepairDb2Pin {
        cid: u64,
        session: RepairSession,
        receipt: Receipt,
        pages: u32,
    },
    RepairDb2Inventory {
        cid: u64,
        session: RepairSession,
    },
    RepairDb2Read {
        cid: u64,
        session: RepairSession,
        group: u32,
    },
    RepairDb2Release {
        cid: u64,
        session: RepairSession,
    },
}
impl RepairApplyRequest {
    pub fn identity(&self) -> RepairIdentity {
        let (cid, session) = match self {
            Self::RepairDb2Pin { cid, session, .. }
            | Self::RepairDb2Inventory { cid, session }
            | Self::RepairDb2Read { cid, session, .. }
            | Self::RepairDb2Release { cid, session } => (*cid, session),
        };
        RepairIdentity {
            cid,
            session: session.clone(),
        }
    }
    pub fn validate(&self) -> Result<()> {
        let id = self.identity();
        if id.cid < 1 {
            return Err(Error::new(Code::RpcIllegal, "repair CID is illegal"));
        }
        if let Self::RepairDb2Pin { pages, receipt, .. } = self {
            if *pages == 0 || *pages > 0xffff_fffe || receipt.seq < 0 {
                return Err(Error::new(Code::RpcIllegal, "repair pin is illegal"));
            }
            receipt
                .validate()
                .map_err(|e| e.with_code(Code::RpcIllegal))?;
        }
        id.session
            .validate(!matches!(self, Self::RepairDb2Release { .. }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairMessage {
    RepairDiscover {
        cid: u64,
    },
    RepairRequest {
        cid: u64,
        term: i64,
        attempt: String,
        #[serde(rename = "repairPages")]
        repair_pages: u32,
    },
    RepairStatus {
        cid: u64,
        attempt: String,
        term: i64,
    },
    #[serde(rename_all = "camelCase")]
    RepairReadDb1 {
        cid: u64,
        session: RepairSession,
        to_seq: i64,
        max_entries: usize,
        max_bytes: usize,
    },
    RepairReadDb2 {
        cid: u64,
        session: RepairSession,
        group: u32,
    },
    RepairInstalled {
        cid: u64,
        session: RepairSession,
    },
    RepairCancel {
        cid: u64,
        session: RepairSession,
    },
    RepairRelease {
        cid: u64,
        session: RepairSession,
    },
    RepairPinned {
        cid: u64,
        session: RepairSession,
        receipt: Receipt,
        #[serde(rename = "pageCount")]
        page_count: u32,
    },
    RepairReport {
        cid: u64,
        session: RepairSession,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        report: Option<RepairReport>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<Error>,
    },
    RepairFetch {
        cid: u64,
        session: RepairSession,
        group: u32,
    },
}
impl RepairMessage {
    pub fn cid(&self) -> u64 {
        match self {
            Self::RepairDiscover { cid }
            | Self::RepairRequest { cid, .. }
            | Self::RepairStatus { cid, .. }
            | Self::RepairReadDb1 { cid, .. }
            | Self::RepairReadDb2 { cid, .. }
            | Self::RepairInstalled { cid, .. }
            | Self::RepairCancel { cid, .. }
            | Self::RepairRelease { cid, .. }
            | Self::RepairPinned { cid, .. }
            | Self::RepairReport { cid, .. }
            | Self::RepairFetch { cid, .. } => *cid,
        }
    }
    pub fn validate(&self) -> Result<()> {
        let bad = || Error::new(Code::RpcIllegal, "repair request is illegal");
        if self.cid() < 1 {
            return Err(bad());
        }
        let page = |p: u32| p > 0 && p <= 0xffff_fffe;
        match self {
            Self::RepairDiscover { .. } => {}
            Self::RepairRequest {
                term,
                attempt,
                repair_pages,
                ..
            } => {
                if *term < 0 || !is_attempt(attempt) || !page(*repair_pages) {
                    return Err(bad());
                }
            }
            Self::RepairStatus { term, attempt, .. } => {
                if *term < 0 || !is_attempt(attempt) {
                    return Err(bad());
                }
            }
            Self::RepairCancel { session, .. } | Self::RepairRelease { session, .. } => {
                session.validate(false)?
            }
            Self::RepairReadDb1 {
                session,
                to_seq,
                max_entries,
                max_bytes,
                ..
            } => {
                session.validate(true)?;
                if *to_seq < 0 || *max_entries == 0 || *max_bytes == 0 {
                    return Err(bad());
                }
            }
            Self::RepairPinned {
                session,
                receipt,
                page_count,
                ..
            } => {
                session.validate(true)?;
                if !page(*page_count) || receipt.seq < 0 {
                    return Err(bad());
                }
                receipt
                    .validate()
                    .map_err(|e| e.with_code(Code::RpcIllegal))?;
            }
            Self::RepairReport {
                session,
                report,
                error,
                ..
            } => {
                session.validate(true)?;
                if report.is_some() == error.is_some() {
                    return Err(bad());
                }
                if let Some(r) = report {
                    validate_info(&r.info)?;
                    if r.receipt.seq < 0 {
                        return Err(bad());
                    }
                    r.receipt
                        .validate()
                        .map_err(|e| e.with_code(Code::RpcIllegal))?;
                }
            }
            Self::RepairReadDb2 { session, .. }
            | Self::RepairInstalled { session, .. }
            | Self::RepairFetch { session, .. } => session.validate(true)?,
        }
        Ok(())
    }
}
pub(crate) fn validate_packed_pages(value: &Value) -> Result<()> {
    let bad = || Error::new(Code::RpcIllegal, "repair read pages are illegal");
    let start = crate::local::field(value, "start")
        .and_then(Value::as_u64)
        .ok_or_else(bad)?;
    let count = crate::local::field(value, "count")
        .and_then(Value::as_u64)
        .ok_or_else(bad)?;
    let kinds = match crate::local::field(value, "kinds") {
        Some(Value::Binary(bytes)) => bytes.as_slice(),
        _ => return Err(bad()),
    };
    let pages = match crate::local::field(value, "pages") {
        Some(Value::Binary(bytes)) => bytes.as_slice(),
        _ => return Err(bad()),
    };
    if !(1..=0xffff_fffe).contains(&start)
        || !(1..=0xffff_fffe).contains(&count)
        || start + count - 1 > 0xffff_fffe
        || kinds.len() as u64 != count
        || pages.is_empty()
        || !pages.len().is_multiple_of(count as usize)
    {
        return Err(bad());
    }
    let page_size = pages.len() / count as usize;
    if !(512..=65536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(bad());
    }
    if kinds.iter().any(|k| *k > 3) {
        return Err(bad());
    }
    Ok(())
}
pub(crate) fn validate_info(info: &ImageInfo) -> Result<()> {
    if info.page_count == 0
        || info.page_count > 0xffff_fffe
        || info.page_size < 512
        || info.page_size > 65536
        || info.auto_vacuum > 2
    {
        return Err(Error::new(
            Code::RpcIllegal,
            "repair image dimensions are illegal",
        ));
    }
    Ok(())
}
