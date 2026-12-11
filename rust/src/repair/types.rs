//! Repair messages and configuration shared by the existing owners.
use super::pages::{ImageInfo, RepairPage};
use crate::{
    Value,
    error::{Code, Error, Result},
    protocol::Hash,
    storage::Receipt,
};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RepairOptions {
    pub pages: u32,
    pub timeout: u64,
}
impl Default for RepairOptions {
    fn default() -> Self {
        Self {
            pages: 256,
            timeout: 600_000,
        }
    }
}
impl RepairOptions {
    pub fn validate(&self) -> Result<()> {
        if self.pages > 0xffff_fffe
            || self.timeout > i64::MAX as u64
            || (self.pages == 0) != (self.timeout == 0)
        {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "repairPages and repairTimeout must both be positive or both zero",
            ));
        }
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
            || !is_cid(&self.attempt)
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
pub fn is_cid(cid: &str) -> bool {
    cid.len() >= 32
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairBoundary {
    pub seq: i64,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub hash: Hash,
    pub receipt: Receipt,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TargetInventory {
    #[serde(flatten)]
    pub info: ImageInfo,
    #[serde(with = "super::pages::hashes")]
    pub hashes: Vec<Hash>,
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
    pub db1: ImageInfo,
    pub db2: Db2Info,
    pub groups: Vec<u32>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairResult {
    pub cid: String,
    pub session: RepairSession,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Error>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairIdentity {
    pub cid: String,
    pub session: RepairSession,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InventoryResult {
    pub page_count: u32,
    #[serde(with = "super::pages::hashes")]
    pub hashes: Vec<Hash>,
}
#[derive(Deserialize)]
struct ReadResult {
    pages: Vec<RepairPage>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairInput {
    RepairDb1PrepareFinish { reply: RepairIdentity },
    RepairDb2PinResult { reply: RepairResult },
    RepairDb2InventoryResult { reply: RepairResult },
    RepairDb2ReadResult { reply: RepairResult },
    RepairDb2ReleaseResult { reply: RepairResult },
}
impl RepairInput {
    pub fn validate(&self) -> Result<()> {
        if let Self::RepairDb1PrepareFinish { reply } = self {
            if !is_cid(&reply.cid) {
                return Err(Error::new(Code::RpcIllegal, "repair CID is illegal"));
            }
            return reply.session.validate(true);
        }
        let (reply, full) = match self {
            Self::RepairDb2PinResult { reply }
            | Self::RepairDb2InventoryResult { reply }
            | Self::RepairDb2ReadResult { reply } => (reply, true),
            Self::RepairDb2ReleaseResult { reply } => (reply, false),
            _ => unreachable!(),
        };
        if !is_cid(&reply.cid) || reply.result.is_some() == reply.error.is_some() {
            return Err(Error::new(Code::RpcIllegal, "repair completion is illegal"));
        }
        reply.session.validate(full)?;
        if let Some(value) = &reply.result {
            if !value.is_map() {
                return Err(Error::new(Code::RpcIllegal, "repair result is illegal"));
            }
            match self {
                Self::RepairDb2PinResult { .. } => {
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
                Self::RepairDb2InventoryResult { .. } => {
                    let result: InventoryResult = crate::local::decode_value(value.clone())?;
                    if !(1..=0xffff_fffe).contains(&result.page_count) {
                        return Err(Error::new(
                            Code::RpcIllegal,
                            "repair inventory pageCount is illegal",
                        ));
                    }
                }
                Self::RepairDb2ReadResult { .. } => {
                    let result: ReadResult = crate::local::decode_value(value.clone())?;
                    validate_pages(&result.pages)?;
                }
                Self::RepairDb2ReleaseResult { .. } => {}
                Self::RepairDb1PrepareFinish { .. } => unreachable!(),
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairApplyRequest {
    RepairDb2Pin {
        cid: String,
        session: RepairSession,
        receipt: Receipt,
        pages: u32,
    },
    RepairDb2Inventory {
        cid: String,
        session: RepairSession,
    },
    RepairDb2Read {
        cid: String,
        session: RepairSession,
        group: u32,
    },
    RepairDb2Release {
        cid: String,
        session: RepairSession,
    },
}
impl RepairApplyRequest {
    pub fn identity(&self) -> RepairIdentity {
        let (cid, session) = match self {
            Self::RepairDb2Pin { cid, session, .. }
            | Self::RepairDb2Inventory { cid, session }
            | Self::RepairDb2Read { cid, session, .. }
            | Self::RepairDb2Release { cid, session } => (cid, session),
        };
        RepairIdentity {
            cid: cid.clone(),
            session: session.clone(),
        }
    }
    pub fn validate(&self) -> Result<()> {
        let id = self.identity();
        if !is_cid(&id.cid) {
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
        cid: String,
    },
    RepairRequest {
        cid: String,
        term: i64,
        attempt: String,
        #[serde(rename = "repairPages")]
        repair_pages: u32,
        inventory: Option<TargetInventory>,
    },
    RepairStatus {
        cid: String,
        attempt: String,
        term: i64,
    },
    RepairReadDb1 {
        cid: String,
        session: RepairSession,
        start: u32,
        count: u32,
    },
    RepairReadDb2 {
        cid: String,
        session: RepairSession,
        group: u32,
    },
    RepairInstalled {
        cid: String,
        session: RepairSession,
    },
    RepairCancel {
        cid: String,
        session: RepairSession,
    },
    RepairRelease {
        cid: String,
        session: RepairSession,
    },
    RepairPinned {
        cid: String,
        session: RepairSession,
        receipt: Receipt,
        #[serde(rename = "pageCount")]
        page_count: u32,
    },
    RepairReport {
        cid: String,
        session: RepairSession,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        report: Option<RepairReport>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<Error>,
    },
    RepairFetch {
        cid: String,
        session: RepairSession,
        group: u32,
    },
}
impl RepairMessage {
    pub fn cid(&self) -> &str {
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
            | Self::RepairFetch { cid, .. } => cid,
        }
    }
    pub fn validate(&self) -> Result<()> {
        let bad = || Error::new(Code::RpcIllegal, "repair request is illegal");
        if !is_cid(self.cid()) {
            return Err(bad());
        }
        let page = |p: u32| p > 0 && p <= 0xffff_fffe;
        match self {
            Self::RepairDiscover { .. } => {}
            Self::RepairRequest {
                term,
                attempt,
                repair_pages,
                inventory,
                ..
            } => {
                if *term < 0 || !is_cid(attempt) || !page(*repair_pages) {
                    return Err(bad());
                }
                if let Some(i) = inventory {
                    validate_info(&i.info)?;
                }
            }
            Self::RepairStatus { term, attempt, .. } => {
                if *term < 0 || !is_cid(attempt) {
                    return Err(bad());
                }
            }
            Self::RepairCancel { session, .. } | Self::RepairRelease { session, .. } => {
                session.validate(false)?
            }
            Self::RepairReadDb1 {
                session,
                start,
                count,
                ..
            } => {
                session.validate(true)?;
                if !page(*start) || !page(*count) {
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
fn validate_pages(pages: &[RepairPage]) -> Result<()> {
    if pages
        .iter()
        .any(|p| !(1..=0xffff_fffe).contains(&p.pgno) || p.kind > 3)
    {
        return Err(Error::new(
            Code::RpcIllegal,
            "repair read pages are illegal",
        ));
    }
    Ok(())
}
pub(crate) fn validate_repair_pages(value: &Value) -> Result<()> {
    let pages: Vec<RepairPage> = crate::local::decode_value(value.clone())?;
    validate_pages(&pages)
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
