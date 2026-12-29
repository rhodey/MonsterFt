//! Local RPCs carry the same frames in process and through shared memory.
use crate::{
    error::{Code, Error, Result},
    protocol::{ApplyCompletion, Seed},
    repair::types::{RepairInput, RepairSettings},
    storage::{Capture, Receipt},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

pub const PROCS: [&str; 2] = ["procA", "procB"];
pub const COMPONENTS: [&str; 3] = ["procA", "procB", "apply"];
pub type SendFrame = Box<dyn FnMut(&str, Bytes) -> Result<()>>;

#[derive(Clone, Debug)]
pub struct Received {
    pub from: String,
    pub frame: Bytes,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StartupRequest {
    Hello {
        cid: u64,
        #[serde(
            serialize_with = "serde_bytes::serialize",
            deserialize_with = "crate::binary::hash"
        )]
        seed: Seed,
    },
    Open {
        cid: u64,
        #[serde(rename = "firstEver", default, skip_serializing_if = "Option::is_none")]
        first_ever: Option<bool>,
        #[serde(rename = "verifyDb1", default, skip_serializing_if = "Option::is_none")]
        verify_db1: Option<bool>,
    },
    Capture {
        cid: u64,
    },
    Adopt {
        cid: u64,
    },
    Reconcile {
        cid: u64,
    },
    Ready {
        cid: u64,
    },
    Close {
        cid: u64,
    },
}
impl StartupRequest {
    pub fn cid(&self) -> u64 {
        match self {
            Self::Hello { cid, .. }
            | Self::Open { cid, .. }
            | Self::Capture { cid }
            | Self::Adopt { cid }
            | Self::Reconcile { cid }
            | Self::Ready { cid }
            | Self::Close { cid } => *cid,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum Input {
    Start {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    Tick,
    ClusterMessage {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    Append {
        #[serde(rename = "clientId")]
        client_id: u64,
        #[serde(deserialize_with = "crate::binary::many")]
        items: Vec<Bytes>,
    },
    Drain {
        #[serde(rename = "clientId")]
        client_id: u64,
    },
    ApplyResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    ApplyCommitResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    ApplyRollbackResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    #[serde(untagged)]
    Repair(RepairInput),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderedInput {
    pub cid: u64,
    pub tick_count: i64,
    pub timems: u64,
    #[serde(flatten)]
    pub input: Input,
}
impl OrderedInput {
    pub fn validate(&self) -> Result<()> {
        if self.cid < 1 || self.tick_count < 0 || self.timems > i64::MAX as u64 {
            return Err(Error::new(
                Code::RpcIllegal,
                "Proc input fields are illegal",
            ));
        }
        match &self.input {
            Input::Repair(input) => input.validate(),
            Input::Start { frame } => decode_start_frame(frame).map(|_| ()),
            Input::Append { client_id, items } if *client_id < 1 || items.is_empty() => Err(
                Error::new(Code::RpcIllegal, "Proc append fields are illegal"),
            ),
            Input::Drain { client_id } if *client_id < 1 => Err(Error::new(
                Code::RpcIllegal,
                "Proc drain clientId is illegal",
            )),
            _ => Ok(()),
        }
    }
}

pub fn decode_start_frame(frame: &[u8]) -> Result<u32> {
    let payload = crate::wire::verify_frame(frame)?;
    let reply: LocalReply =
        crate::wire::decode_payload(payload).map_err(|error| error.with_code(Code::RpcIllegal))?;
    match reply {
        LocalReply::Ack {
            cid, page_count, ..
        } => {
            if cid < 1 {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "Proc start ready cid is illegal",
                ));
            }
            page_count
                .filter(|count| (1..=0xffff_fffe).contains(count))
                .ok_or_else(|| Error::new(Code::RpcIllegal, "Proc start pageCount is illegal"))
        }
        LocalReply::Err { .. } => Err(Error::new(
            Code::RpcIllegal,
            "Proc start ready reply is illegal",
        )),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LocalReply {
    Ack {
        cid: u64,
        #[serde(rename = "tickCount", default, skip_serializing_if = "Option::is_none")]
        tick_count: Option<i64>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::binary::optional_many"
        )]
        outputs: Option<Vec<Bytes>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selection: Option<Capture>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            with = "crate::storage::optional_digest"
        )]
        state: Option<crate::storage::Digest>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt: Option<Receipt>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcomes: Option<Vec<crate::protocol::Outcome>>,
        #[serde(
            rename = "patchsetHash",
            default,
            skip_serializing_if = "Option::is_none",
            with = "crate::storage::optional_digest"
        )]
        patchset_hash: Option<crate::protocol::Hash>,
        #[serde(rename = "pageCount", default, skip_serializing_if = "Option::is_none")]
        page_count: Option<u32>,
        #[serde(
            rename = "appendTimeout",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        append_timeout: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repair: Option<RepairSettings>,
    },
    Err {
        cid: u64,
        #[serde(rename = "tickCount", default, skip_serializing_if = "Option::is_none")]
        tick_count: Option<i64>,
        #[serde(flatten)]
        error: Error,
    },
}
impl LocalReply {
    pub fn ack(cid: u64) -> Self {
        Self::Ack {
            cid,
            tick_count: None,
            outputs: None,
            selection: None,
            state: None,
            receipt: None,
            outcomes: None,
            patchset_hash: None,
            page_count: None,
            append_timeout: None,
            repair: None,
        }
    }
    pub fn cid(&self) -> u64 {
        match self {
            Self::Ack { cid, .. } | Self::Err { cid, .. } => *cid,
        }
    }
    pub fn completion(completion: ApplyCompletion) -> Self {
        Self::Ack {
            cid: completion.cid,
            tick_count: Some(completion.tick_count),
            outputs: None,
            selection: None,
            state: None,
            receipt: Some(completion.receipt),
            outcomes: Some(completion.outcomes),
            patchset_hash: Some(completion.patchset_hash),
            page_count: None,
            append_timeout: None,
            repair: None,
        }
    }
}

fn optional_cid<'de, D>(deserializer: D) -> std::result::Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<u64>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("optional u64 cid")
        }
        fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E> {
            Ok(u64::try_from(v).ok())
        }
        fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E>(self, _: &str) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_bytes<E>(self, _: &[u8]) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            while map
                .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }
    deserializer.deserialize_any(Visitor)
}

#[derive(Deserialize)]
pub(crate) struct LocalEnvelope<'a> {
    #[serde(rename = "type", default)]
    pub kind: Option<&'a str>,
    #[serde(default, deserialize_with = "optional_cid")]
    pub cid: Option<u64>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum ApplyHeader {
    Ack {
        #[serde(rename = "tickCount", default)]
        tick_count: Option<i64>,
    },
    Err {
        #[serde(rename = "tickCount", default)]
        tick_count: Option<i64>,
        #[serde(flatten)]
        error: Error,
    },
}

pub(crate) fn field<'a>(value: &'a rmpv::Value, name: &str) -> Option<&'a rmpv::Value> {
    value
        .as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(name))
        .map(|(_, v)| v)
}
pub(crate) fn kind(value: &rmpv::Value) -> Result<&str> {
    field(value, "type")
        .and_then(rmpv::Value::as_str)
        .ok_or_else(|| Error::new(Code::RpcIllegal, "message type is illegal"))
}
pub(crate) fn decode_value<T: serde::de::DeserializeOwned>(value: rmpv::Value) -> Result<T> {
    rmpv::ext::from_value(value).map_err(|e| Error::new(Code::RpcIllegal, e.to_string()))
}
