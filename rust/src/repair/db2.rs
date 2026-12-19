//! Apply's independent pinned DB2 reader; it never writes application pages.
use super::{
    pages::{Inventory, RepairImage, RepairPage},
    types::{AttemptKey, PinInfo, RepairApplyRequest, RepairSession},
};
use crate::{
    Value,
    error::{Code, Error, Result},
    protocol::Seed,
    storage,
};
use futures_util::{
    FutureExt,
    future::{LocalBoxFuture, Shared},
};
use serde::Serialize;
use std::{cell::RefCell, collections::BTreeSet, path::PathBuf, rc::Rc};

fn stopped() -> Error {
    Error::new(Code::NodeNotOpen, "repair snapshot is retired")
}
fn value<T: Serialize>(item: T) -> Result<Value> {
    crate::wire::decode_payload(&crate::wire::encode_payload(&item)?)
}
fn pages_value(pages: Vec<RepairPage>) -> Value {
    Value::Array(
        pages
            .into_iter()
            .map(|page| {
                fields(vec![
                    ("pgno", page.pgno.into()),
                    ("type", page.kind.into()),
                    ("canonical", Value::Binary(page.canonical.to_vec())),
                ])
            })
            .collect(),
    )
}
fn fields(items: Vec<(&str, Value)>) -> Value {
    Value::Map(
        items
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect(),
    )
}
fn session_value(session: &RepairSession) -> Value {
    let mut items = vec![
        ("target", Value::from(session.target.as_str())),
        ("attempt", Value::from(session.attempt.as_str())),
        ("leader", Value::from(session.leader.as_str())),
        ("term", Value::from(session.term)),
    ];
    if let Some(seq) = session.seq {
        items.push(("seq", Value::from(seq)));
    }
    if let Some(hash) = session.hash {
        items.push(("hash", Value::Binary(hash.to_vec())));
    }
    fields(items)
}
fn error_entries(error: Error) -> Vec<(Value, Value)> {
    let mut items = vec![
        ("message".into(), Value::from(error.message)),
        (
            "code".into(),
            error
                .code
                .map_or(Value::Nil, |code| Value::from(code.number())),
        ),
        (
            "sqlCode".into(),
            error.sql_code.map_or(Value::Nil, Value::from),
        ),
    ];
    if let Some(stack) = error.stack {
        items.push(("stack".into(), Value::from(stack)));
    }
    items
}
fn repair_result_value(
    cid: u64,
    session: &RepairSession,
    result: Option<Value>,
    error: Option<Error>,
) -> Value {
    let mut items = vec![
        ("cid", Value::from(cid)),
        ("session", session_value(session)),
    ];
    if let Some(result) = result {
        items.push(("result", result));
    }
    if let Some(error) = error {
        items.push(("error", Value::Map(error_entries(error))));
    }
    fields(items)
}
type InventoryWork = Shared<LocalBoxFuture<'static, Result<Inventory>>>;
struct Snapshot {
    session: RepairSession,
    pages: u32,
    image: RepairImage,
    info: PinInfo,
    inventory: RefCell<Option<InventoryWork>>,
}
#[derive(Default)]
struct State {
    snapshot: Option<Rc<Snapshot>>,
    retired: BTreeSet<AttemptKey>,
}
#[derive(Clone)]
pub struct RepairDb2 {
    path: PathBuf,
    state: Rc<RefCell<State>>,
}
pub struct Dispatch {
    pub reply: Value,
    pub completion: Option<LocalBoxFuture<'static, Option<Value>>>,
}
impl RepairDb2 {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            state: Rc::default(),
        }
    }
    pub fn close(&self) -> Result<()> {
        let snapshot = self.state.borrow_mut().snapshot.take();
        if let Some(snapshot) = snapshot {
            self.state
                .borrow_mut()
                .retired
                .insert(snapshot.session.key());
            snapshot.image.close()?;
        }
        Ok(())
    }
    fn active(&self, snapshot: &Rc<Snapshot>) -> Result<()> {
        if self
            .state
            .borrow()
            .snapshot
            .as_ref()
            .is_some_and(|current| Rc::ptr_eq(current, snapshot))
        {
            Ok(())
        } else {
            Err(stopped())
        }
    }
    fn find(&self, session: &RepairSession) -> Result<Rc<Snapshot>> {
        let snapshot = self.state.borrow().snapshot.clone().ok_or_else(stopped)?;
        if !snapshot.session.same_attempt(session) {
            return Err(stopped());
        }
        if !snapshot.session.same_session(session) {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair snapshot boundary differs",
            ));
        }
        Ok(snapshot)
    }
    fn pin(
        &self,
        session: &RepairSession,
        receipt: &storage::Receipt,
        pages: u32,
        seed: &Seed,
        busy: bool,
    ) -> Result<PinInfo> {
        if self.state.borrow().retired.contains(&session.key()) {
            return Err(stopped());
        }
        if self.state.borrow().snapshot.is_some() {
            let snapshot = self.find(session)?;
            if snapshot.pages != pages
                || snapshot.info.receipt.seq != receipt.seq
                || snapshot.info.receipt.entry_hash != receipt.entry_hash
            {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "repair snapshot parameters differ",
                ));
            }
            return Ok(snapshot.info.clone());
        }
        if busy {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair pin overlaps unfinished Apply work",
            ));
        }
        let image = RepairImage::pin(&storage::database_paths(&self.path)?.apply, true)?;
        let read = image.with_db(|db| {
            storage::check_generation(db, "monsterft_generation", seed)?;
            storage::read_apply(db)
        })?;
        if read.seq != receipt.seq || read.entry_hash != receipt.entry_hash {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair receipt coordinates differ",
            ));
        }
        let info = PinInfo {
            receipt: read,
            info: image.info(),
        };
        self.state.borrow_mut().snapshot = Some(Rc::new(Snapshot {
            session: session.clone(),
            pages,
            image,
            info: info.clone(),
            inventory: RefCell::new(None),
        }));
        Ok(info)
    }
    pub fn release(&self, session: &RepairSession) -> Result<()> {
        self.state.borrow_mut().retired.insert(session.key());
        let matches = self
            .state
            .borrow()
            .snapshot
            .as_ref()
            .is_some_and(|snapshot| snapshot.session.same_attempt(session));
        if matches {
            self.close()?;
        }
        Ok(())
    }
    fn inventory(&self, snapshot: Rc<Snapshot>) -> InventoryWork {
        if let Some(work) = snapshot.inventory.borrow().clone() {
            return work;
        }
        let state = Rc::downgrade(&self.state);
        let source = Rc::downgrade(&snapshot);
        let image = snapshot.image.clone();
        let pages = snapshot.pages;
        let work = async move {
            let check = || {
                let state = state.upgrade().ok_or_else(stopped)?;
                let source = source.upgrade().ok_or_else(stopped)?;
                if state
                    .borrow()
                    .snapshot
                    .as_ref()
                    .is_some_and(|current| Rc::ptr_eq(current, &source))
                {
                    Ok(())
                } else {
                    Err(stopped())
                }
            };
            image.inventory(pages, &check).await
        }
        .boxed_local()
        .shared();
        *snapshot.inventory.borrow_mut() = Some(work.clone());
        work
    }
    fn read(&self, snapshot: Rc<Snapshot>, group: u32) -> Result<Vec<RepairPage>> {
        self.active(&snapshot)?;
        let page_count = snapshot.image.info().page_count;
        if u64::from(group) >= u64::from(page_count).div_ceil(u64::from(snapshot.pages)) {
            return Err(Error::new(
                Code::RpcIllegal,
                "Apply repair group is outside the snapshot",
            ));
        }
        let start = group * snapshot.pages + 1;
        snapshot
            .image
            .pages(start, snapshot.pages.min(page_count - start + 1))
    }
    pub fn receive(&self, request: RepairApplyRequest, seed: &Seed, busy: bool) -> Dispatch {
        let identity = request.identity();
        let is_inventory = matches!(request, RepairApplyRequest::RepairDb2Inventory { .. });
        let mut completion = None;
        let result = (|| -> Result<Value> {
            match request {
                RepairApplyRequest::RepairDb2Pin {
                    session,
                    receipt,
                    pages,
                    ..
                } => value(self.pin(&session, &receipt, pages, seed, busy)?),
                RepairApplyRequest::RepairDb2Release { session, .. } => {
                    self.release(&session)?;
                    Ok(Value::Map(vec![]))
                }
                RepairApplyRequest::RepairDb2Read { session, group, .. } => Ok(fields(vec![(
                    "pages",
                    pages_value(self.read(self.find(&session)?, group)?),
                )])),
                RepairApplyRequest::RepairDb2Inventory { session, .. } => {
                    let snapshot = self.find(&session)?;
                    let work = self.inventory(snapshot.clone());
                    let owner = self.clone();
                    let identity = identity.clone();
                    completion = Some(
                        async move {
                            let result = work.await;
                            if owner.active(&snapshot).is_err() {
                                return None;
                            }
                            let result = result.and_then(value);
                            let (result, error) = match result {
                                Ok(value) => (Some(value), None),
                                Err(error) => (None, Some(error)),
                            };
                            Some(fields(vec![
                                ("type", "repair_db2_inventory_result".into()),
                                (
                                    "reply",
                                    repair_result_value(
                                        identity.cid,
                                        &identity.session,
                                        result,
                                        error,
                                    ),
                                ),
                            ]))
                        }
                        .boxed_local(),
                    );
                    Ok(fields(vec![("accepted", true.into())]))
                }
            }
        })();
        let session = session_value(&identity.session);
        let reply = match result {
            Ok(Value::Map(mut fields)) => {
                fields.push(("type".into(), "ack".into()));
                fields.push(("cid".into(), identity.cid.into()));
                if !is_inventory {
                    fields.push(("session".into(), session));
                }
                Value::Map(fields)
            }
            Ok(_) => unreachable!(),
            Err(error) => {
                let mut reply = error_entries(error);
                reply.push(("type".into(), "err".into()));
                reply.push(("cid".into(), identity.cid.into()));
                reply.push(("session".into(), session));
                Value::Map(reply)
            }
        };
        Dispatch { reply, completion }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repair::types::RepairResult;

    #[test]
    fn manual_repair_values_match_serde_without_panicking() {
        let session = RepairSession {
            target: "c".into(),
            attempt: "a".repeat(32),
            leader: "a".into(),
            term: 3,
            seq: Some(9),
            hash: Some([7; 16]),
        };
        assert_eq!(session_value(&session), value(&session).unwrap());

        let mut error = Error::new(Code::RepairFailed, "boom");
        error.sql_code = Some(11);
        error.stack = Some("trace".into());
        assert_eq!(
            Value::Map(error_entries(error.clone())),
            value(error.clone()).unwrap()
        );

        let result = RepairResult {
            cid: 42,
            session: session.clone(),
            result: Some(fields(vec![("ok", true.into())])),
            error: None,
        };
        assert_eq!(
            repair_result_value(
                result.cid,
                &result.session,
                result.result.clone(),
                result.error.clone(),
            ),
            value(result).unwrap()
        );

        let err_result = RepairResult {
            cid: 43,
            session: session.clone(),
            result: None,
            error: Some(error),
        };
        assert_eq!(
            repair_result_value(
                err_result.cid,
                &err_result.session,
                err_result.result.clone(),
                err_result.error.clone(),
            ),
            value(err_result).unwrap()
        );
    }
}
