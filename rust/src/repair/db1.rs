//! Each Proc's independent pinned donation reader and streamed DB1 digest.
use super::{
    pages::{Db1Batch, Db1Complete, ImageInfo, PageDigest, RepairImage, create_db1_digest},
    types::{AttemptKey, RepairSession},
};
use crate::error::{Code, Error, Result};
use futures_util::{FutureExt, future::LocalBoxFuture};
use std::{
    cell::RefCell,
    collections::BTreeSet,
    path::{Path, PathBuf},
    rc::Rc,
};

struct State {
    session: RepairSession,
    image: Option<RepairImage>,
    error: Option<Error>,
    preparation: Option<Result<ImageInfo>>,
    digest: Option<PageDigest>,
    next: u32,
    last: Option<(u32, u32, Db1Batch)>,
}
struct Inner {
    path: PathBuf,
    active: Option<Rc<RefCell<State>>>,
    retired: BTreeSet<AttemptKey>,
}

#[derive(Clone)]
pub struct RepairDb1 {
    inner: Rc<RefCell<Inner>>,
}

impl RepairDb1 {
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            inner: Rc::new(RefCell::new(Inner {
                path: path.as_ref().to_owned(),
                active: None,
                retired: BTreeSet::new(),
            })),
        }
    }

    pub fn pin(&self, session: RepairSession) -> Result<()> {
        if self.inner.borrow().retired.contains(&session.key()) {
            return Ok(());
        }
        self.close()?;
        let result = RepairImage::pin(&self.inner.borrow().path, false);
        let (image, error) = match result {
            Ok(image) => (Some(image), None),
            Err(error) => (None, Some(error)),
        };
        self.inner.borrow_mut().active = Some(Rc::new(RefCell::new(State {
            session,
            image,
            error,
            preparation: None,
            digest: None,
            next: 1,
            last: None,
        })));
        Ok(())
    }

    pub fn close(&self) -> Result<()> {
        let state = self.inner.borrow_mut().active.take();
        if let Some(state) = state
            && let Some(image) = &state.borrow().image
        {
            image.close()?;
        }
        Ok(())
    }

    pub fn release(&self, session: &RepairSession) -> Result<()> {
        self.inner.borrow_mut().retired.insert(session.key());
        let matching = self
            .inner
            .borrow()
            .active
            .as_ref()
            .is_some_and(|state| state.borrow().session.same_attempt(session));
        if matching {
            self.close()?;
        }
        Ok(())
    }

    // The Proc ACKs acceptance first, then awaits this outside its ordered input.
    // A true completion means it should send repair_db1_prepare_result; the
    // actual result remains here until the ordered finish input consumes it.
    pub fn prepare(&self, session: &RepairSession) -> LocalBoxFuture<'static, bool> {
        let helper = self.clone();
        let state = self
            .inner
            .borrow()
            .active
            .as_ref()
            .filter(|state| state.borrow().session.same_session(session))
            .cloned();
        async move {
            let Some(state) = state else {
                return false;
            };
            let current = || {
                if helper
                    .inner
                    .borrow()
                    .active
                    .as_ref()
                    .is_some_and(|active| Rc::ptr_eq(active, &state))
                {
                    Ok(())
                } else {
                    Err(Error::new(
                        Code::RepairFailed,
                        "DB1 repair snapshot is unavailable",
                    ))
                }
            };
            let outcome = async {
                current()?;
                if let Some(error) = &state.borrow().error {
                    return Err(error.clone());
                }
                let image = state.borrow().image.as_ref().unwrap().clone();
                image.prepare(&current).await?;
                current()?;
                let info = image.info();
                let mut state = state.borrow_mut();
                state
                    .digest
                    .get_or_insert_with(|| create_db1_digest(info.page_size, info.page_count));
                Ok(info)
            }
            .await;
            if current().is_err() {
                return false;
            }
            state.borrow_mut().preparation = Some(outcome);
            true
        }
        .boxed_local()
    }

    pub fn finish_prepare(&self) -> Option<Result<ImageInfo>> {
        self.inner
            .borrow()
            .active
            .as_ref()?
            .borrow_mut()
            .preparation
            .take()
    }

    pub fn read(&self, session: &RepairSession, start: u32, count: u32) -> Result<Db1Batch> {
        let active = self
            .inner
            .borrow()
            .active
            .clone()
            .filter(|state| state.borrow().session.same_session(session))
            .ok_or_else(|| Error::new(Code::RepairFailed, "DB1 repair snapshot is unavailable"))?;
        let mut state = active.borrow_mut();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        let image = state.image.as_ref().unwrap();
        let info = image.info();
        if start < 1
            || count < 1
            || u64::from(start) + u64::from(count) - 1 > u64::from(info.page_count)
        {
            return Err(Error::new(
                Code::RpcIllegal,
                "DB1 repair page range is illegal",
            ));
        }
        if let Some((old_start, old_count, result)) = &state.last
            && *old_start == start
            && *old_count == count
        {
            return Ok(result.clone());
        }
        if start != state.next {
            return Err(Error::new(
                Code::RpcIllegal,
                "DB1 repair stream is out of order",
            ));
        }
        let pages = image.pages(start, count)?;
        let digest = state
            .digest
            .as_mut()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "DB1 repair image is not prepared"))?;
        for page in &pages {
            digest.update(page)?;
        }
        let next = start + count;
        let complete = if next > info.page_count {
            Some(Db1Complete {
                page_count: info.page_count,
                digest: digest.digest()?,
            })
        } else {
            None
        };
        let result = Db1Batch { pages, complete };
        state.next = next;
        state.last = Some((start, count, result.clone()));
        Ok(result)
    }
}
