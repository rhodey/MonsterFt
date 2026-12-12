use crate::error::{Code, Error};
use std::{
    cell::Cell,
    cell::RefCell,
    ops::ControlFlow,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ListenerId(u64);

fn next_listener_id() -> ListenerId {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    loop {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return ListenerId(id);
        }
    }
}

type ListenerEntry<T> = (ListenerId, Rc<RefCell<T>>);
pub(crate) struct Listeners<T>(Rc<RefCell<Vec<ListenerEntry<T>>>>);
impl<T> Clone for Listeners<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T> Default for Listeners<T> {
    fn default() -> Self {
        Self(Rc::new(RefCell::new(Vec::new())))
    }
}
impl<T> Listeners<T> {
    pub(crate) fn add(&self, listener: T) -> ListenerId {
        let id = next_listener_id();
        self.0
            .borrow_mut()
            .push((id, Rc::new(RefCell::new(listener))));
        id
    }
    pub(crate) fn clear(&self) {
        self.0.borrow_mut().clear();
    }
    pub(crate) fn remove(&self, id: ListenerId) -> bool {
        let mut entries = self.0.borrow_mut();
        let before = entries.len();
        entries.retain(|(entry_id, _)| *entry_id != id);
        entries.len() != before
    }
    fn contains(&self, id: ListenerId) -> bool {
        self.0.borrow().iter().any(|(entry_id, _)| *entry_id == id)
    }
    pub(crate) fn emit(&self, mut invoke: impl FnMut(&mut T) -> ControlFlow<()>) {
        let entries = {
            let current = self.0.borrow();
            if current.is_empty() {
                return;
            }
            current.clone()
        };
        for (id, listener) in entries {
            if !self.contains(id) {
                continue;
            }
            let Ok(mut callback) = listener.try_borrow_mut() else {
                continue;
            };
            if invoke(&mut callback).is_break() {
                break;
            }
        }
    }
}

/// Local callbacks run on the owner thread. Error listeners cannot hide each other.
#[derive(Clone, Default)]
pub struct Diagnostics {
    warnings: Listeners<ErrorListener>,
    errors: Listeners<ErrorListener>,
    closes: Listeners<CloseListener>,
}
impl Diagnostics {
    pub fn on_warn(&self, listener: impl FnMut(&Error) + 'static) -> ListenerId {
        self.warnings.add(Box::new(listener))
    }
    pub fn on_error(&self, listener: impl FnMut(&Error) + 'static) -> ListenerId {
        self.errors.add(Box::new(listener))
    }
    pub fn on_close(&self, listener: impl FnMut() + 'static) -> ListenerId {
        self.closes.add(Box::new(listener))
    }
    pub fn off(&self, id: ListenerId) -> bool {
        self.warnings.remove(id) || self.errors.remove(id) || self.closes.remove(id)
    }
    pub(crate) fn warn(&self, error: &Error, failed: impl FnMut(Error)) -> Option<Error> {
        emit_warn(&self.warnings, error, failed)
    }
    pub(crate) fn error(&self, error: &Error) {
        emit_error(&self.errors, error);
    }
    pub(crate) fn close(&self) {
        let mut errors = Vec::new();
        self.closes.emit(|listener| {
            if let Err(panic) = catch_unwind(AssertUnwindSafe(listener)) {
                errors.push(panic_error(panic));
            }
            ControlFlow::Continue(())
        });
        for error in errors {
            self.error(&error);
        }
    }
}

pub(crate) type ErrorListener = Box<dyn FnMut(&Error)>;
type CloseListener = Box<dyn FnMut()>;

/// Let the owner stop and report each failed listener before invoking the next.
pub(crate) fn emit_warn(
    listeners: &Listeners<ErrorListener>,
    error: &Error,
    mut failed: impl FnMut(Error),
) -> Option<Error> {
    let mut failure = None;
    listeners.emit(|listener| {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| listener(error))) {
            let error = panic_error(panic);
            failure.get_or_insert_with(|| error.clone());
            failed(error);
        }
        ControlFlow::Continue(())
    });
    failure
}

pub(crate) fn emit_error(listeners: &Listeners<ErrorListener>, error: &Error) {
    listeners.emit(|listener| {
        let _ = catch_unwind(AssertUnwindSafe(|| listener(error)));
        ControlFlow::Continue(())
    });
}

/// Owner-thread cancellation observed at execution boundaries. This handle is !Send.
#[derive(Default)]
struct StopState {
    stopped: Cell<bool>,
    changed: tokio::sync::Notify,
}
#[derive(Clone, Default)]
pub struct StopHandle(Rc<StopState>);
impl StopHandle {
    pub fn stop(&self) {
        if !self.0.stopped.replace(true) {
            self.0.changed.notify_waiters();
        }
    }
    pub fn is_stopped(&self) -> bool {
        self.0.stopped.get()
    }
    pub async fn stopped(&self) {
        let notified = self.0.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_stopped() {
            notified.await;
        }
    }
}

pub(crate) fn panic_error(panic: Box<dyn std::any::Any + Send>) -> Error {
    let message = if let Some(s) = panic.downcast_ref::<String>() {
        s.as_str()
    } else if let Some(s) = panic.downcast_ref::<&str>() {
        s
    } else {
        "non-string panic"
    };
    Error::new(
        Code::MonsterIllegal,
        format!("component panicked: {message}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn diagnostics_off_and_reentrant_mutations() {
        let diag = Diagnostics::default();
        let hits = Rc::new(RefCell::new(Vec::<&'static str>::new()));
        let second_id = Rc::new(Cell::new(None::<ListenerId>));
        let added = hits.clone();
        let nested_diag = diag.clone();
        let target = second_id.clone();

        let id1 = diag.on_error(move |_| {
            added.borrow_mut().push("first");
            if let Some(id) = target.get() {
                assert!(nested_diag.off(id));
                assert!(!nested_diag.off(id));
            }
            let hits_late = added.clone();
            nested_diag.on_error(move |_| hits_late.borrow_mut().push("late"));
        });
        let hits2 = hits.clone();
        let id2 = diag.on_error(move |_| hits2.borrow_mut().push("second"));
        second_id.set(Some(id2));

        let err = Error::new(Code::Other(1), "boom");
        diag.error(&err);
        // `id2` was removed during `id1`, and `late` was added during emit (runs next time).
        assert_eq!(*hits.borrow(), vec!["first"]);

        assert!(diag.off(id1));
        assert!(!diag.off(id1));
        hits.borrow_mut().clear();
        diag.error(&err);
        assert_eq!(*hits.borrow(), vec!["late"]);

        let warn_id = diag.on_warn(|_| {});
        let close_hits = Rc::new(Cell::new(0));
        let count = close_hits.clone();
        let close_id = diag.on_close(move || count.set(count.get() + 1));
        assert!(diag.off(warn_id));
        assert!(diag.off(close_id));
        diag.warn(&err, |_| {});
        diag.close();
        assert_eq!(close_hits.get(), 0);
    }
}
