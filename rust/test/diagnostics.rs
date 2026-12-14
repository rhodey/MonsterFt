use bytes::Bytes;
use monsterft::{
    diagnostics::ListenerId,
    proc::{Options, Proc},
    storage::ProcRole,
};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};
use tempfile::tempdir;

#[test]
fn diagnostics_off_and_reentrant_mutations() {
    let dir = tempdir().unwrap();
    let mut proc = Proc::new(
        ProcRole::A,
        "a",
        vec!["a".into(), "b".into(), "c".into()],
        Box::new(|_, _| Ok(())),
        dir.path().join("db"),
        Options::default(),
    )
    .unwrap();
    let diag = proc.diagnostics.clone();

    let warn_hits = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let second_warn_id = Rc::new(Cell::new(None::<ListenerId>));
    let added = warn_hits.clone();
    let nested_diag = diag.clone();
    let target = second_warn_id.clone();

    let id1 = diag.on_warn(move |_| {
        added.borrow_mut().push("first");
        if let Some(id) = target.get() {
            assert!(nested_diag.off(id));
            assert!(!nested_diag.off(id));
        }
        let hits_late = added.clone();
        nested_diag.on_warn(move |_| hits_late.borrow_mut().push("late"));
    });
    let hits2 = warn_hits.clone();
    let id2 = diag.on_warn(move |_| hits2.borrow_mut().push("second"));
    second_warn_id.set(Some(id2));

    // Unexpected sender triggers `Diagnostics::warn` on an unopened Proc.
    proc.on_receive(Bytes::new(), "other");
    // `id2` was removed during `id1`, and `late` was added during emit (runs next time).
    assert_eq!(*warn_hits.borrow(), vec!["first"]);

    assert!(diag.off(id1));
    assert!(!diag.off(id1));
    warn_hits.borrow_mut().clear();
    proc.on_receive(Bytes::new(), "other");
    assert_eq!(*warn_hits.borrow(), vec!["late"]);

    let err_hits = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let second_err_id = Rc::new(Cell::new(None::<ListenerId>));
    let self_err_id = Rc::new(Cell::new(None::<ListenerId>));
    let err_added = err_hits.clone();
    let nested_err_diag = diag.clone();
    let target_err = second_err_id.clone();
    let self_err = self_err_id.clone();

    let err_id1 = diag.on_error(move |_| {
        err_added.borrow_mut().push("first");
        if let Some(id) = target_err.get() {
            assert!(nested_err_diag.off(id));
            assert!(!nested_err_diag.off(id));
        }
        if let Some(id) = self_err.get() {
            assert!(nested_err_diag.off(id));
            assert!(!nested_err_diag.off(id));
        }
        let hits_late = err_added.clone();
        nested_err_diag.on_error(move |_| hits_late.borrow_mut().push("late"));
    });
    self_err_id.set(Some(err_id1));
    let err_hits2 = err_hits.clone();
    let err_id2 = diag.on_error(move |_| err_hits2.borrow_mut().push("second"));
    second_err_id.set(Some(err_id2));

    let close_hits = Rc::new(Cell::new(0));
    let count = close_hits.clone();
    let close_id = diag.on_close(move || count.set(count.get() + 1));
    assert!(diag.off(close_id));
    assert!(!diag.off(close_id));
    diag.on_close(|| panic!("boom1"));
    diag.on_close(|| panic!("boom2"));

    proc.close().unwrap();
    assert_eq!(close_hits.get(), 0);
    assert_eq!(*err_hits.borrow(), vec!["first", "late"]);
}
