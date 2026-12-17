//! The shadow beside the hub: what becomes of it when its core fails.

use std::io;
use std::sync::{Arc, Mutex};

use super::{Shadow, Sys};
use crate::hub::testlog;
use crate::proto::{HeldRun, Register, RunId, SystemCaps};

/// A panic in the core turns the shadow off for good: the core runs no
/// more, and the hub's calls into it still answer.
#[test]
fn a_panic_in_the_core_turns_the_shadow_off() {
    testlog::capture();
    let shadow = Arc::new(Shadow::default());
    shadow.with(|_| panic!("planted"));
    testlog::line("the semantic core panicked");
    let mut ran = false;
    shadow.with(|_| ran = true);
    assert!(!ran, "the core ran after it panicked");
    let sys: Sys = ("x86_64-linux", &[]);
    let client = shadow.submit(&"0".repeat(64), sys, true);
    assert_ne!(client.id, 0, "no number for a client");
}

/// A dedupe key the core maps to `i`.
fn key_of(i: u64) -> String {
    format!("{i:08x}{}", "0".repeat(56))
}

/// An assignment no worker answered is held while its build waits and
/// freed as the build ends, its last client gone: no Place can follow it.
/// One of a key with no build waiting is not held at all.
#[test]
fn an_unanswered_assignment_is_freed_as_its_build_ends() {
    let shadow = Arc::new(Shadow::default());
    let sys: Sys = ("x86_64-linux", &[]);
    let client = shadow.submit(&key_of(0), sys, false);
    shadow.assigned(&RunId { epoch: 1, seq: 1 }, &key_of(0), "w");
    shadow.assigned(&RunId { epoch: 1, seq: 2 }, &key_of(1), "w");
    assert_eq!(shadow.pending(), 2, "held: the run and its key");
    drop(client);
    assert_eq!(shadow.pending(), 0);
}

/// A divergence is logged once the shadow's lock is let go, and says how
/// many runs a Register held, not which. Here the core refuses to adopt a
/// run it never heard of.
#[test]
fn a_divergence_is_logged_short_and_outside_the_shadows_lock() {
    testlog::capture();
    let shadow = Arc::new(Shadow::default());
    let sys: Sys = ("x86_64-linux", &[]);
    let _client = shadow.submit(&key_of(0), sys, false);
    let held = (0..1000).map(|i| HeldRun {
        run: Some(RunId { epoch: 1, seq: i }),
        dedupe_key: key_of(i),
        ..HeldRun::default()
    });
    let r = Register {
        worker_name: "w".into(),
        held: held.collect(),
        ..Register::default()
    };
    // The second Register finds the runs the first one held.
    shadow.register(&r);
    shadow.register(&r);
    let unknown = RunId { epoch: 2, seq: 0 };
    let busy = Arc::new(Mutex::new(Vec::new()));
    let (s, b) = (shadow.clone(), busy.clone());
    let sub = tracing_subscriber::fmt()
        .with_writer(move || {
            b.lock().unwrap().push(s.busy());
            io::sink()
        })
        .finish();
    tracing::subscriber::with_default(sub, || shadow.resumed(None, Some(&unknown), &key_of(0)));
    let busy = busy.lock().unwrap().clone();
    assert!(!busy.is_empty() && !busy.contains(&true), "{busy:?}");
    shadow.resumed(None, Some(&unknown), &key_of(0));
    let line = testlog::line("shadow divergence");
    assert!(line.contains("held: 1000"), "{line}");
    assert!(line.len() < 4096, "{} bytes", line.len());
}

/// A run its worker lost (its Register says so) ended with no known
/// cause, though the hub never heard it start, having heard its Need or
/// nothing at all: the core runs its key alone.
#[test]
fn a_run_its_worker_lost_isolates_its_key() {
    let sys: Sys = ("x86_64-linux", &[]);
    let r = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        ..Register::default()
    };
    for need in [true, false] {
        let shadow = Arc::new(Shadow::default());
        let _client = shadow.submit(&key_of(0), sys, false);
        shadow.register(&r);
        let run = RunId { epoch: 1, seq: 1 };
        shadow.assigned(&run, &key_of(0), "w");
        if need {
            shadow.need(Some(&run));
        }
        let lost = vec![run];
        shadow.register(&Register { lost, ..r.clone() });
        assert_eq!(shadow.isolated(&key_of(0)), Some(true), "need: {need}");
    }
}
