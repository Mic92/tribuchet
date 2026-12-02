//! The shadow beside the hub: what becomes of it when its core fails.

use std::sync::Arc;

use super::{Shadow, Sys};
use crate::hub::testlog;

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
