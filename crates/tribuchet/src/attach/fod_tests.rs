//! attach: what it sends for a fixed-output build.

use super::*;
use crate::build_json::tests::{HASH, INPUT_ADDRESSED, SRI, doc};

/// Attach sends fixed_output as build_json tells it: true only for an
/// output at the path of the hash it declares.
#[test]
fn attach_sends_fixed_output_only_for_an_output_at_its_hash() {
    let hash = serde_json::json!({"outputHash": HASH});
    let none = serde_json::json!({});
    let cases = [
        (&hash, SRI),
        (&hash, INPUT_ADDRESSED),
        (&none, INPUT_ADDRESSED),
    ];
    let sent = cases.map(|(env, out)| {
        let mut build = doc(env);
        build.outputs = [("out".to_owned(), out.to_owned())].into();
        sends_fixed_output(build.fixed_output(None))
    });
    assert_eq!(sent, [true, false, false]);
}

/// Attach sends canLocal false for any build declaring a content hash,
/// at its path or not, whatever Nix wrote; for any other, what Nix wrote.
#[test]
fn attach_sends_can_local_false_for_any_build_declaring_a_hash() {
    let told = [Some(true), Some(false), None];
    let nix = [Some(true), Some(false), None];
    let got = told.map(|t| nix.map(|n| sends_can_local(t, n)));
    let want = [[Some(false); 3], [Some(false); 3], nix];
    assert_eq!(got, want);
}

/// Only a build declaring a hash it is not at gets the line, whatever its
/// code but a decline.
#[test]
fn the_untold_hint_is_for_a_hash_at_another_path_only() {
    for code in [0, 1, DECLINE_EXIT_CODE] {
        let hinted = |told| untold_hint(told, code).is_some();
        let got = [None, Some(true), Some(false)].map(hinted);
        let want = [false, false, code != DECLINE_EXIT_CODE];
        assert_eq!(got, want, "exit code {code}");
    }
}
