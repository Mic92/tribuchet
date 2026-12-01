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
