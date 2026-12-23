//! A build's frozen time, from the agent's exit notice to the hub.

use sandbox_proto::agent::ExitNotice;

use super::*;
use crate::proto::BuildUsage;

/// A result persisted before frozen time was kept loads with none,
/// and the agent's count reaches the worker's message to the hub.
#[test]
fn frozen_time_is_carried_and_none_in_an_older_result() {
    let old = r#"{"wall_ms":9,"cpu_usec":0,"peak_memory_bytes":0,"oom_killed":false}"#;
    let loaded: Usage = serde_json::from_str(old).expect("an older usage did not load");
    assert_eq!((loaded.wall_ms, loaded.frozen_ms), (9, 0));
    let notice = ExitNotice {
        frozen_ms: 500,
        ..Default::default()
    };
    let kept = Usage::from(notice);
    assert_eq!(kept.frozen_ms, 500, "lost from the agent's notice");
    let sent = BuildUsage::from(kept);
    assert_eq!(sent.frozen_ms, 500, "lost from the worker's message");
}
