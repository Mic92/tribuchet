//! A persisted build state and usage load across versions.

use super::*;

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

#[test]
fn a_finished_state_written_before_usage_existed_still_loads() {
    let old = r#"{"phase":"finished","dedupe_key":"k","build_id":"b","exit_code":0,"error":"","outputs":[]}"#;
    let Ok(BuildState::Finished {
        usage,
        exit_code,
        run,
        ..
    }) = serde_json::from_str(old)
    else {
        panic!("old finished state did not load");
    };
    assert_eq!((exit_code, usage, run), (0, Usage::default(), None));
}

#[test]
fn a_finished_state_keeps_its_usage() {
    let u = Usage {
        wall_ms: 1500,
        cpu_usec: 2_000_000,
        peak_memory_bytes: 1 << 30,
        oom_killed: true,
        frozen_ms: 500,
    };
    let st = BuildState::Finished {
        dedupe_key: "k".into(),
        build_id: "b".into(),
        run: Some(RunId { epoch: 1, seq: 2 }),
        exit_code: 1,
        usage: u,
        error: String::new(),
        outputs: vec![],
        extras: vec![],
    };
    let json = serde_json::to_string(&st).unwrap();
    let Ok(BuildState::Finished { usage, run, .. }) = serde_json::from_str(&json) else {
        panic!("finished state did not round trip");
    };
    assert_eq!((usage, run), (u, Some(RunId { epoch: 1, seq: 2 })));
}
