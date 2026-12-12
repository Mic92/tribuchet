//! A running build's persisted state.

use std::fs;
use std::path::PathBuf;

use super::{BuildState, ResumeState, sandbox};
use crate::proto::RunId;

/// persist() serializes through a borrowing mirror of BuildState.
#[test]
fn persisted_running_state_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let st = ResumeState {
        dedupe_key: "k".into(),
        build_id: "b1".into(),
        run: Some(RunId { epoch: 3, seq: 4 }),
        pid: 42,
        spec: sandbox::SandboxSpec::default(),
        started_unix: 5,
        deadline_unix: Some(7),
        max_silent_secs: 60,
        agent_socket: PathBuf::from("/run/agent.sock"),
        producer: false,
    };
    st.persist(dir.path()).unwrap();
    let json = fs::read_to_string(dir.path().join("state.json")).unwrap();
    let BuildState::Running(back) = serde_json::from_str(&json).unwrap() else {
        panic!("expected Running");
    };
    assert_eq!((back.build_id.as_str(), back.run), ("b1", st.run));
    assert_eq!(back.agent_socket, st.agent_socket);
    assert_eq!(back.deadline_unix, Some(7));
    assert!(json.contains(r#""deadline_unix":7,"#), "{json}");
    assert_eq!(back.max_silent_secs, 60);
    assert_eq!(back.started_unix, 5);
    // A state persisted before the field existed is one without it.
    let old = json.replace(r#""max_silent_secs":60,"#, "");
    assert_ne!(old, json);
    let older = old.replace(r#""started_unix":5,"#, "");
    assert_ne!(older, old);
    let BuildState::Running(back) = serde_json::from_str(&older).unwrap() else {
        panic!("expected Running");
    };
    assert_eq!(back.max_silent_secs, 0);
    assert_eq!(back.started_unix, 0);
}
