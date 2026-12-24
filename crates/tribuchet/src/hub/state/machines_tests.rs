//! The machines file the hub keeps beside its nix.conf fragment.

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config::NixConfig;
use crate::hub::CapsGuard;
use crate::hub::state::{HubState, WorkerCaps};

/// A hub whose fragment is in `dir`, and the path of its machines file.
fn hub(dir: &Path) -> (Arc<HubState>, PathBuf) {
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.nix_config = Some(NixConfig {
        path: dir.join("nix.conf"),
        attach_program: "/attach".into(),
        oversubscribe_percent: 150,
        max_jobs_cap: 256,
    });
    (Arc::new(state), dir.join("nix.conf.machines.json"))
}

fn caps(name: &str, system: &str, features: &[&str], max_jobs: u32) -> WorkerCaps {
    let features = features.iter().map(|f| (*f).to_owned()).collect();
    WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [(system.to_owned(), features)].into(),
        max_jobs,
    }
}

/// Each connected session is one machine, ordered by worker name and
/// then by session: its features for each system, and its job slots
/// scaled by the percent, at least 1 and at most the cap.
#[test]
fn sessions_are_machines_with_scaled_job_slots() {
    let dir = tempfile::tempdir().unwrap();
    let (state, file) = hub(dir.path());
    let mut both = caps("b", "x86_64-linux", &["kvm", "big-parallel"], 3);
    both.systems.insert("i686-linux".to_owned(), HashSet::new());
    let _both = CapsGuard::new(state.clone(), both);
    let _idle = CapsGuard::new(state.clone(), caps("a", "aarch64-linux", &[], 0));
    let _wide = CapsGuard::new(state, caps("a", "aarch64-linux", &[], 1000));

    let arm = r#""systems":{"aarch64-linux":[]}"#;
    let x86 = r#""systems":{"i686-linux":[],"x86_64-linux":["big-parallel","kvm"]}"#;
    let want = format!(r#"[{{"jobs":1,{arm}}},{{"jobs":256,{arm}}},{{"jobs":4,{x86}}}]"#);
    let want = format!("{{\"machines\":{want}}}\n");
    let machines = fs::read_to_string(file).unwrap_or_default();
    assert_eq!(machines, want, "three sessions");
}

/// The file follows the sessions: written at a registration, left as
/// it is while its text does not change, written again at a session's end.
#[test]
fn the_file_follows_the_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let (state, file) = hub(dir.path());
    let worker = CapsGuard::new(state.clone(), caps("w", "x86_64-linux", &["kvm"], 2));
    let machines = fs::read_to_string(&file).unwrap_or_default();
    let want = r#"{"machines":[{"jobs":3,"systems":{"x86_64-linux":["kvm"]}}]}"#;
    assert_eq!(machines.trim_end(), want, "a worker is connected");
    let fragment = fs::read_to_string(dir.path().join("nix.conf")).unwrap_or_default();
    assert!(
        fragment.starts_with("external-builders = "),
        "the fragment too"
    );

    let written = fs::metadata(&file).unwrap().ino();
    state.regen_nix_config();
    let kept = fs::metadata(&file).unwrap().ino();
    assert_eq!(kept, written, "nothing changed");

    let idle = CapsGuard::new(state, caps("w", "x86_64-linux", &["kvm"], 0));
    let machines = fs::read_to_string(&file).unwrap_or_default();
    let kvm = r#""systems":{"x86_64-linux":["kvm"]}"#;
    let two = format!(r#"{{"machines":[{{"jobs":3,{kvm}}},{{"jobs":1,{kvm}}}]}}"#);
    assert_eq!(machines.trim_end(), two, "two machines");

    drop(idle);
    drop(worker);
    let machines = fs::read_to_string(&file).unwrap_or_default();
    assert_eq!(machines, "{\"machines\":[]}\n", "the worker left");
}
