use super::*;

/// An older worker may advertise recursive-nix; the hub never hands it
/// a build that requires it, and still hands it one that requires a
/// feature it serves.
#[tokio::test]
async fn a_worker_advertising_recursive_nix_gets_no_build_requiring_it() {
    let state = HubState::for_test(Duration::ZERO);
    let mut clients = Vec::new();
    for feature in ["recursive-nix", "big-parallel"] {
        let replay = Arc::new(Replay::default());
        clients.push(replay.subscribe().await);
        let mut job = queued("x86_64-linux", replay);
        job.key = feature.into();
        job.features = vec![feature.into()];
        state.queue.lock().await.push_back(job);
    }
    let old = caps("x86_64-linux", &["recursive-nix", "big-parallel"]);
    let taken = state.take_job(&old, 1).await.map(|j| j.key);
    assert_eq!(taken.as_deref(), Some("big-parallel"));
    assert!(state.take_job(&old, 1).await.is_none());
}

#[test]
fn worker_caps_feature_matching() {
    let caps = WorkerCaps {
        name: "w1".into(),
        connected_at: Instant::now(),
        systems: [
            ("x86_64-linux".to_owned(), ["kvm".to_owned()].into()),
            ("aarch64-linux".to_owned(), [].into()),
        ]
        .into(),
        max_jobs: 1,
    };
    assert!(caps.serves("x86_64-linux", &[]));
    assert!(caps.serves("x86_64-linux", &["kvm".into()]));
    assert!(!caps.serves("x86_64-linux", &["kvm".into(), "uid-range".into()]));
    assert!(caps.serves("aarch64-linux", &[]));
    // emulated system must not inherit the host's kvm
    assert!(!caps.serves("aarch64-linux", &["kvm".into()]));
    assert!(!caps.serves("i686-linux", &[]));
}
