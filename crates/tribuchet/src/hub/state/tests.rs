use tokio::time::timeout;

use super::*;

impl HubState {
    pub(in crate::hub) fn for_test(worker_grace: Duration) -> Self {
        let dir = Box::leak(Box::new(tempfile::tempdir().unwrap()));
        let cache = ChunkCache::open(dir.path().to_path_buf(), 1 << 20).unwrap();
        Self::new(worker_grace, None, Arc::new(cache))
    }

    /// Once the queue holds more than `before` builds. An answered
    /// submission is pushed by a task of its own, after its sources
    /// lookup, which then wakes the queue's waiters. The lookup ends by
    /// DAEMON_ANSWER from its own start, which may precede this wait's by
    /// a round trip: twice that bound outlasts any push that comes.
    pub(in crate::hub) async fn pushed_past(&self, before: usize) {
        let queued = async {
            loop {
                let pushed = self.notify.notified();
                tokio::pin!(pushed);
                pushed.as_mut().enable();
                if self.queue.lock().await.len() > before {
                    return;
                }
                pushed.await;
            }
        };
        assert!(
            timeout(2 * DAEMON_ANSWER, queued).await.is_ok(),
            "not queued"
        );
    }
}

fn queued(system: &str, replay: Arc<Replay>) -> Job {
    Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest {
            system: system.into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        path: Duration::ZERO,
        sources: None,
        replay,
        listing: StdMutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    }
}

#[tokio::test]
async fn queued_job_survives_worker_restart_within_grace() {
    let mut state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    Arc::get_mut(&mut state).unwrap().started_at =
        Instant::now().checked_sub(Duration::from_mins(1)).unwrap();
    let replay = Arc::new(Replay::default());
    let _rx = replay.subscribe().await;
    state
        .queue
        .lock()
        .await
        .push_back(queued("x86_64-linux", replay));
    state.record_departed(caps("x86_64-linux", &[]));
    state.fail_unservable().await;
    assert_eq!(state.queue.lock().await.len(), 1);
}

#[tokio::test]
async fn take_job_leaves_held_keys_to_their_holder() {
    let state = HubState::for_test(Duration::ZERO);
    let replay = Arc::new(Replay::default());
    let _rx = replay.subscribe().await;
    state
        .queue
        .lock()
        .await
        .push_back(queued("x86_64-linux", replay));
    state
        .held
        .lock()
        .unwrap()
        .insert(7, ["k1".to_string()].into());
    let c = caps("x86_64-linux", &[]);
    assert!(state.take_job(&c, 8).await.is_none());
    assert!(state.take_job(&c, 7).await.is_some());
}

#[tokio::test]
async fn queued_job_fails_when_last_capable_worker_leaves() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let replay = Arc::new(Replay::default());
    state
        .queue
        .lock()
        .await
        .push_back(queued("x86_64-linux", replay.clone()));
    state.fail_unservable().await;
    assert!(state.queue.lock().await.is_empty());
    let mut rx = replay.subscribe().await;
    match rx.recv().await {
        Some(Ok(AttachEvent {
            event: Some(attach_event::Event::Error(e)),
        })) => assert!(e.contains("no connected worker"), "{e}"),
        other => panic!("expected error event, got {other:?}"),
    }
}

fn caps(system: &str, features: &[&str]) -> WorkerCaps {
    WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: [(
            system.to_owned(),
            features.iter().map(|f| (*f).to_owned()).collect(),
        )]
        .into(),
        max_jobs: 1,
    }
}

#[test]
fn startup_window_awaits_then_unseen_platform_declines() {
    // Within the startup window any platform is awaited (workers
    // have not re-registered yet); once it lapses a never-seen
    // platform with no departed worker declines at once.
    let within = HubState::for_test(Duration::from_secs(30));
    assert!(within.expected_deadline("aarch64-linux", &[]).is_some());
    let lapsed = HubState::for_test(Duration::ZERO);
    assert!(lapsed.expected_deadline("aarch64-linux", &[]).is_none());
}

#[test]
fn departed_worker_keeps_its_platform_expected() {
    // Past the startup window but inside the reconnect window.
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.started_at = Instant::now().checked_sub(Duration::from_mins(1)).unwrap();
    state.record_departed(caps("x86_64-linux", &["kvm"]));
    let kvm = vec!["kvm".to_owned()];
    let kvm_bp = vec!["kvm".to_owned(), "big-parallel".to_owned()];
    // The exact platform it served is still awaited.
    assert!(state.expected_deadline("x86_64-linux", &kvm).is_some());
    // A feature it never offered, or another system, is not.
    assert!(state.expected_deadline("x86_64-linux", &kvm_bp).is_none());
    assert!(state.expected_deadline("aarch64-linux", &[]).is_none());
}

#[test]
fn nix_config_union_systems_and_capped_oversubscribed_jobs() {
    let cfg = NixConfig {
        path: "/run/x".into(),
        attach_program: "/nix/store/attach".into(),
        oversubscribe_percent: 200,
        max_jobs_cap: 256,
    };
    let mut workers = HashMap::new();
    workers.insert(1, {
        let mut c = caps("x86_64-linux", &[]);
        c.max_jobs = 100;
        c
    });
    workers.insert(2, {
        let mut c = caps("aarch64-linux", &[]);
        c.max_jobs = 50;
        c
    });
    let out = render_nix_config(&workers, &cfg);
    assert!(
        out.contains(r#""systems":["aarch64-linux","x86_64-linux"]"#),
        "{out}"
    );
    assert!(out.contains(r#""program":"/nix/store/attach""#), "{out}");
    // (100 + 50) * 2 = 300, clamped to the cap.
    assert!(out.contains("max-jobs = 256\n"), "{out}");
}

#[test]
fn nix_config_json_escapes_peer_supplied_systems() {
    let cfg = NixConfig {
        path: "/run/x".into(),
        attach_program: r"/nix/store/at\tach".into(),
        oversubscribe_percent: 100,
        max_jobs_cap: 1,
    };
    let mut workers = HashMap::new();
    workers.insert(1, caps("x86_64-linux\u{2028}\"", &[]));
    let out = render_nix_config(&workers, &cfg);
    let json = out
        .strip_prefix("external-builders = ")
        .and_then(|s| s.lines().next())
        .unwrap();
    // Nix parses this as JSON; must be valid regardless of what a
    // worker registered or how the attach path is spelled.
    let v: serde_json::Value = serde_json::from_str(json).unwrap();
    assert_eq!(v[0]["systems"][0], "x86_64-linux\u{2028}\"");
    assert_eq!(v[0]["program"], r"/nix/store/at\tach");
}

#[test]
fn nix_config_without_workers_omits_max_jobs() {
    let cfg = NixConfig {
        path: "/run/x".into(),
        attach_program: "/nix/store/attach".into(),
        oversubscribe_percent: 200,
        max_jobs_cap: 256,
    };
    let out = render_nix_config(&HashMap::new(), &cfg);
    assert!(out.contains(r#""systems":[]"#), "{out}");
    // No worker -> leave max-jobs to the base nix.conf default so a
    // local fallback build is not run at the offload capacity.
    assert!(!out.contains("max-jobs"), "{out}");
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
