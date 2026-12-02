use super::*;
use crate::hub::testlog;
use std::collections::BTreeMap;
use std::time::Duration;

/// 32-char base32 hash part for synthetic store paths.
const H: &str = "00000000000000000000000000000000";

fn base_request() -> BuildRequest {
    BuildRequest {
        system: "x86_64-linux".into(),
        builder: format!("/nix/store/{H}-bash/bin/bash"),
        args: vec!["-c".into(), "true".into()],
        env: BTreeMap::default(),
        outputs: [("out".to_string(), format!("/nix/store/{H}-out"))].into(),
        input_paths: vec![format!("/nix/store/{H}-dep")],
        tmp_dir_in_sandbox: "/build".into(),
        store_dir: "/nix/store".into(),
        ..Default::default()
    }
}

#[test]
fn request_validation() {
    assert!(validate_request(&base_request()).is_ok());

    let mut req = base_request();
    req.store_dir = "/etc".into();
    req.input_paths = vec!["/etc/shadow".into()];
    req.outputs = [("out".to_string(), "/etc/out".to_string())].into();
    assert!(validate_request(&req).is_err());

    let mut req = base_request();
    req.builder = "-p".into();
    assert!(validate_request(&req).is_err());

    let mut req = base_request();
    req.tmp_dir_in_sandbox = "relative".into();
    assert!(validate_request(&req).is_err());

    // Darwin clients send the real per-build tmp dir path.
    let mut req = base_request();
    req.tmp_dir_in_sandbox = "/private/tmp/nix-build-foo.drv-0".into();
    assert!(validate_request(&req).is_ok());

    let mut req = base_request();
    req.tmp_dir_in_sandbox = "/build/../etc".into();
    assert!(validate_request(&req).is_err());

    let mut req = base_request();
    req.tmp_dir_in_sandbox = format!("/nix/store/{H}-x");
    assert!(validate_request(&req).is_err());

    let mut req = base_request();
    req.input_paths = vec![format!("/nix/store/{H}-dep"), format!("/nix/store/{H}-dep")];
    assert!(validate_request(&req).is_err());

    let mut req = base_request();
    req.outputs
        .insert("doc".into(), format!("/nix/store/{H}-out"));
    assert!(validate_request(&req).is_err());

    let mut req = base_request();
    req.outputs = [("out".to_string(), format!("/nix/store/{H}-dep"))].into();
    assert!(validate_request(&req).is_err());
}

#[test]
fn dedupe_key_binds_full_request() {
    let a = dedupe_key(&base_request(), b"");
    assert_eq!(a, dedupe_key(&base_request(), b""));
    let mut req = base_request();
    req.args = vec!["-c".into(), "false".into()];
    assert_ne!(a, dedupe_key(&req, b""));
    let mut req = base_request();
    req.env.insert("X".into(), "1".into());
    assert_ne!(a, dedupe_key(&req, b""));
    assert_ne!(a, dedupe_key(&base_request(), b"other .attrs.sh"));
    let req = BuildRequest {
        timeout_secs: 600,
        max_silent_secs: 60,
        ..base_request()
    };
    assert_eq!(a, dedupe_key(&req, b""));
    for can_local in [Some(true), Some(false)] {
        let req = BuildRequest {
            can_local,
            ..base_request()
        };
        assert_eq!(a, dedupe_key(&req, b""), "can_local {can_local:?}");
    }
}

/// A client's limit makes the build one for workers that apply
/// limits; a build without one is for any worker of its system.
#[test]
fn a_limit_requires_a_worker_that_applies_it() {
    assert!(job_features(&base_request()).is_empty());
    let mut req = base_request();
    req.timeout_secs = 600;
    assert_eq!(job_features(&req), [CLIENT_LIMITS]);
    let mut req = base_request();
    req.max_silent_secs = 60;
    assert_eq!(job_features(&req), [CLIENT_LIMITS]);
}

/// A worker for `base_request`'s system advertising `features`.
fn worker(features: &[&str]) -> WorkerCaps {
    let features = features.iter().map(|f| (*f).to_owned()).collect();
    WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), features)].into(),
        max_jobs: 1,
    }
}

/// A hub past its startup window with `workers` connected, ids from 1.
fn hub(workers: &[&WorkerCaps]) -> AttachSvc {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let ids = (1..).zip(workers.iter().map(|w| (*w).clone()));
    state.worker_caps.lock().unwrap().extend(ids);
    AttachSvc { state }
}

fn limited() -> BuildRequest {
    BuildRequest {
        timeout_secs: 600,
        ..base_request()
    }
}

/// With only a worker predating the limits, a submission that carries
/// one is declined, so that Nix counts it in its own build; one without
/// is queued as before. The decline is this hub's, and says so.
#[tokio::test]
async fn a_limit_is_declined_where_no_worker_applies_it() {
    let svc = hub(&[&worker(&[])]);
    let declined = svc.admit(limited(), Vec::new()).await.unwrap();
    assert!(
        svc.state.queue.lock().await.is_empty(),
        "queued for a worker that ignores its limit"
    );
    assert!(declined.metadata().contains_key(CLIENT_LIMITS));
    let mut events = declined.into_inner().into_inner();
    let code = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(events.try_recv().unwrap().unwrap().event, Some(code));
    let _client = svc.admit(base_request(), Vec::new()).await.unwrap();
    assert!(svc.state.queue.lock().await[0].features.is_empty());
}

/// canLocal is each client's: clients whose Nix can and cannot build a
/// request share its build, each declined or not as it said, or by the
/// rule before canLocal (a build without network) if unsaid.
#[tokio::test(start_paused = true)]
async fn each_client_of_a_build_says_whether_its_nix_builds_it() {
    let svc = hub(&[&worker(&[])]);
    let mut clients = Vec::new();
    for can_local in [Some(true), Some(false), None] {
        let req = BuildRequest {
            can_local,
            ..base_request()
        };
        // A client kept from the build in flight waits for it to end.
        let admitted = tokio::time::timeout(Duration::from_secs(10), svc.admit(req, Vec::new()));
        clients.push(admitted.await.expect("joined no build").unwrap());
    }
    assert_eq!(svc.state.queue.lock().await.len(), 1, "not one build");
    let replay = svc.state.queue.lock().await[0].replay.clone();
    let decline = vec![attach_event::Event::ExitCode(DECLINE_EXIT_CODE)];
    assert_eq!(
        replay.decide(decline, true, true, |_, _| {}).await,
        (2, 1),
        "declined, waiting"
    );
}

/// The number after `client=` in a log line.
fn client_in(line: &str) -> u32 {
    let n = line.split("client=").nth(1).expect("no client=");
    let digits: String = n.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().unwrap()
}

/// Each client of a build is logged with its number and the build's key
/// as it is queued or joins, and with the same number as it leaves.
#[tokio::test]
async fn each_client_is_logged_with_its_number_as_it_comes_and_leaves() {
    testlog::capture();
    let svc = hub(&[&worker(&[])]);
    let first = svc.admit(base_request(), Vec::new()).await.unwrap();
    let queued = testlog::line("queueing build");
    let key = dedupe_key(&base_request(), b"");
    assert!(queued.contains(&key), "{queued}");
    let second = svc.admit(base_request(), Vec::new()).await.unwrap();
    let joined = testlog::line("deduplicating build submission");
    let (one, two) = (client_in(&queued), client_in(&joined));
    assert_ne!(one, two, "{queued}\n{joined}");
    drop(first);
    let left = testlog::line("client left");
    assert_eq!(client_in(&left), one, "{left}");
    assert!(left.contains(&format!("key={}", &key[..8])), "{left}");
    testlog::capture(); // Only the lines from here on.
    drop(second);
    assert_eq!(testlog::count("client left"), 1, "the client that joined");
    let left = testlog::line("client left");
    assert_eq!(client_in(&left), two, "{left}");
}

/// A client declined for want of a capable worker is deferred in the
/// core: lawful for one whose Nix builds the request, a divergence the
/// shadow logs, with the Defer it was fed, for one whose Nix does not.
#[tokio::test]
async fn a_decline_for_want_of_a_worker_is_a_defer_in_the_core() {
    testlog::capture();
    let svc = hub(&[]);
    let req = |can_local| BuildRequest {
        can_local: Some(can_local),
        ..base_request()
    };
    let _declined = svc.admit(req(true), Vec::new()).await.unwrap();
    assert_eq!(testlog::count("shadow divergence"), 0, "its Nix builds it");
    let _declined = svc.admit(req(false), Vec::new()).await.unwrap();
    let line = testlog::line("shadow divergence");
    assert!(line.contains("no capable worker: Defer {"), "{line}");
}

/// With a worker that applies limits, the submission is queued for such
/// a worker and the response says that this hub passes the limits on.
#[tokio::test]
async fn a_limit_is_admitted_for_a_worker_that_applies_it() {
    let svc = hub(&[&worker(&[CLIENT_LIMITS])]);
    let admitted = svc.admit(limited(), Vec::new()).await.unwrap();
    assert_eq!(svc.state.queue.lock().await[0].features, [CLIENT_LIMITS]);
    assert!(admitted.metadata().contains_key(CLIENT_LIMITS));
}

/// A worker predating the limits whose key the hub still lists is not
/// handed a resubmission that carries one, and does not keep it from a
/// worker that applies limits.
#[tokio::test]
async fn a_held_key_hands_no_limit_to_a_worker_predating_limits() {
    let (old, new) = (worker(&["kvm"]), worker(&[CLIENT_LIMITS, "kvm"]));
    let svc = hub(&[&old, &new]);
    let state = &svc.state;
    let req = BuildRequest {
        required_features: vec!["kvm".into()],
        ..limited()
    };
    let _client = svc.admit(req.clone(), Vec::new()).await.unwrap();
    let key = dedupe_key(&req, b"");
    state.held.lock().unwrap().insert(1, [key].into());
    assert!(
        state.take_job_by_key(&old, 1).await.is_none(),
        "handed by key to a worker that ignores its limit"
    );
    assert!(
        state.take_job(&new, 2).await.is_some(),
        "kept for a worker that is not handed it"
    );
}

/// A build without a limit is its holder's by key whatever the holder
/// advertises now, as before the limits: a worker that registered again
/// without a feature the build requires resumes it, and no other takes it.
#[tokio::test]
async fn a_held_key_without_a_limit_stays_with_its_holder() {
    let (holder, other) = (worker(&[]), worker(&["kvm"]));
    let svc = hub(&[&holder, &other]);
    let state = &svc.state;
    let req = BuildRequest {
        required_features: vec!["kvm".into()],
        ..base_request()
    };
    let _client = svc.admit(req.clone(), Vec::new()).await.unwrap();
    let key = dedupe_key(&req, b"");
    state.held.lock().unwrap().insert(1, [key].into());
    assert!(
        state.take_job(&other, 2).await.is_none(),
        "taken from the worker that holds its key"
    );
    assert!(
        state.take_job_by_key(&holder, 1).await.is_some(),
        "not resumed by the worker that holds its key"
    );
}

/// A build that carries a limit stays its holder's by key too where the
/// holder applies limits: no other such worker takes it, and its holder
/// resumes it.
#[tokio::test]
async fn a_held_key_with_a_limit_stays_with_a_holder_that_applies_it() {
    let (holder, other) = (worker(&[CLIENT_LIMITS]), worker(&[CLIENT_LIMITS, "kvm"]));
    let svc = hub(&[&holder, &other]);
    let state = &svc.state;
    let req = BuildRequest {
        required_features: vec!["kvm".into()],
        ..limited()
    };
    let _client = svc.admit(req.clone(), Vec::new()).await.unwrap();
    let key = dedupe_key(&req, b"");
    state.held.lock().unwrap().insert(1, [key].into());
    assert!(
        state.take_job(&other, 2).await.is_none(),
        "taken from the worker that holds its key"
    );
    assert!(
        state.take_job_by_key(&holder, 1).await.is_some(),
        "not resumed by the worker that holds its key"
    );
}

/// Strings shifted between adjacent sections must not collide:
/// args `["-c", "K", "V"]` with no env and args `["-c"]` with
/// env `{K: V}` would feed identical bytes without section counts.
#[test]
fn dedupe_key_separates_sections() {
    let mut a = base_request();
    a.args = vec!["-c".into(), "K".into(), "V".into()];
    a.env.clear();
    let mut b = base_request();
    b.args = vec!["-c".into()];
    b.env = [("K".to_string(), "V".to_string())].into();
    assert_ne!(dedupe_key(&a, b""), dedupe_key(&b, b""));
}
