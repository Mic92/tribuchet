use super::*;

/// A session with an idle slot routing build "0" of `req`'s key; its
/// worker declared a limit or declared none. Its router, to settle it.
fn routing(state: &Arc<HubState>, limited: bool, req: &BuildRequest) -> (CapsGuard, Router) {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 2,
    };
    let router = Router::default();
    drop(router.register("0", (1000, 1 << 30), None, Used::key(req)));
    let admission = Arc::new(Mutex::new(declared(0, 2, Some(1))));
    let room = Room::new(admission, caps.clone(), &router, None, None);
    let seat = CapsGuard::new(state.clone(), caps, room);
    let limit = limited.then(|| Duration::from_secs(600));
    state.build_timeouts.lock().unwrap().insert(seat.id, limit);
    (seat, router)
}

/// A worker with a limit runs a build of a key with no run of its own;
/// another session asks for the next build of that key.
async fn second_of_a_key(limited: bool, run: Option<BuildUsage>) -> Option<Job> {
    let state = hub();
    if let Some(usage) = run {
        state.used.learn(&named("fresh-1.0"), &usage);
    }
    let (_x, _router) = routing(&state, limited, &named("fresh-1.0"));
    let y = idle(&state, 1);
    let _client = queue_named(&state, 0, "fresh-1.1").await;
    take(&state, &y).await
}

/// The key's builds go one at a time: the second is taken once the
/// first's run settles.
#[tokio::test]
async fn a_key_with_no_measured_success_runs_one_build_at_a_time() {
    let state = hub();
    let (_x, router) = routing(&state, true, &named("fresh-1.0"));
    let y = idle(&state, 1);
    let _client = queue_named(&state, 0, "fresh-1.1").await;
    assert!(take(&state, &y).await.is_none(), "the key's second taken");
    router.unregister("0");
    assert!(take(&state, &y).await.is_some(), "held past the run's end");
}

/// A key's builds wait for one in flight on a session only while that
/// session lives: its end lets them go to another, its run unsettled.
#[tokio::test]
async fn a_closed_session_releases_its_key_hold() {
    let state = hub();
    let (x, _router) = routing(&state, true, &named("fresh-1.0"));
    let y = idle(&state, 1);
    let _client = queue_named(&state, 0, "fresh-1.1").await;
    assert!(take(&state, &y).await.is_none(), "the key's second taken");
    drop(x);
    assert!(take(&state, &y).await.is_some(), "held past its session");
}

/// The same course where the worker running the first declared no limit
/// takes as before.
#[tokio::test]
async fn a_key_routed_by_a_worker_without_a_limit_is_not_held() {
    let taken = second_of_a_key(false, None).await;
    assert!(taken.is_some(), "held by a run with no limit");
}

/// A success of the key with its usage measured lets its builds go.
#[tokio::test]
async fn a_measured_success_lets_the_keys_builds_go() {
    let ran = BuildUsage {
        wall_ms: 1000,
        cpu_usec: 1_000_000,
        peak_memory_bytes: 1 << 30,
        ..Default::default()
    };
    assert!(second_of_a_key(true, Some(ran)).await.is_some(), "held");
}

/// So does one with no running time measured: any success does.
#[tokio::test]
async fn a_success_without_running_time_lets_the_keys_builds_go() {
    let untimed = BuildUsage {
        cpu_usec: 1_000_000,
        peak_memory_bytes: 1 << 30,
        ..Default::default()
    };
    let taken = second_of_a_key(true, Some(untimed)).await;
    assert!(taken.is_some(), "an untimed success held it");
}

/// The hold begins at the take, before the build is routed: another
/// session's take in between finds the key held.
#[tokio::test]
async fn the_hold_begins_at_the_take() {
    let state = hub();
    let (x, y) = (idle(&state, 1), idle(&state, 1));
    limit(&state, &x);
    let _first = queue_named(&state, 0, "fresh-1.0").await;
    let _second = queue_named(&state, 1, "fresh-1.1").await;
    assert!(take(&state, &x).await.is_some());
    assert!(take(&state, &y).await.is_none(), "taken before routed");
}

/// Routing the taken build ends its take: once its run ends, the next
/// of its key is taken.
#[tokio::test]
async fn routing_the_taken_build_ends_its_take() {
    let state = hub();
    let (x, router) = routing(&state, true, &named("other-1.0"));
    let y = idle(&state, 1);
    let _first = queue_named(&state, 0, "fresh-1.0").await;
    let _second = queue_named(&state, 1, "fresh-1.1").await;
    let first = take(&state, &x).await.expect("taken");
    drop(router.register(&first.id, (1000, 0), None, Used::key(&first.req)));
    router.unregister(&first.id);
    assert!(take(&state, &y).await.is_some(), "held after its run ended");
}

/// A build dropped at its take for want of a client lets its key go: the
/// next of its key is taken in the same look.
#[tokio::test]
async fn a_build_dropped_at_its_take_lets_its_key_go() {
    let state = hub();
    let x = idle(&state, 1);
    limit(&state, &x);
    drop(queue_named(&state, 0, "fresh-1.0").await);
    let _client = queue_named(&state, 1, "fresh-1.1").await;
    let taken = take(&state, &x).await.map(|j| j.id);
    assert_eq!(taken, Some(format!("{:032x}", 1)), "a dropped one held");
}

/// The worker of `seat` declared a running-time limit.
fn limit(state: &HubState, seat: &CapsGuard) {
    let limit = Some(Duration::from_secs(600));
    state.build_timeouts.lock().unwrap().insert(seat.id, limit);
}
