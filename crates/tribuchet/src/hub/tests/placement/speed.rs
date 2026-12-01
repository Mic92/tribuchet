use super::*;

use super::used::{STORE, named, next, queue_named};
use crate::hub::placement::{Scan, Used, quiet};
use crate::proto::{BuildUsage, ChunkFrame, Manifest, Resumed};

/// What a worker measured of a run of `ms` milliseconds.
fn took(ms: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: ms,
        ..Default::default()
    }
}

/// A quiet run of `name` on `worker` of `ms` milliseconds.
fn run(used: &Used, name: &str, worker: &str, ms: u64) {
    used.ran(&named(name), Some(&took(ms)), worker, true);
}

/// The same of a run whose dispatch was not quiet.
fn loud(used: &Used, name: &str, worker: &str, ms: u64) {
    used.ran(&named(name), Some(&took(ms)), worker, false);
}

/// How many times as fast as `b` the fit reads `a`.
fn ratio(used: &Used, a: &str, b: &str) -> f64 {
    used.speed(a).expect("a compared") / used.speed(b).expect("b compared")
}

#[test]
fn a_dispatch_is_quiet_beside_a_quarter_of_the_cores_at_most() {
    assert!(quiet(0, Some(8)));
    assert!(quiet(2000, Some(8)), "exactly a quarter");
    assert!(!quiet(2001, Some(8)));
    assert!(!quiet(0, None), "cores not registered");
}

/// Only runs of one name on two workers compare them.
#[test]
fn a_worker_never_compared_has_no_factor() {
    let used = Used::default();
    run(&used, "lib-1", "a", 10_000);
    run(&used, "lib-2", "a", 20_000);
    run(&used, "app-1", "b", 20_000);
    assert_eq!(used.speed("a"), None, "its own runs");
    assert_eq!(used.speed("b"), None, "another name");
    assert_eq!(used.speed("c"), None, "no run");
    loud(&used, "lib-3", "b", 20_000);
    used.ran(&BuildRequest::default(), Some(&took(20_000)), "b", true);
    run(&used, "z-1", "a", 5000);
    assert_eq!(used.speed("b"), None, "a run not quiet, or without a name");
}

/// One comparison of 10 s against 20 s, ln 2, counts as BOUND, 0.5,
/// aged at once by its own two parts, 0.999 in all, and the prior
/// holds it back: each ln factor is 0.4995 / (1.998 + 1.17). The fit
/// is renewed once per as many runs as there are workers.
#[test]
fn one_comparison_is_clamped_and_held_back_by_the_prior() {
    let used = Used::default();
    run(&used, "lib-1", "a", 10_000);
    run(&used, "lib-2", "b", 20_000);
    let stale = used.speed("b").expect("compared");
    assert!((stale - 1.0).abs() < 1e-9, "renewed at every run");
    run(&used, "z-1", "a", 5000);
    let expected = (2.0 * 0.4995 / 3.168_f64).exp();
    assert!((ratio(&used, "a", "b") - expected).abs() < 1e-9);
    assert!(used.speed("a").unwrap() > 1.0, "the faster reads slower");
    // b's next runs meet no run of a's since its last: nothing more.
    run(&used, "lib-3", "b", 20_000);
    run(&used, "lib-4", "b", 20_000);
    let again = ratio(&used, "a", "b");
    assert!((again - expected).abs() < 1e-9, "a pair twice");
    // c is compared before the fit is renewed: it is not in it yet.
    run(&used, "lib-5", "a", 10_000);
    run(&used, "lib-6", "c", 20_000);
    let new = used.speed("c").expect("compared");
    assert!((new - 1.0).abs() < 1e-9);
}

/// Two runs are compared where their geometric mean reaches a second.
#[test]
fn runs_shorter_than_a_second_are_not_compared() {
    let used = Used::default();
    run(&used, "lib-1", "a", 500);
    run(&used, "lib-2", "b", 1999);
    run(&used, "z-1", "a", 5000);
    assert_eq!(used.speed("b"), None, "a mean under a second");
    run(&used, "tool-1", "a", 500);
    run(&used, "tool-2", "b", 2000);
    assert!(used.speed("b").is_some(), "a mean of a second");
}

/// Many comparisons recover the ratio, and one run a thousand times
/// as long then moves it by a bounded step.
#[test]
fn the_fit_recovers_a_ratio_and_bounds_an_outlying_run() {
    let used = Used::default();
    for _ in 0..50 {
        run(&used, "lib-1", "a", 10_000);
        run(&used, "lib-1", "b", 20_000);
    }
    let before = ratio(&used, "a", "b");
    assert!((1.9..2.0).contains(&before), "{before}");
    run(&used, "lib-1", "a", 10_000_000);
    run(&used, "lib-1", "b", 20_000);
    run(&used, "z-1", "a", 5000);
    let after = ratio(&used, "a", "b");
    assert!((0.95 * before..before).contains(&after), "{before} {after}");
}

/// A pair's comparisons decay as its workers are compared: a worker
/// that changes is read anew.
#[test]
fn a_worker_that_changes_is_relearned() {
    let used = Used::default();
    for (a, b) in [(10_000, 20_000), (20_000, 10_000)] {
        for _ in 0..3000 {
            run(&used, "lib-1", "a", a);
            run(&used, "lib-1", "b", b);
        }
    }
    let now = ratio(&used, "b", "a");
    assert!(now > 1.5, "{now}");
}

/// A session of 8 cores with a free slot whose worker is named `name`
/// and which routes a build of each of `weights`.
fn worker(state: &Arc<HubState>, name: &str, weights: &[u64]) -> CapsGuard {
    let caps = WorkerCaps {
        name: name.into(),
        connected_at: state.started_at,
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 2,
    };
    let router = Router::default();
    for (n, weight) in weights.iter().enumerate() {
        drop(router.register(&n.to_string(), *weight, None));
    }
    let admission = Arc::new(Mutex::new(declared(0, 2, Some(1))));
    let room = Room::new(admission, caps.clone(), &router, Some(8));
    CapsGuard::new(state.clone(), caps, room)
}

/// A hub that saw `lib` run in 100 s on `fast` and in 200 s on `slow`:
/// their factors are 1.17 and 0.85.
fn fast_and_slow() -> Arc<HubState> {
    let state = hub();
    run(&state.used, "lib-1", "fast", 100_000);
    run(&state.used, "lib-2", "slow", 200_000);
    run(&state.used, "z-1", "fast", 5000);
    state
}

/// Of two workers as full, the one that runs the build sooner.
#[tokio::test]
async fn a_build_is_left_to_the_worker_where_it_would_finish_first() {
    let state = fast_and_slow();
    let (slow, fast) = (worker(&state, "slow", &[]), worker(&state, "fast", &[]));
    let _client = queue_named(&state, 0, "lib-3").await;
    assert!(take(&state, &slow).await.is_none(), "kept by the slower");
    assert!(woken(&fast), "left and not woken");
    assert!(take(&state, &fast).await.is_some(), "left by the faster");
}

/// Its seconds count times one plus how full the worker would be:
/// 1.17 times as fast and holding 8 cores of builds is no sooner.
#[tokio::test]
async fn a_fuller_worker_finishes_later_by_its_load() {
    let state = fast_and_slow();
    let slow = worker(&state, "slow", &[]);
    let _fast = worker(&state, "fast", &[8000]);
    let _client = queue_named(&state, 0, "lib-3").await;
    assert!(take(&state, &slow).await.is_some(), "left to the fuller");
}

/// Where the build's name has no run with running time, or a worker
/// with a free slot was never compared, the order is by load alone.
#[tokio::test]
async fn without_seconds_or_a_factor_the_order_is_by_load() {
    let state = fast_and_slow();
    loud(&state.used, "idle-1", "fast", 0);
    let (slow, fast) = (worker(&state, "slow", &[]), worker(&state, "fast", &[]));
    let _clients = [
        queue_named(&state, 0, "new-1").await,
        queue_named(&state, 1, "idle-2").await,
    ];
    assert!(take(&state, &slow).await.is_some(), "a name never run");
    assert!(take(&state, &fast).await.is_some(), "a run of no time");
    let state = fast_and_slow();
    let (slow, _fast) = (worker(&state, "slow", &[]), worker(&state, "fast", &[]));
    let _unknown = worker(&state, "unknown", &[]);
    let _client = queue_named(&state, 0, "lib-3").await;
    assert!(take(&state, &slow).await.is_some(), "a worker not compared");
}

/// A run that was not quiet teaches no speed, and still tells how
/// long builds of its name run.
#[tokio::test]
async fn a_run_that_was_not_quiet_still_times_its_name() {
    let state = fast_and_slow();
    loud(&state.used, "app-1", "slow", 100_000);
    let (slow, fast) = (worker(&state, "slow", &[]), worker(&state, "fast", &[]));
    let _client = queue_named(&state, 0, "app-2").await;
    assert!(take(&state, &slow).await.is_none(), "no seconds of its own");
    assert!(woken(&fast), "left and not woken");
}

/// The same hub after `tool` ran in 2 s on `fast`: a short build.
fn with_a_short_name() -> Arc<HubState> {
    let state = fast_and_slow();
    loud(&state.used, "tool-1", "fast", 2000);
    state
}

/// A build of under ten seconds goes to the slowest worker, though it
/// would finish sooner on the faster one.
#[tokio::test]
async fn a_short_build_is_left_to_the_slowest_worker() {
    let state = with_a_short_name();
    let (fast, slow) = (worker(&state, "fast", &[]), worker(&state, "slow", &[]));
    let _client = queue_named(&state, 0, "tool-2").await;
    assert!(take(&state, &fast).await.is_none(), "kept by the faster");
    assert!(woken(&slow), "left and not woken");
    assert!(take(&state, &slow).await.is_some(), "left by the slowest");
}

/// Only where it fits: the worker's builds with it, which used no
/// cores in its runs, are at most its 8 cores.
#[tokio::test]
async fn a_short_build_goes_where_it_fits() {
    let state = with_a_short_name();
    let (fast, slow) = (worker(&state, "fast", &[]), worker(&state, "slow", &[8000]));
    let _client = queue_named(&state, 0, "tool-2").await;
    assert!(take(&state, &fast).await.is_none(), "8 cores of builds fit");
    assert!(woken(&slow), "left and not woken");
    let state = with_a_short_name();
    let (fast, _slow) = (worker(&state, "fast", &[]), worker(&state, "slow", &[8001]));
    let _client = queue_named(&state, 0, "tool-2").await;
    assert!(take(&state, &fast).await.is_some(), "it does not fit");
}

/// `slow` and `other` ran in 200 s what `fast` ran in 100 s: they are
/// one tier, and of a tier the less full takes a short build.
#[tokio::test]
async fn of_the_slowest_tier_the_less_full_takes_a_short_build() {
    let state = hub();
    run(&state.used, "lib-1", "fast", 100_000);
    run(&state.used, "lib-2", "slow", 200_000);
    run(&state.used, "lib-3", "other", 200_000);
    run(&state.used, "z-1", "fast", 5000);
    loud(&state.used, "tool-1", "fast", 2000);
    let fast = worker(&state, "fast", &[]);
    let slow = worker(&state, "slow", &[2000]);
    let other = worker(&state, "other", &[1000]);
    let _client = queue_named(&state, 0, "tool-2").await;
    assert!(take(&state, &fast).await.is_none(), "kept by the emptiest");
    assert!(woken(&other), "not left to the less full of the tier");
    assert!(!woken(&slow), "left to the fuller of the tier");
}

/// Short is under ten seconds at factor 1, which a worker never
/// compared counts as.
#[tokio::test]
async fn a_build_of_ten_seconds_is_not_short() {
    for (ms, short) in [(9999, true), (10_000, false)] {
        let state = fast_and_slow();
        loud(&state.used, "edge-1", "new", ms);
        let (fast, _slow) = (worker(&state, "fast", &[]), worker(&state, "slow", &[]));
        let _client = queue_named(&state, 0, "edge-2").await;
        assert_eq!(take(&state, &fast).await.is_none(), short, "{ms} ms");
    }
}

/// m, a real session of 8 cores named `m`, takes a build named
/// `lib-1.1` and its worker reports a run of 20 s; another worker ran
/// that name in 10 s. `held`: m registered holding the build. `resumed`:
/// its worker answers that it held it. `beside`: m took a build of 4
/// cores first. m's factor then, where the run was compared.
async fn m_runs(held: bool, resumed: bool, beside: bool) -> Option<f64> {
    let state = hub();
    run(&state.used, "lib-1.0", "other", 10_000);
    let big = BuildUsage {
        wall_ms: 1000,
        cpu_usec: 4_000_000,
        ..Default::default()
    };
    state.used.learn(&named("big-1"), &big);
    let register = Register {
        worker_name: "m".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: if held { vec!["k1".into()] } else { vec![] },
        cores: Some(8),
        ..Default::default()
    };
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    let assigned = |m: hub_message::Msg| match m {
        hub_message::Msg::Assignment(a) => Some(a.build_id),
        _ => None,
    };
    let acked = |m: hub_message::Msg| matches!(m, hub_message::Msg::ResultAck(_)).then_some(());
    let _big = if beside {
        Some(queue_named(&state, 0, "big-1").await)
    } else {
        None
    };
    let _client = queue_named(&state, 1, "lib-1.1").await;
    to_hub.send(two_free_slots()).await.unwrap();
    if beside {
        next(&mut from_hub, assigned).await;
    }
    let build_id = next(&mut from_hub, assigned).await;
    let result = BuildResult {
        build_id: build_id.clone(),
        outputs: vec![Manifest {
            store_path: format!("{STORE}-lib-1.1"),
            ..Default::default()
        }],
        usage: Some(took(20_000)),
        ..Default::default()
    };
    // The output is an empty NAR: no chunk, and the end of the chunks.
    let no_chunk = ChunkFrame {
        build_id: build_id.clone(),
        eof: true,
        ..Default::default()
    };
    let mut ended = vec![
        worker_message::Msg::Result(result),
        worker_message::Msg::Chunk(no_chunk),
    ];
    if resumed {
        ended.insert(0, worker_message::Msg::Resumed(Resumed { build_id }));
    }
    for msg in ended {
        to_hub.send(WorkerMessage { msg: Some(msg) }).await.unwrap();
    }
    next(&mut from_hub, acked).await;
    run(&state.used, "z-1", "other", 5000);
    state.used.speed("m")
}

/// A build that succeeded teaches its worker's speed where its
/// dispatch was quiet: m ran in 20 s what another ran in 10 s.
#[tokio::test(start_paused = true)]
async fn a_finished_build_teaches_its_workers_speed() {
    let factor = m_runs(false, false, false).await;
    assert!(factor.is_some_and(|f| f < 1.0), "{factor:?}");
}

#[tokio::test(start_paused = true)]
async fn a_build_the_worker_held_teaches_no_speed() {
    assert_eq!(m_runs(true, false, false).await, None, "held at register");
    assert_eq!(m_runs(false, true, false).await, None, "answered Resumed");
}

/// Beside a build of 4 cores, more than a quarter of m's 8.
#[tokio::test(start_paused = true)]
async fn a_build_dispatched_beside_others_teaches_no_speed() {
    assert_eq!(m_runs(false, false, true).await, None);
}

/// Runs are compared under the key of a build's system and stem:
/// `tool-1.0` on a and `tool-2.0` on b, one stem, are compared and read
/// b 2x a; `foo-1` on a and `bar-1` on b, two stems, are not, though
/// bar-1 takes half foo-1's time: the system alone would read b 2x.
#[test]
fn runs_are_compared_under_the_stem() {
    let used = Used::default();
    for _ in 0..500 {
        run(&used, "tool-1.0", "a", 100_000);
        run(&used, "tool-2.0", "b", 50_000);
    }
    let r = ratio(&used, "b", "a");
    assert!((r / 2.0 - 1.0).abs() < 0.02, "one stem: b read {r}x a");
    let used = Used::default();
    for _ in 0..500 {
        run(&used, "foo-1", "a", 100_000);
        run(&used, "bar-1", "b", 50_000);
    }
    assert_eq!((used.speed("a"), used.speed("b")), (None, None));
}

/// The log's speeds: each worker's factor and its comparisons' decayed
/// weight, by name; one never compared has factor 1 and weight 0.
#[test]
fn the_speeds_are_each_workers_factor_and_weight() {
    let used = Used::default();
    run(&used, "lib-1", "b", 20_000);
    run(&used, "lib-2", "a", 10_000);
    run(&used, "z-1", "a", 5000);
    run(&used, "solo-1", "c", 5000);
    let (a, b) = (used.speed("a").unwrap(), used.speed("b").unwrap());
    let speeds = format!("a={a:.3}/1,b={b:.3}/1,c=1.000/0");
    assert_eq!(used.speeds(), speeds);
}

/// Why `asker` leaves the build queued first to another session.
async fn why(state: &Arc<HubState>, asker: &CapsGuard) -> &'static str {
    let queue = state.queue.lock().await;
    let mut scan = Scan::new(&state.rooms, &state.used, asker.id, None);
    assert!(!scan.keeps(&queue[0], true), "kept");
    scan.why
}

/// A build left to another session is logged with why: the order's
/// first term that put that session before the asker's.
#[tokio::test]
async fn a_build_left_elsewhere_says_why() {
    let state = fast_and_slow();
    let (slow, _fast) = (worker(&state, "slow", &[]), worker(&state, "fast", &[]));
    let _client = queue_named(&state, 0, "lib-3").await;
    assert_eq!(why(&state, &slow).await, "it finishes first");
    let state = fast_and_slow();
    let (slow, _fast) = (worker(&state, "slow", &[4000]), worker(&state, "fast", &[]));
    let _client = queue_named(&state, 0, "new-1").await;
    assert_eq!(why(&state, &slow).await, "less full");
    let state = with_a_short_name();
    let (fast, _slow) = (worker(&state, "fast", &[]), worker(&state, "slow", &[]));
    let _client = queue_named(&state, 0, "tool-2").await;
    assert_eq!(why(&state, &fast).await, "a slower worker's tier");
    let state = with_a_short_name();
    let (fast, _slow) = (worker(&state, "fast", &[8001]), worker(&state, "slow", &[]));
    let _client = queue_named(&state, 0, "tool-2").await;
    assert_eq!(why(&state, &fast).await, "it fits");
    let state = fast_and_slow();
    let (busy, _fast) = (weighing(&state, 0, Some(8), &[]), worker(&state, "f", &[]));
    let _client = queue_named(&state, 0, "new-1").await;
    assert_eq!(why(&state, &busy).await, "an idle agent");
}
