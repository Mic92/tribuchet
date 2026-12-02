use super::*;
use crate::hub::placement::{AGE, Scan};

const GIB: u64 = 1 << 30;

/// A run at one core for `secs` seconds that peaked at `gib` GiB.
fn peaked(gib: u64, secs: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: secs * 1000,
        cpu_usec: secs * 1_000_000,
        peak_memory_bytes: gib * GIB,
        ..Default::default()
    }
}

/// Build `n` of name `name`, not queued.
fn named_job(n: usize, name: &str) -> Job {
    let mut j = job(n, Arc::new(Replay::default()));
    j.req = named(name);
    j
}

/// The worker of `seat` declared a running-time limit.
fn limit(state: &HubState, seat: &CapsGuard) {
    let limit = Some(Duration::from_secs(600));
    state.build_timeouts.lock().unwrap().insert(seat.id, limit);
}

/// A session of a worker with a limit, `slots` idle slots, `cores` cores
/// and `gib` GiB, routing a build of one core for each of `builds`: its
/// GiB and when it is expected to end.
fn ending(
    state: &Arc<HubState>,
    slots: u32,
    (cores, gib): (u32, u64),
    builds: &[(u64, Option<Instant>)],
) -> CapsGuard {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 2,
    };
    let router = Router::default();
    for (n, (b, end)) in builds.iter().enumerate() {
        drop(router.register(&n.to_string(), (1000, b * GIB), None, None, None));
        let mut table = router.builds.lock().unwrap();
        table.get_mut(&n.to_string()).unwrap().ends = *end;
    }
    let admission = Arc::new(Mutex::new(declared(0, slots + 1, Some(slots))));
    let memory = Some(gib * GIB);
    let room = Room::new(admission, caps.clone(), &router, Some(cores), memory);
    let seat = CapsGuard::new(state.clone(), caps, room);
    limit(state, &seat);
    seat
}

/// A worker with 16 GiB whose builds hold 10 and a build of 8 GiB
/// queued ahead of one of 4: it takes the second, the first waits.
async fn short_of_memory(limited: bool) -> Option<String> {
    let state = hub();
    state.used.learn(&named("huge-1"), &peaked(8, 1));
    state.used.learn(&named("small-1"), &peaked(4, 1));
    let x = ending(&state, 1, (8, 16), &[(10, None)]);
    if !limited {
        state.build_timeouts.lock().unwrap().insert(x.id, None);
    }
    let _huge = queue_named(&state, 0, "huge-1").await;
    let _small = queue_named(&state, 1, "small-1").await;
    take(&state, &x).await.map(|j| j.id)
}

#[tokio::test]
async fn a_worker_with_a_limit_takes_a_build_only_with_memory_for_it() {
    let taken = short_of_memory(true).await;
    assert_eq!(taken, Some(format!("{:032x}", 1)), "taken short of memory");
}

/// The same course with no limit declared takes as before.
#[tokio::test]
async fn a_worker_without_a_limit_takes_as_before() {
    let taken = short_of_memory(false).await;
    assert_eq!(taken, Some(format!("{:032x}", 0)), "a wait without a limit");
}

/// The asker short of memory leaves a build to a worker with room for
/// it, though that one is fuller by its cores.
#[tokio::test]
async fn a_build_short_of_memory_is_left_to_a_worker_with_room() {
    let state = hub();
    state.used.learn(&named("huge-1"), &peaked(8, 1));
    let x = ending(&state, 1, (8, 16), &[(10, None)]);
    let y = ending(&state, 1, (1, 64), &[(1, None)]);
    let _client = queue_named(&state, 0, "huge-1").await;
    assert!(take(&state, &x).await.is_none(), "taken short of memory");
    assert!(woken(&y), "not left to the worker with room");
}

/// A build larger than every worker serving it waits for the largest to
/// hold nothing: neither a smaller one nor the largest while it holds a
/// build takes it, and an empty largest one is left it.
#[tokio::test]
async fn a_build_larger_than_every_worker_waits_for_the_largest_to_be_empty() {
    let state = hub();
    state.used.learn(&named("huge-1"), &peaked(40, 1));
    let x = ending(&state, 1, (8, 32), &[(1, None)]);
    let y = ending(&state, 1, (8, 16), &[]);
    let _client = queue_named(&state, 0, "huge-1").await;
    assert!(take(&state, &y).await.is_none(), "taken by a smaller one");
    assert!(!woken(&x), "left to the largest while it holds a build");
    let z = ending(&state, 1, (8, 32), &[]);
    assert!(take(&state, &y).await.is_none());
    assert!(woken(&z), "not left to the empty largest");
    assert!(take(&state, &z).await.is_some(), "the empty largest waits");
}

/// A worker that reported 0 bytes for its builds is full by memory: it
/// admits no build with bytes while another serving it reported more,
/// and admits one, holding nothing, once every one serving it reported 0.
#[tokio::test]
async fn a_worker_that_reported_zero_bytes_admits_no_build_with_bytes() {
    let state = hub();
    state.used.learn(&named("small-1"), &peaked(1, 1));
    let zero = ending(&state, 1, (8, 0), &[]);
    let other = ending(&state, 0, (8, 16), &[]);
    let _client = queue_named(&state, 0, "small-1").await;
    assert!(take(&state, &zero).await.is_none(), "0 bytes admitted it");
    drop(other);
    assert!(take(&state, &zero).await.is_some(), "all reported 0");
}

/// What the scans below know: a build of 15 GiB queued AGE ago, and two
/// workers of 16 GiB with no idle slot, a whose 4 GiB build ends in
/// 1000 s, b whose 12 GiB build ends in 100 s.
struct Reserve {
    state: Arc<HubState>,
    big: Job,
    now: Instant,
    a: CapsGuard,
    b: CapsGuard,
}

fn reserve() -> Reserve {
    let state = hub();
    let used = &state.used;
    used.learn(&named("huge-1"), &peaked(15, 1));
    used.learn(&named("long-1"), &peaked(3, 500));
    used.learn(&named("short-1"), &peaked(3, 50));
    used.learn(&named("mid-1"), &peaked(3, 2000));
    used.learn(&named("tiny-1"), &peaked(1, 2000));
    let big = named_job(0, "huge-1");
    let now = big.queued_at + AGE;
    let at = |s| Some(now + Duration::from_secs(s));
    let a = ending(&state, 0, (8, 16), &[(4, at(1000))]);
    let b = ending(&state, 0, (8, 16), &[(12, at(100))]);
    Reserve {
        state,
        big,
        now,
        a,
        b,
    }
}

impl Reserve {
    fn scan(&self, asker: &CapsGuard, now: Instant) -> Scan<'_> {
        let s = &self.state;
        let limits = s.build_timeouts.lock().unwrap().clone();
        Scan::new(&s.rooms, &s.used, asker.id, None, &limits, now)
    }
}

/// Past AGE the build keeps b, with room for it soonest, which then takes
/// a later build only as a backfill: one that ends by b's room or fits
/// beside the kept build there, not one that would outlast it and fits
/// nowhere beside it. Before AGE b takes that one; a, not kept, takes a
/// later build whatever its length.
#[test]
fn a_build_that_waited_age_keeps_the_worker_with_room_soonest() {
    let r = reserve();
    let (long, short) = (named_job(1, "long-1"), named_job(2, "short-1"));
    let (mid, tiny) = (named_job(3, "mid-1"), named_job(4, "tiny-1"));
    let mut before = r.scan(&r.b, r.big.queued_at);
    assert!(!before.keeps(&r.big), "taken short of memory");
    assert!(before.keeps(&long), "held before AGE");
    let mut at_b = r.scan(&r.b, r.now);
    assert!(!at_b.keeps(&r.big));
    assert!(!at_b.keeps(&long), "a backfill outlasting the kept room");
    assert!(at_b.keeps(&short), "a backfill ending in time held");
    assert!(at_b.keeps(&tiny), "a backfill fitting beside held");
    let mut at_a = r.scan(&r.a, r.now);
    assert!(!at_a.keeps(&r.big));
    assert!(at_a.keeps(&mid), "the worker kept was not the soonest");
}

/// A worker that declared no limit is kept for no build: with b's limit
/// unset, a is kept, though b has room sooner, and a later build that
/// outlasts a's room and fits nowhere beside it waits there.
#[test]
fn a_worker_without_a_limit_is_kept_for_none() {
    let r = reserve();
    r.state.build_timeouts.lock().unwrap().insert(r.b.id, None);
    let mid = named_job(3, "mid-1");
    let mut at_a = r.scan(&r.a, r.now);
    assert!(!at_a.keeps(&r.big));
    assert!(!at_a.keeps(&mid), "a worker without a limit was kept");
}

/// The largest is the largest of the workers serving the build that
/// admit by memory: a busy 64 GiB worker without a limit does not make an
/// empty 16 GiB limited one keep a 32 GiB build waiting.
#[tokio::test]
async fn a_worker_without_a_limit_is_never_the_largest() {
    let state = hub();
    state.used.learn(&named("huge-1"), &peaked(32, 1));
    let x = ending(&state, 1, (8, 16), &[]);
    let big = ending(&state, 0, (8, 64), &[(8, None)]);
    state.build_timeouts.lock().unwrap().insert(big.id, None);
    let _client = queue_named(&state, 0, "huge-1").await;
    assert!(take(&state, &x).await.is_some(), "largest unlimited");
}

/// A routed build is expected to end its expected seconds after it is
/// routed.
#[test]
fn a_routed_build_ends_its_expected_seconds_after_dispatch() {
    let router = Router::default();
    let before = Instant::now();
    drop(router.register("0", (1000, GIB), Some(600.0), None, None));
    let after = Instant::now();
    let ends = router.builds.lock().unwrap()["0"].ends;
    let secs = Duration::from_secs(600);
    let within = ends.is_some_and(|e| before + secs <= e && e <= after + secs);
    assert!(within, "no expected end at dispatch");
}

/// A scan leaves an empty largest worker one build larger than every
/// worker, not two: the second goes to another empty one as large, and
/// a small build behind them is taken by the asker, that other one full.
#[tokio::test]
async fn a_scan_leaves_one_build_larger_than_every_worker_to_a_worker() {
    let state = hub();
    let wide = BuildUsage {
        cpu_usec: 64_000_000,
        ..peaked(40, 1)
    };
    state.used.learn(&named("huge-1"), &wide);
    state.used.learn(&named("small-1"), &peaked(1, 1));
    let x = ending(&state, 1, (1, 16), &[(1, None)]);
    let _l = ending(&state, 2, (64, 32), &[]);
    let _m = ending(&state, 1, (1, 32), &[]);
    let _one = queue_named(&state, 0, "huge-1").await;
    let _two = queue_named(&state, 1, "huge-1").await;
    let _small = queue_named(&state, 2, "small-1").await;
    let taken = take(&state, &x).await.map(|j| j.id);
    assert_eq!(taken, Some(format!("{:032x}", 2)), "two left to one");
}
