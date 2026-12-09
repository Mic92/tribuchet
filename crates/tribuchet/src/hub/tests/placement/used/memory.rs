use super::*;

const GIB: u64 = 1 << 30;

/// What a worker measured of a run at one core for a second that
/// peaked at `peak` bytes.
fn peaked(peak: u64) -> BuildUsage {
    BuildUsage {
        peak_memory_bytes: peak,
        ..ran(1000)
    }
}

/// A session with a slot free whose worker registered `cores` cores
/// and `gib` GiB and which routes a build of one core and as many GiB
/// for each of `peaks`.
fn sharing(state: &Arc<HubState>, cores: u32, gib: u64, peaks: &[u64]) -> CapsGuard {
    let builds: Vec<_> = peaks.iter().map(|p| (1000, p * GIB)).collect();
    holding(state, 1, (Some(cores), Some(gib * GIB)), &builds)
}

/// A run whose worker measured no peak (it reports 0) teaches nothing:
/// not its cores, nor a kill for memory. Another name of its system
/// takes its class's peak.
#[test]
fn a_run_with_no_measured_peak_teaches_nothing() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    let unpeaked = peaked(0);
    used.learn(&hello, &unpeaked);
    let killed = BuildUsage {
        oom_killed: true,
        ..unpeaked
    };
    used.result(&hello, 137, &killed);
    let e = used.expected(&hello);
    assert_eq!((e.level.name(), e.milli, e.oom), ("prior", 1000, 0));
    used.learn(&hello, &peaked(5 * GIB));
    assert_eq!(used.peak(&named("hello-2.13")), 5 * GIB, "its name");
    assert_eq!(used.peak(&named("other-2.12")), 5 * GIB, "another name");
}

#[test]
fn a_build_is_taken_at_the_largest_of_the_last_eight_peaks_of_its_name() {
    let hello = named("hello-2.12");
    let after = |peaks: &[u64]| {
        let used = Used::default();
        for peak in peaks {
            used.learn(&hello, &peaked(*peak));
        }
        used.peak(&hello)
    };
    assert_eq!(after(&[3, 5, 1]), 5, "of three");
    // The first is forgotten.
    assert_eq!(after(&[9, 2, 8, 1, 1, 1, 1, 1, 1]), 8, "of nine");
}

#[test]
fn a_run_without_wall_time_teaches_its_peak_and_no_cores() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    let unmeasured = BuildUsage {
        cpu_usec: 5_000_000,
        peak_memory_bytes: 5 * GIB,
        ..Default::default()
    };
    used.learn(&hello, &unmeasured);
    assert_eq!(used.peak(&hello), 5 * GIB);
    assert_eq!(used.expect(&hello), 1000);
}

/// Two sessions of 8 cores with no build, x, the older, with 16 GiB
/// and y with 64. A build of a name whose run peaked at 8 GiB fills
/// half of x's memory and an eighth of y's.
#[tokio::test]
async fn of_two_sessions_as_full_by_cores_the_one_with_more_memory_takes_a_heavy_build() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &peaked(8 * GIB));
    let (x, y) = (sharing(&state, 8, 16, &[]), sharing(&state, 8, 64, &[]));
    let _client = queue_named(&state, 0, "heavy-1").await;
    assert!(take(&state, &x).await.is_none(), "full by its cores alone");
    assert!(woken(&y), "left and not woken");
}

/// x has 2 cores and 64 GiB, y 8 cores and 8 GiB. A build of a name
/// whose run peaked at 1 GiB fills half of x's cores and an eighth of
/// y's memory; one whose run peaked at 8 GiB all of y's memory.
#[tokio::test]
async fn a_session_is_as_full_as_the_fuller_of_its_cores_and_its_memory() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &peaked(8 * GIB));
    state.used.learn(&named("light-1"), &peaked(GIB));
    let (x, y) = (sharing(&state, 2, 64, &[]), sharing(&state, 8, 8, &[]));
    let _light = queue_named(&state, 0, "light-1").await;
    assert!(take(&state, &x).await.is_none(), "not full by its cores");
    assert!(take(&state, &y).await.is_some(), "left by the lesser");
    let _heavy = queue_named(&state, 1, "heavy-1").await;
    assert!(take(&state, &y).await.is_none(), "not full by its memory");
    assert!(woken(&x), "left and not woken");
}

/// Two sessions of 8 cores and 16 GiB, each routing one build: that
/// of x, the older, was taken at 8 GiB and that of y at 1.
#[tokio::test]
async fn a_session_is_as_full_as_the_peaks_its_builds_names_had() {
    let state = hub();
    let (x, y) = (sharing(&state, 8, 16, &[8]), sharing(&state, 8, 16, &[1]));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &x).await.is_none(), "their bytes not counted");
    assert!(woken(&y), "left and not woken");
}

/// One look leaves two builds whose name's run peaked at 8 GiB to
/// sessions of 64 cores and 64 GiB. x, the older, routes a build of 3
/// cores and 4 GiB; y has none and two slots. The first is left to y,
/// which is then the fuller, by its memory. The asker registered no
/// memory, and has no slot to weigh.
#[tokio::test]
async fn a_build_left_in_a_look_fills_the_memory_of_its_session() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &peaked(8 * GIB));
    let (a, sizes) = (full(&state), (Some(64), Some(64 * GIB)));
    let x = holding(&state, 1, sizes, &[(3000, 4 * GIB)]);
    let y = holding(&state, 2, sizes, &[]);
    let _clients = [
        queue_named(&state, 0, "heavy-1").await,
        queue_named(&state, 1, "heavy-1").await,
    ];
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&y), "the first not left to the emptier");
    assert!(woken(&x), "a build left in this look filled no memory");
}

/// A worker that registered no memory gives the hub nothing to weigh
/// its memory by: where it could take the build with an idle slot, the
/// sessions are weighed by their cores alone. Here all have 8, and the
/// asker, with the least memory, keeps the heavy build.
#[tokio::test]
async fn memory_is_not_weighed_where_a_free_session_registered_none() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &peaked(8 * GIB));
    let a = sharing(&state, 8, 16, &[]);
    let _x = holding(&state, 1, (Some(8), None), &[]);
    let _y = sharing(&state, 8, 64, &[]);
    let _client = queue_named(&state, 0, "heavy-1").await;
    assert!(take(&state, &a).await.is_some(), "weighed by memory");
}

/// x, of 64 cores, reported 0 bytes for its builds; y has 8 cores and
/// 64 GiB. x is full by its memory, so a build is left to y.
#[tokio::test]
async fn a_worker_that_reported_no_bytes_is_full_by_memory() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &peaked(8 * GIB));
    let a = full(&state);
    let x = holding(&state, 1, (Some(64), Some(0)), &[]);
    let y = sharing(&state, 8, 64, &[]);
    let _client = queue_named(&state, 0, "heavy-1").await;
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&y) && !woken(&x), "left to the worker of 0 bytes");
}

/// Beside x, which reported 0 bytes, the others are still weighed by
/// memory: all have 8 cores, and the asker, with 16 GiB, leaves the
/// heavy build to y, with 64.
#[tokio::test]
async fn memory_is_weighed_beside_a_worker_that_reported_no_bytes() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &peaked(8 * GIB));
    let a = sharing(&state, 8, 16, &[]);
    let _x = holding(&state, 1, (Some(8), Some(0)), &[]);
    let y = sharing(&state, 8, 64, &[]);
    let _client = queue_named(&state, 0, "heavy-1").await;
    assert!(take(&state, &a).await.is_none(), "not weighed by memory");
    assert!(woken(&y), "left and not woken");
}

/// A worker may report any peak. The bytes of x's two builds are more
/// than can be counted, and count as the most that can: x is fuller
/// than y, whose one build fills half of its memory.
#[tokio::test]
async fn bytes_beyond_counting_count_as_the_most_that_can_be() {
    let state = hub();
    let sizes = (Some(8), Some(16 * GIB));
    let x = holding(&state, 1, sizes, &[(0, u64::MAX), (0, 2)]);
    let y = holding(&state, 1, sizes, &[(0, 8 * GIB)]);
    let _client = queue(&state, 0).await;
    assert!(take(&state, &x).await.is_none(), "its bytes wrapped");
    assert!(woken(&y), "left and not woken");
}

/// x, of 16 GiB, routes a build of 2^64 - 11 bytes and y, of a byte
/// less, one of 2^64 - 1 - 4 GiB. A build of a name whose run peaked
/// at 8 GiB is left to x, as with it both count the most that can be
/// and x has more memory. x's sum, with that build added, stays the
/// most, and the next build, of a name whose run peaked at 1 GiB, is
/// left to y.
#[tokio::test]
async fn a_left_build_whose_bytes_overflow_keeps_its_session_the_fullest() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &peaked(8 * GIB));
    state.used.learn(&named("light-1"), &peaked(GIB));
    let a = full(&state);
    let x = holding(&state, 2, (Some(64), Some(16 * GIB)), &[(0, u64::MAX - 10)]);
    let y = holding(
        &state,
        2,
        (Some(64), Some(16 * GIB - 1)),
        &[(0, u64::MAX - 4 * GIB)],
    );
    let _clients = [
        queue_named(&state, 0, "heavy-1").await,
        queue_named(&state, 1, "light-1").await,
    ];
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&x), "the first not left to x");
    assert!(woken(&y), "x's sum wrapped");
}

/// m, a real session whose worker registered 8 cores and 16 GiB, takes
/// a build of a name whose run peaked at 8 GiB. s, as large and with a
/// free slot, routes one build taken at `gib` GiB. What s takes of a
/// build of a name whose run peaked at 1 GiB, which both could take.
async fn s_takes_beside_a_real_session(gib: u64) -> Option<Job> {
    let state = hub();
    state.used.learn(&named("heavy-1.0"), &peaked(8 * GIB));
    state.used.learn(&named("light-1"), &peaked(GIB));
    let register = Register {
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        cores: Some(8),
        build_memory: Some(16 * GIB),
        ..Default::default()
    };
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    // The worker's ends of its Session, held: the hub ends a worker
    // whose Session ends.
    let ((bulk_tx, _from_bulk), (_to_bulk, bulk_rx)) = (mpsc::channel(64), mpsc::channel(64));
    let (ctl, bulk) = ((out_tx, in_rx), (bulk_tx, bulk_rx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    let assigned = |m: hub_message::Msg| matches!(m, hub_message::Msg::Assignment(_)).then_some(());
    let _first = queue_named(&state, 0, "heavy-1.1").await;
    to_hub.send(two_free_slots()).await.unwrap();
    next(&mut from_hub, assigned).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    let s = sharing(&state, 8, 16, &[gib]);
    let _second = queue_named(&state, 1, "light-1").await;
    take(&state, &s).await
}

/// The build a session took weighs the peak its name had: m's fills
/// 9 of its 16 GiB with the next build, and s, at 5 of 16, keeps that.
#[tokio::test(start_paused = true)]
async fn a_build_a_session_took_weighs_the_peak_its_name_had() {
    let kept = s_takes_beside_a_real_session(4).await;
    assert!(kept.is_some(), "left to a session with 8 GiB taken");
}

/// A session is weighed by the memory its worker registered: s, at
/// 13 of 16 GiB with the next build, leaves that to m, at 9 of 16.
#[tokio::test(start_paused = true)]
async fn a_session_is_weighed_by_the_memory_its_worker_registered() {
    let left = s_takes_beside_a_real_session(12).await;
    assert!(left.is_none(), "kept beside one with more memory free");
}
