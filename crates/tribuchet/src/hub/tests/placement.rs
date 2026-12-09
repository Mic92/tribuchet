use super::*;

use futures_util::FutureExt;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::super::placement::{Scan, fuller};

fn hub() -> Arc<HubState> {
    Arc::new(HubState::for_test(Duration::from_secs(30)))
}

/// What the hub holds of a session after a declaration of `capacity`
/// with `free` build slots free, `sent` assignments on their way.
fn declared(sent: u64, capacity: u32, free: Option<u32>) -> Admission {
    let mut a = Admission {
        sent,
        ..Default::default()
    };
    a.declare(&RequestJob {
        capacity,
        assignments: Some(0),
        free_slots: free,
    });
    a
}

/// A session of `state` whose worker serves `system` and declared so.
fn seat(state: &Arc<HubState>, system: &str, capacity: u32, free: Option<u32>) -> CapsGuard {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: [(system.to_owned(), HashSet::new())].into(),
        max_jobs: 2,
    };
    let admission = Arc::new(Mutex::new(declared(0, capacity, free)));
    let room = Room::new(admission, caps.clone(), &Router::default(), None);
    CapsGuard::new(state.clone(), caps, room)
}

/// A session with `slots` slots free whose worker registered `cores`
/// and which routes `builds` builds.
fn sized(state: &Arc<HubState>, slots: u32, cores: Option<u32>, builds: usize) -> CapsGuard {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 2,
    };
    let router = Router::default();
    for n in 0..builds {
        drop(router.register(&n.to_string()));
    }
    let admission = Arc::new(Mutex::new(declared(0, slots + 1, Some(slots))));
    let room = Room::new(admission, caps.clone(), &router, cores);
    CapsGuard::new(state.clone(), caps, room)
}

/// Every slot busy: it declares the one build it would stage ahead.
fn full(state: &Arc<HubState>) -> CapsGuard {
    seat(state, "x86_64-linux", 1, Some(0))
}

/// `slots` slots with no build in them, and the lookahead.
fn idle(state: &Arc<HubState>, slots: u32) -> CapsGuard {
    seat(state, "x86_64-linux", slots + 1, Some(slots))
}

/// Queues build `n` with a client attached and wakes nobody.
async fn queue(state: &HubState, n: usize) -> mpsc::Receiver<Result<AttachEvent, Status>> {
    let j = job(n, Arc::new(Replay::default()));
    let client = j.replay.subscribe().await;
    state.queue.lock().await.push_back(j);
    client
}

/// What `seat` takes at one look at the queue.
async fn take(state: &HubState, seat: &CapsGuard) -> Option<Job> {
    state.take_job(&seat.caps, seat.id).await
}

/// Whether a wake is stored for `seat`. It is consumed.
fn woken(seat: &CapsGuard) -> bool {
    seat.room.wake.notified().now_or_never().is_some()
}

/// `capacity` counts the one build a worker stages ahead when every
/// slot is busy. That one is no idle slot.
#[test]
fn idle_slots_are_what_is_free_less_the_lookahead() {
    // Two empty slots. One of two busy. Both busy: the lookahead alone.
    assert_eq!(declared(0, 3, Some(2)).idle(), Some(2));
    assert_eq!(declared(0, 2, Some(1)).idle(), Some(1));
    assert_eq!(declared(0, 1, Some(0)).idle(), Some(0));
    // An assignment the declaration had not seen is on its way to a slot.
    assert_eq!(declared(1, 3, Some(2)).idle(), Some(1));
    // worker_loop lowers `free` at each take: here down to the lookahead.
    let mut taken = declared(0, 3, Some(2));
    taken.free = 1;
    assert_eq!(taken.idle(), Some(0));
    // The lookahead build is sent as well: still none, and not below.
    taken.free = 0;
    assert_eq!(taken.idle(), Some(0));
    // More free slots than capacity leave no lookahead. Untold is no number.
    assert_eq!(declared(0, 1, Some(5)).idle(), Some(1));
    assert_eq!(declared(0, 3, None).idle(), None);
}

/// A worker stages no build ahead while one already waits for a slot:
/// its lookahead comes and goes, and the last declaration says which.
#[test]
fn the_last_declaration_says_whether_a_build_is_staged_ahead() {
    let mut a = declared(0, 3, Some(2));
    a.declare(&RequestJob {
        capacity: 2,
        assignments: Some(0),
        free_slots: Some(2),
    });
    assert_eq!(a.idle(), Some(2));
}

/// A worker with every slot busy asks for one build to stage ahead.
/// While another session has a slot with no build in it, the build is
/// left to that one. A session as full as the asker is no better place.
#[tokio::test]
async fn a_build_is_left_to_a_session_with_a_free_slot() {
    let state = hub();
    let (a, _as_full) = (full(&state), full(&state));
    let _client = queue(&state, 0).await;
    let j = take(&state, &a).await.expect("left to a full session");
    state.queue.lock().await.push_back(j);
    let _m = idle(&state, 1);
    assert!(take(&state, &a).await.is_none(), "staged ahead");
}

/// A worker that predates `free_slots` takes what it asks for, as
/// before, and nothing is left to it: the hub cannot tell its
/// lookahead from a free slot.
#[tokio::test]
async fn a_session_that_tells_nothing_takes_as_before_and_is_left_nothing() {
    let state = hub();
    let a = full(&state);
    let untold = seat(&state, "x86_64-linux", 2, None);
    let _client = queue(&state, 0).await;
    let j = take(&state, &a).await.expect("left to an untold session");
    state.queue.lock().await.push_back(j);
    let _m = idle(&state, 1);
    assert!(take(&state, &untold).await.is_some(), "it left a build");
}

#[tokio::test]
async fn a_build_is_not_left_to_a_session_that_does_not_serve_it() {
    let state = hub();
    let a = full(&state);
    let _other_system = seat(&state, "aarch64-linux", 3, Some(2));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_some(), "left to another system");
}

/// Of several sessions with a free slot the oldest is left the build,
/// and a session with a free slot keeps whatever it asks for: so the
/// session a build was left to takes it, and no two leave it to each
/// other.
#[tokio::test]
async fn the_session_left_a_build_takes_it_and_a_free_asker_keeps() {
    let state = hub();
    let (a, x, y) = (full(&state), idle(&state, 1), idle(&state, 1));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&x) && !woken(&y), "not left to the oldest");
    let j = take(&state, &y).await.expect("left with a free slot");
    state.queue.lock().await.push_back(j);
    assert!(take(&state, &x).await.is_some());
}

/// A build the asker holds from before a hub restart is its own: no
/// other session may take it, so it is not left to one.
#[tokio::test]
async fn a_build_whose_key_the_asker_holds_is_not_left() {
    let state = hub();
    let (a, _m) = (full(&state), idle(&state, 1));
    let _client = queue(&state, 0).await;
    let own = ["k0".to_owned()].into();
    state.held.lock().unwrap().insert(a.id, own);
    assert!(take(&state, &a).await.is_some(), "its own build was left");
}

/// A build another session holds is not the asker's to take or to
/// leave: it uses up nobody's idle slot, and the next build is left.
#[tokio::test]
async fn a_build_held_elsewhere_takes_no_idle_slot() {
    let state = hub();
    let (a, _m, holder) = (full(&state), idle(&state, 1), full(&state));
    let _clients = [queue(&state, 0).await, queue(&state, 1).await];
    let held = ["k0".to_owned()].into();
    state.held.lock().unwrap().insert(holder.id, held);
    assert!(take(&state, &a).await.is_none(), "a held build counted");
}

/// A build the asker's worker does not serve is not the asker's to take
/// or to leave either: it uses up nobody's idle slot.
#[tokio::test]
async fn a_build_the_asker_does_not_serve_takes_no_idle_slot() {
    let state = hub();
    let a = full(&state);
    let both = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: ["aarch64-linux", "x86_64-linux"]
            .map(|s| (s.to_owned(), HashSet::new()))
            .into(),
        max_jobs: 2,
    };
    let told = Arc::new(Mutex::new(declared(0, 2, Some(1))));
    let room = Room::new(told, both.clone(), &Router::default(), None);
    let _m = CapsGuard::new(state.clone(), both, room);
    let mut other = job(0, Arc::new(Replay::default()));
    other.req.system = "aarch64-linux".into();
    let _clients = [other.replay.subscribe().await, queue(&state, 1).await];
    state.queue.lock().await.push_front(other);
    assert!(
        take(&state, &a).await.is_none(),
        "an unserved build counted"
    );
}

#[tokio::test]
async fn a_session_that_ends_leaves_the_rooms_and_wakes_the_others() {
    let state = hub();
    let (a, b, m) = (full(&state), full(&state), idle(&state, 1));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_none());
    drop(m);
    assert!(woken(&a) && woken(&b), "a session ended unnoticed");
    assert!(take(&state, &a).await.is_some(), "left to the ended");
}

/// Each build a scan leaves counts against the idle slots of the
/// session it is left to, and each such session is woken.
#[tokio::test]
async fn one_scan_leaves_a_session_no_more_than_its_idle_slots() {
    let state = hub();
    let (a, m, n) = (full(&state), idle(&state, 1), idle(&state, 1));
    let _clients = [
        queue(&state, 0).await,
        queue(&state, 1).await,
        queue(&state, 2).await,
    ];
    let j = take(&state, &a).await.expect("three left to two slots");
    assert_eq!(j.key, "k2");
    assert!(woken(&m) && woken(&n), "left and woke nobody");
}

/// Both sessions have a slot free and registered their cores. The
/// build goes where the builds per core, counting it, are fewest:
/// two on 2 cores against four on 64.
#[tokio::test]
async fn of_two_free_sessions_the_one_with_fewer_builds_per_core_takes_the_build() {
    let state = hub();
    let small = sized(&state, 1, Some(2), 1);
    let large = sized(&state, 1, Some(64), 3);
    let _client = queue(&state, 0).await;
    assert!(take(&state, &small).await.is_none(), "kept by the fuller");
    assert!(woken(&large), "left and not woken");
    assert!(take(&state, &large).await.is_some(), "left by the lesser");
}

/// One build on 2 cores and 32 on 64 are equally full: whichever of
/// the two sessions asks keeps the build.
#[tokio::test]
async fn a_tie_stays_with_the_asker() {
    let state = hub();
    let (x, y) = (sized(&state, 1, Some(2), 0), sized(&state, 1, Some(64), 31));
    let _client = queue(&state, 0).await;
    let j = take(&state, &y).await.expect("left to an equal, the older");
    state.queue.lock().await.push_back(j);
    assert!(take(&state, &x).await.is_some(), "left to an equal");
}

/// A worker that registered no cores is weighed by its max_jobs (2
/// here), one that registered 0 by one core, and neither stops the
/// weighing of the others.
#[tokio::test]
async fn a_worker_without_cores_is_weighed_by_its_max_jobs_at_least_one() {
    // One build on 1 core, none on 2.
    let state = hub();
    let (a, _x) = (sized(&state, 1, Some(1), 1), sized(&state, 1, None, 0));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_none(), "weighing turned off");
    // Two builds on 1 core, two on 2.
    let state = hub();
    let (a, _x) = (sized(&state, 1, Some(1), 2), sized(&state, 1, None, 2));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_none(), "not weighed by max_jobs");
    // One build on 1 core, none on 0 counted as 1.
    let state = hub();
    let (a, _x) = (sized(&state, 1, Some(1), 1), sized(&state, 1, Some(0), 0));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_none(), "0 cores not counted as 1");
}

/// A session with every slot busy leaves a build to the session with
/// the fewest builds per core, the oldest of equals: here one on 2
/// cores, two on 8, one on 4.
#[tokio::test]
async fn a_full_asker_leaves_to_the_fewest_builds_per_core() {
    let state = hub();
    let (a, x) = (full(&state), sized(&state, 1, Some(2), 0));
    let (y, z) = (sized(&state, 1, Some(8), 1), sized(&state, 1, Some(4), 0));
    let _client = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_none());
    assert!(!woken(&x) && woken(&y) && !woken(&z), "not to the least");
}

/// A session's builds are those its router holds, and each build a
/// look leaves it counts as one more for the rest of that look.
#[tokio::test]
async fn a_build_counts_while_its_session_routes_it() {
    let state = hub();
    let a = full(&state);
    // x, the older, routes a build; y has none and two slots.
    let (x, y) = (sized(&state, 1, Some(2), 1), sized(&state, 2, Some(2), 0));
    let _first = queue(&state, 0).await;
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&y) && !woken(&x), "a routed build not counted");
    // Two builds in one look: with the first, y is as full as x.
    let _second = queue(&state, 1).await;
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&x), "a build left in this look not counted");
}

/// Builds per core are compared in whole numbers, whatever the counts.
#[test]
fn fuller_is_exact() {
    assert!(fuller((0, 2), (31, 64)).is_eq());
    assert!(fuller((0, 64), (0, 2)).is_lt());
    // Their product is 2^64.
    assert!(fuller(((1 << 63) - 1, 1), (0, 2)).is_gt());
    // Apart by one in 2^53, where a float has no room for it.
    assert!(fuller((1 << 53, 1), ((1 << 53) - 1, 1)).is_gt());
}

/// Telling a build's clients where it runs can wait on a stalled one.
/// Only then does the session count as taking nothing: a hand-over
/// that completes at once hides no free slot.
#[tokio::test(start_paused = true)]
async fn a_session_is_handing_only_while_its_hand_over_waits() {
    let state = hub();
    let (a, m) = (full(&state), idle(&state, 2));
    let _client = queue(&state, 0).await;
    // This publish is a's look at the queue, and it completes at once.
    let scan = async { assert!(take(&state, &a).await.is_none(), "handing at once") };
    hand_over(&state.rooms, &m.room, scan).await;
    let (returns, publish) = oneshot::channel::<()>();
    let publish = async { publish.await.unwrap() };
    let waits = hand_over(&state.rooms, &m.room, publish);
    let meanwhile = async {
        let woke = timeout(QUIET, a.room.wake.notified()).await;
        woke.expect("its hand-over waits and nobody was woken");
        let j = take(&state, &a).await.expect("left to a waiting hand-over");
        state.queue.lock().await.push_back(j);
        returns.send(()).unwrap();
    };
    tokio::join!(waits, meanwhile);
    assert!(take(&state, &a).await.is_none(), "still handing");
}

/// A declaration of two free slots and the lookahead.
fn two_free_slots() -> WorkerMessage {
    let mut m = request_job(3, Some(0));
    if let Some(worker_message::Msg::RequestJob(r)) = &mut m.msg {
        r.free_slots = Some(2);
    }
    m
}

/// A real session m that declared two free slots, and a full session
/// a on the same hub. The declaration woke a. m then waits for the
/// queue to change: every task has run when the 1 ms sleep returns.
async fn free_and_full() -> (Session, CapsGuard) {
    let s = session(vec![], &[]).await;
    let a = full(&s.state);
    s.to_hub.send(two_free_slots()).await.unwrap();
    let woke = timeout(QUIET, a.room.wake.notified()).await;
    woke.expect("a declaration woke no other session");
    tokio::time::sleep(Duration::from_millis(1)).await;
    (s, a)
}

/// The session a build is left to is woken for it and takes it at
/// once, not at its next look at the queue a second later. Its take
/// wakes the others in turn.
#[tokio::test(start_paused = true)]
async fn a_left_build_is_taken_without_the_poll() {
    let (s, a) = free_and_full().await;
    let left_at = tokio::time::Instant::now();
    let _client = queue(&s.state, 0).await;
    assert!(take(&s.state, &a).await.is_none());
    let woke = timeout(QUIET, a.room.wake.notified()).await;
    woke.expect("a take woke no other session");
    assert_eq!(left_at.elapsed(), Duration::ZERO, "taken at the next poll");
}

/// m holds the queued build from before a hub restart and takes it by
/// its key, whatever it declared. The build is one more it routes, so
/// the others look again.
#[tokio::test(start_paused = true)]
async fn a_take_by_key_wakes_the_others_too() {
    let s = session(queued(1), &["k0"]).await;
    let a = full(&s.state);
    let woke = timeout(QUIET, a.room.wake.notified()).await;
    woke.expect("a take by key woke no other session");
}

/// A session is weighed by the cores its worker registered and by the
/// builds its own router holds: m, with 2 cores and the build it
/// resumed, would be fuller than a younger session with two builds on
/// 4 cores, which is left the next build.
#[tokio::test(start_paused = true)]
async fn a_session_is_weighed_by_the_cores_its_worker_registered() {
    let state = hub();
    let resumed = queue(&state, 0).await;
    let register = Register {
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: vec!["k0".into()],
        cores: Some(2),
        ..Default::default()
    };
    let (out_tx, _from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    let a = full(&state);
    to_hub.send(two_free_slots()).await.unwrap();
    let woke = timeout(QUIET, a.room.wake.notified()).await;
    woke.expect("neither its take nor its declaration woke another");
    tokio::time::sleep(Duration::from_millis(1)).await;
    let y = sized(&state, 1, Some(4), 2);
    let _clients = [resumed, queue(&state, 1).await];
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&y), "weighed by other cores or builds than its own");
}

/// The first build's client reads nothing and its channel is full, so
/// m's hand-over of it waits. Its second free slot is not counted
/// until that returns: the full asker takes the next build itself.
#[tokio::test(start_paused = true)]
async fn a_session_whose_hand_over_waits_is_left_nothing() {
    let (s, a) = free_and_full().await;
    let stalled = job(0, Arc::new(Replay::default()));
    let unread = stalled.replay.subscribe().await;
    for _ in 0..unread.max_capacity() {
        let filler = attach_event::Event::Log(Vec::new());
        stalled.replay.publish(filler).await;
    }
    s.state.queue.lock().await.push_back(stalled);
    let _client = queue(&s.state, 1).await;
    assert!(take(&s.state, &a).await.is_none());
    let woke = timeout(QUIET, a.room.wake.notified()).await;
    woke.expect("its hand-over waits and nobody was woken");
    assert!(take(&s.state, &a).await.is_some(), "left to it");
}

/// The choice reads no clock: a build is left however long it has been
/// queued, the sessions connected and the hub up.
#[tokio::test]
async fn a_left_build_is_still_left_however_old_it_the_session_and_the_hub_are() {
    let long_ago = Instant::now().checked_sub(Duration::from_mins(1)).unwrap();
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.started_at = long_ago;
    let state = Arc::new(state);
    let (a, _m) = (full(&state), idle(&state, 1));
    let mut old = job(0, Arc::new(Replay::default()));
    old.queued_at = long_ago;
    let _client = old.replay.subscribe().await;
    state.queue.lock().await.push_back(old);
    assert!(take(&state, &a).await.is_none(), "not left when old");
}

/// A session with an idle slot that would take a build were its builds
/// with no client given up, and does not, wants them given up: not when
/// it would not take it even then, nor with no idle slot. Each row: the
/// asker's idle slots and, of its three builds on 8 cores, those the
/// decider may give up; the other session has two idle slots, 4 cores.
#[test]
fn a_session_wants_builds_with_no_client_given_up_only_where_they_cost_it_one() {
    for (slots, clientless, wants) in [(1, 3, true), (1, 1, false), (0, 3, false)] {
        let state = hub();
        let a = sized(&state, slots, Some(8), 3);
        let _b = sized(&state, 2, Some(4), 0);
        let open: HashSet<String> = (0..clientless).map(|n: usize| n.to_string()).collect();
        let mut scan = Scan::new(&state.rooms, a.id, None, &open);
        let j = job(9, Arc::new(Replay::default()));
        assert!(!scan.keeps(&j), "kept by the asker");
        let wanted = a.room.take_wants().contains_key(&j.id);
        assert_eq!(wanted, wants, "{slots} idle, {clientless} with no client");
    }
}

/// A seat wants nothing given up for a build it takes itself, and a
/// free seat without cores is weighed by its max_jobs, so the asker
/// does not keep the build as an equal. Build 2 has no client.
#[test]
fn the_winner_wants_nothing_given_up_and_a_seat_without_cores_is_weighed() {
    let open: HashSet<String> = ["2".to_owned()].into();
    let j = job(9, Arc::new(Replay::default()));
    // The asker, 3 builds on 8 cores, one with no client, wins over 2 on 4.
    let state = hub();
    let a = sized(&state, 1, Some(8), 3);
    let b = sized(&state, 1, Some(4), 2);
    assert!(Scan::new(&state.rooms, a.id, None, &open).keeps(&j));
    assert!(a.room.take_wants().is_empty(), "the winner wants");
    assert!(b.room.take_wants().is_empty());
    // A third session without cores, weighed as 2 cores with no build:
    // the asker, 2 builds on 4, is the fullest and does not keep it.
    let state = hub();
    let a = sized(&state, 1, Some(4), 2);
    let _b = sized(&state, 1, Some(8), 3);
    let _c = idle(&state, 1);
    let keeps = Scan::new(&state.rooms, a.id, None, &open).keeps(&j);
    assert!(!keeps, "kept as an equal of a seat without cores");
    assert!(a.room.take_wants().is_empty(), "the asker wants");
}
