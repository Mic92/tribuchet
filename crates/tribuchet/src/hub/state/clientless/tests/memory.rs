//! Clientless builds given up, or not, for memory and keys.

use super::*;
use crate::hub::placement::{Room, Used};
use crate::hub::{CapsGuard, Router};
use crate::proto::{AttachEvent, BuildUsage};

const GIB: u64 = 1 << 30;

/// Session `w0` with `slots`, its builds' memory (None: unreported), a
/// declared limit and no slot free; its router, to route builds.
fn worker(state: &Arc<HubState>, slots: u32, memory: Option<u64>) -> (CapsGuard, Router) {
    seat(state, (slots, 0), memory)
}

/// A session with `slots`, `free` of them free, its builds' memory and a
/// declared limit; its router. Sessions take ids in the order made.
fn seat(
    state: &Arc<HubState>,
    (slots, free): (u32, u32),
    memory: Option<u64>,
) -> (CapsGuard, Router) {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: slots,
    };
    let router = Router::default();
    let admission = Admission {
        free,
        ..Default::default()
    };
    let admission = Arc::new(StdMutex::new(admission));
    let room = Room::new(admission.clone(), caps.clone(), &router, Some(4), memory);
    let seat = CapsGuard::new(state.clone(), caps, room);
    let (limit, free) = (Some(Duration::from_secs(600)), &state.clientless.free);
    state.build_timeouts.lock().unwrap().insert(seat.id, limit);
    free.lock().unwrap().insert(seat.id, admission);
    (seat, router)
}

/// Build `n` of output name `name`.
fn named(n: usize, name: &str) -> Job {
    let mut j = job(n, Arc::new(Replay::default()));
    let out = format!("/nix/store/00000000000000000000000000000000-{name}");
    j.req.outputs = [("out".to_owned(), out)].into();
    j
}

/// A build's attach client.
type Client = tokio::sync::mpsc::Receiver<Result<AttachEvent, tonic::Status>>;

/// `j` dispatched to `seat` and routed there at `gib`, with a client:
/// its listing, and the client.
async fn run<'a>(
    state: &'a Arc<HubState>,
    (seat, router): &(CapsGuard, Router),
    j: &Job,
    gib: u64,
) -> (Listed<'a>, Client) {
    let client = j.replay.subscribe().await;
    let listed = state.list_dispatch(j, seat.id, false);
    drop(router.register(&j.id, (1000, gib * GIB), None, Used::key(&j.req)));
    (listed, client)
}

/// For the first test: the queued build's name, and whether the run is
/// given up.
const ROWS: [(&str, &str, bool); 2] = [
    ("its key", "fresh-1.1", false),
    ("another key", "other-1.0", true),
];

/// A run that succeeded at `gib`.
fn ran(gib: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: 1000,
        cpu_usec: 1_000_000,
        peak_memory_bytes: gib * GIB,
        ..Default::default()
    }
}

/// One worker with one slot, and on it the first run of a key, its
/// client gone; queued, a build with a client of another key, which waits
/// for the slot: the run is given up; or of that key, held for it: the
/// run is kept, as giving it up would teach the key only a failure.
#[tokio::test(start_paused = true)]
async fn a_clientless_run_is_given_up_for_a_slot_not_for_its_key() {
    for (row, name, given_up) in ROWS {
        let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
        state.clientless.deciding.store(true, Ordering::Relaxed);
        let w = worker(&state, 1, None);
        let first = named(0, "fresh-1.0");
        let (_listed, first_client) = run(&state, &w, &first, 1).await;
        let queued = named(100, name);
        let _client = queued.replay.subscribe().await;
        state.queue.lock().await.push_back(queued);
        drop(first_client);
        first.replay.checked(false, Instant::now());
        tokio::time::advance(FLOOR + Duration::from_secs(1)).await;
        state.give_up_clientless().await;
        assert_eq!(state.given_up(&first.id).is_cancelled(), given_up, "{row}");
    }
}

/// A queued build whose key learned 7 GiB, at an 8 GiB worker with every
/// slot busy: a clientless 1 GiB run beside a 2 GiB run with a client.
/// It fits neither now nor with the clientless run given up, so the run
/// is kept: its slot would not let the build in.
#[tokio::test(start_paused = true)]
async fn a_check_reads_what_a_queued_builds_key_learned_since() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    state.clientless.deciding.store(true, Ordering::Relaxed);
    let w = worker(&state, 2, Some(8 * GIB));
    let q = named(100, "q-1.0");
    state.used.learn(&q.req, &ran(1));
    state.used.learn(&q.req, &ran(7));
    let _client = q.replay.subscribe().await;
    state.queue.lock().await.push_back(q);
    let (gone, here) = (named(0, "c-1.0"), named(1, "f-1.0"));
    let (_gone_listed, gone_client) = run(&state, &w, &gone, 1).await;
    let _here = run(&state, &w, &here, 2).await;
    drop(gone_client);
    gone.replay.checked(false, Instant::now());
    tokio::time::advance(FLOOR + Duration::from_secs(1)).await;
    state.give_up_clientless().await;
    let given_up = state.given_up(&gone.id).is_cancelled();
    assert!(!given_up, "given up for a slot it cannot use");
}

/// A queued build whose key learned `gib`, with a client; its client.
async fn queue(state: &Arc<HubState>, name: &str, gib: u64) -> Client {
    let q = named(100, name);
    state.used.learn(&q.req, &ran(gib));
    let client = q.replay.subscribe().await;
    state.queue.lock().await.push_back(q);
    client
}

/// `jobs`, their `clients` gone, open to be given up at the check: which
/// are given up.
async fn check(state: &Arc<HubState>, clients: Vec<Client>, jobs: &[Job]) -> Vec<bool> {
    drop(clients);
    for j in jobs {
        j.replay.checked(false, Instant::now());
    }
    tokio::time::advance(FLOOR + Duration::from_secs(1)).await;
    state.give_up_clientless().await;
    (jobs.iter())
        .map(|j| state.given_up(&j.id).is_cancelled())
        .collect()
}

/// One queued 4 GiB build short of memory on two 8 GiB workers, each
/// short only for a clientless 4 GiB run beside a 2 GiB run with a
/// client, no slot free: one clientless run is given up, enough for the
/// one build, not one on each worker; at the first worker by id.
#[tokio::test(start_paused = true)]
async fn one_build_short_of_memory_gives_up_one_clientless_run() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    state.clientless.deciding.store(true, Ordering::Relaxed);
    let _client = queue(&state, "q-1.0", 4).await;
    let (mut listed, mut gone, mut jobs, mut seats) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut kept = Vec::new();
    for w in 0..2 {
        let s = seat(&state, (2, 0), Some(8 * GIB));
        let (g, h) = (named(w * 2, "c-1.0"), named(w * 2 + 1, "f-1.0"));
        let (l, client) = run(&state, &s, &g, 4).await;
        listed.push(l);
        gone.push(client);
        kept.push(run(&state, &s, &h, 2).await);
        jobs.push(g);
        seats.push(s);
    }
    assert_eq!(check(&state, gone, &jobs).await, [true, false]);
}

/// A 2 GiB build waits for a slot at an 8 GiB worker with one slot, held
/// by a clientless 1 GiB run; another 8 GiB worker, first by id, has a
/// free slot, but a clientless 7 GiB run there leaves it short of memory.
/// The slot rule gives up the 1 GiB run, which lets the build in; the build
/// wants no memory freed as well, so the 7 GiB run is kept.
#[tokio::test(start_paused = true)]
async fn a_build_waiting_for_a_slot_wants_no_memory_freed_too() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    state.clientless.deciding.store(true, Ordering::Relaxed);
    let _client = queue(&state, "q-1.0", 2).await;
    let (mut listed, mut gone, mut jobs, mut seats) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (w, slots, gib) in [(0, (2, 1), 7), (1, (1, 0), 1)] {
        let s = seat(&state, slots, Some(8 * GIB));
        let g = named(w, &format!("c{w}-1.0"));
        let (l, client) = run(&state, &s, &g, gib).await;
        listed.push(l);
        gone.push(client);
        jobs.push(g);
        seats.push(s);
    }
    assert_eq!(check(&state, gone, &jobs).await, [false, true]);
}

/// A 16 GiB build, larger than the one 8 GiB worker, waits for it to be
/// empty, a slot free there; a clientless 1 GiB run is all it holds. It
/// wants that run given up: freed, the worker is empty and admits it, so
/// its wait is not unbounded. A queued build with no client wants none.
#[tokio::test(start_paused = true)]
async fn a_build_larger_than_every_worker_wants_a_clientless_run_given_up() {
    for (row, with_client) in [("a client", true), ("no client", false)] {
        let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
        state.clientless.deciding.store(true, Ordering::Relaxed);
        let client = queue(&state, "big-1.0", 16).await;
        let _client = with_client.then_some(client);
        let s = seat(&state, (2, 1), Some(8 * GIB));
        let g = named(0, "c-1.0");
        let (_listed, gone) = run(&state, &s, &g, 1).await;
        let given_up = check(&state, vec![gone], &[g]).await;
        assert_eq!(given_up, [with_client], "{row}");
    }
}

/// The same build at a worker holding two clientless 1 GiB runs: each
/// check gives up one of them for it, not both at once.
#[tokio::test(start_paused = true)]
async fn a_build_short_of_memory_gives_up_one_run_a_check() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    state.clientless.deciding.store(true, Ordering::Relaxed);
    let _client = queue(&state, "big-1.0", 16).await;
    let s = seat(&state, (3, 1), Some(8 * GIB));
    let (mut listed, mut gone) = (Vec::new(), Vec::new());
    let jobs = [named(0, "c-1.0"), named(1, "d-1.0")];
    for g in &jobs {
        let (l, client) = run(&state, &s, g, 1).await;
        listed.push(l);
        gone.push(client);
    }
    let given_up = check(&state, gone, &jobs).await;
    assert_eq!(given_up.iter().filter(|g| **g).count(), 1, "{given_up:?}");
}
