//! Which clientless builds the decider gives up.

use std::sync::atomic::AtomicU32;
use std::time::Instant as Now;

use super::*;
use crate::proto::{BuildRequest, attach_event};
use Queued::{Clientless, Held, Waiting};

use super::super::SUB_CHANNEL_SLACK;

fn job(n: usize, replay: Arc<Replay>) -> Job {
    let req = BuildRequest {
        system: "x86_64-linux".into(),
        ..Default::default()
    };
    Job {
        id: format!("{n:032x}"),
        key: format!("k{n}"),
        req,
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay,
        listing: StdMutex::default(),
        attempts: 0,
        queued_at: Now::now(),
    }
}

/// A build dispatched to worker `on`, `ran` seconds ago; its clients
/// gone `away` seconds ago (None: it has one).
#[derive(Clone, Copy)]
struct Run {
    on: u64,
    ran: u64,
    away: Option<u64>,
}

fn gone(on: u64, ran: u64, away: u64) -> Run {
    Run {
        on,
        ran,
        away: Some(away),
    }
}

fn here(on: u64, ran: u64) -> Run {
    Run {
        away: None,
        ..gone(on, ran, 0)
    }
}

/// Each worker's slots, and whether one of them is free.
type Workers = &'static [(u32, bool)];

const ONE: Workers = &[(1, false)];
const TWO: Workers = &[(2, false)];
const PAIR: Workers = &[(1, false), (1, false)];
const FREE: Workers = &[(1, false), (1, true)];

const HOUR: u64 = 3600;

/// A queued build: with a client, without, or with a client and its key
/// held by a worker.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Queued {
    Waiting,
    Clientless,
    Held,
}

const WAITING: &[Queued] = &[Waiting];

/// A row: the workers, the builds dispatched, those queued, those given up.
type Row<'a> = (Workers, &'a [Run], &'a [Queued], &'a [usize]);

/// Which builds the decider gives up: once their clients have been gone
/// FLOOR, for waiting work (a queued build with a client that no worker
/// with a free slot serves and none holds, or one staged beyond its
/// worker's slots), the one with the least work sunk first, then the one
/// longest gone, no more than that work needs, hub-wide; and any on a
/// worker gone. Each row: the workers' slots (and a free one), the
/// builds dispatched, those queued.
#[tokio::test(start_paused = true)]
async fn the_decider_gives_up_what_waiting_work_needs() {
    let rows: &[Row<'_>] = &[
        (ONE, &[gone(0, 3 * HOUR, 3 * HOUR - 60)], &[], &[]),
        (ONE, &[gone(0, 60, 14)], WAITING, &[0]),
        (ONE, &[gone(0, 60, 13)], WAITING, &[]),
        (ONE, &[here(0, 60)], WAITING, &[]),
        (ONE, &[gone(0, 60, 14)], &[Clientless, Held], &[]),
        (FREE, &[gone(0, 60, 14)], WAITING, &[]),
        // A build with a client staged beyond its worker's two slots.
        (TWO, &[gone(0, 30, 14), here(0, 30), here(0, 30)], &[], &[0]),
        // The one short of FLOOR does not shield the one past it.
        (TWO, &[gone(0, 74, 14), gone(0, 14, 6)], WAITING, &[0]),
        // One waiting build gives up one build; as much run and as long
        // gone: the first by id.
        (TWO, &[gone(0, 50, 20), gone(0, 50, 20)], WAITING, &[0]),
        // The one that ran least, hub-wide.
        (PAIR, &[gone(0, 201, 200), gone(1, 200, 200)], WAITING, &[1]),
        (TWO, &[gone(0, 20, 20), gone(0, 3020, 20)], WAITING, &[0]),
        // As much run: the one longest gone.
        (TWO, &[gone(0, HOUR, 20), gone(0, HOUR, 30)], WAITING, &[1]),
        // Two waiting builds use both slots.
        (
            TWO,
            &[gone(0, 3020, 20), gone(0, 20, 20)],
            &[Waiting, Waiting],
            &[0, 1],
        ),
        // Its worker gone.
        (&[], &[gone(7, 60, 14)], &[], &[0]),
    ];
    for (n, &(workers, runs, queued, given_up)) in rows.iter().enumerate() {
        let decision = decided(workers, runs, queued, None).await;
        assert_eq!(decision, given_up, "row {n}:");
    }
}

/// A worker's heartbeat: the worker, its CPU arbiter's leader and the
/// builds it keeps frozen, of the runs.
type Frozen = Option<(u64, usize, &'static [usize])>;

/// A build with no client that, as its worker's arbiter's leader, keeps
/// one with a client frozen is given up once its clients have been gone
/// FLOOR, whatever its run time, with no work waiting; not when it has
/// a client, nor when the builds it keeps frozen have none, nor by
/// another worker's heartbeat.
#[tokio::test(start_paused = true)]
async fn the_decider_gives_up_a_clientless_leader_freezing_a_client() {
    let rows: &[(&[Run], Frozen, &[usize])] = &[
        (&[gone(0, HOUR, 14), here(0, 60)], Some((0, 0, &[1])), &[0]),
        (&[gone(0, HOUR, 13), here(0, 60)], Some((0, 0, &[1])), &[]),
        (&[here(0, HOUR), here(0, 60)], Some((0, 0, &[1])), &[]),
        (
            &[gone(0, HOUR, 14), gone(0, 60, 5)],
            Some((0, 0, &[1])),
            &[],
        ),
        (&[gone(0, HOUR, 14), here(0, 60)], Some((0, 0, &[])), &[]),
        (&[gone(0, HOUR, 14), here(0, 60)], None, &[]),
        (&[gone(0, HOUR, 14), here(0, 60)], Some((1, 0, &[1])), &[]),
    ];
    for (n, &(runs, frozen, given_up)) in rows.iter().enumerate() {
        assert_eq!(decided(TWO, runs, &[], frozen).await, given_up, "row {n}");
    }
}

/// The builds of `runs` that the decider gives up, with `workers`,
/// `queued` and the heartbeat `frozen`.
async fn decided(
    workers: &[(u32, bool)],
    runs: &[Run],
    queued: &[Queued],
    frozen: Frozen,
) -> Vec<usize> {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    state.clientless.deciding.store(true, Ordering::Relaxed);
    for (id, &(slots, free)) in (0..).zip(workers) {
        let caps = WorkerCaps {
            name: format!("w{id}"),
            connected_at: Now::now(),
            systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
            max_jobs: slots,
        };
        state.worker_caps.lock().unwrap().insert(id, caps);
        let free = Arc::new(AtomicU32::new(u32::from(free)));
        state.clientless.free.lock().unwrap().insert(id, free);
    }
    let mut clients = Vec::new();
    for (n, q) in queued.iter().enumerate() {
        let j = job(100 + n, Arc::new(Replay::default()));
        if *q == Queued::Held {
            state.held.lock().unwrap().insert(0, [j.key.clone()].into());
        }
        if *q != Queued::Clientless {
            clients.push(j.replay.subscribe().await);
        }
        state.queue.lock().await.push_back(j);
    }
    let (mut jobs, mut run_clients) = (Vec::new(), Vec::new());
    for b in 0..runs.len() {
        let j = job(b, Arc::new(Replay::default()));
        run_clients.push(Some(j.replay.subscribe().await));
        jobs.push(j);
    }
    // Each build starts `ran` before the decision, and its clients leave
    // `away` before it, in that order.
    let end = runs.iter().map(|r| r.ran).max().unwrap_or(0);
    let mut events: Vec<(u64, bool, usize)> = Vec::new();
    for (b, r) in runs.iter().enumerate() {
        events.push((end - r.ran, false, b));
        events.extend(r.away.map(|a| (end - a, true, b)));
    }
    events.sort_unstable();
    let t0 = Instant::now();
    let mut listed = Vec::new();
    for (at, leaves, b) in events {
        tokio::time::advance(t0 + Duration::from_secs(at) - Instant::now()).await;
        if leaves {
            drop(run_clients[b].take());
            jobs[b].replay.checked(false, Instant::now());
        } else {
            listed.push(state.list_dispatch(&jobs[b], runs[b].on, false));
        }
    }
    tokio::time::advance(t0 + Duration::from_secs(end) - Instant::now()).await;
    if let Some((worker, leader, held)) = frozen {
        let key = |b: &usize| jobs[*b].key.clone();
        let said = (key(&leader), held.iter().map(key).collect());
        state.frozen_by.lock().unwrap().insert(worker, said);
    }
    state.give_up_clientless().await;
    let given_up = |b: &usize| state.given_up(&jobs[*b].id).is_cancelled();
    (0..jobs.len()).filter(given_up).collect()
}

/// A build's absence runs from its clients leaving, across its
/// dispatches, and a resume by the worker that holds it keeps its run; a
/// fresh dispatch starts one.
#[tokio::test(start_paused = true)]
async fn a_resume_keeps_the_run_and_the_absence() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    state.clientless.deciding.store(true, Ordering::Relaxed);
    let j = job(0, Arc::new(Replay::default()));
    let first = state.list_dispatch(&j, 1, false);
    let started = state.dispatched()[&j.id].started;
    j.replay.checked(false, Instant::now());
    let left = j.replay.clientless();
    drop(first);
    tokio::time::advance(Duration::from_secs(8)).await;
    let again = state.list_dispatch(&j, 2, true);
    let resumed = state.dispatched()[&j.id].started;
    j.replay.checked(false, Instant::now());
    assert_eq!((resumed, j.replay.clientless()), (started, left));
    drop(again);
    let _fresh = state.list_dispatch(&j, 3, false);
    let fresh = state.dispatched()[&j.id].started;
    assert_ne!(fresh, started);
}

/// The decider never holds the hub's queue while it waits on a queued
/// build's replay: a client that stopped reading holds that replay's
/// lock for SUB_STALL in publish, and take_job, requeue and submit all
/// need the queue, which must not wait the 60 s with it.
#[tokio::test(start_paused = true)]
async fn the_decider_never_holds_the_queue_across_a_replay_wait() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let replay = Arc::new(Replay::default());
    // A client that never reads: its channel is full after SUB_CHANNEL_SLACK.
    let _client = replay.subscribe().await;
    for _ in 0..SUB_CHANNEL_SLACK {
        replay
            .publish(attach_event::Event::Log(b"x".to_vec()))
            .await;
    }
    state.queue.lock().await.push_back(job(0, replay.clone()));
    // The next event waits SUB_STALL for it, holding the replay's lock.
    let publisher = replay.clone();
    let note = attach_event::Event::Log(b"note".to_vec());
    let publishing = tokio::spawn(async move { publisher.publish(note).await });
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    let busy = tokio::time::timeout(Duration::ZERO, replay.has_subscribers()).await;
    assert!(busy.is_err(), "publish holds the replay's lock");
    let decider = state.clone();
    let deciding = tokio::spawn(async move { decider.waiting_queued().await.len() });
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    let t0 = Instant::now();
    drop(state.queue.lock().await);
    let waited = t0.elapsed();
    publishing.await.unwrap();
    // The stalled client was dropped: the build no longer waits.
    assert_eq!(deciding.await.unwrap(), 0, "the decider ended");
    assert!(
        waited < Duration::from_secs(1),
        "take_job waited {waited:?} for the queue behind one stalled client"
    );
}
