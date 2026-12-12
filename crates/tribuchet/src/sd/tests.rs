//! The watchdog's pings, and a runtime's sockets, while runtime workers
//! are blocked.

use std::io::Write as _;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use tokio::net::UnixStream;
use tokio::runtime::Runtime;

use super::feed;
use crate::rt;

const WORKERS: usize = 4;
/// The watchdog timeout the tests feed: a ping every 50 ms.
const TIMEOUT: Duration = Duration::from_millis(200);
/// Upper bound on a wait, so a failing test ends.
const PATIENCE: Duration = Duration::from_secs(10);

/// Times of the pings, awaitable from a plain thread.
#[derive(Default)]
struct Pings {
    at: Mutex<Vec<Instant>>,
    cv: Condvar,
}

impl Pings {
    /// Whether `n` pings came after `since` within `timeout`.
    fn wait_after(&self, since: Instant, n: usize, timeout: Duration) -> bool {
        let short = |at: &mut Vec<Instant>| at.iter().filter(|t| **t > since).count() < n;
        let at = self.at.lock().unwrap();
        let (mut at, _) = self.cv.wait_timeout_while(at, timeout, short).unwrap();
        !short(&mut at)
    }
}

/// A runtime of WORKERS workers, as every role builds it, whose
/// watchdog is fed, and its pings.
fn fed() -> (Runtime, Arc<Pings>) {
    let rt = rt::builder().worker_threads(WORKERS).build().unwrap();
    let pings = Arc::<Pings>::default();
    let p = pings.clone();
    {
        let _rt = rt.enter();
        feed(TIMEOUT, move || {
            p.at.lock().unwrap().push(Instant::now());
            p.cv.notify_all();
        });
    }
    (rt, pings)
}

/// Holds every thread that passes it until released.
#[derive(Default)]
struct Gate {
    /// How many threads were held so far, and whether they were let go.
    state: Mutex<(usize, bool)>,
    cv: Condvar,
}

impl Gate {
    fn pass(&self) {
        let mut s = self.state.lock().unwrap();
        s.0 += 1;
        self.cv.notify_all();
        // Opens by itself in the end, so a failing test ends.
        drop(self.cv.wait_timeout_while(s, 3 * PATIENCE, |s| !s.1));
    }

    /// Wait until `n` threads are held; the time after that.
    fn wait_held(&self, n: usize) -> Instant {
        let s = self.state.lock().unwrap();
        let (s, _) = self
            .cv
            .wait_timeout_while(s, PATIENCE, |s| s.0 < n)
            .unwrap();
        assert!(s.0 >= n, "only {} of {n} threads reached the gate", s.0);
        Instant::now()
    }

    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.cv.notify_all();
    }
}

/// A task woken by a socket blocks one of four workers, and the pings
/// go on. The worker that a socket's event wakes is the one that was
/// polling the driver, and it runs the woken task itself; it wakes
/// another worker only if the driver's turn queued a second task.
#[test]
fn one_blocked_worker_does_not_stop_the_pings() {
    let (rt, pings) = fed();
    let gate = Arc::<Gate>::default();
    let (mut trigger, rx) = StdUnixStream::pair().unwrap();
    rx.set_nonblocking(true).unwrap();
    let g = gate.clone();
    let task = {
        let _rt = rt.enter();
        let rx = UnixStream::from_std(rx).unwrap();
        rt.spawn(async move {
            rx.readable().await.unwrap();
            g.pass();
        })
    };
    // Two pings later the task waits on its socket and every worker
    // has parked again. Written right after a ping, the socket's event
    // is the only one in the driver's turn: the ping is the runtime's
    // only timer.
    assert!(pings.wait_after(Instant::now(), 2, PATIENCE), "no ping");
    trigger.write_all(b"x").unwrap();
    let held = gate.wait_held(1);
    let pinged = pings.wait_after(held, 3, PATIENCE);
    gate.release();
    rt.block_on(task).unwrap();
    assert!(pinged, "the pings stopped while one worker was held");
}

/// The same on the runtime every role runs, with no watchdog fed (as
/// attach): while a socket's task blocks its worker, the runtime's
/// timer still ticks and a second socket's task still runs, so the
/// driver went over to an idle worker.
#[test]
fn one_blocked_worker_holds_no_timer_or_socket_of_the_runtime() {
    let rt = rt::builder().worker_threads(WORKERS).build().unwrap();
    let ticks = Arc::<Pings>::default();
    let gate = Arc::<Gate>::default();
    let (mut first, first_rx) = StdUnixStream::pair().unwrap();
    let (mut second, second_rx) = StdUnixStream::pair().unwrap();
    first_rx.set_nonblocking(true).unwrap();
    second_rx.set_nonblocking(true).unwrap();
    let (served_tx, served) = mpsc::channel();
    let (t, g) = (ticks.clone(), gate.clone());
    let (blocker, probe) = {
        let _rt = rt.enter();
        let first_rx = UnixStream::from_std(first_rx).unwrap();
        let second_rx = UnixStream::from_std(second_rx).unwrap();
        rt.spawn(async move {
            let mut tick = tokio::time::interval(TIMEOUT / 4);
            loop {
                tick.tick().await;
                t.at.lock().unwrap().push(Instant::now());
                t.cv.notify_all();
            }
        });
        let blocker = rt.spawn(async move {
            first_rx.readable().await.unwrap();
            g.pass();
        });
        let probe = rt.spawn(async move {
            second_rx.readable().await.unwrap();
            served_tx.send(()).unwrap();
        });
        (blocker, probe)
    };
    // As above: two ticks later every worker has parked again, and the
    // socket's event, written right after a tick, is alone in its turn.
    assert!(ticks.wait_after(Instant::now(), 2, PATIENCE), "no tick");
    first.write_all(b"x").unwrap();
    let held = gate.wait_held(1);
    second.write_all(b"x").unwrap();
    let was_served = served.recv_timeout(PATIENCE).is_ok();
    let ticked = ticks.wait_after(held, 3, PATIENCE);
    gate.release();
    rt.block_on(blocker).unwrap();
    rt.block_on(probe).unwrap();
    assert!(ticked, "a blocked worker stopped the runtime's timer");
    assert!(was_served, "a blocked worker held the runtime's sockets");
}

/// The ping keeps its meaning: a runtime whose every worker is blocked
/// runs no timer and sends no ping, so the service manager restarts it.
#[test]
fn a_wedged_runtime_gets_no_ping() {
    let (rt, pings) = fed();
    let gate = Arc::<Gate>::default();
    // One at a time: a worker pulls several queued tasks at once.
    let tasks: Vec<_> = (1..=WORKERS)
        .map(|n| {
            let g = gate.clone();
            let task = rt.spawn(async move { g.pass() });
            gate.wait_held(n);
            task
        })
        .collect();
    let pinged = pings.wait_after(Instant::now(), 1, 5 * TIMEOUT);
    gate.release();
    let resumed = pings.wait_after(Instant::now(), 1, PATIENCE);
    for task in tasks {
        rt.block_on(task).unwrap();
    }
    assert!(!pinged, "pinged a wedged runtime");
    assert!(resumed, "the pings did not resume");
}

/// A stalled runtime is killed only after about WatchdogSec: it is
/// pinged every quarter of it, at most 1 s apart. Over 3.5 s of a 30 s
/// watchdog (the hub's), pings at 0, 1, 2 and 3 s.
#[tokio::test(start_paused = true)]
async fn pings_come_every_quarter_of_the_timeout_and_at_most_a_second_apart() {
    let pings = Arc::new(AtomicUsize::new(0));
    let p = pings.clone();
    feed(Duration::from_secs(30), move || {
        p.fetch_add(1, Ordering::SeqCst);
    });
    tokio::time::sleep(Duration::from_millis(3500)).await;
    assert_eq!(
        pings.load(Ordering::SeqCst),
        4,
        "pings in 3.5 s of a 30 s watchdog"
    );
}

/// The pings come at most every 10 ms, however short the timeout: over
/// 35 ms of a 20 ms watchdog, pings at 0, 10, 20 and 30 ms.
#[tokio::test(start_paused = true)]
async fn pings_come_at_most_every_ten_milliseconds() {
    let pings = Arc::new(AtomicUsize::new(0));
    let p = pings.clone();
    feed(Duration::from_millis(20), move || {
        p.fetch_add(1, Ordering::SeqCst);
    });
    tokio::time::sleep(Duration::from_millis(35)).await;
    assert_eq!(
        pings.load(Ordering::SeqCst),
        4,
        "pings in 35 ms of a 20 ms watchdog"
    );
}
