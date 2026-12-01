//! The watchdog's pings while runtime workers are blocked.

use std::io::Write as _;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use tokio::net::UnixStream;
use tokio::runtime::{Builder, Runtime};

use super::feed;

const WORKERS: usize = 4;
/// The watchdog timeout the tests feed: a ping every 100 ms.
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

/// A runtime of WORKERS workers whose watchdog is fed, its pings, and
/// the thread that keeps its timer attended.
fn fed() -> (Runtime, Arc<Pings>, thread::JoinHandle<()>) {
    let rt = Builder::new_multi_thread()
        .enable_all()
        .worker_threads(WORKERS)
        .build()
        .unwrap();
    let pings = Arc::<Pings>::default();
    let p = pings.clone();
    let thread = {
        let _rt = rt.enter();
        feed(TIMEOUT, move || {
            p.at.lock().unwrap().push(Instant::now());
            p.cv.notify_all();
        })
    };
    (rt, pings, thread)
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
    let (rt, pings, _thread) = fed();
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

/// The ping keeps its meaning: a runtime whose every worker is blocked
/// runs no timer and sends no ping, so the service manager restarts it.
#[test]
fn a_wedged_runtime_gets_no_ping() {
    let (rt, pings, _thread) = fed();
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

#[test]
fn the_watchdog_thread_ends_with_its_runtime() {
    let (rt, _pings, nudger) = fed();
    drop(rt);
    let end = Instant::now() + PATIENCE;
    while !nudger.is_finished() && Instant::now() < end {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        nudger.is_finished(),
        "the watchdog thread outlived its runtime"
    );
}
