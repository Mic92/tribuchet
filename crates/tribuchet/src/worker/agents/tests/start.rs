//! Start, waited for the build's limit.

use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(target_os = "linux")]
use super::full_queue::on_a_full_queue;

/// An agent at `socket` that takes each call and, where `answer` gives
/// one, replies after its delay; it then holds the connection until the
/// worker closes it.
fn fake_agent(
    socket: &Path,
    answer: impl Fn(&call::Call) -> Option<(Duration, reply::Reply)> + Send + 'static,
) {
    let listener = sockpath::bind(socket).unwrap();
    thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let Ok((call, _fds)) = framing::recv_call(&conn) else {
                continue;
            };
            let answer = answer(&call);
            thread::spawn(move || {
                if let Some((delay, reply)) = answer {
                    thread::sleep(delay);
                    let _ = framing::send_reply(&conn, reply, &[]);
                }
                let _ = framing::recv_call(&conn);
            });
        }
    });
}

/// `f` on a thread of its own, waited for `guard` at most: a call that
/// waits longer fails the test instead of hanging it.
fn within<T: Send + 'static>(guard: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, result) = mpsc::channel();
    thread::spawn(move || done.send(f()));
    result
        .recv_timeout(guard)
        .unwrap_or_else(|_| panic!("still waiting after {} s", guard.as_secs()))
}

/// Start is waited for the build's limit. An agent silent that long may
/// still start the build: it is set down and the build fails, with no
/// other agent asked. A limit of zero fails before any call, leaving the
/// agent free. An agent slower than AGENT_ANSWER but within the limit
/// starts the build, and its lease then has no bound.
#[test]
fn start_waits_for_the_build_limit() {
    let dir = tempfile::tempdir().unwrap();
    let stopped = dir.path().join("stopped.sock");
    let other = dir.path().join("other.sock");
    let slow = dir.path().join("slow.sock");
    let asked = Arc::new(AtomicUsize::new(0));
    fake_agent(&stopped, |_| None);
    let count = asked.clone();
    fake_agent(&other, move |_| {
        count.fetch_add(1, Ordering::SeqCst);
        None
    });
    let late = AGENT_ANSWER + Duration::from_secs(1);
    let started = StartReply {
        pid: 1,
        scratch_dir: "/scratch".into(),
    };
    fake_agent(&slow, move |_| {
        Some((late, reply::Reply::Start(started.clone())))
    });
    let pack_path = dir.path().join("pack");
    fs::write(&pack_path, "").unwrap();
    let log_path = dir.path().join("build.log");
    let req = start_request("0123456789abcdef0123456789abcdef", "true".into(), vec![]);
    let start = move |pool: Arc<AgentPool>, limit: Duration| {
        let pack = fs::File::open(&pack_path).unwrap();
        let log = fs::File::create(&log_path).unwrap();
        let started = pool.start(&req, &pack, &log, Some(limit), || false, || {});
        started.map_err(|e| chain(&e))
    };

    let pool = Arc::new(AgentPool::new(vec![other.clone(), stopped.clone()]));
    let (p, s) = (pool.clone(), start.clone());
    let Err(e) = within(3 * AGENT_ANSWER, move || s(p, Duration::from_secs(1))) else {
        panic!("started on a silent agent");
    };
    assert!(e.contains("timed out"), "{e}");
    assert_eq!(pool.down_sockets(), vec![stopped]);
    assert_eq!(asked.load(Ordering::SeqCst), 0, "another agent was asked");

    let pool = Arc::new(AgentPool::new(vec![other.clone()]));
    let (p, s) = (pool.clone(), start.clone());
    let Err(e) = within(3 * AGENT_ANSWER, move || s(p, Duration::ZERO)) else {
        panic!("started with a limit of zero");
    };
    assert!(e.contains("timed out"), "{e}");
    assert_eq!(pool.idle_sockets(), vec![other]);
    assert_eq!(asked.load(Ordering::SeqCst), 0, "the agent was asked");

    let limit = 3 * AGENT_ANSWER;
    let pool = Arc::new(AgentPool::new(vec![slow]));
    let (_, build) = within(3 * limit, move || start(pool, limit))
        .unwrap_or_else(|e| panic!("a start within the limit failed: {e}"));
    let lease = (build.conn.read_timeout(), build.conn.write_timeout());
    assert_eq!(lease.0.unwrap(), None, "the lease's reads keep the limit");
    assert_eq!(lease.1.unwrap(), None, "the lease's sends keep the limit");
}

/// A full listen queue fails the connect before Start is sent: that
/// agent cannot have started the build, so it is set down and the next
/// one starts it, also where the build has a limit.
#[cfg(target_os = "linux")]
#[test]
fn a_full_queue_passes_a_limited_start_on() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live.sock");
    fake_agent(&live, |_| {
        Some((Duration::ZERO, reply::Reply::Start(StartReply::default())))
    });
    let pack = fs::File::create(dir.path().join("pack")).unwrap();
    let log = fs::File::create(dir.path().join("build.log")).unwrap();
    let req = start_request("b1", "true".into(), vec![]);
    let limit = Some(Duration::from_secs(3600));
    let ((started, down, full), waited) = on_a_full_queue(AGENT_ANSWER, |full| {
        let pool = AgentPool::new(vec![live.clone(), full.to_path_buf()]);
        let started = pool.start(&req, &pack, &log, limit, || false, || {});
        let started = started.map(|(socket, _)| socket).map_err(|e| chain(&e));
        (started, pool.down_sockets(), full.to_path_buf())
    });
    assert!(!waited, "start waited on the full queue");
    assert_eq!(started, Ok(live), "the next agent did not start the build");
    assert_eq!(down, vec![full]);
}
