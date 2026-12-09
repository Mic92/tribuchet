use super::*;

mod censored;
mod levels;
mod memory;
mod record;
mod sources;

use crate::hub::placement::Used;
use crate::hub::state::Inflight;
use crate::proto::{BuildUsage, ChunkFrame, Manifest};

const STORE: &str = "/nix/store/00000000000000000000000000000000";

/// A request for a build named `name`, with its one output.
fn named(name: &str) -> BuildRequest {
    BuildRequest {
        system: "x86_64-linux".into(),
        outputs: [("out".to_owned(), format!("{STORE}-{name}"))].into(),
        ..Default::default()
    }
}

/// What a worker measured of a run at `milli` milli-cores for a second
/// that peaked at 1 GiB.
fn ran(milli: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: 1000,
        cpu_usec: milli * 1000,
        peak_memory_bytes: 1 << 30,
        ..Default::default()
    }
}

/// What the hub takes a build of each of `names` to use now.
fn weights(state: &HubState, names: &[&str]) -> Vec<u64> {
    let weight = |name: &&str| state.used.expect(&named(name));
    names.iter().map(weight).collect()
}

/// Another name of a system with runs takes its class's cores.
#[test]
fn a_build_of_a_name_with_no_run_weighs_one_core() {
    let used = Used::default();
    assert_eq!(used.expect(&named("hello-2.12")), 1000);
    used.learn(&named("hello-2.12"), &ran(4000));
    assert_eq!(used.expect(&named("other-2.12")), 4000, "another name");
    let mut elsewhere = named("hello-2.12");
    elsewhere.system = "aarch64-linux".into();
    assert_eq!(used.expect(&elsewhere), 1000, "another system");
    assert_eq!(used.expect(&BuildRequest::default()), 1000, "no name");
}

/// Builds meet under their name less its versions and hashes, the
/// first part kept whatever it is, as a key (not a prefix or class).
/// A hash is eight or more hex digits with a digit among them.
#[test]
fn a_name_is_keyed_without_its_versions_and_hashes() {
    let cases = [
        ("hello-2.12", "hello-2.13", true),
        ("nix-expr-2.36", "nix-2.36", false),
        ("ghc-9.14.1-with-packages", "ghc-9.10.3-with-packages", true),
        ("ghc-9.14.1-with-packages", "ghc-9.14.1", false),
        ("7z-2-x", "7z-3-x", true),
        ("7z-1", "8z-1", false),
        ("tu-abcd0123-x", "tu-ef456789a-x", true),
        ("tu-abc0123", "tu-abc0124", false),
        ("x-deadbeef", "x-cafebabe", false),
        ("lib-chacha20", "lib-chacha21", false),
    ];
    for (learned, asked, same) in cases {
        let used = Used::default();
        used.learn(&named(learned), &ran(4000));
        let met = used.expected(&named(asked)).level.name() == "key";
        assert_eq!(met, same, "{learned} and {asked}");
    }
}

/// Nix names an output path `name` for `out` and `name-output` for
/// another output. `dev` sorts before `out`.
#[test]
fn a_name_is_read_from_out_or_from_another_output_less_its_suffix() {
    let path = |(output, name): &(&str, &str)| ((*output).to_owned(), format!("{STORE}-{name}"));
    let of = |outputs: &[(&str, &str)]| BuildRequest {
        system: "x86_64-linux".into(),
        outputs: outputs.iter().map(path).collect(),
        ..Default::default()
    };
    let used = Used::default();
    used.learn(&of(&[("dev", "hello-2.12-dev")]), &ran(4000));
    let key = |req: &BuildRequest| used.expected(req).level.name();
    assert_eq!(key(&named("hello-2.12")), "key", "with its suffix");
    let both = of(&[("dev", "other-2.12-dev"), ("out", "hello-2.12")]);
    assert_eq!(key(&both), "key", "not by out");
}

#[test]
fn a_build_weighs_the_median_of_the_last_eight_runs_of_its_name() {
    let hello = named("hello-2.12");
    let after = |runs: &[u64]| {
        let used = Used::default();
        for milli in runs {
            used.learn(&hello, &ran(*milli));
        }
        used.expect(&hello)
    };
    assert_eq!(after(&[5, 1, 3]), 3, "of three");
    // The first is forgotten, and the middle two are 4 and 8.
    assert_eq!(after(&[0, 8, 4, 1000, 1, 2, 3, 9, 10]), 6, "of nine");
}

/// A worker that could not measure a build reports zeros.
#[test]
fn a_run_without_wall_time_teaches_nothing() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    let unmeasured = BuildUsage {
        cpu_usec: 5_000_000,
        ..Default::default()
    };
    used.learn(&hello, &unmeasured);
    assert_eq!(used.expect(&hello), 1000);
}

#[test]
fn a_run_of_more_cores_than_are_counted_weighs_the_most_that_are() {
    let (used, hello) = (Used::default(), named("hello-2.12"));
    let beyond = BuildUsage {
        wall_ms: 1,
        cpu_usec: u64::MAX,
        peak_memory_bytes: 1,
        ..Default::default()
    };
    used.learn(&hello, &beyond);
    assert_eq!(used.expect(&hello), u64::from(u32::MAX));
}

/// Two sessions of 8 cores with a free slot. x, the older, routes one
/// build of a name whose run used 8 cores, y two of a name whose run
/// used a tenth of one: x is the fuller, with fewer builds.
#[tokio::test]
async fn a_session_is_as_full_as_the_cores_its_builds_names_used() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &ran(8000));
    state.used.learn(&named("light-1"), &ran(100));
    let x = weighing(&state, 1, Some(8), &weights(&state, &["heavy-1"]));
    let light = weights(&state, &["light-1", "light-1"]);
    let y = weighing(&state, 1, Some(8), &light);
    let _client = queue(&state, 0).await;
    assert!(take(&state, &x).await.is_none(), "full by its number");
    assert!(woken(&y), "left and not woken");
}

/// x has 2 cores and two builds of names never seen, y 8 cores and
/// nine. A build is added to each at what its own name used: a light
/// one leaves x the lesser, a heavy one y.
#[tokio::test]
async fn the_build_asked_for_weighs_what_its_name_used() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &ran(8000));
    state.used.learn(&named("light-1"), &ran(100));
    let (x, y) = (sized(&state, 1, Some(2), 2), sized(&state, 1, Some(8), 9));
    let _light = queue_named(&state, 0, "light-1").await;
    assert!(take(&state, &y).await.is_none(), "a light build as any");
    assert!(take(&state, &x).await.is_some(), "left by the lesser");
    let _heavy = queue_named(&state, 1, "heavy-1").await;
    assert!(take(&state, &x).await.is_none(), "a heavy build as any");
    assert!(woken(&y), "left and not woken");
}

/// One look leaves two builds whose name's run used 8 cores. x, the
/// older, routes two builds of names never seen and y none: the
/// first is left to y, which is then the fuller by it.
#[tokio::test]
async fn a_build_left_in_a_look_weighs_what_its_name_used() {
    let state = hub();
    state.used.learn(&named("heavy-1"), &ran(8000));
    let a = full(&state);
    let (x, y) = (sized(&state, 1, Some(8), 2), sized(&state, 2, Some(8), 0));
    let _clients = [
        queue_named(&state, 0, "heavy-1").await,
        queue_named(&state, 1, "heavy-1").await,
    ];
    assert!(take(&state, &a).await.is_none());
    assert!(woken(&y), "the first not left to the emptier");
    assert!(woken(&x), "a build left in this look weighed as any");
}

/// Queues build `n` under `name` with a client attached, listed as a
/// submission is: an identical one joins it.
async fn queue_named(
    state: &HubState,
    n: usize,
    name: &str,
) -> mpsc::Receiver<Result<AttachEvent, Status>> {
    let mut j = job(n, Arc::new(Replay::default()));
    j.req = named(name);
    j.listing = Mutex::new(Inflight::list(&state.inflight, &j.key, vec![], &j.replay));
    let client = j.replay.subscribe().await;
    state.queue.lock().await.push_back(j);
    client
}

/// The next message of the hub that `pick` takes. A quiet hub ends it.
async fn next<T>(
    from_hub: &mut mpsc::Receiver<Result<HubMessage, Status>>,
    pick: impl Fn(hub_message::Msg) -> Option<T>,
) -> T {
    loop {
        let m = timeout(QUIET, from_hub.recv()).await;
        let m = m.expect("the hub is quiet").expect("the session ended");
        if let Some(picked) = m.ok().and_then(|m| m.msg).and_then(&pick) {
            return picked;
        }
    }
}

/// m, a real session of 8 cores with two free slots, takes a build
/// named `heavy-1.0`; its worker reports that it used 8 cores for a
/// second and ended with `exit_code`, and the hub acknowledges it; its
/// worker registered `cores` and `build_memory`. With the build's
/// client.
async fn m_ran(
    state: &Arc<HubState>,
    (cores, build_memory): (Option<u32>, Option<u64>),
    exit_code: i32,
) -> (
    mpsc::Sender<WorkerMessage>,
    mpsc::Receiver<Result<HubMessage, Status>>,
    mpsc::Receiver<Result<AttachEvent, Status>>,
) {
    let register = Register {
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        cores,
        build_memory,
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
    let first = queue_named(state, 0, "heavy-1.0").await;
    to_hub.send(two_free_slots()).await.unwrap();
    let build_id = next(&mut from_hub, assigned).await;
    let result = BuildResult {
        build_id: build_id.clone(),
        exit_code,
        outputs: vec![Manifest {
            store_path: format!("{STORE}-heavy-1.0"),
            ..Default::default()
        }],
        usage: Some(ran(8000)),
        ..Default::default()
    };
    // The output is an empty NAR: no chunk, and the end of the chunks.
    let no_chunk = ChunkFrame {
        build_id,
        eof: true,
        ..Default::default()
    };
    let ended = [
        worker_message::Msg::Result(result),
        worker_message::Msg::Chunk(no_chunk),
    ];
    for msg in ended {
        to_hub.send(WorkerMessage { msg: Some(msg) }).await.unwrap();
    }
    next(&mut from_hub, acked).await;
    (to_hub, from_hub, first)
}

/// m then takes `heavy-1.1`. s, as large and with a free slot, routes
/// two builds of names never seen. What s takes of a third build,
/// which both could take.
async fn s_takes_after_a_run_ended_with(exit_code: i32) -> Option<Job> {
    s_takes_in(&hub(), exit_code).await
}

/// The same in the hub `state`.
async fn s_takes_in(state: &Arc<HubState>, exit_code: i32) -> Option<Job> {
    s_takes_in_with(state, (Some(8), None), exit_code).await
}

/// The same, m's worker registering `cores` and `build_memory`.
async fn s_takes_in_with(
    state: &Arc<HubState>,
    size: (Option<u32>, Option<u64>),
    exit_code: i32,
) -> Option<Job> {
    let state = state.clone();
    let (to_hub, mut from_hub, _first) = m_ran(&state, size, exit_code).await;
    let assigned = |m: hub_message::Msg| match m {
        hub_message::Msg::Assignment(a) => Some(a.build_id),
        _ => None,
    };
    // Both slots are free again, and the first assignment was counted.
    let _second = queue_named(&state, 1, "heavy-1.1").await;
    let mut again = two_free_slots();
    if let Some(worker_message::Msg::RequestJob(r)) = &mut again.msg {
        r.assignments = Some(1);
    }
    to_hub.send(again).await.unwrap();
    next(&mut from_hub, assigned).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    let s = sized(&state, 1, Some(8), 2);
    let _third = queue(&state, 2).await;
    take(&state, &s).await
}

/// A build that succeeded teaches the hub what builds of its name
/// use, and a session's builds weigh that: m's one build of 8 cores
/// is more than the two of s, so s keeps the third build.
#[tokio::test(start_paused = true)]
async fn a_session_weighs_the_cores_builds_of_its_builds_names_used() {
    let kept = s_takes_after_a_run_ended_with(0).await;
    assert!(kept.is_some(), "left to one build of 8 cores, not two of 1");
}

/// A build that failed teaches no cores: the next of its name weighs
/// one core, as a name never seen, and s leaves the third build to m.
#[tokio::test(start_paused = true)]
async fn a_failed_run_teaches_nothing() {
    let left = s_takes_after_a_run_ended_with(1).await;
    assert!(left.is_none(), "a failed run was learned from");
}

/// A worker keeps a result unacknowledged for only so long, and a
/// daemon may take long to answer: the hub acknowledges a run, and
/// ends its build, before it asks its daemon what the run read. An
/// identical submission then is a build of its own.
#[tokio::test(start_paused = true)]
async fn a_run_is_acknowledged_before_the_daemon_is_asked() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("silent.sock");
    // Takes connections and never answers.
    let _silent = tokio::net::UnixListener::bind(&socket).unwrap();
    let mut state = HubState::for_test(Duration::from_secs(30));
    let pool = harmonia_store_remote::PoolConfig::default();
    state.daemon_pool = harmonia_store_remote::ConnectionPool::new(&socket, pool);
    let state = Arc::new(state);
    let (_to_hub, _from_hub, mut client) = m_ran(&state, (Some(8), None), 0).await;
    loop {
        let event = timeout(QUIET, client.recv()).await;
        if event.expect("the build goes on").is_none() {
            break;
        }
    }
    let joined = state.inflight.lock().unwrap().by_key.contains_key("k0");
    assert!(!joined, "an identical submission joins the run");
}
