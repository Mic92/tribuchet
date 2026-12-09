use std::io;

use hyper_util::rt::TokioIo;
use tonic::transport::{Channel, Endpoint, Server, Uri};
use tower::service_fn;

use super::*;

use crate::hub::placement::{Priority, Used, enqueue, share};
use crate::hub::submit::AttachSvc;
use crate::proto::{
    BuildMessage, BuildUsage, TmpDirChunk, attach_hub_client::AttachHubClient,
    attach_hub_server::AttachHubServer, build_message,
};

const STORE: &str = "/nix/store/00000000000000000000000000000000";

/// A request the attach service takes: a build named `name` whose
/// closure holds the outputs of the builds named in `inputs`.
fn request(name: &str, inputs: &[&str]) -> BuildRequest {
    BuildRequest {
        system: "x86_64-linux".into(),
        builder: format!("{STORE}-bash/bin/bash"),
        outputs: [("out".to_owned(), format!("{STORE}-{name}"))].into(),
        input_paths: inputs.iter().map(|i| format!("{STORE}-{i}")).collect(),
        tmp_dir_in_sandbox: "/build".into(),
        store_dir: "/nix/store".into(),
        ..Default::default()
    }
}

/// What a worker measured of a run of `secs` seconds.
fn took(secs: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: secs * 1000,
        ..Default::default()
    }
}

/// A build named `name` succeeded after `secs` seconds, with the
/// outputs of the builds named in `inputs` in its closure.
fn ran(used: &Used, name: &str, secs: u64, inputs: &[&str]) {
    used.learn(&request(name, inputs), &took(secs));
}

/// The seconds learned to follow a build named `name`.
fn follows(used: &Used, name: &str) -> u64 {
    used.path(&request(name, &[])).as_secs()
}

/// a is in the closure of b and b in that of c. Each round of runs
/// teaches one link more: b follows a, then b and c do. A build's own
/// time is not in what follows it.
#[test]
fn a_chain_is_learned_one_link_a_run() {
    let used = Used::default();
    let round = || {
        ran(&used, "a-1", 1, &[]);
        ran(&used, "b-1", 10, &["a-1"]);
        ran(&used, "c-1", 20, &["b-1"]);
    };
    round();
    assert_eq!((follows(&used, "a-1"), follows(&used, "b-1")), (10, 20));
    round();
    assert_eq!(follows(&used, "a-1"), 30, "b and then c follow a");
    assert_eq!(follows(&used, "c-1"), 0, "nothing follows c");
}

/// What follows a name is the longest of what followed its latest
/// run. Once lib runs again, the first build that ends with its output
/// replaces what the earlier ones left.
#[test]
fn what_follows_a_name_is_what_followed_its_latest_run() {
    let used = Used::default();
    ran(&used, "lib-1", 1, &[]);
    ran(&used, "short-1", 5, &["lib-1"]);
    ran(&used, "long-1", 600, &["lib-1"]);
    ran(&used, "short-1", 5, &["lib-1"]);
    assert_eq!(follows(&used, "lib-1"), 600, "the longest since it ran");
    ran(&used, "lib-1", 1, &[]);
    assert_eq!(follows(&used, "lib-1"), 600, "kept until a build follows");
    ran(&used, "short-1", 5, &["lib-1"]);
    assert_eq!(follows(&used, "lib-1"), 5, "the longest of all time");
}

/// Names stand for many builds, so two can each be in a closure of
/// the other. A chain that would come back to a name counts the build
/// alone: what follows each stays the other's time, round after round.
#[test]
fn names_in_each_others_closures_do_not_add_up() {
    let used = Used::default();
    for _ in 0..4 {
        ran(&used, "a-1", 10, &["b-1"]);
        ran(&used, "b-1", 20, &["a-1"]);
    }
    assert_eq!((follows(&used, "a-1"), follows(&used, "b-1")), (20, 10));
}

/// Names join chains no one build is on: one build of b follows a,
/// another is followed by c, and what follows a counts b then c.
#[test]
fn names_join_chains_no_build_is_on() {
    let used = Used::default();
    ran(&used, "a-1", 1, &[]);
    ran(&used, "b-1", 10, &["a-1"]);
    ran(&used, "b-2", 10, &[]);
    ran(&used, "c-1", 100, &["b-2"]);
    ran(&used, "b-3", 10, &["a-1"]);
    assert_eq!(follows(&used, "a-1"), 110);
}

/// Three names, each in a closure of the next: what follows each is
/// at most the time of the other two, round after round.
#[test]
fn names_in_a_ring_of_three_add_up_to_the_other_two_at_most() {
    let used = Used::default();
    for _ in 0..4 {
        ran(&used, "a-1", 10, &["c-1"]);
        ran(&used, "b-1", 20, &["a-1"]);
        ran(&used, "c-1", 30, &["b-1"]);
        let each = ["a-1", "b-1", "c-1"].map(|n| follows(&used, n));
        assert!(each[0] <= 50 && each[1] <= 40 && each[2] <= 30, "{each:?}");
    }
}

/// Every name that made an input of a run is followed by it.
#[test]
fn every_input_teaches_the_name_that_made_it() {
    let used = Used::default();
    ran(&used, "lib-1", 1, &[]);
    ran(&used, "zlib-1", 1, &[]);
    ran(&used, "app-1", 30, &["lib-1", "zlib-1"]);
    let each = ["lib-1", "zlib-1"].map(|n| follows(&used, n));
    assert_eq!(each, [30, 30]);
}

/// A build with an output of its own name in its closure, as a
/// compiler built by its last release has, does not follow itself.
#[test]
fn a_name_does_not_follow_itself() {
    let used = Used::default();
    ran(&used, "gcc-13", 60, &[]);
    ran(&used, "gcc-14", 60, &["gcc-13"]);
    assert_eq!(follows(&used, "gcc-14"), 0);
}

/// An input is known by its path among those the last 8 runs of a
/// name made. The path of a ninth run back is forgotten, unless a
/// later run made it again.
#[test]
fn an_input_is_known_among_the_paths_of_the_last_eight_runs_of_a_name() {
    let used = Used::default();
    for n in [0, 1, 2, 3, 4, 5, 6, 7, 0] {
        ran(&used, &format!("lib-{n}"), 1, &[]);
    }
    ran(&used, "app-1", 30, &["lib-0"]);
    assert_eq!(follows(&used, "lib-9"), 30, "made again and forgotten");
    ran(&used, "lib-8", 1, &[]);
    ran(&used, "app-1", 40, &["lib-1"]);
    assert_eq!(follows(&used, "lib-9"), 30, "a ninth run back is known");
    ran(&used, "app-1", 40, &["lib-2"]);
    assert_eq!(follows(&used, "lib-9"), 40, "the eighth run back is not");
}

/// The time a name's builds run is the median of its last 8 runs:
/// of nine, the first is forgotten and the middle two are 4 and 8.
#[test]
fn a_name_runs_for_the_median_of_its_last_eight_runs() {
    let used = Used::default();
    ran(&used, "lib-1", 1, &[]);
    for secs in [900, 8, 4, 1000, 1, 2, 3, 9] {
        ran(&used, "app-1", secs, &[]);
    }
    ran(&used, "app-1", 10, &["lib-1"]);
    assert_eq!(follows(&used, "lib-1"), 6);
}

/// A run without wall time ran for no time anyone measured.
#[test]
fn a_run_without_wall_time_follows_nothing() {
    let used = Used::default();
    ran(&used, "lib-1", 1, &[]);
    ran(&used, "app-1", 0, &["lib-1"]);
    ran(&used, "app-1", 30, &["lib-1"]);
    assert_eq!(follows(&used, "lib-1"), 30, "a median with no time in it");
}

/// Running times add up to the most that is counted and no further.
#[test]
fn a_path_of_more_time_than_is_counted_is_the_most_that_is() {
    let used = Used::default();
    let most = BuildUsage {
        wall_ms: u64::MAX,
        ..Default::default()
    };
    ran(&used, "a-1", 1, &[]);
    used.learn(&request("b-1", &["a-1"]), &most);
    used.learn(&request("c-1", &["b-1"]), &most);
    ran(&used, "a-1", 1, &[]);
    used.learn(&request("b-1", &["a-1"]), &most);
    let path = used.path(&request("a-1", &[]));
    assert_eq!(path, Duration::from_millis(u64::MAX));
}

/// Nothing follows a build whose name cannot be read.
#[test]
fn nothing_follows_a_build_without_a_name() {
    let path = Used::default().path(&BuildRequest::default());
    assert_eq!(path, Duration::ZERO);
}

/// Puts build `n` in the queue as the hub does: it entered `secs`
/// seconds after `start`, with `path` seconds learned to follow it.
async fn put(state: &HubState, start: Instant, n: usize, secs: u64, path: u64) {
    let mut j = job(n, Arc::new(Replay::default()));
    j.queued_at = start + Duration::from_secs(secs);
    j.path = Duration::from_secs(path);
    enqueue(&mut *state.queue.lock().await, j);
}

/// The numbers of the queued builds, the first to be taken first.
async fn order(state: &HubState) -> Vec<usize> {
    let queue = state.queue.lock().await;
    let number = |j: &Job| usize::from_str_radix(&j.id, 16).unwrap();
    queue.iter().map(number).collect()
}

/// Of builds that entered the queue at one instant, the one with the
/// longest path is first and one with nothing learned last.
#[tokio::test]
async fn of_builds_queued_at_once_the_longest_path_is_first() {
    let (state, start) = (hub(), Instant::now());
    for (n, path) in [(0, 10), (1, 600), (2, 0), (3, 60)] {
        put(&state, start, n, 0, path).await;
    }
    assert_eq!(order(&state).await, [1, 3, 0, 2]);
}

/// With nothing learned the queue is in the order builds entered it,
/// also where a later one was put in first. Equals stay as put in.
#[tokio::test]
async fn with_nothing_learned_the_queue_is_in_the_order_of_entry() {
    let (state, start) = (hub(), Instant::now());
    for (n, secs) in [(0, 5), (1, 5), (2, 0), (3, 9), (4, 5)] {
        put(&state, start, n, secs, 0).await;
    }
    assert_eq!(order(&state).await, [2, 0, 1, 4, 3]);
}

/// A build goes before one that entered the queue earlier only if it
/// entered less than the difference of their paths after it: 90 s
/// here. At 90 s the two are due at once and stay as put in.
#[tokio::test]
async fn a_later_build_passes_only_within_the_difference_of_paths() {
    let (state, start) = (hub(), Instant::now());
    for (n, secs, path) in [(0, 0, 10), (1, 89, 100), (2, 90, 100), (3, 91, 100)] {
        put(&state, start, n, secs, path).await;
    }
    assert_eq!(order(&state).await, [1, 0, 2, 3]);
}

/// A build that goes back to the queue enters it anew, at its place
/// by the path it was first queued with: a day here, so that the time
/// this test takes is nothing beside it.
#[tokio::test]
async fn a_requeued_build_takes_its_place_by_its_path() {
    let (state, start) = (hub(), Instant::now());
    let _w = full(&state);
    put(&state, start, 0, 0, 0).await;
    let mut back = job(1, Arc::new(Replay::default()));
    back.path = Duration::from_hours(24);
    state.requeue(back).await;
    assert_eq!(order(&state).await, [1, 0]);
}

/// A dispatch logs the build's path and its wait since it last entered
/// the queue, in seconds to three decimals.
#[test]
fn a_dispatch_reads_the_path_and_the_wait() {
    let mut j = job(0, Arc::new(Replay::default()));
    j.path = Duration::from_millis(90_500);
    let now = j.queued_at + Duration::from_micros(2_345_678);
    let p = Priority::of(&j, now);
    assert_eq!(format!("{} {}", p.path, p.wait), "90.5 2.346");
    j.queued_at = now;
    let wait = Priority::of(&j, now).wait.to_string();
    assert_eq!(wait, "0", "a wait from its last entry");
}

/// A client of the hub's attach service, over a connection in memory.
async fn attach(state: &Arc<HubState>) -> AttachHubClient<Channel> {
    let (client, server) = tokio::io::duplex(1 << 16);
    let service = AttachHubServer::new(AttachSvc {
        state: state.clone(),
    });
    tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(tokio_stream::once(Ok::<_, io::Error>(server))),
    );
    let mut client = Some(client);
    let connector = service_fn(move |_: Uri| {
        let io = client.take().map(TokioIo::new);
        async move { io.ok_or_else(|| io::Error::other("connected once")) }
    });
    let endpoint = Endpoint::from_static("http://hub.invalid");
    let channel = endpoint.connect_with_connector(connector).await;
    AttachHubClient::new(channel.unwrap())
}

/// Submits `req` with an empty build directory: the build's events.
async fn submit(hub: &mut AttachHubClient<Channel>, req: BuildRequest) -> Streaming<AttachEvent> {
    let request = build_message::Msg::Request(req);
    let pack = build_message::Msg::TmpDir(TmpDirChunk {
        zstd_chunk: Vec::new(),
        eof: true,
    });
    let msgs = [request, pack].map(|m| BuildMessage { msg: Some(m) });
    let events = hub.build(tokio_stream::iter(msgs)).await;
    events.unwrap().into_inner()
}

/// The output of the first queued build that a session takes after
/// `leaf-1` and then `lib-2` were submitted.
async fn first_taken_of_a_leaf_and_a_later_lib(state: &Arc<HubState>) -> String {
    let w = full(state);
    let mut client = attach(state).await;
    let _leaf = submit(&mut client, request("leaf-1", &[])).await;
    let _lib = submit(&mut client, request("lib-2", &[])).await;
    let first = take(state, &w).await.expect("two builds are queued");
    first.req.outputs["out"].clone()
}

/// `app` ran for a day with the output of `lib` in its closure. A
/// build of `lib` submitted after one nothing was seen to wait for
/// goes into the queue before it. The day is so that the time between
/// the two submissions is nothing beside it.
#[tokio::test]
async fn a_submitted_build_is_queued_by_what_followed_its_name() {
    let state = hub();
    ran(&state.used, "lib-1", 10, &[]);
    ran(&state.used, "app-1", 86_400, &["lib-1"]);
    let first = first_taken_of_a_leaf_and_a_later_lib(&state).await;
    assert_eq!(first, format!("{STORE}-lib-2"), "not by what followed it");
}

/// With nothing learned, submitted builds are taken as they came.
#[tokio::test]
async fn with_nothing_learned_submitted_builds_are_taken_as_they_came() {
    let first = first_taken_of_a_leaf_and_a_later_lib(&hub()).await;
    assert_eq!(first, format!("{STORE}-leaf-1"));
}

/// `leaf-1` asked for by `client`, over the attach service.
fn asked_by(client: &str) -> BuildRequest {
    BuildRequest {
        client: Some(client.into()),
        ..request("leaf-1", &[])
    }
}

/// The share the client `owner` holds once a real session of 8 cores,
/// beside a full session of max-jobs 2, was assigned what `requests`
/// submitted: a build of a name never seen weighs one core of the 10.
async fn share_after(requests: Vec<BuildRequest>, owner: &str) -> String {
    let state = hub();
    let _full = full(&state);
    let mut client = attach(&state).await;
    let mut events = Vec::new();
    for req in requests {
        // Bounded: a submission whose outputs another build holds waits.
        let events_of = timeout(QUIET, submit(&mut client, req)).await;
        events.push(events_of.expect("the hub answers the submission"));
    }
    let register = Register {
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        cores: Some(8),
        ..Default::default()
    };
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state.clone(), register, out_tx, in_rx));
    to_hub.send(two_free_slots()).await.unwrap();
    loop {
        let m = timeout(QUIET, from_hub.recv()).await;
        let m = m.expect("the hub is quiet").expect("the session ended");
        if let Ok(HubMessage {
            msg: Some(hub_message::Msg::Assignment(_)),
        }) = m
        {
            break;
        }
    }
    share(&state.rooms, &[Some(owner.into())]).to_string()
}

/// A dispatched build holds for the client its request names.
#[tokio::test]
async fn a_dispatched_build_holds_for_the_client_that_asked() {
    assert_eq!(share_after(vec![asked_by("a")], "a").await, "0.1");
}

/// A client of another name joins the build in flight, and the build
/// holds for it too.
#[tokio::test]
async fn a_client_that_joins_a_build_shares_its_hold() {
    let asked = vec![asked_by("a"), asked_by("b")];
    assert_eq!(share_after(asked, "b").await, "0.1");
}
