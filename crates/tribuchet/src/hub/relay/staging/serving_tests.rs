//! Chunk serving of several builds on one worker session.

use std::fs;
use std::ops::Range;
use std::panic::catch_unwind;
use std::time::Duration;

use futures_util::future::join_all;
use prost::Message as _;
use tokio::sync::Notify;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout};

use super::tests::{info, test_job};
use super::*;
use crate::hub::relay::run_job;
use crate::hub::{Router, route_loop, testlog, worker_loop};
use crate::proto::{BuildResult, Register, WorkerMessage, worker_message};

fn job_with_id(id: &str) -> Job {
    Job {
        id: id.into(),
        ..test_job()
    }
}

/// A staging that sent one manifest whose chunks are all cached.
async fn staged<'a>(
    state: &'a HubState,
    job: &'a Job,
    sess: &'a WorkerSession,
    path: &str,
    chunks: Range<u8>,
) -> Staging<'a> {
    let recipe: Vec<(Hash, u64)> = chunks.map(|i| ([i; 32], 1)).collect();
    // The cache writes files: not on the runtime's thread.
    let (cache, admitted) = (state.chunks.clone(), recipe.clone());
    spawn_blocking(move || {
        for (h, _) in admitted {
            cache.admit(h, &[h[0]]).unwrap();
        }
    })
    .await
    .unwrap();
    let mut staging = Staging::new(state, job, sess);
    staging
        .sent
        .push(Arc::new((info(path, &[]), Arc::new(recipe))));
    staging
}

/// Ask `staging` for every chunk of the one manifest it sent.
async fn need_all(staging: &mut Staging<'_>, out_tx: &mpsc::Sender<Result<HubMessage, Status>>) {
    let hashes = staging.sent[0].1.iter().flat_map(|(h, _)| *h).collect();
    let need = Need {
        build_id: staging.job.id.clone(),
        paths: vec![],
        hashes,
    };
    staging.handle_need(need, out_tx).await.unwrap();
}

/// Serve `first` until its first chunk is out, then `second` as well.
/// Returns every chunk frame the worker receives after that, as
/// (build id, eof).
async fn serve_overlapping(
    first: &mut Staging<'_>,
    second: &mut Staging<'_>,
) -> Vec<(String, bool)> {
    // Room for one message: the worker reads slower than the hub serves.
    let (out_tx, mut out_rx) = mpsc::channel(1);
    need_all(first, &out_tx).await;
    loop {
        tokio::select! {
            r = first.progress(&out_tx), if first.busy() => r.unwrap(),
            m = out_rx.recv() => {
                m.unwrap().unwrap();
                break;
            }
        }
    }
    need_all(second, &out_tx).await;
    let mut frames = Vec::new();
    let mut eofs = 0;
    while eofs < 2 {
        tokio::select! {
            r = first.progress(&out_tx), if first.busy() => r.unwrap(),
            r = second.progress(&out_tx), if second.busy() => r.unwrap(),
            m = out_rx.recv() => {
                if let Some(hub_message::Msg::Chunk(c)) = m.unwrap().unwrap().msg {
                    eofs += usize::from(c.eof);
                    frames.push((c.build_id, c.eof));
                }
            }
        }
    }
    frames
}

/// Where the Need of build `id` ends among `frames`.
fn end(frames: &[(String, bool)], id: &str) -> usize {
    frames
        .iter()
        .position(|(build, eof)| build == id && *eof)
        .unwrap()
}

/// Two builds on one worker need disjoint paths: one many chunks, the
/// other a single chunk, asked for while the first is being served. The
/// small one must not wait for the large transfer to end.
#[tokio::test(start_paused = true)]
async fn a_small_need_does_not_wait_for_a_large_one() {
    let state = HubState::for_test(Duration::from_secs(1));
    let sess = WorkerSession::new();
    let big_job = job_with_id("0000000000000000000000000000000a");
    let small_job = job_with_id("0000000000000000000000000000000b");
    let mut big = staged(
        &state,
        &big_job,
        &sess,
        "/nix/store/00000000000000000000000000000000-big",
        0..64,
    )
    .await;
    let mut small = staged(
        &state,
        &small_job,
        &sess,
        "/nix/store/11111111111111111111111111111111-small",
        64..65,
    )
    .await;
    // Paused time: the bound is reached only once nothing can move.
    let serving = serve_overlapping(&mut big, &mut small);
    let frames = timeout(Duration::from_secs(60), serving)
        .await
        .expect("a Need never ended");
    let (small_end, big_end) = (end(&frames, &small_job.id), end(&frames, &big_job.id));
    assert!(
        small_end < big_end,
        "the small Need waited for the large one: it ended at frame {small_end}, the large one at {big_end}"
    );
}

/// A staging answers two Needs of five chunks each. What it served is
/// logged in one line, with the sums, as it ends.
#[tokio::test]
async fn a_staging_logs_what_its_needs_were_served_as_it_ends() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..5).await;
    let (out_tx, mut out_rx) = mpsc::channel(1);
    need_all(&mut staging, &out_tx).await;
    need_all(&mut staging, &out_tx).await;
    while staging.busy() {
        tokio::select! {
            r = staging.progress(&out_tx) => r.unwrap(),
            m = out_rx.recv() => {
                m.unwrap().unwrap();
            }
        }
    }
    drop(staging);
    let line = testlog::line("needs served");
    assert!(line.contains(&format!("id={:?}", job.id)), "{line}");
    assert!(line.contains("needs=2"), "{line}");
    assert!(line.contains("chunks=10"), "{line}");
}

/// A Need that fails is in neither count, needs or chunks: the worker
/// takes the first of its five one-byte frames and is gone a second
/// later. What it got as far as that counts: five chunks planned, two
/// frames handed to a send, none of the cached manifest served whole;
/// its time is not in serve_us, which counts whole Needs only.
#[tokio::test(start_paused = true)]
async fn a_need_that_fails_is_not_in_the_sums() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..5).await;
    let (out_tx, out_rx) = mpsc::channel(1);
    need_all(&mut staging, &out_tx).await;
    let gone = async move {
        sleep(Duration::from_secs(1)).await;
        drop(out_rx);
    };
    let (r, ()) = tokio::join!(staging.progress(&out_tx), gone);
    r.unwrap_err();
    drop(staging);
    let line = testlog::line("needs served");
    assert!(line.contains("needs=0 chunks=0"), "{line}");
    assert!(line.contains(" INFO "), "{line}");
    let fields = ["cached=0", "plain_bytes=5", "wire_bytes=2", "serve_us=0"];
    for field in fields {
        assert!(line.contains(field), "{field} missing from {line}");
    }
}

/// The plaintext size of a cached chunk in its recipe.
const CHUNK: u64 = 1000;

/// The bytes of a chunk frame the worker got.
fn frame_bytes(m: Option<Result<HubMessage, Status>>) -> usize {
    match m.unwrap().unwrap().msg {
        Some(hub_message::Msg::Chunk(c)) => c.zstd.len(),
        _ => 0,
    }
}

/// One Need asks for two chunks the cache holds, one of them twice in
/// its recipe (its plaintext counts once), and for a path the cache
/// lacks, repacked. The wire bytes are those of the frames the worker
/// got; the worker reads its first frame a second late, and serving
/// waits for it.
#[tokio::test(start_paused = true)]
async fn a_staging_logs_how_its_chunks_were_served() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let mut sess = WorkerSession::new();
    sess.worker = "w1".into();
    let cache = state.chunks.clone();
    spawn_blocking(move || {
        for h in [[0; 32], [1; 32]] {
            cache.admit(h, &[h[0]]).unwrap();
        }
    })
    .await
    .unwrap();
    let cached = vec![([0; 32], CHUNK), ([1; 32], CHUNK), ([0; 32], CHUNK)];
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("f");
    fs::write(&file, b"repacked from its path").unwrap();
    let file = file.to_str().unwrap();
    let repacked = compute_recipe(&state.chunks, file, &[]).await.unwrap();
    let mut staging = Staging::new(&state, &job, &sess);
    let cached_path = "/nix/store/00000000000000000000000000000000-x";
    let sent = [(cached_path, Arc::new(cached)), (file, repacked.clone())];
    for (path, recipe) in sent {
        staging.sent.push(Arc::new((info(path, &[]), recipe)));
    }
    let hashes = staging.sent.iter().flat_map(|e| e.1.iter());
    let need = Need {
        build_id: job.id.clone(),
        paths: vec![],
        hashes: hashes.flat_map(|(h, _)| *h).collect(),
    };
    let (out_tx, mut out_rx) = mpsc::channel(1);
    staging.handle_need(need, &out_tx).await.unwrap();
    let reads = Instant::now() + Duration::from_secs(1);
    let mut wire = 0;
    while staging.busy() {
        tokio::select! {
            r = staging.progress(&out_tx) => r.unwrap(),
            m = async { sleep_until(reads).await; out_rx.recv().await } => {
                wire += frame_bytes(m);
            }
        }
    }
    while let Ok(m) = out_rx.try_recv() {
        wire += frame_bytes(Some(m));
    }
    drop(staging);
    let plain = 2 * CHUNK + repacked.iter().map(|(_, size)| size).sum::<u64>();
    let line = testlog::line("needs served");
    let fields = [
        r#"worker="w1""#.to_owned(),
        "cached=2".to_owned(),
        format!("repacked={}", repacked.len()),
        format!("plain_bytes={plain}"),
        format!("wire_bytes={wire}"),
    ];
    for field in fields {
        assert!(line.contains(&field), "{field} missing from {line}");
    }
    let serve_us = line.split("serve_us=").nth(1).unwrap();
    let serve_us: u64 = serve_us.split(' ').next().unwrap().parse().unwrap();
    assert!(
        serve_us >= 1_000_000,
        "served before the worker read: {line}"
    );
}

/// The line names the worker as it registered with the session. It
/// holds the build's key, so the hub assigns it unasked; its failed
/// result ends the build, and the session ends as the worker leaves.
#[tokio::test(start_paused = true)]
async fn the_needs_served_line_names_the_sessions_worker() {
    testlog::capture();
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let job = test_job();
    let mut client = job.replay.subscribe().await;
    let register = Register {
        worker_name: "w1".into(),
        resumable_keys: vec![job.key.clone()],
        ..Default::default()
    };
    state.queue.lock().await.push_back(job);
    let (out_tx, mut from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    tokio::spawn(worker_loop(state, register, out_tx, in_rx));
    let session = async {
        let assigned = from_hub.recv().await.expect("the session ended");
        let Some(hub_message::Msg::Assignment(a)) = assigned.unwrap().msg else {
            panic!("the hub's first message is not the assignment");
        };
        let result = BuildResult {
            build_id: a.build_id,
            exit_code: 1,
            ..Default::default()
        };
        let msg = Some(worker_message::Msg::Result(result));
        to_hub.send(WorkerMessage { msg }).await.unwrap();
        while client.recv().await.is_some() {}
        drop(to_hub);
        while from_hub.recv().await.is_some() {}
    };
    // Paused time: the bound is reached only once nothing can move.
    timeout(Duration::from_secs(3600), session)
        .await
        .expect("the session never ended");
    let line = testlog::line("needs served");
    assert!(line.contains(r#"worker="w1""#), "{line}");
}

/// A worker message as it comes off the wire with arm 9 of its oneof
/// set to a message whose field 1 is `id`: a `Started`.
fn started_on_the_wire(id: &str) -> WorkerMessage {
    let len = u8::try_from(id.len()).unwrap();
    let mut wire = vec![0x4a, len + 2, 0x0a, len];
    wire.extend_from_slice(id.as_bytes());
    WorkerMessage::decode(wire.as_slice()).unwrap()
}

/// The worker says the build starts: the hub logs what the staging's
/// Needs were served then, while run_job still runs.
#[tokio::test(start_paused = true)]
async fn the_needs_line_comes_when_the_worker_says_the_build_starts() {
    testlog::capture();
    let state = Arc::new(HubState::for_test(Duration::from_secs(1)));
    let job = test_job();
    let router = Router::default();
    let in_rx = router.register(&job.id);
    let (worker_tx, worker_rx) = mpsc::channel(1);
    worker_tx.send(started_on_the_wire(&job.id)).await.unwrap();
    let route = route_loop(worker_rx, router, Arc::default(), state.clone(), 1);
    tokio::spawn(route);
    let (out_tx, _out_rx) = mpsc::channel(8);
    let sess = Arc::new(WorkerSession::new());
    let mut dispatched = false;
    let run = run_job(&state, &job, &out_tx, in_rx, sess, &mut dispatched);
    // Pinned here and not dropped below: the staging has not ended.
    tokio::pin!(run);
    let ended = timeout(Duration::from_secs(3), &mut run).await;
    assert!(ended.is_err(), "run_job ended");
    let line = testlog::line("needs served");
    assert!(line.contains(&job.id), "{line}");
}

/// A staging that logged what its Needs were served when the build
/// started logs nothing more as it ends.
#[test]
fn a_staging_that_logged_at_the_start_logs_nothing_as_it_ends() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let mut staging = Staging::new(&state, &job, &sess);
    staging.summarize();
    testlog::line("needs served");
    testlog::capture();
    drop(staging);
    let second = catch_unwind(|| testlog::line("needs served"));
    assert!(second.is_err(), "the staging's end logged a second line");
}

/// One build's relay in the shape of run_job's loop: every two seconds
/// its tick drops a pending `progress`, and with it the place a late
/// manifest had among those waiting for room on the channel.
async fn relay(staging: &mut Staging<'_>, out_tx: &mpsc::Sender<Result<HubMessage, Status>>) {
    let mut tick = interval(Duration::from_secs(2));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            r = staging.progress(out_tx), if staging.busy() => r.unwrap(),
            _ = tick.tick() => {}
        }
    }
}

/// A worker that takes a message every 300 ms. It notifies `finished`
/// once it took `after` chunk frames, and returns how many more it took
/// before a manifest came.
async fn frames_before_manifest(
    out_rx: &mut mpsc::Receiver<Result<HubMessage, Status>>,
    after: usize,
    finished: &Notify,
) -> usize {
    let mut taken = 0;
    loop {
        sleep(Duration::from_millis(300)).await;
        match out_rx.recv().await.unwrap().unwrap().msg {
            Some(hub_message::Msg::Manifest(_)) => return taken - after,
            Some(hub_message::Msg::Chunk(c)) if !c.eof => {
                taken += 1;
                if taken == after {
                    finished.notify_one();
                }
            }
            _ => {}
        }
    }
}

/// Needs in service in the test below, and the chunks of each.
const NEEDS: u8 = 8;
const CHUNKS: u8 = 16;

/// Eight builds on one worker have a Need in service, and the worker
/// takes fewer messages between two ticks of a relay than there are
/// Needs. A manifest whose recipe is finished meanwhile must not wait
/// for the Needs: ahead of it are the message on the channel and one
/// chunk frame, that of the Need whose turn it is.
#[tokio::test(start_paused = true)]
async fn a_late_manifest_does_not_wait_for_the_needs_in_service() {
    let state = HubState::for_test(Duration::from_secs(1));
    let sess = WorkerSession::new();
    let jobs: Vec<Job> = (0..=NEEDS)
        .map(|i| job_with_id(&format!("{i:032x}")))
        .collect();
    let finished = Notify::new();
    let (out_tx, mut out_rx) = mpsc::channel(1);
    let mut stagings = Vec::new();
    for (i, job) in (0..NEEDS).zip(&jobs) {
        let path = format!("/nix/store/{i:032x}-big");
        let chunks = i * CHUNKS..(i + 1) * CHUNKS;
        let mut staging = staged(&state, job, &sess, &path, chunks).await;
        need_all(&mut staging, &out_tx).await;
        stagings.push(staging);
    }
    // One more build: the recipe of its one path is finished late.
    let path = "/nix/store/ffffffffffffffffffffffffffffffff-late";
    let recipe_finished = &finished;
    let mut late = Staging::new(&state, &jobs[usize::from(NEEDS)], &sess);
    late.computing.insert(path.into());
    late.tasks.push(Box::pin(async move {
        recipe_finished.notified().await;
        Ok((info(path, &[]), Arc::new(Vec::new())))
    }));
    stagings.push(late);
    let relays = join_all(stagings.iter_mut().map(|s| relay(s, &out_tx)));
    // Finished once the worker took seven chunk frames: 100 ms after a
    // tick of the relays, so the next tick is 1.9 s away.
    let worker = frames_before_manifest(&mut out_rx, 7, &finished);
    let waited = timeout(Duration::from_secs(600), async {
        tokio::select! {
            biased;
            _ = relays => unreachable!("a relay ended"),
            n = worker => n,
        }
    })
    .await
    .expect("the manifest never came");
    assert!(
        waited <= 2,
        "a late manifest waited for the Needs in service: it came {waited} chunk frames after its recipe was finished"
    );
}
