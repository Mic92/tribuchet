//! Chunk serving of several builds on one worker session.

use std::fs;
use std::ops::Range;
use std::panic::catch_unwind;
use std::time::Duration;

use futures_util::future::{join, join_all};
use prost::Message as _;
use tokio::sync::Notify;
use tokio::task::spawn_blocking;
use tokio::time::{MissedTickBehavior, advance, interval, sleep, timeout};

use super::report::REPORT;
use super::tests::{info, test_job};
use super::*;
use crate::hub::relay::run_job;
use crate::hub::{Router, route_loop, testlog};
use crate::proto::WorkerMessage;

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

/// A Need that fails is in neither sum: the worker is gone before the
/// Need's first frame, and the staging's INFO line carries zeros.
#[tokio::test]
async fn a_need_that_fails_is_not_in_the_sums() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..5).await;
    let (out_tx, out_rx) = mpsc::channel(1);
    need_all(&mut staging, &out_tx).await;
    drop(out_rx);
    staging.progress(&out_tx).await.unwrap_err();
    drop(staging);
    let line = testlog::line("needs served");
    assert!(line.contains("needs=0 chunks=0"), "{line}");
    assert!(line.contains(" INFO "), "{line}");
}

/// Serve two Needs of `staging` one after the other, each for every
/// chunk it sent, to a worker under which the Need's first chunk frames
/// wait as its entry of `needs` says, a pair a frame: so many
/// milliseconds for the session's send permit, then so many for room on
/// the session's stream. Every other message is taken as it comes.
/// Returns the staging's INFO line.
async fn line_after_waits(mut staging: Staging<'_>, needs: [&[(u64, u64)]; 2]) -> String {
    testlog::capture();
    let (out_tx, mut out_rx) = mpsc::channel(1);
    let sess = staging.sess;
    for waits in needs {
        // The stream's one place is taken as the Need begins.
        let filler = hub_message::Msg::Manifest(Manifest::default());
        send(&out_tx, filler).await.unwrap();
        need_all(&mut staging, &out_tx).await;
        let worker = async {
            for &(permit, stream) in waits {
                // Asked for behind the frame that is going on the stream,
                // if one is: the next frame asks while the worker has it.
                let held = sess.send_permit().await;
                sleep(Duration::from_millis(permit)).await;
                drop(held);
                sleep(Duration::from_millis(stream)).await;
                // The message ahead of the frame that waits for room.
                out_rx.recv().await.unwrap().unwrap();
            }
            let mut eof = false;
            while !eof {
                let msg = out_rx.recv().await.unwrap().unwrap().msg;
                if let Some(hub_message::Msg::Chunk(c)) = msg {
                    eof = c.eof;
                }
            }
        };
        let serving = async {
            while staging.busy() {
                staging.progress(&out_tx).await.unwrap();
            }
        };
        // The worker is polled first: it has the permit before the
        // Need's first frame asks. Paused time: the bound is reached
        // only once nothing can move.
        timeout(Duration::from_secs(60), join(worker, serving))
            .await
            .expect("a Need never ended");
    }
    drop(staging);
    testlog::line("needs served")
}

/// A staging's line tells what its chunk frames waited for, summed over
/// the frames of a Need and over the Needs: two frames of the first Need
/// and one of the second wait for the send permit and then for room on
/// the stream, one of the waits more than a second; the three other
/// frames not at all.
#[tokio::test(start_paused = true)]
async fn a_staging_logs_what_its_frames_waited_for() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let staging = staged(&state, &job, &sess, path, 0..3).await;
    let waits: [&[(u64, u64)]; 2] = [&[(200, 500), (300, 1200)], &[(1100, 400)]];
    let line = line_after_waits(staging, waits).await;
    assert!(
        line.ends_with(" permit_us=1600000 send_us=2100000"),
        "{line}"
    );
}

/// The same of a path whose chunk is not cached: a Need for it packs
/// the path again, and the one frame of each Need waits.
#[tokio::test(start_paused = true)]
async fn a_staging_logs_what_repacked_frames_waited_for() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("file"), [7u8; 64]).unwrap();
    let path = dir.path().to_str().unwrap();
    let recipe = compute_recipe(&state.chunks, path, &[]).await.unwrap();
    let mut staging = Staging::new(&state, &job, &sess);
    staging.sent.push(Arc::new((info(path, &[]), recipe)));
    let waits: [&[(u64, u64)]; 2] = [&[(300, 400)], &[(900, 700)]];
    let line = line_after_waits(staging, waits).await;
    assert!(
        line.ends_with(" permit_us=1200000 send_us=1100000"),
        "{line}"
    );
}

/// Waits shorter than a millisecond show: the line is in µs.
#[tokio::test]
async fn a_staging_logs_its_waits_in_microseconds() {
    testlog::capture();
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let staging = Staging::new(&state, &job, &sess);
    *staging.waits.lock().unwrap() = Waits {
        permit: Duration::from_micros(1500),
        stream: Duration::from_micros(700),
    };
    drop(staging);
    let line = testlog::line("needs served");
    assert!(line.ends_with(" permit_us=1500 send_us=700"), "{line}");
}

/// A report while a Need is served counts its frames sent so far: the
/// first waits 200 ms for the send permit and 500 ms for room on the
/// stream, the second never gets room.
#[tokio::test(start_paused = true)]
async fn a_report_counts_the_waits_of_the_need_being_served() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..3).await;
    testlog::capture();
    let (out_tx, mut out_rx) = mpsc::channel(1);
    // The stream's one place is taken as the Need begins.
    let filler = hub_message::Msg::Manifest(Manifest::default());
    send(&out_tx, filler).await.unwrap();
    need_all(&mut staging, &out_tx).await;
    let worker = async {
        let held = sess.send_permit().await;
        sleep(Duration::from_millis(200)).await;
        drop(held);
        sleep(Duration::from_millis(500)).await;
        // The filler: the first frame takes its place, and no frame more.
        out_rx.recv().await.unwrap().unwrap();
    };
    let serving = async {
        while staging.busy() {
            staging.progress(&out_tx).await.unwrap();
        }
    };
    // Paused time: the bound is reached once the second frame waits.
    let bound = timeout(Duration::from_secs(60), join(worker, serving));
    assert!(bound.await.is_err(), "the Need ended");
    advance(REPORT).await;
    staging.report_if_due();
    let line = testlog::line("build not started");
    assert!(line.ends_with("permit_us=200000 send_us=500000"), "{line}");
}

/// A frame that holds the send permit counts its wait for it while its
/// send still waits: 200 ms for the permit, then for room never freed.
#[tokio::test(start_paused = true)]
async fn a_report_counts_the_permit_wait_of_a_frame_still_sending() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..3).await;
    testlog::capture();
    let (out_tx, _out_rx) = mpsc::channel(1);
    // The stream's one place is taken and never freed.
    let filler = hub_message::Msg::Manifest(Manifest::default());
    send(&out_tx, filler).await.unwrap();
    need_all(&mut staging, &out_tx).await;
    let held = sess.send_permit().await;
    let worker = async {
        sleep(Duration::from_millis(200)).await;
        drop(held);
    };
    let serving = async {
        while staging.busy() {
            staging.progress(&out_tx).await.unwrap();
        }
    };
    // Paused time: the bound is reached once the first frame waits.
    let bound = timeout(Duration::from_secs(60), join(worker, serving));
    assert!(bound.await.is_err(), "the Need ended");
    advance(REPORT).await;
    staging.report_if_due();
    let line = testlog::line("build not started");
    assert!(line.ends_with("permit_us=200000 send_us=0"), "{line}");
}

/// A send that waits and then fails counts its wait: the worker leaves
/// after 300 ms with the stream full, and the staging ends on the error.
#[tokio::test(start_paused = true)]
async fn a_send_that_fails_counts_its_wait() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), WorkerSession::new());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..3).await;
    testlog::capture();
    let (out_tx, out_rx) = mpsc::channel(1);
    // The stream's one place is taken until the worker leaves.
    let filler = hub_message::Msg::Manifest(Manifest::default());
    send(&out_tx, filler).await.unwrap();
    need_all(&mut staging, &out_tx).await;
    let worker = async {
        sleep(Duration::from_millis(300)).await;
        drop(out_rx);
    };
    let serving = async {
        while staging.busy() {
            if staging.progress(&out_tx).await.is_err() {
                break;
            }
        }
    };
    let bound = timeout(Duration::from_secs(60), join(worker, serving));
    bound.await.expect("the send never failed");
    drop(staging);
    let line = testlog::line("needs served");
    assert!(line.ends_with("permit_us=0 send_us=300000"), "{line}");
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
