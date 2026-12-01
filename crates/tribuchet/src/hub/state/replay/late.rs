//! A subscriber that joins after the cap pushed events out of the replay
//! buffer: what it reads, and what it does not hold up.

use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::Code;
use zstd::bulk::compress;

use super::tests::bounded;
use super::*;
use crate::chunker::Recipe;
use crate::chunkstore::Hash;
use crate::hub::chunkcache::ChunkCache;
use crate::proto::OutputNar;

type Rx = mpsc::Receiver<Result<AttachEvent, Status>>;
type Event = attach_event::Event;
type Read = Option<Result<Event, Code>>;

/// Room for two or three of the tests' events.
const CAP: usize = 200;
/// More chunks than a subscriber's channel takes.
const MANY: usize = SUB_CHANNEL_SLACK + 20;
/// A client's pause just short of a stall.
const SLOW: Duration = SUB_STALL.saturating_sub(Duration::from_secs(1));
/// What a subscriber from the start reads before it slows down, so that
/// its reader stays ahead of one that reads from the cache.
const AHEAD: usize = 5;
const PATHS: [&str; 2] = ["/nix/store/a-out", "/nix/store/b-dev"];
/// Enough extra paths that the buffer lets go of the first ones.
const EXTRAS: [&str; 3] = ["/nix/store/c-1", "/nix/store/d-2", "/nix/store/e-3"];
const REFUSED: Read = Some(Err(Code::ResourceExhausted));

impl Replay {
    /// A replay whose buffer keeps `cap` bytes of events.
    pub(in crate::hub) fn capped(cap: usize) -> Self {
        let replay = Self::default();
        replay.shared.inner.try_lock().unwrap().cap = Some(cap);
        replay
    }
}

/// A build whose worker delivers two outputs and three extra paths.
struct Build {
    replay: Arc<Replay>,
    cache: Arc<ChunkCache>,
    /// What the relay publishes for the delivery, in its order.
    events: Vec<Event>,
    _dir: tempfile::TempDir,
}

fn output(path: &str, zstd_nar_chunk: Vec<u8>, eof: bool) -> Event {
    Event::Output(OutputNar {
        store_path: path.into(),
        zstd_nar_chunk,
        eof,
    })
}

/// A build of `chunks` chunks, all in the cache, and its delivery. Made
/// on the blocking pool: the cache is not for a thread that runs tasks.
async fn a_build(chunks: usize) -> (Build, Delivery) {
    spawn_blocking(move || stored(chunks)).await.unwrap()
}

/// A delivery of `outputs` over the build's cache: no pin, no extra path.
async fn a_delivery(build: &Build, outputs: Vec<(String, Recipe)>) -> Delivery {
    let cache = build.cache.clone();
    let pin = spawn_blocking(move || cache.pin([])).await.unwrap();
    Delivery::new(build.cache.clone(), pin, outputs, Vec::new())
}

fn stored(chunks: usize) -> (Build, Delivery) {
    let dir = tempfile::tempdir().unwrap();
    let cache = ChunkCache::open(dir.path().to_path_buf(), 1 << 20).unwrap();
    let mut recipes = [Recipe::new(), Recipe::new()];
    let mut events = Vec::new();
    let halves = [0..chunks / 2, chunks / 2..chunks];
    for (out, half) in halves.into_iter().enumerate() {
        for i in half {
            let data = format!("chunk {i}").into_bytes();
            let hash: Hash = *blake3::hash(&data).as_bytes();
            let frame = compress(&data, 3).unwrap();
            cache.admit(hash, &frame).unwrap();
            recipes[out].push((hash, data.len()));
            events.push(output(PATHS[out], frame, false));
        }
        events.push(output(PATHS[out], Vec::new(), true));
    }
    events.extend(EXTRAS.map(|path| Event::AddedPath(path.into())));
    let cache = Arc::new(cache);
    let pin = cache.pin(recipes.iter().flatten().map(|(hash, _)| *hash));
    let paths = PATHS.map(String::from);
    let outputs = paths.into_iter().zip(recipes).collect();
    let extras = EXTRAS.map(String::from).to_vec();
    let delivery = Delivery::new(cache.clone(), pin, outputs, extras);
    let build = Build {
        replay: Arc::new(Replay::capped(CAP)),
        cache,
        events,
        _dir: dir,
    };
    (build, delivery)
}

async fn publish(replay: &Replay, events: &[Event]) {
    for ev in events {
        replay.publish(ev.clone()).await;
    }
}

/// The relay of `build`: it notes the delivery and publishes its events.
/// Gives the time that took.
fn relay(build: &Build, delivery: Delivery) -> JoinHandle<Duration> {
    let (replay, events) = (build.replay.clone(), build.events.clone());
    let start = Instant::now();
    tokio::spawn(async move {
        replay.deliver(delivery).await;
        publish(&replay, &events).await;
        start.elapsed()
    })
}

/// What a client reads next; None at the stream's end.
async fn recv(rx: &mut Rx) -> Read {
    Some(match rx.recv().await? {
        Ok(ev) => Ok(ev.event.unwrap()),
        Err(status) => Err(status.code()),
    })
}

fn note() -> Event {
    Event::Log(TRUNCATED.into())
}

/// The client reads exactly `events` next.
async fn reads(rx: &mut Rx, events: &[Event]) {
    for ev in events {
        assert_eq!(recv(rx).await, Some(Ok(ev.clone())));
    }
}

#[tokio::test(start_paused = true)]
async fn a_late_subscriber_reads_the_note_then_the_delivery_whole_and_what_follows() {
    let test = async {
        let (build, delivery) = a_build(6).await;
        build.replay.publish(Event::Log(b"early".to_vec())).await;
        build.replay.deliver(delivery).await;
        publish(&build.replay, &build.events).await;
        build.replay.publish(Event::ExitCode(0)).await;
        let mut late = build.replay.subscribe().await;
        build.replay.finish().await;
        assert_eq!(recv(&mut late).await, Some(Ok(note())));
        reads(&mut late, &build.events).await;
        assert_eq!(recv(&mut late).await, Some(Ok(Event::ExitCode(0))));
        assert_eq!(recv(&mut late).await, None);
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_subscriber_follows_live_after_what_it_read_from_the_cache() {
    let test = async {
        let (build, delivery) = a_build(6).await;
        build.replay.deliver(delivery).await;
        let (went, live) = build.events.split_at(5);
        publish(&build.replay, went).await;
        let mut late = build.replay.subscribe().await;
        assert_eq!(recv(&mut late).await, Some(Ok(note())));
        reads(&mut late, went).await;
        publish(&build.replay, live).await;
        build.replay.finish().await;
        reads(&mut late, live).await;
        assert_eq!(recv(&mut late).await, None);
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_subscriber_of_a_build_that_delivers_nothing_reads_what_the_buffer_holds() {
    let test = async {
        let replay = Replay::capped(CAP);
        let logs: Vec<Event> = (0..9).map(|i| Event::Log(vec![i])).collect();
        publish(&replay, &logs).await;
        replay.publish(Event::ExitCode(1)).await;
        let base = replay.shared.inner.lock().await.base;
        assert!(base > 0);
        let mut late = replay.subscribe().await;
        replay.finish().await;
        assert_eq!(recv(&mut late).await, Some(Ok(note())));
        reads(&mut late, &logs[base..]).await;
        assert_eq!(recv(&mut late).await, Some(Ok(Event::ExitCode(1))));
        assert_eq!(recv(&mut late).await, None);
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_subscriber_after_a_requeue_reads_nothing_of_the_attempt_before() {
    let test = async {
        let (build, delivery) = a_build(6).await;
        build.replay.deliver(delivery).await;
        publish(&build.replay, &build.events[..5]).await;
        let restarts = PATHS.map(|path| Event::OutputRestart(path.into()));
        publish(&build.replay, &restarts).await;
        let after = [Event::Log(b"again".to_vec()), Event::ExitCode(0)];
        publish(&build.replay, &after[..1]).await;
        let mut late = build.replay.subscribe().await;
        publish(&build.replay, &after[1..]).await;
        build.replay.finish().await;
        assert_eq!(recv(&mut late).await, Some(Ok(note())));
        reads(&mut late, &after).await;
        assert_eq!(recv(&mut late).await, None);
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_requeue_ends_the_stream_of_a_subscriber_that_reads_from_the_cache() {
    let test = async {
        let (build, delivery) = a_build(MANY).await;
        build.replay.deliver(delivery).await;
        publish(&build.replay, &build.events).await;
        let mut late = build.replay.subscribe().await;
        assert_eq!(recv(&mut late).await, Some(Ok(note())));
        reads(&mut late, &build.events[..3]).await;
        // The next attempt's delivery is not the one it was reading.
        let next = a_delivery(&build, Vec::new()).await;
        let restart = Event::OutputRestart(PATHS[0].into());
        build.replay.publish(restart).await;
        build.replay.deliver(next).await;
        let mut read = 3;
        while let Some(ev) = recv(&mut late).await {
            assert_eq!(ev, Ok(build.events[read].clone()));
            read += 1;
        }
        assert!(read < build.events.len());
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_chunk_the_cache_does_not_give_back_refuses_the_late_subscriber() {
    let test = async {
        let good = (*blake3::hash(b"chunk 0").as_bytes(), 7);
        let other = *blake3::hash(b"chunk 1").as_bytes();
        // A chunk the cache lacks, and one of another size than its recipe.
        for bad in [([0xff; 32], 7), (other, 8)] {
            let (build, _) = a_build(6).await;
            let outputs = vec![(PATHS[0].to_owned(), vec![good, bad])];
            let delivery = a_delivery(&build, outputs).await;
            build.replay.deliver(delivery).await;
            publish(&build.replay, &build.events).await;
            let mut late = build.replay.subscribe().await;
            assert_eq!(recv(&mut late).await, Some(Ok(note())));
            reads(&mut late, &build.events[..1]).await;
            assert_eq!(recv(&mut late).await, REFUSED);
            assert_eq!(recv(&mut late).await, None);
        }
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn at_the_cap_publish_keeps_to_a_slow_subscriber_beside_one_that_reads_from_the_cache() {
    let test = async {
        let (build, delivery) = a_build(MANY).await;
        let mut slow = build.replay.subscribe().await;
        let relay = relay(&build, delivery);
        reads(&mut slow, &build.events[..AHEAD]).await;
        tokio::time::sleep(SLOW).await;
        let _late = build.replay.subscribe().await;
        for (i, ev) in build.events.iter().enumerate().skip(AHEAD) {
            if (AHEAD + 1..AHEAD + 3).contains(&i) {
                tokio::time::sleep(SLOW).await;
                assert!(!relay.is_finished());
            }
            assert_eq!(recv(&mut slow).await, Some(Ok(ev.clone())));
        }
        assert_eq!(relay.await.unwrap(), 3 * SLOW);
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn late_subscribers_neither_spare_a_stalled_one_at_the_cap_nor_go_with_it() {
    let test = async {
        let (build, delivery) = a_build(MANY).await;
        let mut stuck = build.replay.subscribe().await;
        let relay = relay(&build, delivery);
        reads(&mut stuck, &build.events[..AHEAD]).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        // One that hangs up, one whose reader comes to rest at the
        // oldest buffered event, and one whose reader takes that event.
        drop(build.replay.subscribe().await);
        let mut rests = build.replay.subscribe().await;
        let mut takes = build.replay.subscribe().await;
        for (late, read) in [(&mut rests, AHEAD), (&mut takes, AHEAD + 1)] {
            assert_eq!(recv(late).await, Some(Ok(note())));
            reads(late, &build.events[..read]).await;
        }
        assert_eq!(relay.await.unwrap(), SUB_STALL);
        reads(&mut rests, &build.events[AHEAD..]).await;
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_dropped_at_the_cap_that_rejoins_and_stalls_holds_publish_no_second_time() {
    let test = async {
        let (build, delivery) = a_build(2 * MANY).await;
        let (first, rest) = build.events.split_at(MANY);
        let mut stuck = build.replay.subscribe().await;
        build.replay.deliver(delivery).await;
        let start = Instant::now();
        publish(&build.replay, first).await;
        assert_eq!(start.elapsed(), SUB_STALL);
        // Its stream ends; attach then submits again.
        while recv(&mut stuck).await.is_some() {}
        let mut again = build.replay.subscribe().await;
        assert_eq!(recv(&mut again).await, Some(Ok(note())));
        reads(&mut again, first).await;
        let start = Instant::now();
        publish(&build.replay, rest).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_dropped_at_the_cap_that_rejoins_reads_every_output_once_the_build_is_gone() {
    let test = async {
        let (build, delivery) = a_build(MANY).await;
        let mut stuck = build.replay.subscribe().await;
        relay(&build, delivery).await.unwrap();
        // Its stream ends; attach then submits again.
        while recv(&mut stuck).await.is_some() {}
        let mut again = build.replay.subscribe().await;
        build.replay.publish(Event::ExitCode(0)).await;
        build.replay.finish().await;
        drop(build.replay);
        assert_eq!(Arc::strong_count(&build.cache), 2);
        assert_eq!(recv(&mut again).await, Some(Ok(note())));
        reads(&mut again, &build.events).await;
        assert_eq!(recv(&mut again).await, Some(Ok(Event::ExitCode(0))));
        assert_eq!(recv(&mut again).await, None);
        // The delivery, and with it the pin, went with the last reader.
        assert_eq!(Arc::strong_count(&build.cache), 1);
    };
    bounded(test).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_subscriber_the_cap_overtakes_outside_a_delivery_has_its_stream_ended() {
    let test = async {
        let replay = Replay::capped(CAP);
        let logs: Vec<Event> = (0..9).map(|i| Event::Log(vec![i])).collect();
        publish(&replay, &logs[..8]).await;
        let mut late = replay.subscribe().await;
        // The cap takes the line it would have read first.
        publish(&replay, &logs[8..]).await;
        assert_eq!(recv(&mut late).await, Some(Ok(note())));
        assert_eq!(recv(&mut late).await, None);
    };
    bounded(test).await;
}
