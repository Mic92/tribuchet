//! Buffered per-build event replay for dedupe subscribers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::spawn_blocking;
use tokio::time::Instant;
use tonic::Status;

#[path = "replay/caught_up.rs"]
mod caught_up;
#[path = "replay/delivery.rs"]
mod delivery;
#[cfg(test)]
#[path = "replay/late.rs"]
mod late;

use caught_up::{caught_up, is_verdict};
pub(in crate::hub) use delivery::Delivery;

const SUB_STALL: Duration = Duration::from_mins(1);

/// The first thing a subscriber reads that joined after the cap pushed
/// events out of the buffer.
const TRUNCATED: &str = "tribuchet: joined a running build; its earlier log lines are not shown\n";

use super::{EventTx, MAX_REPLAY_BYTES, SUB_CHANNEL_SLACK};
use crate::proto::{AttachEvent, attach_event};

/// Buffered event log of one in-flight build; late identical submissions
/// (dedupe) replay the buffer and then follow live. The buffer holds the
/// compressed output chunks too, capped at MAX_REPLAY_BYTES. Each
/// subscriber has a reader that copies the buffer to it at its own pace.
/// A subscriber that joins after the cap pushed events out misses log
/// lines; it gets the outputs that went from the chunk cache.
#[derive(Default)]
pub(in crate::hub) struct Replay {
    shared: Arc<Shared>,
}

/// What a Replay shares with its subscribers' readers.
#[derive(Default)]
struct Shared {
    /// The build's id, for the log lines.
    id: String,
    inner: Mutex<ReplayInner>,
    /// The Replay is gone: like `done`, for a build nobody finished. From
    /// then on a reader gives up on a client that stopped reading.
    dropped: AtomicBool,
    /// Wakes the readers: an event was published or the log ended.
    grew: Notify,
    /// Wakes a publish that waits at the cap: the reader of a subscriber
    /// that is not late took an event or left.
    moved: Notify,
}

/// A subscriber whose reader runs.
struct Sub {
    tx: EventTx,
    /// The number of the event its reader takes next.
    next: usize,
    /// It joined after the cap pushed events out. Publish never waits
    /// for it, and nothing it does counts for the stall bound.
    late: bool,
}

#[derive(Default)]
struct ReplayInner {
    /// The events from number `base` on.
    events: VecDeque<AttachEvent>,
    /// How many events the cap pushed out. Not zero: the backlog is
    /// incomplete, so late dedupe subscribers start at the delivery
    /// under way, read from the chunk cache, or else at the later of
    /// `base` and `fresh`.
    base: usize,
    bytes: usize,
    /// Tests set a small cap in place of MAX_REPLAY_BYTES.
    cap: Option<usize>,
    subs: Vec<Sub>,
    /// When the log ended (`finish`), the first time.
    ended: Option<Instant>,
    /// The delivery under way, from its first event until a requeue.
    delivery: Option<Arc<Delivery>>,
    /// The number after the last OutputRestart: what a requeue took
    /// back is of no use to a subscriber that joins after it.
    fresh: usize,
}

/// What a reader does next.
enum Next {
    Send(AttachEvent),
    /// The subscriber is behind the buffer: this event of the delivery
    /// is read from the chunk cache.
    Cached(Arc<Delivery>, usize),
    /// Nothing to read yet.
    Wait,
    /// The log ended and the subscriber has all of it, the subscriber
    /// was dropped for stalling at the cap, or it is behind the buffer
    /// and no delivery under way holds its next event.
    End,
}

fn event_size(ev: &attach_event::Event) -> usize {
    match ev {
        attach_event::Event::Log(d) => d.len(),
        attach_event::Event::Output(o) => o.zstd_nar_chunk.len(),
        attach_event::Event::OutputRestart(p)
        | attach_event::Event::AddedPath(p)
        | attach_event::Event::Dispatched(p) => p.len(),
        attach_event::Event::Error(e) => e.len(),
        attach_event::Event::ExitCode(_) => 0,
    }
    .saturating_add(64)
}

impl ReplayInner {
    /// Push out the oldest events until `sz` more bytes fit. False while
    /// a subscriber that is not late has not taken the oldest event: no
    /// such subscriber loses an event to the cap.
    fn make_room(&mut self, sz: usize, id: &str) -> bool {
        let cap = self.cap.unwrap_or(MAX_REPLAY_BYTES);
        while self.bytes + sz > cap
            && let Some(oldest) = self.events.front()
        {
            if self.subs.iter().any(|s| !s.late && s.next == self.base) {
                return false;
            }
            if self.base == 0 {
                tracing::warn!(
                    id,
                    "replay buffer cap reached; late dedupe subscribers will miss log lines"
                );
            }
            self.bytes -= oldest.event.as_ref().map_or(0, event_size);
            self.events.pop_front();
            self.base += 1;
        }
        true
    }

    /// The next step of the reader of the subscriber on `tx`.
    fn next(&mut self, tx: &EventTx, dropped: bool) -> Next {
        let Some(sub) = self.subs.iter_mut().find(|s| s.tx.same_channel(tx)) else {
            return Next::End;
        };
        if sub.next < self.base {
            return match &self.delivery {
                Some(delivery) if delivery.start <= sub.next => {
                    let i = sub.next - delivery.start;
                    sub.next += 1;
                    Next::Cached(delivery.clone(), i)
                }
                _ => Next::End,
            };
        }
        match self.events.get(sub.next - self.base) {
            Some(ev) => {
                sub.next += 1;
                Next::Send(ev.clone())
            }
            None if self.ended.is_some() || dropped => Next::End,
            None => Next::Wait,
        }
    }
}

/// The delivery's event `i` from the chunk cache, read off the runtime's
/// threads. When the cache cannot give it, the status every late
/// subscriber got before: attach takes it as final, where a closed
/// stream would make it resubmit into the same gap.
async fn cached(delivery: Arc<Delivery>, i: usize) -> Result<AttachEvent, Status> {
    if let Ok(Some(ev)) = spawn_blocking(move || delivery.event(i)).await {
        return Ok(AttachEvent { event: Some(ev) });
    }
    Err(Status::resource_exhausted(
        "build output exceeded the replay buffer; retry after it finishes",
    ))
}

/// One subscriber's reader: copies the log into the subscriber's channel
/// at the client's pace and closes the stream after the log's end. Once
/// the Replay is gone it closes the stream of a client that has taken
/// nothing for SUB_STALL, so that the buffer goes with the build.
async fn read(shared: Arc<Shared>, tx: EventTx, late: bool) {
    'log: loop {
        let grew = shared.grew.notified();
        let dropped = shared.dropped.load(Ordering::Relaxed);
        let mut inner = shared.inner.lock().await;
        let (next, ended) = (inner.next(&tx, dropped), inner.ended);
        drop(inner);
        let mut ev = match next {
            Next::Send(ev) => {
                if !late {
                    shared.moved.notify_waiters();
                }
                Ok(ev)
            }
            Next::Cached(delivery, i) => cached(delivery, i).await,
            Next::Wait => {
                grew.await;
                continue;
            }
            Next::End => break,
        };
        let (refused, verdict) = (ev.is_err(), ev.as_ref().is_ok_and(is_verdict));
        while let Err(e) = tx.send_timeout(ev, SUB_STALL).await {
            let mpsc::error::SendTimeoutError::Timeout(unsent) = e else {
                break 'log;
            };
            if shared.dropped.load(Ordering::Relaxed) {
                break 'log;
            }
            ev = unsent;
        }
        if late && verdict {
            caught_up(&shared.id, ended);
        }
        if refused {
            break;
        }
    }
    let mut inner = shared.inner.lock().await;
    inner.subs.retain(|s| !s.tx.same_channel(&tx));
    drop(inner);
    if !late {
        shared.moved.notify_waiters();
    }
}

impl Replay {
    /// Append `ev` to the log and wake the readers. Below the cap it
    /// waits for no subscriber; at the cap, for every subscriber that is
    /// not late to take the oldest event. Once none of their readers has
    /// taken anything for SUB_STALL, those still at the oldest event are
    /// dropped: their streams end. A late subscriber the cap overtakes
    /// is behind the buffer.
    pub(in crate::hub) async fn publish(&self, ev: attach_event::Event) {
        let sz = event_size(&ev);
        let ev = AttachEvent { event: Some(ev) };
        let mut inner = loop {
            let moved = self.shared.moved.notified();
            let mut inner = self.shared.inner.lock().await;
            if inner.make_room(sz, &self.shared.id) {
                break inner;
            }
            drop(inner);
            if tokio::time::timeout(SUB_STALL, moved).await.is_err() {
                let id = &self.shared.id;
                tracing::warn!(id, "dropping attach subscriber that stalled");
                let mut inner = self.shared.inner.lock().await;
                let base = inner.base;
                inner.subs.retain(|s| s.late || s.next != base);
            }
        };
        if matches!(ev.event, Some(attach_event::Event::OutputRestart(_))) {
            inner.delivery = None;
            inner.fresh = inner.base + inner.events.len() + 1;
        }
        inner.bytes += sz;
        inner.events.push_back(ev);
        drop(inner);
        self.shared.grew.notify_waiters();
    }

    /// Note the delivery whose events are published next. Its chunks
    /// stay pinned until a requeue, or else until the Replay and its
    /// last reader are gone.
    pub(in crate::hub) async fn deliver(&self, mut delivery: Delivery) {
        let mut inner = self.shared.inner.lock().await;
        delivery.start = inner.base + inner.events.len();
        inner.delivery = Some(Arc::new(delivery));
    }

    pub(in crate::hub) async fn subscribe(&self) -> mpsc::Receiver<Result<AttachEvent, Status>> {
        let mut inner = self.shared.inner.lock().await;
        let late = inner.base > 0;
        if late {
            let (tx, rx) = mpsc::channel(SUB_CHANNEL_SLACK);
            let _ = tx.try_send(Ok(AttachEvent {
                event: Some(attach_event::Event::Log(TRUNCATED.into())),
            }));
            let next = match &inner.delivery {
                Some(delivery) if delivery.start < inner.base => delivery.start,
                _ => inner.base.max(inner.fresh),
            };
            tokio::spawn(read(self.shared.clone(), tx.clone(), late));
            inner.subs.push(Sub { tx, next, late });
            return rx;
        }
        // Enough capacity for the whole backlog plus live slack (and
        // one error slot), so the snapshot below cannot drop events.
        let (tx, rx) = mpsc::channel(inner.events.len() + SUB_CHANNEL_SLACK);
        for ev in &inner.events {
            let _ = tx.try_send(Ok(ev.clone()));
        }
        if inner.ended.is_some() {
            // Finished without a verdict in the backlog (e.g. the job
            // was dropped as abandoned between the dedupe lookup and
            // this subscribe): an error beats a silently empty stream.
            if inner.events.iter().any(is_verdict) {
                caught_up(&self.shared.id, inner.ended);
            } else {
                let _ = tx.try_send(Err(Status::unavailable(
                    "build is no longer in flight; resubmit",
                )));
            }
        } else {
            let next = inner.events.len();
            tokio::spawn(read(self.shared.clone(), tx.clone(), late));
            inner.subs.push(Sub { tx, next, late });
        }
        rx
    }

    /// Close all subscriber streams, each after the rest of the log.
    pub(in crate::hub) async fn finish(&self) {
        let mut inner = self.shared.inner.lock().await;
        inner.ended.get_or_insert_with(Instant::now);
        self.shared.grew.notify_waiters();
    }

    /// Any attach client still listening? Subscribers whose stream was
    /// dropped count as gone even before their reader leaves.
    pub(in crate::hub) async fn has_subscribers(&self) -> bool {
        let inner = self.shared.inner.lock().await;
        inner.subs.iter().any(|s| !s.tx.is_closed())
    }
}

impl Drop for Replay {
    fn drop(&mut self) {
        self.shared.dropped.store(true, Ordering::Relaxed);
        self.shared.grew.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use tokio::task::JoinHandle;
    use tokio::time::Instant;
    use tonic::Code;

    use super::*;

    type Rx = mpsc::Receiver<Result<AttachEvent, Status>>;

    /// More events than a subscriber's channel takes.
    const N: usize = SUB_CHANNEL_SLACK + 20;
    /// A client's pause just short of a stall.
    const SLOW: Duration = SUB_STALL.saturating_sub(Duration::from_secs(1));
    /// How many of the tests' events the buffer of `capped` holds.
    const KEPT: usize = 4;

    fn log(i: usize) -> attach_event::Event {
        attach_event::Event::Log(i.to_be_bytes().to_vec())
    }

    fn capped() -> Arc<Replay> {
        let replay = Replay::default();
        replay.shared.inner.try_lock().unwrap().cap = Some(KEPT * event_size(&log(0)));
        Arc::new(replay)
    }

    async fn publish(replay: Arc<Replay>, n: usize) {
        for i in 0..n {
            replay.publish(log(i)).await;
        }
    }

    /// What a client reads next: the number of a log event or the code
    /// of a status; None at the stream's end.
    async fn recv(rx: &mut Rx) -> Option<Result<usize, Code>> {
        let ev = match rx.recv().await? {
            Ok(ev) => ev,
            Err(status) => return Some(Err(status.code())),
        };
        let Some(attach_event::Event::Log(d)) = ev.event else {
            panic!("not a log event");
        };
        Some(Ok(usize::from_be_bytes(d.try_into().unwrap())))
    }

    /// Fail `test` once nothing in it can move any more: the paused
    /// clock then runs to this bound, where a wait would never end.
    pub(super) async fn bounded(test: impl Future<Output = ()>) {
        let bound = Duration::from_hours(1);
        assert!(tokio::time::timeout(bound, test).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn publish_waits_for_no_subscriber_below_the_cap() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let _stuck = replay.subscribe().await;
            let start = Instant::now();
            publish(replay, N).await;
            assert_eq!(start.elapsed(), Duration::ZERO);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_does_not_read_delays_no_other() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let _stuck = replay.subscribe().await;
            let mut rx = replay.subscribe().await;
            let start = Instant::now();
            let publisher = tokio::spawn(publish(replay.clone(), N));
            for i in 0..N {
                assert_eq!(recv(&mut rx).await, Some(Ok(i)));
            }
            assert_eq!(start.elapsed(), Duration::ZERO);
            publisher.await.unwrap();
        };
        bounded(test).await;
    }

    /// A client that reads the whole log as fast as it comes.
    fn reads_all(mut rx: Rx) -> JoinHandle<Rx> {
        tokio::spawn(async move {
            for i in 0..N {
                assert_eq!(recv(&mut rx).await, Some(Ok(i)));
            }
            rx
        })
    }

    #[tokio::test(start_paused = true)]
    async fn at_the_cap_publish_keeps_to_the_pace_of_a_slow_subscriber_that_reads() {
        let test = async {
            let replay = capped();
            let mut slow = replay.subscribe().await;
            let fast = reads_all(replay.subscribe().await);
            let start = Instant::now();
            let publisher = tokio::spawn(publish(replay.clone(), N));
            for i in 0..N {
                if i < 3 {
                    tokio::time::sleep(SLOW).await;
                    assert!(!publisher.is_finished());
                }
                assert_eq!(recv(&mut slow).await, Some(Ok(i)));
            }
            publisher.await.unwrap();
            assert_eq!(start.elapsed(), 3 * SLOW);
            let _fast = fast.await.unwrap();
            let inner = replay.shared.inner.lock().await;
            let kept = (inner.events.len(), inner.bytes);
            assert_eq!(kept, (KEPT, KEPT * event_size(&log(0))));
            assert_eq!(inner.subs.len(), 2);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_stalled_at_the_cap_holds_publish_once_and_its_stream_ends() {
        let test = async {
            let replay = capped();
            let mut stuck = replay.subscribe().await;
            let fast = reads_all(replay.subscribe().await);
            let start = Instant::now();
            publish(replay.clone(), N).await;
            assert!((SUB_STALL..2 * SUB_STALL).contains(&start.elapsed()));
            let _fast = fast.await.unwrap();
            assert_eq!(replay.shared.inner.lock().await.subs.len(), 1);
            for i in 0..=SUB_CHANNEL_SLACK {
                assert_eq!(recv(&mut stuck).await, Some(Ok(i)));
            }
            assert_eq!(recv(&mut stuck).await, None);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_subscriber_that_reads_is_kept_while_room_is_made_for_a_large_event() {
        let test = async {
            let replay = capped();
            let mut slow = replay.subscribe().await;
            // As large as three of the other events: room for it takes
            // three of them out of the full buffer, one for each event
            // the slow client reads.
            let large = attach_event::Event::Log(vec![0; 3 * event_size(&log(0)) - 64]);
            assert_eq!(event_size(&large), 3 * event_size(&log(0)));
            let start = Instant::now();
            let publisher = tokio::spawn({
                let replay = replay.clone();
                async move {
                    publish(replay.clone(), SUB_CHANNEL_SLACK + 1 + KEPT).await;
                    replay.publish(large).await;
                }
            });
            for i in 0..3 {
                tokio::time::sleep(SLOW).await;
                assert!(!publisher.is_finished());
                assert_eq!(recv(&mut slow).await, Some(Ok(i)));
            }
            publisher.await.unwrap();
            assert_eq!(start.elapsed(), 3 * SLOW);
            assert_eq!(replay.shared.inner.lock().await.subs.len(), 1);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_leaves_at_the_cap_holds_publish_no_longer() {
        let test = async {
            let replay = capped();
            let rx = replay.subscribe().await;
            let start = Instant::now();
            let publisher = tokio::spawn(publish(replay.clone(), N));
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(!publisher.is_finished());
            assert!(replay.has_subscribers().await);
            drop(rx);
            publisher.await.unwrap();
            assert!(start.elapsed() < SUB_STALL);
            assert!(replay.shared.inner.lock().await.subs.is_empty());
        };
        bounded(test).await;
    }

    /// Two subscribers, one from the start and one that joined after the
    /// first event, each having read the two events of the log.
    async fn two_caught_up(replay: &Replay) -> [Rx; 2] {
        let mut early = replay.subscribe().await;
        replay.publish(log(0)).await;
        let mut late = replay.subscribe().await;
        replay.publish(log(1)).await;
        for rx in [&mut early, &mut late] {
            assert_eq!(recv(rx).await, Some(Ok(0)));
            assert_eq!(recv(rx).await, Some(Ok(1)));
        }
        [early, late]
    }

    #[tokio::test(start_paused = true)]
    async fn finish_closes_the_streams() {
        let test = async {
            let replay = Replay::default();
            let [mut early, mut late] = two_caught_up(&replay).await;
            replay.finish().await;
            assert_eq!(recv(&mut early).await, None);
            assert_eq!(recv(&mut late).await, None);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_replay_closes_the_streams() {
        let test = async {
            let replay = Replay::default();
            let [mut early, mut late] = two_caught_up(&replay).await;
            drop(replay);
            assert_eq!(recv(&mut early).await, None);
            assert_eq!(recv(&mut late).await, None);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_streams_close_after_the_rest_of_the_log() {
        let test = async {
            let [finished, dropped] = [Replay::default(), Replay::default()];
            let mut streams = Vec::from(two_caught_up(&finished).await);
            streams.extend(two_caught_up(&dropped).await);
            // One more event, which no reader has taken when the log ends.
            finished.publish(log(2)).await;
            dropped.publish(log(2)).await;
            finished.finish().await;
            drop(dropped);
            for rx in &mut streams {
                assert_eq!(recv(rx).await, Some(Ok(2)));
                assert_eq!(recv(rx).await, None);
            }
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_stopped_reading_keeps_a_dropped_replay_for_a_minute() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let buffer = Arc::downgrade(&replay.shared);
            let mut stuck = replay.subscribe().await;
            publish(replay, N).await;
            tokio::time::sleep(SLOW).await;
            assert!(buffer.upgrade().is_some());
            tokio::time::sleep(SUB_STALL).await;
            assert!(buffer.upgrade().is_none());
            for i in 0..SUB_CHANNEL_SLACK {
                assert_eq!(recv(&mut stuck).await, Some(Ok(i)));
            }
            assert_eq!(recv(&mut stuck).await, None);
        };
        bounded(test).await;
    }
}
