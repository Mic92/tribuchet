//! Buffered per-build event replay for dedupe subscribers.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, Notify, mpsc};
use tonic::Status;

#[path = "replay/delivery.rs"]
mod delivery;
#[cfg(test)]
#[path = "replay/late.rs"]
mod late;
#[path = "replay/reader.rs"]
mod reader;

pub(in crate::hub) use delivery::Delivery;
use reader::read;

const SUB_STALL: Duration = Duration::from_mins(1);

/// Said to a subscriber that joined after the cap pushed events out of
/// the buffer, or that the cap overtook, before what follows its gap.
const TRUNCATED: &str =
    "tribuchet: part of this build's log was dropped for this client; outputs follow in full\n";

use super::{EventTx, MAX_REPLAY_BYTES, SUB_CHANNEL_SLACK};
use crate::proto::{AttachEvent, attach_event};

/// Buffered event log of one in-flight build; late identical submissions
/// (dedupe) replay the buffer and then follow live. The buffer holds the
/// compressed output chunks too, capped at MAX_REPLAY_BYTES. Each
/// subscriber has a reader that copies the buffer to it at its own pace;
/// publish waits for none. A subscriber that joins after the cap pushed
/// events out, or that the cap overtakes, misses log lines; it gets the
/// outputs that went from the chunk cache.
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
}

/// A subscriber whose reader runs.
struct Sub {
    tx: EventTx,
    /// The number of the event its reader takes next.
    next: usize,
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
    done: bool,
    /// The delivery under way, from its first event until a requeue.
    delivery: Option<Arc<Delivery>>,
    /// The number after the last OutputRestart: what a requeue took
    /// back is of no use to a subscriber that joins after it.
    fresh: usize,
    /// The outputs a requeue restarted.
    restarted: Vec<String>,
}

/// What a reader does next.
enum Next {
    Send(AttachEvent),
    /// The subscriber is behind the buffer: this event of the delivery
    /// is read from the chunk cache.
    Cached(Arc<Delivery>, usize),
    /// The subscriber is behind the buffer and no delivery under way
    /// holds its next event: it goes on from where one joining now
    /// starts, after a restart of these outputs it may hold part of.
    Missed(Vec<String>),
    /// Nothing to read yet.
    Wait,
    /// The log ended and the subscriber has all of it, or it left.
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
    /// Push out the oldest events until `sz` more bytes fit; a
    /// subscriber that has not taken them is behind the buffer.
    fn make_room(&mut self, sz: usize) {
        let cap = self.cap.unwrap_or(MAX_REPLAY_BYTES);
        while self.bytes + sz > cap
            && let Some(oldest) = self.events.front()
        {
            if self.base == 0 {
                tracing::warn!("replay buffer cap reached; subscribers behind it miss log lines");
            }
            self.bytes -= oldest.event.as_ref().map_or(0, event_size);
            self.events.pop_front();
            self.base += 1;
        }
    }

    /// The next step of the reader of the subscriber on `tx`.
    fn next(&mut self, tx: &EventTx, dropped: bool) -> Next {
        let start = self.start();
        let Some(sub) = self.subs.iter_mut().find(|s| s.tx.same_channel(tx)) else {
            return Next::End;
        };
        if sub.next < self.base {
            if let Some(delivery) = &self.delivery
                && delivery.start <= sub.next
            {
                let i = sub.next - delivery.start;
                sub.next += 1;
                return Next::Cached(delivery.clone(), i);
            }
            let restarts = if sub.next < self.fresh {
                self.restarted.clone()
            } else {
                Vec::new()
            };
            sub.next = start;
            return Next::Missed(restarts);
        }
        match self.events.get(sub.next - self.base) {
            Some(ev) => {
                sub.next += 1;
                Next::Send(ev.clone())
            }
            None if self.done || dropped => Next::End,
            None => Next::Wait,
        }
    }

    /// Where a subscriber behind the buffer goes on: at the delivery
    /// under way, read from the chunk cache, or else at the later of
    /// `base` and `fresh`.
    fn start(&self) -> usize {
        match &self.delivery {
            Some(delivery) if delivery.start < self.base => delivery.start,
            _ => self.base.max(self.fresh),
        }
    }
}

impl Replay {
    pub(in crate::hub) fn new(id: String) -> Self {
        let shared = Shared {
            id,
            ..Shared::default()
        };
        Self {
            shared: shared.into(),
        }
    }

    /// Append `ev` to the log and wake the readers; waits for no
    /// subscriber. At the cap the oldest events go: a subscriber that has
    /// not taken them is kept, behind the buffer.
    pub(in crate::hub) async fn publish(&self, ev: attach_event::Event) {
        let sz = event_size(&ev);
        let ev = AttachEvent { event: Some(ev) };
        let mut inner = self.shared.inner.lock().await;
        inner.make_room(sz);
        if let Some(attach_event::Event::OutputRestart(path)) = &ev.event {
            if !inner.restarted.contains(path) {
                inner.restarted.push(path.clone());
            }
            inner.delivery = None;
            inner.fresh = inner.base + inner.events.len() + 1;
        }
        inner.bytes += sz;
        inner.events.push_back(ev);
        drop(inner);
        self.shared.grew.notify_waiters();
    }

    /// Note the delivery whose events are published next. Its chunks
    /// stay pinned until a requeue, CATCH_UP_PIN after the build ends,
    /// or the Replay and its last reader are gone, whichever is first.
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
            let next = inner.start();
            tokio::spawn(read(self.shared.clone(), tx.clone(), late));
            inner.subs.push(Sub { tx, next });
            return rx;
        }
        // Enough capacity for the whole backlog plus live slack (and
        // one error slot), so the snapshot below cannot drop events.
        let (tx, rx) = mpsc::channel(inner.events.len() + SUB_CHANNEL_SLACK);
        for ev in &inner.events {
            let _ = tx.try_send(Ok(ev.clone()));
        }
        if inner.done {
            // Finished without a verdict in the backlog (e.g. the job
            // was dropped as abandoned between the dedupe lookup and
            // this subscribe): an error beats a silently empty stream.
            let concluded = inner.events.iter().any(|e| {
                matches!(
                    e.event,
                    Some(attach_event::Event::ExitCode(_) | attach_event::Event::Error(_))
                )
            });
            if !concluded {
                let _ = tx.try_send(Err(Status::unavailable(
                    "build is no longer in flight; resubmit",
                )));
            }
        } else {
            let next = inner.events.len();
            tokio::spawn(read(self.shared.clone(), tx.clone(), late));
            inner.subs.push(Sub { tx, next });
        }
        rx
    }

    /// Close all subscriber streams, each after the rest of the log.
    pub(in crate::hub) async fn finish(&self) {
        let mut inner = self.shared.inner.lock().await;
        inner.done = true;
        if let Some(kept) = &inner.delivery {
            tokio::spawn(delivery::unpin_after(Arc::downgrade(kept)));
        }
        drop(inner);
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

    #[tokio::test(start_paused = true)]
    async fn at_the_cap_publish_waits_for_no_subscriber_that_stopped_reading() {
        let test = async {
            let replay = capped();
            let _stuck = replay.subscribe().await;
            let start = Instant::now();
            publish(replay.clone(), N).await;
            assert_eq!(start.elapsed(), Duration::ZERO, "publish waited");
            let inner = replay.shared.inner.lock().await;
            let kept = (inner.events.len(), inner.bytes);
            assert_eq!(kept, (KEPT, KEPT * event_size(&log(0))));
            assert_eq!(inner.subs.len(), 1);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_the_cap_overtakes_is_kept_behind_and_told_once_per_gap() {
        let test = async {
            let replay = capped();
            let mut stuck = replay.subscribe().await;
            publish(replay.clone(), N).await;
            replay.finish().await;
            let note = Some(attach_event::Event::Log(TRUNCATED.into()));
            let (mut read, mut told, mut gap) = (Vec::new(), 0, false);
            while let Some(ev) = stuck.recv().await {
                match ev.unwrap().event {
                    ev if ev == note => {
                        assert!(!gap, "told twice of one gap");
                        (told, gap) = (told + 1, true);
                    }
                    Some(attach_event::Event::Log(d)) => {
                        read.push(usize::from_be_bytes(d.try_into().unwrap()));
                        gap = false;
                    }
                    ev => panic!("{ev:?}"),
                }
            }
            assert!(told > 0, "not kept behind");
            assert!(read.is_sorted_by(|a, b| a < b), "{read:?}");
            let kept: Vec<usize> = (N - KEPT..N).collect();
            assert!(read.ends_with(&kept), "{read:?}");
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
