//! Buffered per-build event replay for dedupe subscribers.

use std::mem;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, mpsc};
use tonic::Status;

const SUB_STALL: Duration = Duration::from_mins(1);

use super::{EventTx, MAX_REPLAY_BYTES, SUB_CHANNEL_SLACK};
use crate::hub::semantics as sem;
use crate::hub::shadow::{Bind, Client};
use crate::proto::{AttachEvent, attach_event};

/// Buffered event log of one in-flight build; late identical submissions
/// (dedupe) replay the buffer and then follow live. The buffer holds the
/// compressed output chunks too, capped at MAX_REPLAY_BYTES.
#[derive(Default)]
pub(in crate::hub) struct Replay {
    inner: Mutex<ReplayInner>,
    /// The waits (`Wait` bits) the clients were told of since the build
    /// was last dispatched.
    told_waiting: AtomicU8,
    /// A producer's run as its attach relays it (hub/producer.rs).
    pub(in crate::hub) relay: StdMutex<RelayRun>,
}

/// A producer's run as its attach relays it.
#[derive(Default)]
pub(in crate::hub) struct RelayRun {
    /// The handoff tokens of the run current now, from its fresh start
    /// through each resume; none once it was lost.
    pub(in crate::hub) tokens: Vec<Vec<u8>>,
    /// Its attach said the run reached the client (RelayStarted,
    /// acknowledged): no fresh run of it may follow.
    pub(in crate::hub) started: bool,
}

/// What a build can wait for, told to its clients once per dispatch.
#[derive(Clone, Copy)]
pub(in crate::hub) enum Wait {
    /// The hub's own nix-daemon.
    Daemon = 1,
}

#[derive(Default)]
struct ReplayInner {
    events: Vec<AttachEvent>,
    bytes: usize,
    /// Buffer cap hit: the backlog is incomplete, so late dedupe
    /// subscribers must error instead of getting a truncated stream.
    overflowed: bool,
    subs: Vec<Sub>,
    done: bool,
    /// Its answer was decided (`decide`): no client joins.
    closed: bool,
}

/// A client listening, and whether its own Nix can build the key
/// (canLocal): a client's, not the build's, since clients sharing a key
/// may differ. And its number in the shadow's log (Client::id).
struct Sub {
    tx: EventTx,
    can_local: bool,
    client: sem::Client,
    /// Whether it can once a run of the key reached it (Client::relayed).
    relayed: bool,
    /// What tells the core it no longer can.
    bind: Bind,
}

impl Sub {
    /// A run of the key reached it: its own Nix builds the key from now on
    /// only as `relayed` says, and the core is told.
    fn reached(&mut self) {
        if self.can_local && !self.relayed {
            self.can_local = false;
            self.bind.bound();
        }
    }
}

fn event_size(ev: &attach_event::Event) -> usize {
    match ev {
        attach_event::Event::Log(d) => d.len(),
        attach_event::Event::Output(o) => o.zstd_nar_chunk.len(),
        attach_event::Event::OutputRestart(p)
        | attach_event::Event::AddedPath(p)
        | attach_event::Event::Dispatched(p) => p.len(),
        attach_event::Event::Error(e) => e.len(),
        attach_event::Event::RelayReady(r) => r.handoff_token.len(),
        attach_event::Event::RelayStartedAck(t) => t.len(),
        attach_event::Event::ExitCode(_) => 0,
    }
    .saturating_add(64)
}

impl Replay {
    pub(in crate::hub) async fn publish(&self, ev: attach_event::Event) {
        let sz = event_size(&ev);
        if matches!(ev, attach_event::Event::Dispatched(_)) {
            self.told_waiting.store(0, Ordering::Relaxed);
        }
        let ev = AttachEvent { event: Some(ev) };
        let mut inner = self.inner.lock().await;
        for sub in mem::take(&mut inner.subs) {
            if send(&sub.tx, &ev).await {
                inner.subs.push(sub);
            }
        }
        if inner.overflowed {
            return;
        }
        if inner.bytes + sz > MAX_REPLAY_BYTES {
            tracing::warn!("replay buffer cap reached; late dedupe subscribers will be rejected");
            inner.overflowed = true;
            inner.events.clear();
            inner.bytes = 0;
            return;
        }
        inner.bytes += sz;
        inner.events.push(ev);
    }

    #[cfg(test)]
    pub(in crate::hub) async fn subscribe(&self) -> mpsc::Receiver<Result<AttachEvent, Status>> {
        self.subscribe_as(true).await
    }

    /// A client subscribes, whose own Nix can build the key or not, with no
    /// number in the shadow's log.
    #[cfg(test)]
    pub(in crate::hub) async fn subscribe_as(
        &self,
        can_local: bool,
    ) -> mpsc::Receiver<Result<AttachEvent, Status>> {
        let joined = self.join(can_local, Client::untracked).await;
        joined.expect("a build answered before it was listed").0
    }

    /// The client `client` makes joins the build, whose own Nix can build
    /// the key or not, unless its answer was decided (`decide`): then none
    /// is made, and the build is being unlisted.
    pub(in crate::hub) async fn join(
        &self,
        can_local: bool,
        client: impl FnOnce() -> Client,
    ) -> Option<(mpsc::Receiver<Result<AttachEvent, Status>>, Client)> {
        let mut inner = self.inner.lock().await;
        if inner.closed {
            return None;
        }
        let client = client();
        if inner.overflowed {
            let (tx, rx) = mpsc::channel(1);
            let _ = tx.try_send(Err(Status::resource_exhausted(
                "build output exceeded the replay buffer; retry after it finishes",
            )));
            return Some((rx, client));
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
            let mut sub = Sub {
                tx,
                can_local,
                client: client.id,
                relayed: client.relayed,
                bind: client.bind(),
            };
            // Joining a build whose run reached its client.
            if self.relay.lock().unwrap().started {
                sub.reached();
            }
            inner.subs.push(sub);
        }
        Some((rx, client))
    }

    /// Whether a run of the build reached its client, as `reached` decides
    /// under the clients' lock: if so, each client's answer is switched to
    /// what its Nix builds once so reached before the lock goes, so no
    /// decision reads it in between.
    pub(in crate::hub) async fn reached_when(&self, reached: impl FnOnce() -> bool) -> bool {
        let mut inner = self.inner.lock().await;
        let reached = reached();
        if reached {
            inner.subs.iter_mut().for_each(Sub::reached);
        }
        reached
    }

    /// The clients' lock, held: no answer is decided or switched meanwhile.
    #[cfg(test)]
    pub(in crate::hub) fn hold_clients(&self) -> impl Sized + '_ {
        self.inner.try_lock().expect("the clients' lock is free")
    }

    /// Decide the build's answer at this instant: send `events` to each
    /// client still listening whose own Nix can build the key, if `local`,
    /// and drop it (it was declined); the others listen on. No client joins
    /// after it (`join`), unless `keep` and others listen: one that comes
    /// later starts a build of its own. When no other is left, `events` are
    /// published as the build's own, as a decline of every client was. How
    /// many were declined, and how many others still listen.
    pub(in crate::hub) async fn decide(
        &self,
        events: Vec<attach_event::Event>,
        local: bool,
        keep: bool,
        decided: impl FnOnce(&[sem::Client], usize),
    ) -> (usize, usize) {
        let mut inner = self.inner.lock().await;
        let open = |s: &&Sub| !s.tx.is_closed();
        let builds_it = |s: &&Sub| local && s.can_local;
        let waiting = inner.subs.iter().filter(open).filter(|s| !builds_it(s));
        let waiting = waiting.count();
        let declined = inner.subs.iter().filter(open).filter(builds_it);
        let declined: Vec<_> = declined.map(|s| s.client).collect();
        // Who was declined, and how many wait, before any client is told.
        decided(&declined, waiting);
        let declined = declined.len();
        inner.closed = !(keep && waiting > 0);
        if waiting == 0 {
            drop(inner);
            for ev in events {
                self.publish(ev).await;
            }
            return (declined, 0);
        }
        let events: Vec<_> = (events.into_iter())
            .map(|e| AttachEvent { event: Some(e) })
            .collect();
        for sub in mem::take(&mut inner.subs) {
            if !(local && sub.can_local) {
                inner.subs.push(sub);
                continue;
            }
            for ev in &events {
                if !send(&sub.tx, ev).await {
                    break;
                }
            }
        }
        (declined, waiting)
    }

    /// Tell the clients the build waits for `wait`, once until it is
    /// dispatched. True if this call told them.
    pub(in crate::hub) async fn tell_waiting(&self, wait: Wait, note: String) -> bool {
        let bit = wait as u8;
        if self.told_waiting.fetch_or(bit, Ordering::Relaxed) & bit != 0 {
            return false;
        }
        self.publish(attach_event::Event::Log(note.into_bytes()))
            .await;
        true
    }

    /// Close all subscriber streams.
    pub(in crate::hub) async fn finish(&self) {
        let mut inner = self.inner.lock().await;
        inner.done = true;
        inner.subs.clear();
    }

    /// Any attach client still listening? Subscribers whose stream was
    /// dropped count as gone even before publish() prunes them.
    pub(in crate::hub) async fn has_subscribers(&self) -> bool {
        let inner = self.inner.lock().await;
        inner.subs.iter().any(|s| !s.tx.is_closed())
    }
}

/// Send `ev` to one subscriber, waiting at most SUB_STALL: whether it
/// still listens.
async fn send(tx: &EventTx, ev: &AttachEvent) -> bool {
    match tokio::time::timeout(SUB_STALL, tx.send(Ok(ev.clone()))).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) => false,
        Err(_) => {
            tracing::warn!("dropping attach subscriber that stalled");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn slow_subscriber_paces_publish() {
        let replay = Arc::new(Replay::default());
        let mut rx = replay.subscribe().await;
        let n = SUB_CHANNEL_SLACK + 10;
        let publisher = {
            let replay = replay.clone();
            tokio::spawn(async move {
                for _ in 0..n {
                    replay
                        .publish(attach_event::Event::Log(b"x".to_vec()))
                        .await;
                }
            })
        };
        for _ in 0..n {
            tokio::time::sleep(Duration::from_millis(10)).await;
            rx.recv().await.unwrap().unwrap();
        }
        publisher.await.unwrap();
        assert!(replay.has_subscribers().await);
    }

    /// A client that comes after the build's answer was decided does not
    /// join it; one that comes while some wait on past a loss cap does.
    #[tokio::test]
    async fn a_client_joining_after_the_decision_is_turned_away() {
        let kept = Replay::default();
        let _waiting = kept.subscribe_as(false).await;
        let answer = kept.decide(Vec::new(), true, true, |_, _| {}).await;
        assert_eq!(answer, (0, 1));
        assert!(
            kept.join(true, Client::untracked).await.is_some(),
            "turned away while kept"
        );
        let decided = Replay::default();
        let _waiting = decided.subscribe_as(false).await;
        let answer = decided.decide(Vec::new(), true, false, |_, _| {}).await;
        assert_eq!(answer, (0, 1));
        assert!(
            decided
                .join(true, || unreachable!("a client made after the decision"))
                .await
                .is_none(),
            "joined after its answer"
        );
    }

    /// Who was declined is heard before any client is told, whether others
    /// wait on or not.
    #[tokio::test]
    async fn the_decision_is_heard_before_any_client_is_told() {
        for others in [false, true] {
            let replay = Replay::default();
            let mut declined = replay.subscribe_as(true).await;
            let _waiting = if others {
                Some(replay.subscribe_as(false).await)
            } else {
                None
            };
            let told = vec![attach_event::Event::Log(b"declined".to_vec())];
            let heard = |_: &[sem::Client], _| {
                assert!(declined.try_recv().is_err(), "told first, others {others}");
            };
            replay.decide(told, true, false, heard).await;
            assert!(declined.try_recv().is_ok(), "never told, others {others}");
        }
    }
}
