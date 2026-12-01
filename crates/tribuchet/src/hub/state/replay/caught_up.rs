//! The build a replay's log lines name, and when a client behind its
//! log caught up.

use tokio::time::Instant;

use super::{Replay, Shared};
use crate::proto::{AttachEvent, attach_event};

impl Replay {
    /// The log of build `id`.
    pub(in crate::hub) fn new(id: String) -> Self {
        let shared = Shared {
            id,
            ..Shared::default()
        };
        Self {
            shared: shared.into(),
        }
    }
}

/// Whether `ev` is the build's verdict.
pub(super) fn is_verdict(ev: &AttachEvent) -> bool {
    matches!(
        ev.event,
        Some(attach_event::Event::ExitCode(_) | attach_event::Event::Error(_))
    )
}

/// A client behind the log (it joined past the cap, or after the build
/// ended) was sent the verdict: logged if the build had ended by then.
pub(super) fn caught_up(id: &str, ended: Option<Instant>) {
    if let Some(ended) = ended {
        tracing::info!(
            id,
            after_end_ms = u64::try_from(ended.elapsed().as_millis()).unwrap_or(u64::MAX),
            "attach subscriber caught up"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::panic::catch_unwind;
    use std::time::Duration;

    use tokio::sync::mpsc;
    use tonic::Status;

    use super::super::tests::bounded;
    use super::super::{SUB_CHANNEL_SLACK, event_size};
    use super::*;
    use crate::hub::testlog;

    fn log(i: usize) -> attach_event::Event {
        attach_event::Event::Log(i.to_be_bytes().to_vec())
    }

    /// Read `rx` to its end.
    async fn drain(mut rx: mpsc::Receiver<Result<AttachEvent, Status>>) {
        while rx.recv().await.is_some() {}
    }

    /// Both warnings name the build: the cap reached, and a client that
    /// stalled at it dropped.
    #[tokio::test(start_paused = true)]
    async fn the_replays_warnings_name_the_build() {
        testlog::capture();
        let test = async {
            let replay = Replay::new("b1".into());
            replay.shared.inner.try_lock().unwrap().cap = Some(4 * event_size(&log(0)));
            let _stuck = replay.subscribe().await;
            for i in 0..SUB_CHANNEL_SLACK + 20 {
                replay.publish(log(i)).await;
            }
        };
        bounded(test).await;
        for needle in ["replay buffer cap reached", "subscriber that stalled"] {
            let line = testlog::line(needle);
            assert!(line.contains(r#"id="b1""#), "{line}");
        }
    }

    /// A client that attaches 5 minutes after its build ended is sent the
    /// log at once, and is caught up 5 minutes after the end.
    #[tokio::test(start_paused = true)]
    async fn a_client_joining_after_the_end_is_caught_up_from_the_end() {
        testlog::capture();
        let test = async {
            let replay = Replay::new("b1".into());
            replay.publish(attach_event::Event::ExitCode(0)).await;
            replay.finish().await;
            tokio::time::sleep(Duration::from_mins(5)).await;
            drain(replay.subscribe().await).await;
        };
        bounded(test).await;
        let line = testlog::line("attach subscriber caught up");
        assert!(line.contains(r#"id="b1""#), "{line}");
        assert!(line.contains("after_end_ms=300000"), "{line}");
    }

    /// A client that joins past the cap, 5 minutes after the end, is read
    /// the log by its reader and caught up as it gets the verdict.
    #[tokio::test(start_paused = true)]
    async fn a_late_client_is_caught_up_from_the_end() {
        testlog::capture();
        let test = async {
            let replay = Replay::new("b1".into());
            replay.shared.inner.try_lock().unwrap().cap = Some(4 * event_size(&log(0)));
            for i in 0..8 {
                replay.publish(log(i)).await;
            }
            replay.publish(attach_event::Event::ExitCode(0)).await;
            replay.finish().await;
            tokio::time::sleep(Duration::from_mins(5)).await;
            drain(replay.subscribe().await).await;
        };
        bounded(test).await;
        let line = testlog::line("attach subscriber caught up");
        assert!(line.contains(r#"id="b1""#), "{line}");
        assert!(line.contains("after_end_ms=300000"), "{line}");
    }

    /// A client that was there all along and missed nothing is not
    /// behind: it gets the verdict after the end (it read slowly) and no
    /// line says it caught up.
    #[tokio::test(start_paused = true)]
    async fn a_client_that_missed_nothing_is_not_caught_up() {
        testlog::capture();
        let test = async {
            let replay = Replay::new("b1".into());
            let rx = replay.subscribe().await;
            // One more than its channel holds: its reader waits on the client.
            for i in 0..=SUB_CHANNEL_SLACK {
                replay.publish(log(i)).await;
            }
            replay.publish(attach_event::Event::ExitCode(0)).await;
            replay.finish().await;
            tokio::time::sleep(Duration::from_mins(5)).await;
            drain(rx).await;
        };
        bounded(test).await;
        let line = catch_unwind(|| testlog::line("attach subscriber caught up"));
        assert!(line.is_err(), "{line:?}");
    }
}
