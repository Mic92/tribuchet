//! The note a build's session gets while the build waits for a build
//! agent (moved out of worker.rs whole: its 600-line cap).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::mpsc;

use super::resume::ResumableBuild;
use super::{WorkerCtx, hostname, msg};
use crate::proto::{LogChunk, WorkerMessage, worker_message};

/// The numbers of waits for an agent and their takeovers, none given twice.
pub(super) static WAITS: AtomicU64 = AtomicU64::new(1);

impl WorkerCtx {
    /// Mark the build keyed `key` as waiting for a build agent, or not,
    /// numbering the entry anew. A wait that starts is told to the
    /// session the registry holds the build for, under its build id: not
    /// the launching session, which a takeover may have replaced before
    /// the wait; adopt_assignment tells each later one. Both decide under
    /// the registry lock. A start runs in a tokio runtime (tell_wait).
    pub(super) fn wait_for_agent(self: &Arc<Self>, key: &str, waiting: bool) {
        if let Some(e) = self.resumable.lock().unwrap().get_mut(key) {
            e.waiting_for_agent = waiting;
            e.wait = WAITS.fetch_add(1, Ordering::Relaxed);
            if let Some(tx) = e.out_tx.as_ref().filter(|_| waiting) {
                self.tell_wait(key, e.wait, tx);
            }
        }
    }

    /// Tell session `tx` once, off the registry lock, that the build keyed
    /// `key` waits for an agent: a full session holds up neither the build
    /// nor its cancel and is told once it has room, unless the entry's
    /// number moved on from `wait` or another session holds the build. A
    /// closed session never: its end drops the receiver and ends the task.
    pub(super) fn tell_wait(
        self: &Arc<Self>,
        key: &str,
        wait: u64,
        tx: &mpsc::Sender<WorkerMessage>,
    ) {
        let (ctx, key, tx) = (self.clone(), key.to_owned(), tx.clone());
        tokio::spawn(async move {
            let Ok(room) = tx.reserve().await else {
                return;
            };
            let map = ctx.resumable.lock().unwrap();
            let held =
                |e: &&ResumableBuild| (e.out_tx.as_ref()).is_some_and(|t| t.same_channel(&tx));
            if let Some(e) = map.get(&key).filter(|e| e.wait == wait).filter(held) {
                room.send(waiting_note(e));
            }
        });
    }
}

/// The note on a build's wait for a build agent, for the session in the
/// registry entry `e`, naming the worker as the hub knows it.
fn waiting_note(e: &ResumableBuild) -> WorkerMessage {
    let name = if e.worker_name.is_empty() {
        hostname()
    } else {
        e.worker_name.clone()
    };
    let data = if e.adopting {
        format!(
            "tribuchet: the build agent running this build on worker {name} does not answer; waiting for it\n"
        )
    } else {
        format!(
            "tribuchet: no build agent on worker {name} is free or reachable; waiting for one\n"
        )
    };
    msg(worker_message::Msg::Log(LogChunk {
        build_id: e.build_id.clone(),
        data: data.into_bytes(),
    }))
}
