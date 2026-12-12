//! A running build whose agent did not answer at the worker's start,
//! held for it until its deadline.

use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use super::{ResumableBuild, ResumeState};
use crate::errors::chain;
use crate::proto::{BuildResult, worker_message};
use crate::worker::{WorkerCtx, agents, msg, unix_now};

/// Ask the agent of the held build `st` again, waiting until `deadline`
/// (a second at least: a socket takes no bound of zero). A hub cancel
/// wakes the call (handle_cancel): the build fails to the hub at once,
/// and is killed once its agent answers unless its key was assigned
/// again. Err: why it fails (its agent no longer has it, or was silent
/// to the deadline, and is then set aside), None if the hub was told.
pub(super) fn wait_for_agent(
    ctx: &Arc<WorkerCtx>,
    st: &ResumeState,
    deadline: u64,
) -> Result<agents::AgentBuild, Option<String>> {
    let (socket, key) = (&st.agent_socket, &st.dedupe_key);
    let answer = loop {
        let left = Duration::from_secs(deadline.saturating_sub(unix_now()).max(1));
        let mut held = false;
        let asked = |call: &UnixStream| held = hold_call(ctx, key, call);
        let answer = agents::AgentBuild::adopt_within(socket, &st.build_id, left, asked);
        let map = ctx.resumable.lock().unwrap();
        let woken = held && map.get(key).is_some_and(|e| e.adopt_call.is_none());
        drop(map);
        if answer.is_ok() || !woken {
            break answer;
        }
        fail_cancelled(ctx, key);
    };
    fail_cancelled(ctx, key);
    ctx.wait_for_agent(key, false);
    let mut map = ctx.resumable.lock().unwrap();
    let told = map.get_mut(key).is_some_and(|e| {
        (e.adopting, e.adopt_call) = (false, None);
        e.cancelled
    });
    drop(map);
    match answer {
        Ok((build, _)) if told => {
            // The hub dropped it: killed now that its agent answers.
            if let Err(e) = agents::kill(socket, &st.build_id) {
                tracing::warn!(id = st.build_id, "killing the build: {}", chain(&e));
            }
            drop(build);
            if let Err(e) = agents::cleanup(socket, &st.build_id) {
                tracing::warn!(id = st.build_id, "cleaning up the build: {}", chain(&e));
            }
            ctx.agents.release(socket.clone());
            Err(None)
        }
        Ok((build, _)) => Ok(build),
        Err(e) if agents::silent(&e) => {
            ctx.agents.mark_down(socket);
            Err((!told).then(|| "build timed out while its agent did not answer".into()))
        }
        Err(e) => {
            ctx.agents.release(socket.clone());
            let why = format!("the build's agent no longer has it: {}", chain(&e));
            Err((!told).then_some(why))
        }
    }
}

impl ResumableBuild {
    /// Shut a held build's Adopt call down, which wakes its hold.
    pub(in crate::worker) fn wake(&mut self) {
        if let Some(call) = self.adopt_call.take() {
            let _ = call.shutdown(Shutdown::Both);
        }
    }
}

/// Keep the held build `key`'s Adopt `call` for a cancel to shut down,
/// or shut it down now if a cancel came before it. True either way.
fn hold_call(ctx: &WorkerCtx, key: &str, call: &UnixStream) -> bool {
    let mut map = ctx.resumable.lock().unwrap();
    let Some(e) = map.get_mut(key) else {
        return false;
    };
    if e.cancelled && ctx.cancelled.lock().unwrap().contains(key) {
        let _ = call.shutdown(Shutdown::Both);
        return true;
    }
    match call.try_clone() {
        Ok(call) => e.adopt_call = Some(call),
        Err(err) => tracing::warn!(key, "keeping a held build's call for a cancel: {err}"),
    }
    e.adopt_call.is_some()
}

/// If the hub cancelled the held build keyed `key`, fail it to the hub
/// under its build id, once: the hub's supervision of it ends. It stays
/// held, its key offered, so its run is not started again beside it.
fn fail_cancelled(ctx: &WorkerCtx, key: &str) {
    let failed = {
        let map = ctx.resumable.lock().unwrap();
        let Some(e) = map.get(key) else { return };
        if !ctx.cancelled.lock().unwrap().remove(key) {
            return;
        }
        e.out_tx.clone().map(|tx| (tx, e.build_id.clone()))
    };
    tracing::info!(
        key,
        "the hub cancelled a build held for its agent; it is killed once the agent answers"
    );
    if let Some((tx, build_id)) = failed {
        let result = BuildResult {
            build_id,
            exit_code: 1,
            error: "build cancelled".into(),
            ..Default::default()
        };
        // A session gone meanwhile needs no verdict.
        let _ = tx.blocking_send(msg(worker_message::Msg::Result(result)));
    }
}
