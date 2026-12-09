//! Resumable builds: re-adopting still-running builds from their
//! agents after a worker restart.

#[cfg(test)]
mod adopted_slot_tests;
mod delivery;
#[cfg(test)]
mod frozen_tests;
#[cfg(test)]
pub(super) mod held_tests;
#[cfg(test)]
mod run_report_tests;
#[cfg(test)]
mod silent_adopt_tests;

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use harmonia_store_path::StoreDir;
use harmonia_store_remote::{DaemonClient, DaemonStore};

use super::build::supervise_agent;
use super::{DaemonConn, WorkerCtx, agent_sockets_in, agents, remove_build_dir, sandbox, unix_now};
use crate::errors::chain;
use crate::fsutil::io_ctx;
use crate::proto::RunId;
use delivery::{drop_held, fail_cancelled};

pub(super) use delivery::{
    FinishedBuild, OutChunk, PackedExtra, PackedOutput, ResumableBuild, Usage, ack_delivery,
    execute_to_finished, record_finished, serve_chunks, spawn_resumable_reaper, try_deliver,
};

/// Pick up builds a previous worker instance left behind: still
/// running (their agent outlives the worker) or finished but
/// undelivered. Anything stale is swept. A running build with a
/// deadline whose agent takes the call and does not answer it within
/// AGENT_ANSWER is held: it keeps its key, its agent and its slot, and
/// is adopted if the agent answers before the deadline
/// (`wait_for_agent`). Without a deadline it is dropped.
pub(super) async fn adopt_builds(ctx: &Arc<WorkerCtx>) {
    let Ok(entries) = fs::read_dir(ctx.state_dir.join("builds")) else {
        return;
    };
    for entry in entries.flatten() {
        let dir = entry.path();
        let Ok(s) = fs::read_to_string(dir.join("state.json")) else {
            continue; // already swept by sweep_state_dir
        };
        let st = match serde_json::from_str::<BuildState>(&s) {
            Ok(BuildState::Running(st)) => st,
            Ok(BuildState::Finished {
                dedupe_key,
                build_id,
                run,
                exit_code,
                usage,
                error,
                outputs,
                extras,
            }) => {
                tracing::info!(id = build_id, "adopted finished build awaiting delivery");
                let fin = FinishedBuild {
                    exit_code,
                    usage,
                    error,
                    outputs,
                    extras,
                    dir: dir.clone(),
                    finished_at: Instant::now(),
                };
                ResumableBuild::insert_run(ctx, dedupe_key, (build_id, run), dir, Some(fin));
                continue;
            }
            Err(_) => {
                remove_build_dir(&dir);
                continue;
            }
        };
        // Something must tie the persisted state to live processes,
        // otherwise a recycled pid could be supervised as a build.
        // That tie is the agent that still knows the build.
        let agent = {
            let socket = st.agent_socket.clone();
            ctx.agents.reserve(&socket);
            match agents::AgentBuild::adopt(&socket, &st.build_id) {
                Ok((build, _)) => (socket, Ok(build)),
                Err(e) => {
                    tracing::warn!(
                        id = st.build_id,
                        "re-adopting build from its agent: {}",
                        chain(&e)
                    );
                    let Some(deadline) = st.deadline_unix.filter(|_| agents::silent(&e)) else {
                        ctx.agents.release(socket);
                        // Its agent answered without it: lost. One that
                        // does not answer may have it still.
                        if !agents::unreachable(&e) {
                            ctx.lost.lock().unwrap().extend(st.run);
                        }
                        remove_build_dir(&dir);
                        continue;
                    };
                    (socket, Err(deadline))
                }
            }
        };
        // The temp roots taken at negotiation died with the previous
        // generation's daemon connection; without new ones a GC could
        // delete inputs under the still-running build.
        let gc_roots = re_root_inputs(&st.spec).await;
        ResumableBuild::insert_run(
            ctx,
            st.dedupe_key.clone(),
            (st.build_id.clone(), st.run),
            dir.clone(),
            None,
        );
        let slot = ctx.adopted_slot();
        let task_ctx = ctx.clone();
        tokio::task::spawn_blocking(move || {
            let ctx = task_ctx;
            let key = st.dedupe_key.clone();
            let fin = {
                let (socket, build) = agent;
                let build = build.or_else(|deadline| wait_for_agent(&ctx, &st, deadline));
                build.map(|build| {
                    tracing::info!(id = st.build_id, pid = st.pid, "adopted running build");
                    let fin = supervise_agent(&ctx, &st, dir.clone(), &socket, build);
                    ctx.agents.release(socket);
                    fin
                })
            };
            // Roots live until the outputs are packed.
            drop(gc_roots);
            drop(slot);
            match fin {
                Ok(fin) => record_finished(&ctx, &key, fin),
                Err(e) => ended_without(&ctx, &st, dir, e),
            }
        });
    }
}

/// The wait for the agent of the held build `st` ended without its run:
/// with `error`, the agent having `answered` that it no longer has it, or
/// silent up to the deadline.
fn ended_without(ctx: &Arc<WorkerCtx>, st: &ResumeState, dir: PathBuf, why: (String, bool)) {
    let ((error, answered), key) = (why, &st.dedupe_key);
    // A run the hub cancelled gets that verdict, once.
    let told = fail_cancelled(ctx, key);
    if answered || told {
        // Its agent answered without it at last: lost, unless the hub had
        // it dropped (a known cause). No result.
        if !told {
            ctx.lost.lock().unwrap().extend(st.run);
        }
        drop_held(ctx, key, &dir);
    } else if !drop_unassigned(ctx, key, &dir) {
        record_finished(ctx, key, failed(dir, error));
    }
}

/// Ask the agent of the held build `st` once more and wait for its
/// answer until `deadline` (a second at least: a socket takes no bound
/// of zero). Err is what the build fails with, and whether the agent
/// answered: it no longer has it, or it was silent up to the deadline.
/// A silent agent is set aside, so the rescan that reaches it cleans the
/// build up.
fn wait_for_agent(
    ctx: &WorkerCtx,
    st: &ResumeState,
    deadline: u64,
) -> Result<agents::AgentBuild, (String, bool)> {
    let left = Duration::from_secs(deadline.saturating_sub(unix_now()).max(1));
    match agents::AgentBuild::adopt_within(&st.agent_socket, &st.build_id, left) {
        Ok((build, _)) => Ok(build),
        Err(e) if agents::silent(&e) => {
            ctx.agents.mark_down(&st.agent_socket);
            let why = "build timed out while its agent did not answer";
            Err((why.into(), false))
        }
        Err(e) => {
            ctx.agents.release(st.agent_socket.clone());
            let why = format!("the build's agent no longer has it: {}", chain(&e));
            Err((why, !agents::unreachable(&e)))
        }
    }
}

/// A held build no session has assigned leaves as a build its agent no
/// longer has does at the start: entry and dir go. Recorded, its
/// failure would be handed to the next job of its key.
fn drop_unassigned(ctx: &WorkerCtx, key: &str, dir: &Path) -> bool {
    let mut map = ctx.resumable.lock().unwrap();
    if map.get(key).is_none_or(|e| e.out_tx.is_some()) {
        return false;
    }
    map.remove(key);
    ctx.cancelled.lock().unwrap().remove(key);
    remove_build_dir(dir);
    true
}

/// The result of a held build that ends without one from its agent.
fn failed(dir: PathBuf, error: String) -> FinishedBuild {
    FinishedBuild {
        exit_code: 1,
        usage: Usage::default(),
        error,
        outputs: vec![],
        extras: vec![],
        dir,
        finished_at: Instant::now(),
    }
}

/// Clean up agent builds without an on-disk record, left by a Start
/// that raced the previous worker's shutdown. They fail every later
/// Start on their agent with Busy. Runs after adoption, so adopted
/// agents are already out of the pool. The query activates every agent,
/// so idle ones are told to exit again. `sockets` are idle or down;
/// those that answer join the free list, the others are marked down.
pub(super) fn sweep_orphaned_agent_builds(ctx: &Arc<WorkerCtx>, sockets: Vec<PathBuf>) {
    for socket in sockets {
        let id = match agents::current_build(&socket) {
            Ok(Some(id)) => id,
            Ok(None) => {
                if let Err(e) = agents::shutdown(&socket) {
                    tracing::warn!("agent shutdown {}: {}", socket.display(), chain(&e));
                }
                ctx.agents.release(socket);
                continue;
            }
            Err(e) if agents::unreachable(&e) => {
                if ctx.agents.mark_down(&socket) {
                    tracing::warn!("{}; not leasing builds to it", chain(&e));
                }
                continue;
            }
            Err(e) => {
                tracing::warn!("querying agent {}: {}", socket.display(), chain(&e));
                continue;
            }
        };
        tracing::warn!(id, "cleaning up an orphaned agent build");
        // Cleanup is slow. Run it in the background, with the agent
        // reserved, so the hub connection is not delayed.
        let slot = ctx.reserve(&socket);
        let ctx = ctx.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let _ = agents::kill(&socket, &id);
            if let Err(e) = agents::cleanup(&socket, &id) {
                tracing::warn!(id, "orphaned build cleanup failed: {}", chain(&e));
            } else if let Err(e) = agents::shutdown(&socket) {
                tracing::warn!(id, "agent shutdown failed: {}", chain(&e));
            }
            ctx.agents.release(socket);
        });
    }
}

/// Every 10 s, probe the agents marked down and the sockets new in
/// agent-sockets-dir. Those that answer join the pool, so neither a
/// restarted nor an added socket unit is missed.
pub(super) fn spawn_agent_rescan(ctx: Arc<WorkerCtx>, dir: Option<PathBuf>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let (ctx, dir) = (ctx.clone(), dir.clone());
            let res = tokio::task::spawn_blocking(move || rescan_agents(&ctx, dir.as_deref()));
            if let Err(e) = res.await {
                tracing::warn!("rescanning build agents: {e}");
            }
        }
    });
}

fn rescan_agents(ctx: &Arc<WorkerCtx>, dir: Option<&Path>) {
    if let Some(dir) = dir {
        match agent_sockets_in(dir) {
            Ok(found) => ctx.agents.discover(found),
            Err(e) => tracing::warn!("agent-sockets-dir {}: {e}", dir.display()),
        }
    }
    let before = ctx.agents.usable();
    sweep_orphaned_agent_builds(ctx, ctx.agents.down_sockets());
    let usable = ctx.agents.usable();
    if usable > before {
        tracing::info!(usable, "build agents joined");
        // The session hands out the new slots and re-declares capacity.
        ctx.slot_freed.notify_one();
    }
}

/// Take fresh temp roots for an adopted build's inputs on a new daemon
/// connection (returned; the roots die with it). Best effort: adoption
/// must not fail because the daemon is briefly unavailable.
async fn re_root_inputs(spec: &sandbox::SandboxSpec) -> Option<DaemonConn> {
    let store_dir = StoreDir::default();
    let mut daemon = match DaemonClient::builder().connect_daemon().await {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(
                "connecting to nix-daemon for adopted-build GC roots: {}",
                chain(&e)
            );
            return None;
        }
    };
    let outputs = if cfg!(target_os = "macos") {
        &spec.outputs[..]
    } else {
        &[]
    };
    for path in spec.store_inputs.iter().chain(outputs) {
        let sp = match store_dir.parse(path) {
            Ok(sp) => sp,
            Err(e) => {
                tracing::warn!(path, "skipping GC root for unparsable input: {e}");
                continue;
            }
        };
        if let Err(e) = daemon.add_temp_root(&sp).await {
            tracing::warn!(path, "re-adding GC root: {}", chain(&e));
        }
    }
    Some(daemon)
}

/// On-disk `state.json`: one file, so the running-to-finished
/// transition is a single atomic replacement.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub(super) enum BuildState {
    Running(Box<ResumeState>),
    Finished {
        dedupe_key: String,
        build_id: String,
        /// Absent from a state persisted before it.
        #[serde(default)]
        run: Option<RunId>,
        exit_code: i32,
        #[serde(default)]
        usage: Usage,
        error: String,
        outputs: Vec<PackedOutput>,
        #[serde(default)]
        extras: Vec<PackedExtra>,
    },
}

/// State for re-adopting a running build after a worker restart; the
/// build's identity across restarts is the agent that owns it.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct ResumeState {
    pub(super) dedupe_key: String,
    /// Original assignment id: names the cgroup and the log file.
    pub(super) build_id: String,
    /// The run; absent from a state persisted before it.
    #[serde(default)]
    pub(super) run: Option<RunId>,
    /// Agent-side pid of the builder (Linux: its setup stage).
    pub(super) pid: i32,
    pub(super) spec: sandbox::SandboxSpec,
    /// When its builder started, Unix seconds, by which the arbiter's
    /// oldest build leads; absent from a state persisted before it, 0.
    #[serde(default)]
    pub(super) started_unix: u64,
    /// When the build runs out its time; none where neither the worker
    /// nor its client set a limit.
    pub(super) deadline_unix: Option<u64>,
    /// The client's max-silent-time (BuildAssignment's); absent from a
    /// state persisted before it, 0.
    #[serde(default)]
    pub(super) max_silent_secs: u64,
    /// Socket of the agent that owns the build, for re-adoption.
    pub(super) agent_socket: PathBuf,
}

impl ResumeState {
    /// Persist as `state.json`; a restarted worker adopts from it.
    pub(in crate::worker) fn persist(&self, dir: &Path) -> io::Result<()> {
        #[derive(serde::Serialize)]
        #[serde(tag = "phase", rename_all = "snake_case")]
        enum Ref<'a> {
            Running(&'a ResumeState),
        }
        fs::write(
            dir.join("state.json"),
            serde_json::to_vec(&Ref::Running(self))?,
        )
        .map_err(io_ctx("writing", &dir.join("state.json")))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use sandbox_proto::agent::{ExitNotice, StatusReply, call, reply};
    use sandbox_proto::framing;

    use super::*;
    use crate::errors::Result;
    use crate::proto::BuildUsage;
    use crate::sockpath;
    use crate::worker::agents::tests::spawn_agent;

    /// A result persisted before frozen time was kept loads with none,
    /// and the agent's count reaches the worker's message to the hub.
    #[test]
    fn frozen_time_is_carried_and_none_in_an_older_result() {
        let old = r#"{"wall_ms":9,"cpu_usec":0,"peak_memory_bytes":0,"oom_killed":false}"#;
        let loaded: Usage = serde_json::from_str(old).expect("an older usage did not load");
        assert_eq!((loaded.wall_ms, loaded.frozen_ms), (9, 0));
        let notice = ExitNotice {
            frozen_ms: 500,
            ..Default::default()
        };
        let kept = Usage::from(notice);
        assert_eq!(kept.frozen_ms, 500, "lost from the agent's notice");
        let sent = BuildUsage::from(kept);
        assert_eq!(sent.frozen_ms, 500, "lost from the worker's message");
    }

    /// The startup sweep sets a stopped socket unit's file aside, so
    /// it counts neither for the hub nor for slots, and a rescan
    /// returns it once its agent answers again.
    #[test]
    fn unreachable_agents_do_not_count_until_they_answer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (live, stale) = (dir.path().join("1.sock"), dir.path().join("2.sock"));
        spawn_agent(&live, dir.path().join("a1"))?;
        drop(sockpath::bind(&stale)?);
        let ctx = WorkerCtx::for_test(dir.path(), 4, vec![live, stale.clone()])?;
        sweep_orphaned_agent_builds(&ctx, ctx.agents.idle_sockets());
        assert_eq!(ctx.jobs(), 1);
        let _slot = ctx.try_slot().unwrap();
        assert!(ctx.try_slot().is_none());

        fs::remove_file(&stale)?;
        spawn_agent(&stale, dir.path().join("a2"))?;
        rescan_agents(&ctx, None);
        assert_eq!((ctx.jobs(), ctx.free_slots()), (2, 1));
        Ok(())
    }

    /// A down agent that accepts a connection and never answers holds up
    /// no rescan: each call to it gives up after AGENT_ANSWER, so the
    /// rescan still returns another agent that answers again, and the
    /// next one runs.
    #[test]
    fn a_silent_agent_does_not_stop_the_rescan() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (silent, back) = (dir.path().join("1.sock"), dir.path().join("2.sock"));
        let _silent = sockpath::bind(&silent)?;
        let ctx = WorkerCtx::for_test(dir.path(), 4, vec![silent.clone(), back.clone()])?;
        ctx.agents.mark_down(&silent);
        ctx.agents.mark_down(&back);
        spawn_agent(&back, dir.path().join("a2"))?;
        let (done, finished) = mpsc::channel();
        let task_ctx = ctx.clone();
        thread::spawn(move || {
            rescan_agents(&task_ctx, None);
            done.send(()).unwrap();
        });
        assert!(
            finished.recv_timeout(Duration::from_secs(30)).is_ok(),
            "the rescan still waits on the silent agent after 30 s"
        );
        assert_eq!(ctx.agents.down_sockets(), vec![silent]);
        assert_eq!(ctx.jobs(), 1);
        Ok(())
    }

    /// An agent that answers Status, then never answers Shutdown, holds
    /// up no rescan either: Shutdown gives up after AGENT_ANSWER too, and
    /// the agent still joins the pool.
    #[test]
    fn an_agent_silent_on_shutdown_does_not_stop_the_rescan() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let socket = dir.path().join("1.sock");
        let listener = sockpath::bind(&socket)?;
        thread::spawn(move || {
            let mut unanswered = Vec::new();
            for conn in listener.incoming().flatten() {
                if let Ok((call::Call::Status(_), _)) = framing::recv_call(&conn) {
                    let status = reply::Reply::Status(StatusReply { current: None });
                    let _ = framing::send_reply(&conn, status, &[]);
                }
                unanswered.push(conn);
            }
        });
        let ctx = WorkerCtx::for_test(dir.path(), 4, vec![socket.clone()])?;
        ctx.agents.mark_down(&socket);
        let (done, finished) = mpsc::channel();
        let task_ctx = ctx.clone();
        thread::spawn(move || {
            rescan_agents(&task_ctx, None);
            let _ = done.send(());
        });
        assert!(
            finished.recv_timeout(Duration::from_secs(30)).is_ok(),
            "the rescan still waits on Shutdown after 30 s"
        );
        assert_eq!(ctx.jobs(), 1);
        Ok(())
    }

    /// A socket added to agent-sockets-dir after startup joins the
    /// pool, up to max-jobs.
    #[test]
    fn rescan_adds_new_agent_sockets() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let agents = dir.path().join("agents");
        fs::create_dir(&agents)?;
        spawn_agent(&agents.join("1.sock"), dir.path().join("a1"))?;
        let ctx = WorkerCtx::for_test(dir.path(), 2, agent_sockets_in(&agents)?)?;
        assert_eq!(ctx.jobs(), 1);
        for i in 2..=3 {
            spawn_agent(
                &agents.join(format!("{i}.sock")),
                dir.path().join(format!("a{i}")),
            )?;
        }
        rescan_agents(&ctx, Some(&agents));
        assert_eq!(ctx.agents.usable(), 3);
        assert_eq!(ctx.jobs(), 2);
        Ok(())
    }

    #[test]
    fn a_finished_state_written_before_usage_existed_still_loads() {
        let old = r#"{"phase":"finished","dedupe_key":"k","build_id":"b","exit_code":0,"error":"","outputs":[]}"#;
        let Ok(BuildState::Finished {
            usage,
            exit_code,
            run,
            ..
        }) = serde_json::from_str(old)
        else {
            panic!("old finished state did not load");
        };
        assert_eq!((exit_code, usage, run), (0, Usage::default(), None));
    }

    #[test]
    fn a_finished_state_keeps_its_usage() {
        let u = Usage {
            wall_ms: 1500,
            cpu_usec: 2_000_000,
            peak_memory_bytes: 1 << 30,
            oom_killed: true,
            frozen_ms: 500,
        };
        let st = BuildState::Finished {
            dedupe_key: "k".into(),
            build_id: "b".into(),
            run: Some(RunId { epoch: 1, seq: 2 }),
            exit_code: 1,
            usage: u,
            error: String::new(),
            outputs: vec![],
            extras: vec![],
        };
        let json = serde_json::to_string(&st).unwrap();
        let Ok(BuildState::Finished { usage, run, .. }) = serde_json::from_str(&json) else {
            panic!("finished state did not round trip");
        };
        assert_eq!((usage, run), (u, Some(RunId { epoch: 1, seq: 2 })));
    }

    /// persist() serializes through a borrowing mirror of BuildState.
    #[test]
    fn persisted_running_state_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let st = ResumeState {
            dedupe_key: "k".into(),
            build_id: "b1".into(),
            run: Some(RunId { epoch: 3, seq: 4 }),
            pid: 42,
            spec: sandbox::SandboxSpec::default(),
            started_unix: 5,
            deadline_unix: Some(7),
            max_silent_secs: 60,
            agent_socket: PathBuf::from("/run/agent.sock"),
        };
        st.persist(dir.path()).unwrap();
        let json = fs::read_to_string(dir.path().join("state.json")).unwrap();
        let BuildState::Running(back) = serde_json::from_str(&json).unwrap() else {
            panic!("expected Running");
        };
        assert_eq!((back.build_id.as_str(), back.run), ("b1", st.run));
        assert_eq!(back.agent_socket, st.agent_socket);
        assert_eq!(back.deadline_unix, Some(7));
        assert!(json.contains(r#""deadline_unix":7,"#), "{json}");
        assert_eq!(back.max_silent_secs, 60);
        assert_eq!(back.started_unix, 5);
        // A state persisted before the field existed is one without it.
        let old = json.replace(r#""max_silent_secs":60,"#, "");
        assert_ne!(old, json);
        let older = old.replace(r#""started_unix":5,"#, "");
        assert_ne!(older, old);
        let BuildState::Running(back) = serde_json::from_str(&older).unwrap() else {
            panic!("expected Running");
        };
        assert_eq!(back.max_silent_secs, 0);
        assert_eq!(back.started_unix, 0);
    }
}
