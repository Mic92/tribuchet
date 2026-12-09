//! Resumable builds: re-adopting still-running builds from their
//! agents after a worker restart.

mod delivery;

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use harmonia_store_path::StoreDir;
use harmonia_store_remote::{DaemonClient, DaemonStore};

use super::build::supervise_agent;
use super::{DaemonConn, WorkerCtx, agents, remove_build_dir, sandbox};
use crate::errors::chain;
use crate::fsutil::io_ctx;

pub(super) use delivery::{
    FinishedBuild, OutChunk, PackedExtra, PackedOutput, ResumableBuild, Usage, ack_delivery,
    execute_to_finished, record_finished, serve_chunks, spawn_resumable_reaper, try_deliver,
};

/// Pick up builds a previous worker instance left behind: still
/// running (their agent outlives the worker) or finished but
/// undelivered. Anything stale is swept.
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
                exit_code,
                usage,
                error,
                outputs,
                extras,
            }) => {
                tracing::info!(id = build_id, "adopted finished build awaiting delivery");
                let fin = FinishedBuild {
                    exit_code,
                    usage: *usage,
                    error,
                    outputs,
                    extras,
                    dir: dir.clone(),
                    finished_at: Instant::now(),
                };
                ResumableBuild::insert(ctx, dedupe_key, build_id, dir, Some(fin));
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
                Ok((build, _)) => (socket, build),
                Err(e) => {
                    tracing::warn!(
                        id = st.build_id,
                        "re-adopting build from its agent: {}",
                        chain(&e)
                    );
                    ctx.agents.release(socket);
                    remove_build_dir(&dir);
                    continue;
                }
            }
        };
        tracing::info!(id = st.build_id, pid = st.pid, "adopted running build");
        // The temp roots taken at negotiation died with the previous
        // generation's daemon connection; without new ones a GC could
        // delete inputs under the still-running build.
        let gc_roots = re_root_inputs(&st.spec).await;
        ResumableBuild::insert(
            ctx,
            st.dedupe_key.clone(),
            st.build_id.clone(),
            dir.clone(),
            None,
        );
        let slot = ctx.try_slot();
        let task_ctx = ctx.clone();
        tokio::task::spawn_blocking(move || {
            let ctx = task_ctx;
            let key = st.dedupe_key.clone();
            let fin = {
                let (socket, build) = agent;
                let fin = supervise_agent(&ctx, &st, dir, &socket, build);
                ctx.agents.release(socket);
                fin
            };
            // Roots live until the outputs are packed.
            drop(gc_roots);
            drop(slot);
            record_finished(&ctx, &key, fin);
        });
    }
}

/// Clean up agent builds without an on-disk record, left by a Start
/// that raced the previous worker's shutdown. They fail every later
/// Start on their agent with Busy. Runs after adoption, so adopted
/// agents are already out of the pool. The query activates every agent,
/// so idle ones are told to exit again.
pub(super) fn sweep_orphaned_agent_builds(ctx: &Arc<WorkerCtx>) {
    for socket in ctx.agents.idle_sockets() {
        let id = match agents::current_build(&socket) {
            Ok(Some(id)) => id,
            Ok(None) => {
                if let Err(e) = agents::shutdown(&socket) {
                    tracing::warn!("agent shutdown {}: {}", socket.display(), chain(&e));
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
        ctx.agents.reserve(&socket);
        let slot = ctx.try_slot();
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
        exit_code: i32,
        #[serde(default)]
        usage: Box<Usage>,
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
    /// Agent-side pid of the builder (Linux: its setup stage).
    pub(super) pid: i32,
    pub(super) spec: sandbox::SandboxSpec,
    /// When its builder started, Unix seconds, by which the arbiter's
    /// oldest build leads; absent from a state persisted before it, 0.
    #[serde(default)]
    pub(super) started_unix: u64,
    pub(super) deadline_unix: u64,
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
    use super::*;
    use crate::proto::{BuildProfile, BuildUsage};

    #[test]
    fn a_finished_state_written_before_usage_existed_still_loads() {
        let old = r#"{"phase":"finished","dedupe_key":"k","build_id":"b","exit_code":0,"error":"","outputs":[]}"#;
        let Ok(BuildState::Finished {
            usage, exit_code, ..
        }) = serde_json::from_str(old)
        else {
            panic!("old finished state did not load");
        };
        assert_eq!((exit_code, *usage), (0, Usage::default()));
    }

    #[test]
    fn a_finished_state_keeps_its_usage() {
        let u = Usage {
            wall_ms: 1500,
            cpu_usec: 2_000_000,
            peak_memory_bytes: 1 << 30,
            oom_killed: true,
            profile: Some(
                BuildProfile {
                    running_usec: vec![200_000],
                    cpu_usec: vec![450_000],
                    runnable_milli: vec![2500],
                    memory_bytes: vec![1 << 30],
                }
                .into(),
            ),
        };
        let st = BuildState::Finished {
            dedupe_key: "k".into(),
            build_id: "b".into(),
            exit_code: 1,
            usage: Box::new(u.clone()),
            error: String::new(),
            outputs: vec![],
            extras: vec![],
        };
        let json = serde_json::to_string(&st).unwrap();
        let Ok(BuildState::Finished { usage, .. }) = serde_json::from_str(&json) else {
            panic!("finished state did not round trip");
        };
        assert_eq!(*usage, u);
        // A usage persisted before profiles has none.
        let old = r#"{"wall_ms":1,"cpu_usec":2,"peak_memory_bytes":3,"oom_killed":false}"#;
        let old: Usage = serde_json::from_str(old).unwrap();
        assert_eq!((old.cpu_usec, old.profile), (2, None));
        // And the usage report carries the profile to the hub.
        let sent = BuildUsage::from(u).profile.unwrap();
        assert_eq!(
            (sent.running_usec, sent.cpu_usec),
            (vec![200_000], vec![450_000])
        );
        assert_eq!(
            (sent.runnable_milli, sent.memory_bytes),
            (vec![2500], vec![1 << 30])
        );
    }

    /// persist() serializes through a borrowing mirror of BuildState.
    #[test]
    fn persisted_running_state_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let st = ResumeState {
            dedupe_key: "k".into(),
            build_id: "b1".into(),
            pid: 42,
            spec: sandbox::SandboxSpec::default(),
            started_unix: 5,
            deadline_unix: 7,
            max_silent_secs: 60,
            agent_socket: PathBuf::from("/run/agent.sock"),
        };
        st.persist(dir.path()).unwrap();
        let json = fs::read_to_string(dir.path().join("state.json")).unwrap();
        let BuildState::Running(back) = serde_json::from_str(&json).unwrap() else {
            panic!("expected Running");
        };
        assert_eq!(back.build_id, "b1");
        assert_eq!(back.agent_socket, st.agent_socket);
        assert_eq!(back.deadline_unix, 7);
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
