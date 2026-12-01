//! `tribuchet worker`: dials the hub over mTLS, imports input paths
//! into the local /nix/store via the Nix daemon, executes builds in a
//! local sandbox and returns the outputs as chunks.
//!
//! Inputs the local store already has are reused. Missing ones are
//! assembled from chunks and imported with AddToStoreNar, so they are
//! registered in the Nix database and protected from GC by per-build
//! temp roots. The worker user must be trusted by the local nix-daemon
//! (inputs are imported without signature checks).
//!
//! Runs up to `--max-jobs` builds concurrently over one hub session.

pub mod agent;
#[cfg(target_os = "linux")]
pub(crate) mod agent_spawn;
mod agents;
pub mod binfmt;
mod build;
mod caps;
#[cfg(target_os = "linux")]
mod listening;
mod logtail;
mod pins;
mod resume;
pub mod sandbox;
mod session;
#[cfg(target_os = "linux")]
pub(crate) mod userns;
#[cfg(target_os = "linux")]
pub use userns::{USERNS_HOLD_ARG, hold_stage as userns_hold_stage};

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use harmonia_store_remote::DaemonClient;
use tokio::sync::{Notify, mpsc};

use caps::host_system;
use logtail::spawn_log_tail;
use resume::{
    ResumableBuild, adopt_builds, spawn_agent_rescan, spawn_resumable_reaper,
    sweep_orphaned_agent_builds,
};

use crate::chunkstore::ChunkStore;
use crate::config::WorkerConfig;
use crate::errors::{Result, err_ctx, err_msg};
use crate::fsutil::io_ctx;
use crate::netpolicy::NetPolicy;
use crate::proto::{BuildAssignment, LogChunk, WorkerMessage, worker_message};
use crate::{fsutil, rt, sd};

/// Connection to the local nix-daemon; one per active build so its
/// temp roots live exactly as long as the build.
type DaemonConn = DaemonClient<tokio::net::unix::OwnedReadHalf, tokio::net::unix::OwnedWriteHalf>;

/// The numbers of waits for an agent and their takeovers, none given twice.
static WAITS: AtomicU64 = AtomicU64::new(1);

/// Per-process context threaded through builds.
struct WorkerCtx {
    state_dir: PathBuf,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    sandbox_bin_sh: Option<PathBuf>,
    /// Files a build must never read even where DAC would allow it
    /// (macOS Seatbelt deny rules; Linux relies on the mount namespace).
    secret_paths: Vec<PathBuf>,
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    sandbox: bool,
    /// Slots taken (Slot): at most `jobs()` as read when each was, and
    /// one for each build adopted past that (`adopted_slot`) or orphan
    /// cleanup started past it (`reserve`).
    held: Mutex<usize>,
    /// The max-jobs setting.
    max_jobs: usize,
    /// A `Slot` dropped or an agent joined. The session loop
    /// re-declares capacity.
    slot_freed: Notify,
    /// dedupe_key -> build past staging; survives session loss so a
    /// replacement hub can resume instead of rebuilding.
    resumable: Mutex<HashMap<String, ResumableBuild>>,
    /// system -> static emulator binary, from the emulate setting.
    emulators: HashMap<String, PathBuf>,
    /// Fixed-output builds get a private netns with the presto-pasta
    /// user-mode NAT (Linux workers with /dev/net/tun).
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    fod_isolation: bool,
    /// Flow policy for that network, from the fod-network setting.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    fod_network: NetPolicy,
    max_silent_time: Duration,
    max_log_size: u64,
    /// memory.max for each build's cgroup.
    build_memory_max_bytes: Option<u64>,
    /// Builder gets the host nix-daemon socket bind-mounted in; the
    /// worker advertises the `recursive-nix` feature.
    pub(super) recursive_nix: bool,
    /// The per-uid build agents, one leased per build.
    agents: agents::AgentPool,
    /// Dedupe keys of builds the hub cancelled; the supervising loops
    /// abort them. Keyed like the registry, since a resumed build's
    /// build_id changes while it runs.
    cancelled: Mutex<HashSet<String>>,
    /// Input paths some build is importing. Other builds wait on it.
    claims: build::Claims,
    /// Parallel daemon connections importing input NARs per build.
    import_jobs: usize,
    chunks: Arc<Mutex<ChunkStore>>,
}

impl WorkerCtx {
    /// Reason to abort a running build, evaluated each supervision
    /// tick. Reads the log file (size for max-log-size, mtime for
    /// max-silent-time): counters fed by a session-bound tailer freeze
    /// when the hub session drops and would kill a healthy build.
    /// `timed_out` carries the caller's deadline check (wall clock vs
    /// the persisted unix deadline of an adopted build), `max_silent`
    /// the build's own max-silent-time, zero for none.
    fn abort_reason(
        &self,
        dedupe_key: &str,
        log_path: &Path,
        timed_out: Option<String>,
        max_silent: Duration,
    ) -> Option<String> {
        let log = fs::metadata(log_path).ok();
        let silent = log
            .as_ref()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.elapsed().ok())
            .unwrap_or_default();
        let log_size = log.map_or(0, |m| m.len());
        if self.cancelled.lock().unwrap().remove(dedupe_key) {
            return Some("build cancelled".into());
        }
        if let Some(reason) = timed_out {
            return Some(reason);
        }
        if self.max_log_size > 0 && log_size > self.max_log_size {
            return Some(format!(
                "build log exceeded the limit of {} bytes",
                self.max_log_size
            ));
        }
        if !max_silent.is_zero() && silent > max_silent {
            return Some(format!(
                "build produced no output for {}s",
                max_silent.as_secs()
            ));
        }
        None
    }

    fn resumable_keys(&self) -> Vec<String> {
        self.resumable.lock().unwrap().keys().cloned().collect()
    }

    /// Re-point an already-held build (same dedupe key) at the
    /// assignment's new build_id and session; true if one existed.
    /// A tailer streams the log to the new session from the persisted
    /// offset and keeps following it.
    fn adopt_assignment(
        self: &Arc<Self>,
        a: &BuildAssignment,
        out_tx: &mpsc::Sender<WorkerMessage>,
    ) -> bool {
        let mut map = self.resumable.lock().unwrap();
        match map.get_mut(&a.dedupe_key) {
            Some(e) => {
                e.build_id.clone_from(&a.build_id);
                e.out_tx = Some(out_tx.clone());
                if let Some(t) = e.log_tail.take() {
                    // An earlier resume's tailer feeds a dead session.
                    // Only flag it (no join): it may be waiting on the
                    // registry lock held right here.
                    t.done.store(true, Ordering::Relaxed);
                }
                // A session taking over a waiting build is told of the
                // wait, under a new number: a note still pending for the
                // session before is not. Telling spawns a task: this runs
                // in a tokio runtime.
                e.worker_name.clone_from(&a.worker_name);
                if e.waiting_for_agent {
                    e.wait = WAITS.fetch_add(1, Ordering::Relaxed);
                    self.tell_wait(&a.dedupe_key, e.wait, out_tx);
                }
                e.log_tail = Some(spawn_log_tail(
                    self.clone(),
                    a.dedupe_key.clone(),
                    a.build_id.clone(),
                    e.dir.clone(),
                    out_tx.clone(),
                ));
                true
            }
            None => false,
        }
    }

    /// Mark the build keyed `key` as waiting for a build agent, or not,
    /// numbering the entry anew. A wait that starts is told to the
    /// session the registry holds the build for, under its build id: not
    /// the launching session, which a takeover may have replaced before
    /// the wait; adopt_assignment tells each later one. Both decide under
    /// the registry lock. A start runs in a tokio runtime (tell_wait).
    fn wait_for_agent(self: &Arc<Self>, key: &str, waiting: bool) {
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
    fn tell_wait(self: &Arc<Self>, key: &str, wait: u64, tx: &mpsc::Sender<WorkerMessage>) {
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
    let data = format!(
        "tribuchet: no build agent on worker {name} is free or reachable; waiting for one\n"
    );
    msg(worker_message::Msg::Log(LogChunk {
        build_id: e.build_id.clone(),
        data: data.into_bytes(),
    }))
}

/// 1-minute load average for the heartbeat; informational only, the
/// hub does not schedule on it.
fn loadavg1() -> f64 {
    let mut avg = [0.0f64; 1];
    // SAFETY: getloadavg writes at most nelem doubles to the buffer.
    if unsafe { libc::getloadavg(avg.as_mut_ptr(), 1) } == 1 {
        avg[0]
    } else {
        0.0
    }
}

fn hostname() -> String {
    let uname = rustix::system::uname();
    let nodename = uname.nodename().to_string_lossy();
    if nodename.is_empty() {
        "worker".into()
    } else {
        nodename.into_owned()
    }
}

/// Remove a build dir. Only worker-owned staging and packing files
/// live here; the build's own files sit in agent scratch.
pub(super) fn remove_build_dir(dir: &Path) {
    if let Err(e) = fs::remove_dir_all(dir) {
        tracing::warn!("cleaning up {}: {e}", dir.display());
    }
}

/// Remove leftovers from interrupted runs: abandoned build dirs.
fn sweep_state_dir(state_dir: &Path) {
    if let Ok(entries) = fs::read_dir(state_dir.join("builds")) {
        for entry in entries.flatten() {
            // Dirs with a persisted state.json belong to
            // builds another worker generation left for adoption.
            let dir = entry.path();
            if dir.join("state.json").exists() {
                continue;
            }
            tracing::info!("removing stale build dir {}", dir.display());
            fsutil::remove_path_all(&dir);
        }
    }
}

pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn msg(m: worker_message::Msg) -> WorkerMessage {
    WorkerMessage { msg: Some(m) }
}

/// A build slot. Dropping it frees the slot, then wakes the session
/// loop to hand it to a staged build.
pub(crate) struct Slot {
    ctx: Arc<WorkerCtx>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        // Free first: a loop woken before would find no free slot and
        // wait for a wake that does not come.
        *self.ctx.held.lock().unwrap() -= 1;
        self.ctx.slot_freed.notify_one();
    }
}

impl WorkerCtx {
    /// Builds that can run at once: one per reachable agent, at most
    /// max-jobs.
    fn jobs(&self) -> usize {
        self.max_jobs.min(self.agents.usable())
    }

    /// Slots a build can take now.
    fn free_slots(&self) -> usize {
        let held = *self.held.lock().unwrap();
        self.jobs().saturating_sub(held)
    }

    /// A free slot, checked and taken under `held`'s lock: two callers
    /// never take the same one.
    fn try_slot(self: &Arc<Self>) -> Option<Slot> {
        let mut held = self.held.lock().unwrap();
        if *held >= self.jobs() {
            return None;
        }
        *held += 1;
        Some(Slot { ctx: self.clone() })
    }

    /// Take agent `socket`, which runs a build already, out of the pool
    /// with a slot, free or not, in one step: no caller takes the slot
    /// an agent back from down frees before this one does.
    fn reserve(self: &Arc<Self>, socket: &Path) -> Slot {
        let mut held = self.held.lock().unwrap();
        self.agents.reserve(socket);
        *held += 1;
        Slot { ctx: self.clone() }
    }

    /// A slot for a build found running at startup, free or not: the
    /// build runs either way, and uncounted it would leave a slot free
    /// while the worker runs as many builds as it may.
    fn adopted_slot(self: &Arc<Self>) -> Slot {
        *self.held.lock().unwrap() += 1;
        Slot { ctx: self.clone() }
    }
}

pub fn run(opts: WorkerConfig) -> Result<()> {
    let rt = rt::runtime("trib-worker").map_err(err_ctx("creating the tokio runtime"))?;
    rt.block_on(run_async(opts))
}

/// Validate the emulate map and register its systems.
fn open_chunk_store(opts: &WorkerConfig) -> Result<Arc<Mutex<ChunkStore>>> {
    let dir = opts.state_dir.join("chunks");
    let store = ChunkStore::open(dir.clone(), opts.chunk_store_bytes)
        .map_err(io_ctx("opening chunk store", &dir))?;
    Ok(Arc::new(Mutex::new(store)))
}

fn resolve_emulators(opts: &mut WorkerConfig) -> Result<HashMap<String, PathBuf>> {
    let mut emulators = HashMap::new();
    for (system, path) in &opts.emulate {
        if !cfg!(target_os = "linux") {
            return Err(err_msg("emulate requires Linux (binfmt_misc)"));
        }
        if binfmt::register_line(system).is_none() {
            return Err(err_msg(format!("emulate {system}: no binfmt magic known")));
        }
        if !path.is_file() {
            return Err(err_msg(format!(
                "emulate {system}: {} not found",
                path.display()
            )));
        }
        emulators.insert(system.clone(), path.clone());
    }
    for system in emulators.keys() {
        if !opts.systems.contains(system) {
            opts.systems.push(system.clone());
        }
    }
    Ok(emulators)
}

async fn run_async(opts: WorkerConfig) -> Result<()> {
    let builds_dir = opts.state_dir.join("builds");
    fs::create_dir_all(&builds_dir).map_err(io_ctx("creating", &builds_dir))?;
    // Traverse-only so leased build uids reach their own tree but
    // other local users get no listing.
    fs::set_permissions(&builds_dir, fs::Permissions::from_mode(0o711))
        .map_err(io_ctx("setting permissions on", &builds_dir))?;
    sweep_state_dir(&opts.state_dir);
    let mut opts = opts;
    if opts.systems.is_empty() {
        opts.systems.push(host_system());
    }
    // "none" disables the baked-in /bin/sh; else fall back to it so
    // builds using system(3)/#!/bin/sh work without extra config.
    opts.sandbox_bin_sh = match opts.sandbox_bin_sh.take() {
        Some(p) if p.as_os_str() == "none" => None,
        Some(p) => Some(p),
        None => option_env!("TRIBUCHET_BIN_SH").map(PathBuf::from),
    };
    if opts.spawn_agents > 0 {
        if !cfg!(target_os = "linux") {
            return Err(err_msg("spawn-agents requires Linux"));
        }
        if !opts.agent_sockets.is_empty() {
            return Err(err_msg(
                "agent-sockets and spawn-agents are mutually exclusive",
            ));
        }
        #[cfg(target_os = "linux")]
        {
            opts.agent_sockets =
                agent_spawn::spawn(&opts.state_dir, opts.spawn_agents, opts.agent_uid_base)?;
        }
    }
    if let Some(dir) = &opts.agent_sockets_dir {
        let found = agent_sockets_in(dir)
            .map_err(|e| err_msg(format!("agent-sockets-dir {}: {e}", dir.display())))?;
        opts.agent_sockets.extend(found);
    }
    // Every build runs on one agent, so the reachable agents bound
    // concurrency (WorkerCtx::jobs).
    if opts.agent_sockets.is_empty() {
        return Err(err_msg("agent-sockets must list at least one build agent"));
    }
    if cfg!(target_os = "macos") && opts.build_memory_max_bytes.is_some() {
        tracing::warn!("build-memory-max is not enforced on macOS");
    }
    let fod_isolation = cfg!(target_os = "linux") && Path::new("/dev/net/tun").exists();
    // main logs the config before the baked-in bin_sh default applies;
    // log the effective values.
    tracing::info!(fod_isolation, bin_sh = ?opts.sandbox_bin_sh, "resolved sandbox defaults");
    let emulators = resolve_emulators(&mut opts)?;
    let opts = opts;
    let ctx = Arc::new(WorkerCtx {
        state_dir: opts.state_dir.clone(),
        sandbox_bin_sh: opts.sandbox_bin_sh.clone(),
        secret_paths: vec![opts.key.clone()],
        sandbox: opts.sandbox,
        held: Mutex::new(0),
        max_jobs: opts.max_jobs.max(1) as usize,
        slot_freed: Notify::new(),
        import_jobs: opts.import_jobs.max(1) as usize,
        chunks: open_chunk_store(&opts)?,
        cancelled: Mutex::new(HashSet::new()),
        claims: build::Claims::default(),
        resumable: Mutex::new(HashMap::new()),
        emulators,
        fod_isolation,
        fod_network: opts.fod_network.clone(),
        max_silent_time: Duration::from_secs(opts.max_silent_time_secs),
        max_log_size: opts.max_log_size,
        build_memory_max_bytes: opts.build_memory_max_bytes,
        recursive_nix: opts.recursive_nix,
        agents: agents::AgentPool::new(opts.agent_sockets.clone()),
    });

    // Ready once local setup is done, not once the hub answers: the
    // worker is designed to outlive hub outages, so a restart must not
    // hang in "activating" waiting for a hub that may be down.
    sd::notify_ready();
    sd::spawn_watchdog();
    spawn_resumable_reaper(ctx.clone());
    spawn_handover();
    adopt_builds(&ctx).await;
    sweep_orphaned_agent_builds(&ctx, ctx.agents.idle_sockets());
    spawn_agent_rescan(ctx.clone(), opts.agent_sockets_dir.clone());

    // Reconnect with backoff: a hub restart must not drain the fleet.
    let mut backoff = Duration::from_secs(1);
    loop {
        let started = Instant::now();
        match session::session(&opts, &ctx).await {
            Ok(()) => unreachable!("session only returns on error"),
            Err(e) => {
                tracing::warn!("hub session ended: {e:#}");
                sd::notify_status(&format!("disconnected from hub: {e:#}"));
            }
        }
        if started.elapsed() > Duration::from_mins(1) {
            backoff = Duration::from_secs(1);
        }
        tracing::info!("reconnecting to hub in {}s", backoff.as_secs());
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_mins(1));
    }
}

/// The `*.sock` entries of agent-sockets-dir, sorted.
fn agent_sockets_in(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut found: Vec<PathBuf> = fs::read_dir(dir)?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "sock"))
        .collect();
    found.sort();
    Ok(found)
}

/// SIGTERM (unit stop or restart): exit immediately. All resumable
/// state is already on disk and builds run in their own process
/// groups/cgroups (KillMode=process), so a replacement worker
/// re-adopts them.
fn spawn_handover() {
    tokio::spawn(async {
        sd::stop_requested().await;
        tracing::info!("handover requested; exiting");
        process::exit(0);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    impl WorkerCtx {
        /// A context leasing builds to `agents`, every optional
        /// feature off.
        pub(in crate::worker) fn for_test(
            state_dir: &Path,
            max_jobs: usize,
            agents: Vec<PathBuf>,
        ) -> Result<Arc<Self>> {
            let chunks = ChunkStore::open(state_dir.join("chunks"), 1 << 20)?;
            Ok(Arc::new(Self {
                state_dir: state_dir.to_path_buf(),
                sandbox_bin_sh: None,
                secret_paths: vec![],
                sandbox: false,
                held: Mutex::new(0),
                max_jobs,
                slot_freed: Notify::new(),
                resumable: Mutex::new(HashMap::new()),
                emulators: HashMap::new(),
                fod_isolation: false,
                fod_network: NetPolicy::default(),
                max_silent_time: Duration::ZERO,
                max_log_size: 0,
                build_memory_max_bytes: None,
                recursive_nix: false,
                agents: agents::AgentPool::new(agents),
                cancelled: Mutex::new(HashSet::new()),
                claims: build::Claims::default(),
                import_jobs: 1,
                chunks: Arc::new(Mutex::new(chunks)),
            }))
        }
    }

    #[test]
    fn sweep_removes_stale_builds_and_keeps_adoptable_ones() -> Result<()> {
        let state = tempfile::tempdir()?;
        fs::create_dir_all(state.path().join("builds/deadbeef"))?;
        fs::create_dir_all(state.path().join("builds/adopt"))?;
        fs::write(state.path().join("builds/adopt/state.json"), "{}")?;
        sweep_state_dir(state.path());
        assert!(!state.path().join("builds/deadbeef").exists());
        assert!(state.path().join("builds/adopt").exists());
        Ok(())
    }
}
