//! One build on this worker: input staging, sandbox execution, output packing.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::mem;
use std::path::PathBuf;
use std::sync::Arc;

use harmonia_store_path::{StoreDir, StorePath, StorePathSet};
use harmonia_store_path_info::ValidPathInfo;
use harmonia_store_remote::{DaemonClient, DaemonStore};
use tokio::sync::mpsc;
use tokio::task::spawn_blocking;
use zstd::stream::read::Decoder as ZstdDecoder;

use chunks::ChunkStaging;
use claims::{ClaimState, Claimed, Wait};
pub(super) use claims::{Claims, Wake};
use import_pool::{ImportHandle, ImportPool};

use super::pins;
use super::{DaemonConn, Slot, WorkerCtx, unix_now};
use crate::chunkio::ChannelReader;
use crate::errors::chain;
use crate::errors::{Result, err_ctx, err_msg};
use crate::fsutil::io_ctx;
use crate::proto::{BuildAssignment, MAX_RESEND_ROUNDS, Need, TmpDirArchive};
use crate::tmpdir::unpack_tmp_dir;

/// Where staging of one build stands after a hub message.
pub(super) enum StagingStatus {
    InProgress,
    /// Everything staged. Start the build.
    Ready,
}

type Unpacker = (mpsc::Sender<Vec<u8>>, tokio::task::JoinHandle<Result<()>>);

/// What the daemon said of a build's inputs: its connection, which
/// holds the temp roots, each offered path with whether it is valid,
/// and (macOS) whether every output is.
type Checked = (DaemonConn, Vec<(String, bool)>, bool);
/// A negotiation's build id, its build's `run`, and its answer.
pub(super) type Negotiation = (String, Arc<()>, Result<Checked>);

pub(super) struct ActiveBuild {
    pub(super) assignment: BuildAssignment,
    pub(super) dir: PathBuf, // state_dir/builds/<id>
    pub(super) ctx: Arc<WorkerCtx>,
    /// None while staged as lookahead beyond the free slots.
    pub(super) slot: Option<Slot>,
    /// Tells this build from another of the same id: a negotiation
    /// answers the build it was started for.
    pub(super) run: Arc<()>,
    /// Input store paths valid in /nix/store (bind-mount sources).
    inputs: HashSet<String>,
    /// Paths this build claimed and imports, removed at dispatch.
    pending: HashSet<String>,
    infos: HashMap<String, ValidPathInfo>,
    /// Complete paths whose references are not staged yet.
    parked: HashSet<String>,
    /// Missing paths another build claimed first.
    waits: HashMap<String, Wait>,
    claimed: HashSet<String>,
    wake: mpsc::UnboundedSender<Wake>,
    /// True once the tmp dir stream finished unpacking.
    tmp_dir_done: bool,
    resend_rounds: u32,
    /// Needs with hashes the hub has not answered with eof yet.
    needs_outstanding: u32,
    /// Daemon connection; carries this build's temp roots, so it must
    /// outlive the build. None until negotiated.
    daemon: Option<DaemonConn>,
    /// macOS: all outputs are already valid in the shared store.
    reuse_outputs: bool,
    imports: HashMap<String, ImportHandle>,
    pool: Option<ImportPool>,
    chunks: ChunkStaging,
    tmp_unpacker: Option<Unpacker>,
}

fn store_base(store_path: &str) -> &str {
    store_path.rsplit('/').next().unwrap_or(store_path)
}

async fn add_temp_root(daemon: &mut DaemonConn, path: &str, sp: &StorePath) -> Result<()> {
    daemon
        .add_temp_root(sp)
        .await
        .map_err(err_ctx(format!("adding temp root for {path}")))
}

impl ActiveBuild {
    pub(super) fn new(
        assignment: BuildAssignment,
        ctx: Arc<WorkerCtx>,
        wake: mpsc::UnboundedSender<Wake>,
    ) -> Result<Self> {
        let dir = ctx.state_dir.join("builds").join(&assignment.build_id);
        if dir.exists() {
            fs::remove_dir_all(&dir).map_err(io_ctx("removing", &dir))?;
        }
        fs::create_dir_all(dir.join("top/build"))
            .map_err(io_ctx("creating", &dir.join("top/build")))?;
        let chunks = ChunkStaging::new(ctx.chunks.clone());
        Ok(Self {
            assignment,
            dir,
            ctx,
            slot: None,
            run: Arc::new(()),
            inputs: HashSet::new(),
            pending: HashSet::new(),
            infos: HashMap::new(),
            parked: HashSet::new(),
            waits: HashMap::new(),
            claimed: HashSet::new(),
            wake,
            tmp_dir_done: false,
            resend_rounds: 0,
            needs_outstanding: 0,
            daemon: None,
            reuse_outputs: false,
            imports: HashMap::new(),
            pool: None,
            chunks,
            tmp_unpacker: None,
        })
    }

    /// Pin and check the inputs with the daemon, apart from the build:
    /// the session loop runs it and reads the hub meanwhile.
    pub(super) fn negotiation(&self) -> impl Future<Output = Negotiation> + Send + 'static {
        let inputs = self.assignment.inputs.iter();
        let offered: Vec<String> = inputs.map(|m| m.store_path.clone()).collect();
        let outputs: Vec<String> = self.assignment.outputs.values().cloned().collect();
        let (id, run) = (self.assignment.build_id.clone(), self.run.clone());
        async move { (id, run, Self::check_inputs(&offered, &outputs).await) }
    }

    /// Take what the daemon said of the inputs and the inline
    /// manifests, and answer with the first Need listing every path
    /// this build imports.
    pub(super) fn negotiated(
        &mut self,
        checked: Result<Checked>,
    ) -> Result<(Option<Need>, StagingStatus)> {
        let (daemon, offered, reuse_outputs) = checked?;
        let mut missing = Vec::new();
        for (p, valid) in offered {
            if valid {
                self.inputs.insert(p);
            } else if self.claim(&p) {
                missing.push(p);
            }
        }
        (self.daemon, self.reuse_outputs) = (Some(daemon), reuse_outputs);
        let inputs = mem::take(&mut self.assignment.inputs);
        let mut hashes = Vec::new();
        for m in inputs {
            if m.info.is_some() {
                hashes.extend(self.take_manifest(&m)?);
            }
        }
        if !hashes.is_empty() {
            self.needs_outstanding += 1;
        }
        let need = Need {
            build_id: self.assignment.build_id.clone(),
            paths: missing,
            hashes,
        };
        Ok((Some(need), self.try_complete()))
    }

    async fn check_inputs(offered: &[String], outputs: &[String]) -> Result<Checked> {
        let store_dir = StoreDir::default();
        // A test may stand in for the daemon: it holds the negotiation
        // here, or fails it.
        #[cfg(test)]
        tests::stand_in().await.map_err(err_msg)?;
        let mut daemon = DaemonClient::builder()
            .connect_daemon()
            .await
            .map_err(err_ctx("connecting to the local nix-daemon"))?;
        let mut parsed = Vec::with_capacity(offered.len());
        let mut set = StorePathSet::new();
        for p in offered {
            // Only real store paths may become bind-mount sources; a
            // compromised hub must not get the worker's own files
            // (TLS key) mounted into a sandbox.
            let sp: StorePath = store_dir
                .parse(p)
                .map_err(err_ctx(format!("offered path {p:?} is not a store path")))?;
            set.insert(sp.clone());
            parsed.push((p, sp));
        }
        // Temp roots must exist before the validity check so the
        // daemon cannot GC a path between check and build start. They
        // die with this connection, which the build keeps open. A temp
        // root on a valid path protects its whole closure, so with the
        // reference graph from the store database only the closure
        // roots (plus paths the database doesn't know) need their own
        // AddTempRoot round trip. Without the graph, every path does.
        let plan = {
            let offered = offered.to_owned();
            match spawn_blocking(move || {
                let db = pins::StoreDb::open_readonly(pins::nix_db_path())?;
                pins::plan_pins(&db, &offered)
            })
            .await?
            {
                Ok(plan) => Some(plan),
                Err(e) => {
                    tracing::debug!("store db unavailable, pinning all inputs: {}", chain(&e));
                    None
                }
            }
        };
        let mut pinned = HashSet::new();
        for (p, sp) in &parsed {
            if plan.as_ref().is_none_or(|plan| plan.pins.contains(*p)) {
                add_temp_root(&mut daemon, p, sp).await?;
                pinned.insert(*p);
            }
        }
        // One bulk validity query instead of a round trip per path.
        let mut valid = daemon
            .query_valid_paths(&set, false)
            .await
            .map_err(err_ctx("querying valid paths"))?;
        // If the database called a path valid but the daemon does not,
        // a GC raced our snapshot and the pinned closure roots may no
        // longer cover everything. Root every path and re-check, which
        // restores the root-before-check guarantee.
        if let Some(plan) = &plan
            && parsed
                .iter()
                .any(|(p, sp)| plan.db_valid.contains(*p) && !valid.contains(sp))
        {
            tracing::warn!("garbage collection raced input pinning. Pinning all inputs");
            for (p, sp) in &parsed {
                if !pinned.contains(*p) {
                    add_temp_root(&mut daemon, p, sp).await?;
                }
            }
            valid = daemon
                .query_valid_paths(&set, false)
                .await
                .map_err(err_ctx("re-querying valid paths"))?;
        }
        let checked = parsed
            .into_iter()
            .map(|(p, sp)| (p.clone(), valid.contains(&sp)))
            .collect();
        let mac = cfg!(target_os = "macos");
        let reuse = mac && Self::check_outputs(&mut daemon, &store_dir, outputs).await?;
        Ok((daemon, checked, reuse))
    }

    /// macOS builds write into the real store and cleanup deletes the
    /// outputs, so existing ones can't be built over. Another builder
    /// sharing the store may have produced them: reuse if all are
    /// valid, reject if any exists unregistered.
    async fn check_outputs(
        daemon: &mut DaemonConn,
        store_dir: &StoreDir,
        outputs: &[String],
    ) -> Result<bool> {
        let mut set = StorePathSet::new();
        let mut exists = false;
        for p in outputs {
            let sp = store_dir
                .parse(p)
                .map_err(err_ctx(format!("output {p:?} is not a store path")))?;
            add_temp_root(daemon, p, &sp).await?;
            exists |= fs::symlink_metadata(p).is_ok();
            set.insert(sp);
        }
        if !exists {
            return Ok(false);
        }
        let valid = daemon
            .query_valid_paths(&set, false)
            .await
            .map_err(err_ctx("querying valid outputs"))?;
        if valid.len() != set.len() {
            return Err(err_msg(
                "output path already exists on this worker but is not registered",
            ));
        }
        Ok(true)
    }

    /// True when the path is ours to request, else we wait on it.
    fn claim(&mut self, path: &str) -> bool {
        match self
            .ctx
            .claims
            .claim_or_wait(path, &self.assignment.build_id, &self.wake)
        {
            Claimed::Mine => {
                self.claimed.insert(path.to_string());
                self.pending.insert(path.to_string());
                true
            }
            Claimed::Theirs(wait) => {
                self.waits.insert(path.to_string(), wait);
                false
            }
        }
    }

    fn settle(&mut self, path: &str, state: ClaimState) {
        if self.claimed.remove(path) {
            self.ctx.claims.settle(path, state);
        }
    }

    fn settle_all(&mut self, state: ClaimState) {
        for p in mem::take(&mut self.claimed) {
            self.ctx.claims.settle(&p, state);
        }
    }

    /// An own import finished or a claim this build waits on settled.
    pub(super) fn woken(&mut self, path: &str) -> Result<(Option<Need>, StagingStatus)> {
        let mut need = None;
        if let Some(handle) = self.imports.remove(path) {
            need = self.import_finished(path, handle)?;
        } else if let Some(state) = self.waits.get(path).and_then(Wait::settled) {
            self.waits.remove(path);
            match state {
                ClaimState::Done => {
                    self.inputs.insert(path.to_string());
                    self.retry_parked()?;
                }
                _ => {
                    if self.claim(path) {
                        tracing::info!(path, "taking over input another build gave up on");
                        need = self.need(vec![path.to_string()], Vec::new());
                    }
                }
            }
        }
        Ok((need, self.try_complete()))
    }

    /// Inline manifests for these are dropped, not an error.
    fn tolerated(&self, path: &str) -> bool {
        self.inputs.contains(path) || self.waits.contains_key(path)
    }

    pub(super) async fn feed_tmp_dir(&mut self, t: TmpDirArchive) -> Result<StagingStatus> {
        let (tx, _) = self.tmp_unpacker.get_or_insert_with(|| {
            let dest = self.dir.join("top/build");
            let (tx, rx) = mpsc::channel::<Vec<u8>>(8);
            let task = spawn_blocking(move || -> Result<()> {
                let dec = ZstdDecoder::new(ChannelReader::new(rx))?;
                unpack_tmp_dir(dec, &dest).map_err(err_ctx("unpacking the tmp dir"))
            });
            (tx, task)
        });
        if !t.zstd_chunk.is_empty() && tx.send(t.zstd_chunk).await.is_err() {
            // The unpacker only stops early on error; report that error.
            let (_, task) = self.tmp_unpacker.take().unwrap();
            let err = task
                .await?
                .err()
                .unwrap_or_else(|| err_msg("tmp dir unpacker exited early"));
            return Err(err);
        }
        if t.eof {
            let (tx, task) = self.tmp_unpacker.take().unwrap();
            drop(tx);
            task.await??;
            self.tmp_dir_done = true;
            return Ok(self.try_complete());
        }
        Ok(StagingStatus::InProgress)
    }

    /// A finished import makes the path an input and lets parked
    /// referrers dispatch. One that failed on corrupt or vanished
    /// chunks is staged again instead of failing the build. Returns the
    /// Need of that retry.
    fn import_finished(&mut self, path: &str, handle: ImportHandle) -> Result<Option<Need>> {
        let Some((res, bad)) = handle.finish()? else {
            return Err(err_msg(format!("woken for unfinished import {path}")));
        };
        if let Err(e) = res {
            // Without a bad chunk to blame a retry would fail the same way.
            if bad.is_empty() || self.resend_rounds >= MAX_RESEND_ROUNDS {
                return Err(err_msg(e));
            }
            self.resend_rounds += 1;
            tracing::warn!(
                path,
                bad_chunks = bad.len(),
                "staging failed import again: {e}"
            );
            return self.restage(vec![path.to_string()]);
        }
        self.chunks.forget_path(path);
        self.infos.remove(path);
        self.settle(path, ClaimState::Done);
        self.inputs.insert(path.to_string());
        self.retry_parked()?;
        Ok(None)
    }

    /// Staging finishes once the tmp dir is unpacked, the daemon has
    /// answered, every pending path is imported and every waited-on
    /// claim settled.
    fn try_complete(&self) -> StagingStatus {
        let busy = !self.tmp_dir_done
            || self.daemon.is_none()
            || !self.pending.is_empty()
            || !self.imports.is_empty()
            || !self.waits.is_empty();
        if busy {
            StagingStatus::InProgress
        } else {
            StagingStatus::Ready
        }
    }

    fn input_list(&self) -> Vec<String> {
        let mut v: Vec<String> = self.inputs.iter().cloned().collect();
        v.sort_unstable();
        v
    }

    /// Tear down a build abandoned before execution: stop the import
    /// and unpacker tasks and remove everything staged on disk. The
    /// daemon connection (and with it the temp roots) drops here; a
    /// half-imported path is the daemon's to clean up.
    pub(super) async fn abort(mut self) {
        self.settle_all(ClaimState::Failed);
        self.imports.clear();
        if let Some(pool) = self.pool.take() {
            pool.shutdown().await;
        }
        if let Some((tx, task)) = self.tmp_unpacker.take() {
            drop(tx);
            task.abort();
            let _ = task.await;
        }
        if let Err(e) = fs::remove_dir_all(&self.dir) {
            tracing::warn!("cleaning up {}: {e}", self.dir.display());
        }
    }
}

#[path = "build/agent_exec.rs"]
mod agent_exec;
#[path = "build/chunks.rs"]
mod chunks;
#[path = "build/claims.rs"]
mod claims;
#[path = "build/validate.rs"]
mod validate;
pub(super) use validate::validate_assignment;
#[path = "build/import_pool.rs"]
mod import_pool;
mod outputs;
pub(super) use agent_exec::supervise_agent;
pub(super) use outputs::pack_outputs_and_extras;

#[cfg(test)]
pub(super) mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    use tokio::sync::oneshot;

    use super::*;

    /// A negotiation in the hands of a test standing in for the daemon:
    /// dropping it fails the negotiation.
    pub(in crate::worker) type Held = oneshot::Sender<()>;

    thread_local! {
        /// Where the negotiations run on this thread go instead of to
        /// the daemon, while a test stands in for it.
        pub(in crate::worker) static STAND_IN: RefCell<Option<mpsc::UnboundedSender<Held>>> =
            const { RefCell::new(None) };
    }

    /// Hands the negotiation to the thread's stand-in, if there is one,
    /// and fails when the stand-in drops it.
    pub(super) async fn stand_in() -> Result<(), &'static str> {
        let Some(stand_in) = STAND_IN.with_borrow(Clone::clone) else {
            return Ok(());
        };
        let (held, dropped) = oneshot::channel();
        let _ = stand_in.send(held);
        let _ = dropped.await;
        Err(STOOD_DOWN)
    }

    pub(in crate::worker) const STOOD_DOWN: &str = "the daemon's stand-in dropped the negotiation";

    fn base_assignment() -> BuildAssignment {
        BuildAssignment {
            build_id: "0123456789abcdef0123456789abcdef".into(),
            dedupe_key: "test-key".into(),
            required_features: vec![],
            local_networking: false,
            system: "x86_64-linux".into(),
            builder: "/nix/store/00000000000000000000000000000000-bash/bin/bash".into(),
            args: vec![],
            env: BTreeMap::default(),
            outputs: [(
                "out".to_string(),
                "/nix/store/00000000000000000000000000000000-out".to_string(),
            )]
            .into(),
            tmp_dir_in_sandbox: "/build".into(),
            store_dir: "/nix/store".into(),
            fixed_output: false,
            inputs: vec![],
        }
    }

    #[test]
    fn assignment_validation() {
        assert!(validate_assignment(&base_assignment()).is_ok());

        // build_id becomes a path component under state_dir/builds
        for id in ["../../../../etc", "/etc", "0123", ""] {
            let mut a = base_assignment();
            a.build_id = id.into();
            assert!(validate_assignment(&a).is_err(), "{id:?}");
        }

        let mut a = base_assignment();
        a.tmp_dir_in_sandbox = "../escape".into();
        assert!(validate_assignment(&a).is_err());

        // output paths are packed (and on macOS deleted) on the host
        let mut a = base_assignment();
        a.outputs.insert("doc".into(), "/etc/shadow".into());
        assert!(validate_assignment(&a).is_err());

        let mut a = base_assignment();
        a.builder = "-p".into();
        assert!(validate_assignment(&a).is_err());
    }
}
