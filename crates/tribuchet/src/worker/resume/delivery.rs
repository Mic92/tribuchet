//! Finished-result persistence and delivery: results survive worker
//! restarts and dropped hub sessions until the hub acknowledges them.

#[cfg(test)]
mod result_gone;

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::FileExt;
use std::panic;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::BuildState;
use crate::chunker::parse_hashes;
use crate::chunkstore::Hash;
use crate::errors::{Error, Result, chain, err_msg};
use crate::fsutil::io_ctx;
use crate::proto::{
    BuildResult, BuildUsage, ChunkFrame, Manifest, PathInfoMsg, ResultGone, RunId, Started,
    WorkerMessage, worker_message,
};
use crate::worker::build::ActiveBuild;
use crate::worker::logtail::LogTail;
use crate::worker::{CANCELLED, WorkerCtx, msg, remove_build_dir};

#[cfg(test)]
mod started_tests;

/// Forget finished builds nobody resumed. Without a client
/// resubmitting (it gave up or died), the result has no taker; the
/// entry would otherwise pin the build dir forever.
pub(in crate::worker) fn spawn_resumable_reaper(ctx: Arc<WorkerCtx>) {
    const TTL: Duration = Duration::from_mins(5);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_mins(1)).await;
            let mut expired = Vec::new();
            {
                let mut map = ctx.resumable.lock().unwrap();
                map.retain(|key, e| match &e.finished {
                    Some(fin)
                        if !e.delivering
                            && Arc::strong_count(fin) == 1
                            && fin.finished_at.elapsed() > TTL =>
                    {
                        expired.push((key.clone(), fin.dir.clone()));
                        false
                    }
                    _ => true,
                });
            }
            for (key, dir) in expired {
                remove_build_dir(&dir);
                tracing::warn!(
                    key,
                    "dropping undelivered build result (no resume within TTL)"
                );
            }
        }
    });
}

/// A build past staging: running, or finished with its result not yet
/// delivered to any hub. Keyed by the assignment's dedupe_key, which
/// survives hub restarts (build ids do not).
pub(in crate::worker) struct ResumableBuild {
    /// From the latest assignment; result messages carry this id.
    pub(in crate::worker) build_id: String,
    /// The run: the assignment it started for numbered it, and a later one
    /// that adopts it stands for it. None if a hub predating run ids sent it.
    pub(in crate::worker) run: Option<RunId>,
    /// Sender of the session that issued that assignment. Kept here,
    /// not captured by the build thread: the session alive when the
    /// build *finishes* may not be the one that assigned it. None for
    /// a freshly re-adopted build no session has assigned yet.
    pub(in crate::worker) out_tx: Option<mpsc::Sender<WorkerMessage>>,
    pub(in crate::worker) finished: Option<Arc<FinishedBuild>>,
    /// A delivery is in flight; a concurrent re-assignment must not
    /// start a second one.
    pub(in crate::worker) delivering: bool,
    /// Build dir holding build.log, for log replay on resume.
    pub(in crate::worker) dir: PathBuf,
    /// Replays the log to the resumed session; joined before the
    /// result is delivered so logs arrive first.
    pub(in crate::worker) log_tail: Option<LogTail>,
    /// The hub cancelled the run (session::handle_cancel); a report no
    /// longer lists it as held.
    pub(in crate::worker) cancelled: bool,
}

impl ResumableBuild {
    /// Register a build of no numbered run (a hub predating run ids).
    #[cfg(test)]
    pub(in crate::worker) fn insert(
        ctx: &Arc<WorkerCtx>,
        key: String,
        build_id: String,
        dir: PathBuf,
        finished: Option<FinishedBuild>,
    ) {
        Self::insert_run(ctx, key, (build_id, None), dir, finished);
    }

    /// Register a build no session has assigned yet.
    pub(in crate::worker) fn insert_run(
        ctx: &Arc<WorkerCtx>,
        key: String,
        (build_id, run): (String, Option<RunId>),
        dir: PathBuf,
        finished: Option<FinishedBuild>,
    ) {
        let finished = finished.map(Arc::new);
        ctx.resumable.lock().unwrap().insert(
            key,
            Self {
                build_id,
                run,
                out_tx: None,
                finished,
                delivering: false,
                dir,
                log_tail: None,
                cancelled: false,
            },
        );
    }
}

/// What a build used; all 0 when unknown (adopted after an agent restart,
/// no cgroup, setup failure).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct Usage {
    pub(in crate::worker) wall_ms: u64,
    pub(in crate::worker) cpu_usec: u64,
    pub(in crate::worker) peak_memory_bytes: u64,
    pub(in crate::worker) oom_killed: bool,
    /// Of wall_ms; a result persisted before it was kept has none.
    #[serde(default)]
    pub(in crate::worker) frozen_ms: u64,
}

impl From<sandbox_proto::agent::ExitNotice> for Usage {
    fn from(n: sandbox_proto::agent::ExitNotice) -> Self {
        Self {
            wall_ms: n.wall_ms,
            cpu_usec: n.cpu_usec,
            peak_memory_bytes: n.peak_memory_bytes,
            oom_killed: n.oom_killed,
            frozen_ms: n.frozen_ms,
        }
    }
}

impl From<Usage> for BuildUsage {
    fn from(u: Usage) -> Self {
        Self {
            wall_ms: u.wall_ms,
            cpu_usec: u.cpu_usec,
            peak_memory_bytes: u.peak_memory_bytes,
            oom_killed: u.oom_killed,
            frozen_ms: u.frozen_ms,
        }
    }
}

pub(in crate::worker) struct FinishedBuild {
    pub(in crate::worker) exit_code: i32,
    pub(in crate::worker) usage: Usage,
    pub(in crate::worker) error: String,
    pub(in crate::worker) outputs: Vec<PackedOutput>,
    /// Recursive-nix closure-delta paths the builder registered with
    /// the worker daemon; empty for non-recursive builds.
    pub(in crate::worker) extras: Vec<PackedExtra>,
    /// Build dir holding the chunk frames, removed after delivery.
    pub(in crate::worker) dir: PathBuf,
    pub(in crate::worker) finished_at: Instant,
}

/// One NAR chunk as a zstd frame at `off..off+len` in a frames file.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct OutChunk {
    pub(in crate::worker) hash: Hash,
    pub(in crate::worker) size: u32,
    pub(in crate::worker) off: u64,
    pub(in crate::worker) len: u32,
}

fn recipe(chunks: &[OutChunk]) -> (Vec<u8>, Vec<u64>) {
    let hashes = chunks.iter().flat_map(|c| c.hash).collect();
    let sizes = chunks.iter().map(|c| u64::from(c.size)).collect();
    (hashes, sizes)
}

/// One closure-delta path: PathInfo from the worker daemon plus its chunks.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct PackedExtra {
    /// Absolute store path of the registered extra.
    pub(in crate::worker) path: String,
    pub(in crate::worker) frames_file: PathBuf,
    pub(in crate::worker) chunks: Vec<OutChunk>,
    pub(in crate::worker) nar_sha256: Vec<u8>,
    pub(in crate::worker) nar_size: u64,
    pub(in crate::worker) references: Vec<String>,
    /// Existing daemon signatures (`name:base64`).
    pub(in crate::worker) sigs: Vec<String>,
    /// Absolute store path or empty.
    pub(in crate::worker) deriver: String,
    /// Content-address string or empty.
    pub(in crate::worker) ca: String,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct PackedOutput {
    pub(in crate::worker) scratch: String,
    pub(in crate::worker) frames_file: PathBuf,
    pub(in crate::worker) chunks: Vec<OutChunk>,
    /// Store paths the NAR references (intersection with the
    /// candidate set: inputs, sibling outputs, proxy-added paths).
    #[serde(default)]
    pub(in crate::worker) references: Vec<String>,
}

/// Record a build's result in the registry (persisted for redelivery
/// across worker generations) and start delivering it. Shared by the
/// normal execute path and re-adopted builds.
pub(in crate::worker) fn record_finished(ctx: &Arc<WorkerCtx>, key: &str, fin: FinishedBuild) {
    {
        let mut map = ctx.resumable.lock().unwrap();
        if let Some(e) = map.get_mut(key) {
            // build_id may have changed via a resume assignment meanwhile
            persist_finished(key, (&e.build_id, e.run), &fin);
            e.finished = Some(Arc::new(fin));
        }
    }
    // A cancel flag the abort loop did not get to consume (the build
    // beat it to the finish line) must not linger and kill the next
    // build with this dedupe key. Cleared after `finished` is set: the
    // Cancel handler only adds the flag while the entry is unfinished
    // (under the registry lock), so no new flag can appear afterwards.
    ctx.cancelled.lock().unwrap().remove(key);
    try_deliver(ctx, key);
}

/// Persist for redelivery by a replacement worker; the rename
/// atomically supersedes the running state.
fn persist_finished(key: &str, (build_id, run): (&str, Option<RunId>), fin: &FinishedBuild) {
    let state = BuildState::Finished {
        dedupe_key: key.to_string(),
        build_id: build_id.to_string(),
        run,
        exit_code: fin.exit_code,
        usage: fin.usage,
        error: fin.error.clone(),
        outputs: fin.outputs.clone(),
        extras: fin.extras.clone(),
    };
    let tmp = fin.dir.join("state.json.tmp");
    if let Ok(json) = serde_json::to_vec(&state)
        && fs::write(&tmp, json).is_ok()
    {
        let _ = fs::rename(&tmp, fin.dir.join("state.json"));
    }
}

/// If the hub cancelled the held build keyed `key`, fail it to the hub
/// under its build id, once: the hub's supervision of it ends. Whether
/// the hub cancelled it.
pub(super) fn fail_cancelled(ctx: &WorkerCtx, key: &str) -> bool {
    let failed = {
        let map = ctx.resumable.lock().unwrap();
        let Some(e) = map.get(key).filter(|e| e.cancelled) else {
            return false;
        };
        if !ctx.cancelled.lock().unwrap().remove(key) {
            return true;
        }
        e.out_tx.clone().map(|tx| (tx, e.build_id.clone(), e.run))
    };
    tracing::info!(key, "the hub cancelled a build held for its agent");
    if let Some((tx, build_id, run)) = failed {
        let result = BuildResult {
            build_id,
            run,
            exit_code: 1,
            error: CANCELLED.into(),
            ..Default::default()
        };
        // A session gone meanwhile needs no verdict.
        let _ = tx.blocking_send(msg(worker_message::Msg::Result(result)));
    }
    true
}

/// A held build its agent answered without, or one the hub cancelled:
/// entry and dir go, and its log tailer stops. No result is recorded.
pub(super) fn drop_held(ctx: &WorkerCtx, key: &str, dir: &Path) {
    let gone = ctx.resumable.lock().unwrap().remove(key);
    ctx.cancelled.lock().unwrap().remove(key);
    if let Some(t) = gone.and_then(|e| e.log_tail) {
        t.stop();
    }
    remove_build_dir(dir);
}

/// Tell the hub a run of the build starts, then run it.
fn start_run<T>(
    (build_id, run_id): (&str, Option<RunId>),
    out_tx: &mpsc::Sender<WorkerMessage>,
    run: impl FnOnce() -> T,
) -> T {
    let started = Started {
        build_id: build_id.into(),
        run: run_id,
    };
    let started = msg(worker_message::Msg::Started(started));
    // A session gone by now misses it; the build runs on.
    drop(out_tx.blocking_send(started));
    run()
}

/// Run a build to a FinishedBuild, whatever happens: errors and even
/// panics become a failed result. Nothing else reports it -- the
/// JoinHandle is dropped, so a leaked panic would leave the registry
/// entry unfinished and the client waiting forever.
pub(in crate::worker) fn execute_to_finished(
    build: &ActiveBuild,
    out_tx: &mpsc::Sender<WorkerMessage>,
    timeout: Option<Duration>,
) -> FinishedBuild {
    let run = || panic::catch_unwind(panic::AssertUnwindSafe(|| build.execute(out_tx, timeout)));
    let a = &build.assignment;
    start_run((&a.build_id, a.run), out_tx, run)
        .unwrap_or_else(|_| Err(err_msg("build execution panicked")))
        .unwrap_or_else(|e| {
            let e = chain(&e);
            tracing::error!("build execution failed: {e}");
            FinishedBuild {
                exit_code: 1,
                usage: Usage::default(),
                error: e,
                outputs: vec![],
                extras: vec![],
                dir: build.dir.clone(),
                finished_at: Instant::now(),
            }
        })
}

/// Send a finished build's result. The hub follows up with
/// NeedChunks. Blocking.
fn deliver(
    fin: &FinishedBuild,
    (build_id, run): (&str, Option<RunId>),
    out_tx: &mpsc::Sender<WorkerMessage>,
) -> Result<()> {
    out_tx.blocking_send(msg(worker_message::Msg::Result(BuildResult {
        build_id: build_id.into(),
        run,
        exit_code: fin.exit_code,
        usage: Some(fin.usage.into()),
        extras: fin
            .extras
            .iter()
            .map(|e| {
                let (hashes, sizes) = recipe(&e.chunks);
                Manifest {
                    build_id: String::new(),
                    store_path: e.path.clone(),
                    hashes,
                    sizes,
                    info: Some(PathInfoMsg {
                        nar_sha256: e.nar_sha256.clone(),
                        nar_size: e.nar_size,
                        references: e.references.clone(),
                        signatures: e.sigs.clone(),
                        deriver: e.deriver.clone(),
                        ca: e.ca.clone(),
                    }),
                }
            })
            .collect(),
        outputs: fin
            .outputs
            .iter()
            .map(|o| {
                let (hashes, sizes) = recipe(&o.chunks);
                Manifest {
                    build_id: String::new(),
                    store_path: o.scratch.clone(),
                    info: None,
                    hashes,
                    sizes,
                }
            })
            .collect(),
        error: fin.error.clone(),
    })))?;
    Ok(())
}

/// Answer the hub's Need: every needed chunk once, in recipe
/// order across outputs then extras, then eof. Blocking.
fn send_chunks(
    fin: &FinishedBuild,
    build_id: &str,
    mut needed: HashSet<Hash>,
    out_tx: &mpsc::Sender<WorkerMessage>,
) -> Result<()> {
    let files = fin
        .outputs
        .iter()
        .map(|o| (&o.frames_file, &o.chunks))
        .chain(fin.extras.iter().map(|e| (&e.frames_file, &e.chunks)));
    for (path, chunks) in files {
        let f = fs::File::open(path).map_err(io_ctx("opening", path))?;
        for c in chunks {
            if !needed.remove(&c.hash) {
                continue;
            }
            let mut frame = vec![0u8; c.len as usize];
            f.read_exact_at(&mut frame, c.off)
                .map_err(io_ctx("reading", path))?;
            out_tx.blocking_send(msg(worker_message::Msg::Chunk(ChunkFrame {
                build_id: build_id.into(),
                hash: c.hash.to_vec(),
                zstd: frame,
                eof: false,
            })))?;
        }
    }
    if !needed.is_empty() {
        return Err(err_msg("hub asked for chunks outside the result recipes"));
    }
    out_tx.blocking_send(msg(worker_message::Msg::Chunk(ChunkFrame {
        build_id: build_id.into(),
        eof: true,
        ..Default::default()
    })))?;
    Ok(())
}

/// Serve a NeedChunks for a finished build on a blocking thread. The
/// chunks go on the session's `bulk`, a failure on its control.
pub(in crate::worker) fn serve_chunks(
    ctx: &Arc<WorkerCtx>,
    build_id: String,
    hashes: &[u8],
    (out_tx, bulk): (mpsc::Sender<WorkerMessage>, mpsc::Sender<WorkerMessage>),
) {
    // holding the Arc keeps the reaper off the build dir
    let held = ctx
        .resumable
        .lock()
        .unwrap()
        .iter()
        .find(|(_, e)| e.build_id == build_id)
        .and_then(|(key, e)| Some((key.clone(), e.finished.clone()?, e.run)));
    let (ctx, hashes) = (ctx.clone(), hashes.to_vec());
    tokio::task::spawn_blocking(move || {
        answer_need(&ctx, held, build_id, &hashes, (&out_tx, &bulk));
    });
}

/// Send the chunks of `held` on `bulk`, or ResultGone on `out_tx` where
/// there is no result or its frames cannot be read. A result that
/// cannot be read is forgotten first, so no later assignment of its key
/// adopts it again. Any other failure leaves the result and is answered
/// as a failed build, as before. ResultGone names the run held.
fn answer_need(
    ctx: &WorkerCtx,
    held: Option<(String, Arc<FinishedBuild>, Option<RunId>)>,
    build_id: String,
    hashes: &[u8],
    (out_tx, bulk): (&mpsc::Sender<WorkerMessage>, &mpsc::Sender<WorkerMessage>),
) {
    let run = held.as_ref().and_then(|h| h.2);
    if let Some((key, fin, _)) = held {
        let res = parse_hashes(hashes)
            .and_then(|needed| send_chunks(&fin, &build_id, needed.into_iter().collect(), bulk));
        match res {
            Ok(()) => return,
            Err(Error::Io(e)) => {
                tracing::warn!(id = build_id, "sending output chunks failed: {e}");
                forget(ctx, &key, &fin);
            }
            // The request is at fault, or the session closed: the
            // result is sound and stays, answered as before.
            Err(e) => {
                let err = chain(&e);
                tracing::warn!(id = build_id, "sending output chunks failed: {err}");
                let _ = out_tx.blocking_send(msg(worker_message::Msg::Result(BuildResult {
                    build_id,
                    exit_code: 1,
                    error: format!("worker could not serve output chunks: {err}"),
                    ..Default::default()
                })));
                return;
            }
        }
    } else {
        tracing::warn!(id = build_id, "chunk request for an unknown build");
    }
    let gone = worker_message::Msg::ResultGone(ResultGone { build_id, run });
    let _ = out_tx.blocking_send(msg(gone));
}

/// Drop `fin` from the registry, with its build dir, if `key` still
/// holds it.
fn forget(ctx: &WorkerCtx, key: &str, fin: &Arc<FinishedBuild>) {
    let removed = {
        let mut map = ctx.resumable.lock().unwrap();
        let held = map.get(key).and_then(|e| e.finished.as_ref());
        held.is_some_and(|f| Arc::ptr_eq(f, fin)) && map.remove(key).is_some()
    };
    if removed {
        remove_build_dir(&fin.dir);
    }
}

/// Drop a build whose result the hub confirmed: only now is it safe
/// to forget it, a result merely handed to a dying session would
/// otherwise be lost and cost a rebuild. Matched by dedupe key (the
/// stable identity); the ack's build_id may predate a concurrent
/// resume that rotated the entry's id.
pub(in crate::worker) fn ack_delivery(ctx: &Arc<WorkerCtx>, key: &str, build_id: &str) {
    let removed = {
        let mut map = ctx.resumable.lock().unwrap();
        match map.get(key) {
            Some(e) if e.finished.is_some() => map.remove(key),
            _ => None,
        }
    };
    if let Some(e) = removed {
        remove_build_dir(&e.dir);
        tracing::info!(id = build_id, "build result acknowledged");
    }
}

/// Deliver `key`'s finished result if there is one and no other
/// delivery is running, over the session that issued its latest
/// assignment. The build is kept until the hub acknowledges the
/// result; a failed or unacknowledged delivery is retried on the next
/// assignment of the same key.
pub(in crate::worker) fn try_deliver(ctx: &Arc<WorkerCtx>, key: &str) {
    let ((build_id, run), out_tx, fin, log_tail) = {
        let mut map = ctx.resumable.lock().unwrap();
        let Some(e) = map.get_mut(key) else { return };
        if e.delivering {
            return;
        }
        let (Some(fin), Some(out_tx)) = (e.finished.clone(), e.out_tx.clone()) else {
            return;
        };
        e.delivering = true;
        ((e.build_id.clone(), e.run), out_tx, fin, e.log_tail.take())
    };
    // Flush any log replay first so the result arrives after the log.
    if let Some(t) = log_tail {
        t.stop();
    }
    let result = deliver(&fin, (&build_id, run), &out_tx);
    let mut map = ctx.resumable.lock().unwrap();
    // The ack may already have removed the entry; nothing to update then.
    if let Some(entry) = map.get_mut(key) {
        entry.delivering = false;
    }
    match result {
        Ok(()) => {
            tracing::info!(id = build_id, "build result sent, awaiting chunk request");
        }
        Err(e) => {
            tracing::warn!(
                id = build_id,
                "result delivery failed, keeping for resume: {}",
                chain(&e)
            );
        }
    }
}
