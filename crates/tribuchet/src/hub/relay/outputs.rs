//! Output delivery: ask the worker for the recipe chunks the cache
//! lacks, then assemble each NAR from cache frames plus arriving
//! chunks, verifying every chunk's BLAKE3 against the recipe.

use std::collections::{BTreeMap, HashSet};

use harmonia_store_path_info::ValidPathInfo;
use tokio::sync::mpsc;
use tonic::Status;

use super::extras::{ExtraImport, start_extra};
use super::{msg_name, send};
use crate::chunker::{Recipe, decode_chunk, parse_recipe};
use crate::chunkstore::{Hash, PinGuard};
use crate::errors::{Result, err_ctx, err_msg};
use crate::hub::chunkcache::Chunks;
use crate::hub::state::{HubState, Job};
use crate::proto::{
    HubMessage, Manifest, Need, OutputNar, attach_event, hub_message, worker_message,
};
use crate::store::parse_path_info;

pub(super) struct Announced {
    store_path: String,
    recipe: Recipe,
}

impl Announced {
    fn new(store_path: String, hashes: &[u8], sizes: &[u64]) -> Result<Self> {
        let recipe = parse_recipe(&store_path, hashes, sizes)?;
        Ok(Self { store_path, recipe })
    }
}

/// Checked to be exactly the requested set: a missing output is a
/// build failure, an extra one would let a worker plant arbitrary
/// store paths on the client.
pub(super) fn verify_set(
    reported: Vec<Manifest>,
    requested: &BTreeMap<String, String>,
) -> Result<Vec<Announced>> {
    let mut out = Vec::with_capacity(reported.len());
    let mut seen = HashSet::new();
    for o in reported {
        if !requested.values().any(|r| *r == o.store_path) || !seen.insert(o.store_path.clone()) {
            return Err(err_msg(format!(
                "worker result contains unrequested output {}",
                o.store_path
            )));
        }
        out.push(Announced::new(o.store_path, &o.hashes, &o.sizes)?);
    }
    if let Some(missing) = requested.values().find(|r| !seen.contains(*r)) {
        return Err(err_msg(format!(
            "worker result is missing output {missing}"
        )));
    }
    Ok(out)
}

pub(super) fn parse_extras(reported: Vec<Manifest>) -> Result<Vec<(Announced, ValidPathInfo)>> {
    reported
        .into_iter()
        .map(|e| {
            let announced = Announced::new(e.store_path.clone(), &e.hashes, &e.sizes)?;
            let msg = e.info.ok_or_else(|| err_msg("extra without PathInfo"))?;
            let info =
                parse_path_info(&e.store_path, &msg).map_err(err_ctx("parsing extra PathInfo"))?;
            // The import reads the NAR size; chunks past it would go unread.
            if e.sizes.iter().sum::<u64>() != info.info.nar_size {
                return Err(err_msg(format!(
                    "recipe of extra {} does not add up to its NAR size",
                    e.store_path
                )));
            }
            Ok((announced, info))
        })
        .collect()
}

/// Chunks arrive in the order `send_chunks` on the worker emits them:
/// recipe order across outputs then extras, each needed hash once.
/// Runs on a thread of its own. Its waits end with the build: `run_job`'s
/// return drops the frames' receiver and the worker's sender.
struct ChunkSource {
    needed: HashSet<Hash>,
    _pin: PinGuard,
    in_rx: mpsc::Receiver<worker_message::Msg>,
}

impl ChunkSource {
    fn relay(
        mut self,
        chunks: &Chunks,
        recipe: &[(Hash, usize)],
        tx: &mpsc::Sender<Vec<u8>>,
    ) -> Result<()> {
        for (hash, size) in recipe {
            let frame = self.get(chunks, hash, *size)?;
            tx.blocking_send(frame)
                .map_err(|_| err_msg("output delivery ended early"))?;
        }
        match self.recv()? {
            worker_message::Msg::Chunk(c) if c.eof => Ok(()),
            other => Err(err_msg(format!(
                "expected end of output chunks, got {}",
                msg_name(&other)
            ))),
        }
    }

    /// The chunk's zstd frame, plaintext verified against the recipe.
    /// The delivery's hashes are pinned, so repeats read back from the
    /// cache.
    fn get(&mut self, chunks: &Chunks, hash: &Hash, size: usize) -> Result<Vec<u8>> {
        let frame = if self.needed.remove(hash) {
            let frame = self.receive(hash)?;
            decode_chunk(&frame, hash, size).map_err(err_ctx("output chunk"))?;
            chunks
                .insert(*hash, &frame)
                .map_err(|e| err_msg(format!("caching output chunk: {e}")))?;
            frame
        } else {
            let frame = chunks
                .read(hash)
                .ok_or_else(|| err_msg("pinned output chunk missing from the cache"))?;
            decode_chunk(&frame, hash, size).map_err(err_ctx("cached output chunk"))?;
            frame
        };
        Ok(frame)
    }

    fn recv(&mut self) -> Result<worker_message::Msg> {
        self.in_rx
            .blocking_recv()
            .ok_or_else(|| err_msg("worker disconnected or went silent"))
    }

    fn receive(&mut self, hash: &Hash) -> Result<Vec<u8>> {
        let c = match self.recv()? {
            worker_message::Msg::Chunk(c) if !c.eof => c,
            other => {
                return Err(err_msg(format!(
                    "expected output chunk, got {}",
                    msg_name(&other)
                )));
            }
        };
        if c.hash != hash[..] {
            return Err(err_msg("worker sent output chunks out of recipe order"));
        }
        Ok(c.zstd)
    }
}

pub(super) async fn deliver_outputs(
    state: &HubState,
    job: &Job,
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: mpsc::Receiver<worker_message::Msg>,
    outputs: Vec<Announced>,
    extras: Vec<(Announced, ValidPathInfo)>,
) -> Result<()> {
    let cache = &*state.chunks;
    let all: Recipe = outputs
        .iter()
        .chain(extras.iter().map(|(a, _)| a))
        .flat_map(|a| a.recipe.iter().copied())
        .collect();
    let (pin, missing) = cache
        .pin_missing(all.iter().map(|(h, _)| *h).collect())
        .await?;
    tracing::debug!(
        id = job.id,
        needed = missing.len(),
        "requesting output chunks"
    );
    send(
        out_tx,
        hub_message::Msg::Need(Need {
            build_id: job.id.clone(),
            hashes: missing.concat(),
            paths: Vec::new(),
        }),
    )
    .await?;
    let src = ChunkSource {
        needed: missing.into_iter().collect(),
        _pin: pin,
        in_rx,
    };
    let (tx, mut frames) = mpsc::channel(1);
    let relay = cache.on_thread("trib-deliver", move |chunks| src.relay(chunks, &all, &tx))?;
    for a in &outputs {
        for _ in &a.recipe {
            let Some(frame) = frames.recv().await else {
                return relay.await?;
            };
            job.replay
                .publish(attach_event::Event::Output(OutputNar {
                    store_path: a.store_path.clone(),
                    zstd_nar_chunk: frame,
                    eof: false,
                }))
                .await;
        }
        job.replay
            .publish(attach_event::Event::Output(OutputNar {
                store_path: a.store_path.clone(),
                zstd_nar_chunk: Vec::new(),
                eof: true,
            }))
            .await;
    }
    for (a, info) in extras {
        let ExtraImport { tx, task } = start_extra(state, info);
        for _ in &a.recipe {
            let Some(frame) = frames.recv().await else {
                return relay.await?;
            };
            if tx.send(frame.into()).await.is_err() {
                break;
            }
        }
        drop(tx);
        // The daemon checks nar_sha256 against the bytes it imported.
        task.await??;
        job.replay
            .publish(attach_event::Event::AddedPath(a.store_path))
            .await;
    }
    drop(frames);
    relay.await?
}
