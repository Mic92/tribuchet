//! Hub chunk cache for staging fan-out: without it the hub
//! re-compresses the shared base paths for every worker and build.
//! Cached chunks ship as their stored zstd frame. Only chunks seen
//! at least twice are admitted, so one-off leaf paths never fill it.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::path::PathBuf;
use std::sync::Mutex;

use std::collections::HashMap;
use std::sync::Arc;
use std::thread;

use tokio::sync::{mpsc, oneshot};
use tokio::task::spawn_blocking;
use zstd::bulk::compress;

use crate::chunker::Chunk;
use crate::chunkstore::{ChunkStore, FrameRef, Hash, PinGuard};
use crate::errors::{Result, err_ctx};

/// Bound on remembered first-sightings, ~16 MB of RAM.
const SEEN_CAP: usize = 256 * 1024;

/// Bound on cached recipes. Store paths are immutable, so entries
/// never invalidate, only age out.
const RECIPE_CAP: usize = 64 * 1024;

/// Ordered (hash, uncompressed size) chunk list of one NAR.
pub type Recipe = Arc<Vec<(Hash, u64)>>;

enum Disposition {
    /// A stored frame, read outside the cache lock. A failed read
    /// degrades to shipping the chunk inside the run.
    Cached(FrameRef),
    /// Seen before: compress individually and hand the frame to
    /// `insert`.
    Admit,
    /// First sighting: ship inside the current run frame.
    FirstSeen,
}

pub struct ChunkCache {
    chunks: Arc<Chunks>,
    recipes: Mutex<Recipes>,
}

/// The store's lock is held across disk I/O, so only closures off the
/// runtime get to see this (`ChunkCache::on_pool` and `on_thread`).
pub struct Chunks(Mutex<Inner>);

struct Inner {
    store: ChunkStore,
    seen: VecDeque<Hash>,
    seen_set: HashSet<Hash>,
}

#[derive(Default)]
struct Recipes {
    /// keyed with the nar_sha256 it was computed for
    by_path: HashMap<String, (Vec<u8>, Recipe)>,
    order: VecDeque<String>,
}

impl Chunks {
    /// None if the chunk is gone or unreadable.
    pub fn read(&self, hash: &Hash) -> Option<Vec<u8>> {
        let frame = self.0.lock().unwrap().store.locate(hash)?;
        frame.read().ok()
    }

    pub fn insert(&self, hash: Hash, frame: &[u8]) -> io::Result<()> {
        self.0.lock().unwrap().store.insert(hash, frame)
    }
}

impl Inner {
    fn classify(&mut self, hash: &Hash) -> Disposition {
        if let Some(frame) = self.store.locate(hash) {
            return Disposition::Cached(frame);
        }
        if self.seen_set.remove(hash) {
            return Disposition::Admit;
        }
        self.seen_set.insert(*hash);
        self.seen.push_back(*hash);
        while self.seen.len() > SEEN_CAP {
            let old = self.seen.pop_front().unwrap();
            self.seen_set.remove(&old);
        }
        Disposition::FirstSeen
    }
}

impl ChunkCache {
    pub fn open(dir: PathBuf, budget: u64) -> io::Result<Self> {
        Ok(Self {
            chunks: Arc::new(Chunks(Mutex::new(Inner {
                store: ChunkStore::open(dir, budget)?,
                seen: VecDeque::new(),
                seen_set: HashSet::new(),
            }))),
            recipes: Mutex::default(),
        })
    }

    pub async fn on_pool<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Chunks) -> T + Send + 'static,
    ) -> Result<T> {
        let chunks = self.chunks.clone();
        spawn_blocking(move || f(&chunks))
            .await
            .map_err(err_ctx("chunk cache task panicked"))
    }

    /// For an `f` that waits for a peer: enough of those would use up
    /// the pool. Starts at once, awaited or not.
    pub fn on_thread<T: Send + 'static>(
        &self,
        name: &str,
        f: impl FnOnce(&Chunks) -> T + Send + 'static,
    ) -> Result<impl Future<Output = Result<T>>> {
        let chunks = self.chunks.clone();
        let (tx, rx) = oneshot::channel();
        thread::Builder::new()
            .name(name.into())
            .spawn(move || drop(tx.send(f(&chunks))))
            .map_err(err_ctx("starting a chunk cache thread"))?;
        Ok(async { rx.await.map_err(err_ctx("chunk cache thread panicked")) })
    }

    /// Pin `hashes` and return those not cached, each once, in order.
    pub async fn pin_missing(&self, mut hashes: Vec<Hash>) -> Result<(PinGuard, Vec<Hash>)> {
        self.on_pool(move |chunks| {
            let store = &mut chunks.0.lock().unwrap().store;
            let pin = store.pin(hashes.iter().copied());
            let mut missing = HashSet::new();
            hashes.retain(|h| store.locate(h).is_none() && missing.insert(*h));
            (pin, hashes)
        })
        .await
    }

    /// Send the frame of every hash to `tx`, or none unless all are
    /// cached. Stops at a failed read. Waits for the worker on the pool,
    /// but a session serves one Need at a time.
    pub fn send_all(&self, hashes: HashSet<Hash>, tx: mpsc::Sender<(Hash, Vec<u8>)>) {
        let chunks = self.chunks.clone();
        spawn_blocking(move || {
            let frames: Option<Vec<(Hash, FrameRef)>> = {
                let store = &mut chunks.0.lock().unwrap().store;
                let locate = |h| store.locate(&h).map(|f| (h, f));
                hashes.into_iter().map(locate).collect()
            };
            for (hash, frame) in frames.unwrap_or_default() {
                let Ok(frame) = frame.read() else { break };
                if tx.blocking_send((hash, frame)).is_err() {
                    break;
                }
            }
        });
    }

    /// The cached frame if there is one, else compress, admitting to
    /// the cache on second sighting.
    pub async fn frame_for(&self, chunk: Chunk) -> Result<(Hash, Vec<u8>)> {
        self.on_pool(move |chunks| {
            let seen = chunks.0.lock().unwrap().classify(&chunk.hash);
            let admit = match seen {
                Disposition::Cached(fref) => match fref.read() {
                    Ok(frame) => return Ok((chunk.hash, frame)),
                    Err(_) => false,
                },
                Disposition::FirstSeen => false,
                Disposition::Admit => true,
            };
            let frame = compress(&chunk.data, 3).map_err(err_ctx("compressing chunk"))?;
            if admit {
                // only loses future hits
                if let Err(e) = chunks.insert(chunk.hash, &frame) {
                    tracing::warn!(error = %e, "chunk cache write failed");
                }
            }
            Ok((chunk.hash, frame))
        })
        .await?
    }

    pub fn has_recipe(&self, store_path: &str) -> bool {
        let recipes = self.recipes.lock().unwrap();
        recipes.by_path.contains_key(store_path)
    }

    pub fn recipe(&self, store_path: &str, nar_sha256: &[u8]) -> Option<Recipe> {
        let recipes = self.recipes.lock().unwrap();
        let (h, r) = recipes.by_path.get(store_path)?;
        (h == nar_sha256).then(|| r.clone())
    }

    pub fn store_recipe(&self, store_path: String, nar_sha256: Vec<u8>, recipe: Recipe) {
        let mut recipes = self.recipes.lock().unwrap();
        if recipes
            .by_path
            .insert(store_path.clone(), (nar_sha256, recipe))
            .is_none()
        {
            recipes.order.push_back(store_path);
        }
        while recipes.order.len() > RECIPE_CAP {
            let old = recipes.order.pop_front().unwrap();
            recipes.by_path.remove(&old);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn recipe_is_bound_to_nar_hash() {
        let dir = tempfile::tempdir().unwrap();
        let c = ChunkCache::open(dir.path().to_path_buf(), 1 << 20).unwrap();
        let r: Recipe = Arc::new(vec![([1; 32], 5)]);
        c.store_recipe("/nix/store/p".into(), vec![1], r.clone());
        assert!(c.recipe("/nix/store/p", &[1]).is_some());
        assert!(c.recipe("/nix/store/p", &[2]).is_none());
    }
}
