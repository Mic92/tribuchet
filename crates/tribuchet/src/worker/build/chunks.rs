//! Worker-side chunk staging. A path dispatches to the import pool
//! once every recipe chunk sits in the store.

use std::collections::HashMap;
use std::mem;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use harmonia_store_path::StoreDir;
use tokio::sync::{mpsc, oneshot};

use super::claims::Wake;
use super::import_pool::{ImportHandle, ImportJob, ImportPool};
use super::{ActiveBuild, StagingStatus};
use crate::chunker::{Recipe, decode_chunk, parse_recipe};
use crate::chunkstore::{ChunkStore, FrameRef, Hash, PinGuard};
use crate::errors::{Result, err_ctx, err_msg};
use crate::proto::{ChunkFrame, MAX_NAR_BYTES, MAX_RESEND_ROUNDS, Manifest, Need};
use crate::store::parse_path_info;

/// A recipe entry with its frame as located at dispatch, if stored then.
pub(super) type Located = (Hash, usize, Option<FrameRef>);

pub(super) struct ChunkStaging {
    store: Arc<Mutex<ChunkStore>>,
    /// path -> ordered recipe, kept until the import succeeded
    /// staged recipe and the pin keeping its chunks until imported
    recipes: HashMap<String, (Recipe, PinGuard)>,
    /// chunk -> paths waiting on it
    waiters: HashMap<Hash, Vec<String>>,
    /// path -> distinct chunks still missing from the store
    remaining: HashMap<String, usize>,
}

impl ChunkStaging {
    pub(super) fn new(store: Arc<Mutex<ChunkStore>>) -> Self {
        Self {
            store,
            recipes: HashMap::new(),
            waiters: HashMap::new(),
            remaining: HashMap::new(),
        }
    }

    /// Register a recipe. Returns the hashes to request (not in the
    /// store, not already awaited) and whether the path is complete.
    fn add_recipe(
        &mut self,
        path: String,
        hashes: &[u8],
        sizes: &[u64],
    ) -> Result<(Vec<u8>, bool)> {
        let recipe = parse_recipe(&path, hashes, sizes)?;
        let pin = self
            .store
            .lock()
            .unwrap()
            .pin(recipe.iter().map(|(h, _)| *h));
        let need = self.await_missing(&path, &recipe);
        let ready = !self.remaining.contains_key(&path);
        self.recipes.insert(path, (recipe, pin));
        Ok((need, ready))
    }

    fn await_missing(&mut self, path: &str, recipe: &[(Hash, usize)]) -> Vec<u8> {
        let store = self.store.lock().unwrap();
        let mut need: Vec<u8> = Vec::new();
        let mut missing = 0;
        for (hash, _) in recipe {
            if store.contains(hash) {
                continue;
            }
            let waiters = self.waiters.entry(*hash).or_default();
            if waiters.is_empty() {
                need.extend_from_slice(hash);
            }
            if !waiters.iter().any(|p| p == path) {
                waiters.push(path.to_string());
                missing += 1;
            }
        }
        if missing > 0 {
            *self.remaining.entry(path.to_string()).or_default() += missing;
        }
        need
    }

    /// Paths still waiting on chunks after every Need was answered
    /// (evicted, or stored by another build without waking us):
    /// re-request what the store lacks now, report what is complete.
    fn reawait_stuck(&mut self) -> (Vec<u8>, Vec<String>) {
        self.waiters.clear();
        let stuck: Vec<String> = self.remaining.drain().map(|(p, _)| p).collect();
        let mut need = Vec::new();
        let mut ready = Vec::new();
        for path in stuck {
            let recipe = self.recipes[&path].0.clone();
            need.extend(self.await_missing(&path, &recipe));
            if !self.remaining.contains_key(&path) {
                ready.push(path);
            }
        }
        (need, ready)
    }

    /// Store one frame as received, integrity is checked at import.
    /// Returns the paths whose last missing chunk arrived.
    pub(super) fn ingest(&mut self, hash: &[u8], frame: &[u8]) -> Result<Vec<String>> {
        let hash: Hash = hash
            .try_into()
            .map_err(|_| err_msg("malformed chunk hash"))?;
        self.store
            .lock()
            .unwrap()
            .insert(hash, frame)
            .map_err(|e| err_msg(format!("chunk store write failed: {e}")))?;
        let mut ready = Vec::new();
        for path in self.waiters.remove(&hash).unwrap_or_default() {
            let left = self
                .remaining
                .get_mut(&path)
                .ok_or_else(|| err_msg("waiter without remaining count"))?;
            *left -= 1;
            if *left == 0 {
                self.remaining.remove(&path);
                ready.push(path);
            }
        }
        Ok(ready)
    }

    fn recipe(&self, path: &str) -> Result<Recipe> {
        self.recipes
            .get(path)
            .map(|(r, _)| r.clone())
            .ok_or_else(|| err_msg(format!("no recipe for ready path {path}")))
    }

    /// A recipe with its frames located now, on the session thread, so
    /// the import's feed need not look them up behind a store write.
    fn located(&self, recipe: Recipe) -> Vec<Located> {
        let mut store = self.store.lock().unwrap();
        let locate = |(hash, size): (Hash, usize)| (hash, size, store.peek(&hash));
        recipe.into_iter().map(locate).collect()
    }

    pub(super) fn forget_path(&mut self, path: &str) {
        self.recipes.remove(path);
    }
}

impl ActiveBuild {
    pub(super) fn need(&mut self, paths: Vec<String>, hashes: Vec<u8>) -> Option<Need> {
        if paths.is_empty() && hashes.is_empty() {
            return None;
        }
        if !hashes.is_empty() {
            self.needs_outstanding += 1;
        }
        Some(Need {
            build_id: self.assignment.build_id.clone(),
            paths,
            hashes,
        })
    }

    pub(in crate::worker) fn feed_manifest(
        &mut self,
        m: &Manifest,
    ) -> Result<(Option<Need>, StagingStatus)> {
        let hashes = self.take_manifest(m)?;
        let need = self.need(Vec::new(), hashes);
        Ok((need, self.try_complete()))
    }

    /// A manifest for a pending path: dispatch it if complete, else
    /// return the chunk hashes to request.
    pub(super) fn take_manifest(&mut self, m: &Manifest) -> Result<Vec<u8>> {
        if !self.pending.contains(&m.store_path) {
            if self.tolerated(&m.store_path) {
                return Ok(Vec::new());
            }
            return Err(err_msg(format!(
                "hub sent a manifest for unrequested path {}",
                m.store_path
            )));
        }
        let info = m
            .info
            .as_ref()
            .ok_or_else(|| err_msg(format!("manifest for {} lacks path info", m.store_path)))?;
        if info.nar_size > MAX_NAR_BYTES {
            return Err(err_msg(format!(
                "input {} exceeds the {MAX_NAR_BYTES} byte NAR limit",
                m.store_path
            )));
        }
        let parsed = parse_path_info(&m.store_path, info)
            .map_err(err_ctx(format!("path info for {}", m.store_path)))?;
        self.infos.insert(m.store_path.clone(), parsed);
        let (hashes, ready) = self
            .chunks
            .add_recipe(m.store_path.clone(), &m.hashes, &m.sizes)?;
        if ready {
            self.start_chunk_import(&m.store_path)?;
        }
        Ok(hashes)
    }

    /// Put imported-but-failed paths back to pending and await their
    /// chunks again: forgotten ones are re-requested, paths still
    /// complete dispatch right away.
    pub(super) fn restage(&mut self, paths: Vec<String>) -> Result<Option<Need>> {
        let mut hashes = Vec::new();
        let mut ready = Vec::new();
        for path in paths {
            let recipe = self.chunks.recipe(&path)?;
            hashes.extend(self.chunks.await_missing(&path, &recipe));
            if !self.chunks.remaining.contains_key(&path) {
                ready.push(path.clone());
            }
            self.pending.insert(path);
        }
        for path in ready {
            self.start_chunk_import(&path)?;
        }
        Ok(self.need(Vec::new(), hashes))
    }

    pub(in crate::worker) fn feed_chunk(
        &mut self,
        c: &ChunkFrame,
    ) -> Result<(Option<Need>, StagingStatus)> {
        let mut need = None;
        if c.eof {
            self.needs_outstanding = self
                .needs_outstanding
                .checked_sub(1)
                .ok_or_else(|| err_msg("chunk eof without a Need"))?;
            if self.needs_outstanding == 0 && !self.chunks.remaining.is_empty() {
                let (hashes, ready) = self.chunks.reawait_stuck();
                if !hashes.is_empty() {
                    if self.resend_rounds >= MAX_RESEND_ROUNDS {
                        return Err(err_msg("input chunks keep going missing"));
                    }
                    self.resend_rounds += 1;
                    tracing::warn!(chunks = hashes.len() / 32, "chunks lost, requesting again");
                }
                for p in ready {
                    self.start_chunk_import(&p)?;
                }
                need = self.need(Vec::new(), hashes);
            }
        } else {
            for p in self.chunks.ingest(&c.hash, &c.zstd)? {
                self.start_chunk_import(&p)?;
            }
        }
        Ok((need, self.try_complete()))
    }

    /// The daemon rejects an import with an invalid reference, so a
    /// complete path is parked until every reference is an input.
    fn start_chunk_import(&mut self, path: &str) -> Result<()> {
        let mut queue = vec![path.to_string()];
        while let Some(path) = queue.pop() {
            if self.unstaged_ref(&path)?.is_some() {
                self.parked.insert(path);
                continue;
            }
            self.dispatch_import(&path)?;
            queue.extend(self.parked.drain());
        }
        Ok(())
    }

    pub(super) fn retry_parked(&mut self) -> Result<()> {
        for p in mem::take(&mut self.parked) {
            self.start_chunk_import(&p)?;
        }
        Ok(())
    }

    fn unstaged_ref(&self, path: &str) -> Result<Option<String>> {
        let store_dir = StoreDir::default();
        for r in &self.infos[path].info.references {
            let r = store_dir.display(r).to_string();
            if r == path || self.inputs.contains(&r) {
                continue;
            }
            if self.pending.contains(&r)
                || self.imports.contains_key(&r)
                || self.waits.contains_key(&r)
            {
                return Ok(Some(r));
            }
            return Err(err_msg(format!(
                "reference {r} of {path} is outside the input closure"
            )));
        }
        Ok(None)
    }

    fn dispatch_import(&mut self, path: &str) -> Result<()> {
        let recipe = self.chunks.recipe(path)?;
        if !self.pending.remove(path) {
            return Err(err_msg(format!("chunk-ready path {path} was not pending")));
        }
        let info = self.infos[path].clone();
        let (result_tx, result) = oneshot::channel();
        let wake = Wake {
            build_id: self.assignment.build_id.clone(),
            path: path.to_string(),
        };
        let jobs = self.ctx.import_jobs;
        let pool = self.pool.get_or_insert_with(|| ImportPool::spawn(jobs));
        pool.job_tx
            .send(ImportJob {
                info,
                store: self.chunks.store.clone(),
                recipe: self.chunks.located(recipe),
                result: result_tx,
                wake: (self.wake.clone(), wake),
            })
            .map_err(|_| err_msg("import pool gone"))?;
        self.imports
            .insert(path.to_string(), ImportHandle { result });
        Ok(())
    }
}

/// Stream a recipe's chunks, decompressed and verified, to the import.
/// Returns the chunks found corrupt or missing, after forgetting them
/// in the store so a retry requests them again.
pub(super) fn feed_import(
    store: &Mutex<ChunkStore>,
    recipe: &[Located],
    tx: &mpsc::Sender<Bytes>,
) -> Vec<Hash> {
    let mut bad = Vec::new();
    for (hash, size, located) in recipe {
        let Some(raw) = read_verified(store, located.as_ref(), hash, *size) else {
            tracing::warn!(chunk = hex::encode(hash), "stored chunk corrupt or missing");
            store.lock().unwrap().forget(hash);
            bad.push(*hash);
            continue;
        };
        // One bad chunk dooms the import. Keep checking the rest so a
        // single retry covers them all, but stop feeding.
        if bad.is_empty() && tx.blocking_send(raw.into()).is_err() {
            break;
        }
    }
    bad
}

fn read_verified(
    store: &Mutex<ChunkStore>,
    located: Option<&FrameRef>,
    hash: &Hash,
    size: usize,
) -> Option<Vec<u8>> {
    let decode = |f: &FrameRef| decode_chunk(&f.read().ok()?, hash, size).ok();
    // The dispatch's frame is stale once its chunk was forgotten and
    // stored again, so a miss there is looked up before it counts.
    located.and_then(decode).or_else(|| {
        // A guard in the read's statement would live through the read.
        let stored = store.lock().unwrap().peek(hash)?;
        decode(&stored)
    })
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;
    use crate::chunkstore::probe;
    use zstd::bulk::compress;

    #[test]
    fn feed_import_forgets_corrupt_and_missing_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let store = Mutex::new(ChunkStore::open(dir.path().to_path_buf(), 1 << 20).unwrap());
        let good = b"good chunk".to_vec();
        let good_hash: Hash = *blake3::hash(&good).as_bytes();
        let liar: Hash = [7; 32];
        let missing: Hash = [9; 32];
        {
            let mut s = store.lock().unwrap();
            s.insert(good_hash, &compress(&good, 3).unwrap()).unwrap();
            s.insert(liar, &compress(b"not what the hash says", 3).unwrap())
                .unwrap();
        }
        let recipe = [
            (good_hash, good.len(), None),
            (liar, 22, None),
            (missing, 1, None),
        ];
        let (tx, mut rx) = mpsc::channel(8);
        let bad = feed_import(&store, &recipe, &tx);
        assert_eq!(bad, vec![liar, missing]);
        assert_eq!(rx.try_recv().unwrap().as_ref(), good.as_slice());
        assert!(rx.try_recv().is_err());
        let s = store.lock().unwrap();
        assert!(s.contains(&good_hash));
        assert!(!s.contains(&liar));
    }

    /// The import feeds read each frame after releasing the store lock,
    /// so a feed's read stalls neither the other feeds nor the session
    /// loop, which takes the same lock to store arriving chunks.
    #[test]
    fn feed_import_reads_frames_without_the_store_lock() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Mutex::new(
            ChunkStore::open(dir.path().to_path_buf(), 1 << 20).unwrap(),
        ));
        let data = b"a staged chunk".to_vec();
        let hash: Hash = *blake3::hash(&data).as_bytes();
        store
            .lock()
            .unwrap()
            .insert(hash, &compress(&data, 3).unwrap())
            .unwrap();
        let s = store.clone();
        let lock_free_at_read = probe::record(move || s.try_lock().is_ok());
        let (tx, mut rx) = mpsc::channel(8);
        assert!(feed_import(&store, &[(hash, data.len(), None)], &tx).is_empty());
        assert_eq!(rx.try_recv().unwrap().as_ref(), data.as_slice());
        assert_eq!(
            *lock_free_at_read.borrow(),
            [true],
            "the frame was read while holding the store lock"
        );
    }

    /// A dispatched import carries its frames, so its feed takes no lock
    /// the session holds across file I/O while it stores a chunk. A
    /// store call that dies inside its pack write poisons what it holds.
    #[test]
    fn feed_import_shares_no_lock_with_the_sessions_store_io() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Mutex::new(
            ChunkStore::open(dir.path().to_path_buf(), 1 << 20).unwrap(),
        ));
        let mut staging = ChunkStaging::new(store.clone());
        let data = b"a staged chunk".to_vec();
        let hash: Hash = *blake3::hash(&data).as_bytes();
        let path = "/nix/store/p";
        staging.add_recipe(path.into(), &hash, &[14]).unwrap();
        let ready = staging.ingest(&hash, &compress(&data, 3).unwrap());
        assert_eq!(ready.unwrap(), [path]);
        let recipe = staging.located(staging.recipe(path).unwrap());
        probe::record(|| panic!("dies inside a pack write"));
        let store_call = AssertUnwindSafe(|| staging.ingest(&[1; 32], b"frame").is_ok());
        assert!(catch_unwind(store_call).is_err());
        probe::record(|| true);
        let (tx, mut rx) = mpsc::channel(8);
        let fed = catch_unwind(AssertUnwindSafe(|| feed_import(&store, &recipe, &tx)));
        assert_eq!(
            fed.ok(),
            Some(Vec::new()),
            "the feed took the lock the session held across file I/O"
        );
        assert_eq!(rx.try_recv().unwrap().as_ref(), data.as_slice());
    }

    /// A frame located at dispatch goes stale when another feed forgot
    /// its corrupt chunk and the hub sent it again. The feed then reads
    /// the stored copy and does not forget it.
    #[test]
    fn feed_import_reads_the_stored_copy_past_a_stale_frame() {
        let dir = tempfile::tempdir().unwrap();
        let store = Mutex::new(ChunkStore::open(dir.path().to_path_buf(), 1 << 20).unwrap());
        let data = b"a staged chunk".to_vec();
        let hash: Hash = *blake3::hash(&data).as_bytes();
        let stale = {
            let mut s = store.lock().unwrap();
            s.insert(hash, &compress(b"not what the hash says", 3).unwrap())
                .unwrap();
            let stale = s.peek(&hash);
            s.forget(&hash);
            s.insert(hash, &compress(&data, 3).unwrap()).unwrap();
            stale
        };
        assert!(stale.is_some());
        let (tx, mut rx) = mpsc::channel(8);
        assert!(feed_import(&store, &[(hash, data.len(), stale)], &tx).is_empty());
        assert_eq!(rx.try_recv().unwrap().as_ref(), data.as_slice());
        assert!(store.lock().unwrap().contains(&hash));
    }
}
