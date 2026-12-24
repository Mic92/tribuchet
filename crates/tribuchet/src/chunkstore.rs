//! Log-structured chunk cache with S3-FIFO eviction, shared by hub
//! and worker. Never a source of truth: losing a chunk costs a
//! re-transfer, the daemon's NAR-hash check backstops correctness.
//!
//! S3-FIFO because cold stagings are one-hit-wonder scans that would
//! evict the hot working set under LRU. Its FIFO queues merge with
//! append-only pack files (queue order = pack order): eviction
//! retires the oldest pack with one unlink, and only re-hit chunks
//! are ever copied forward.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::io;
use std::mem;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

mod pack;

use pack::PackWriter;

/// BLAKE3 of the uncompressed chunk bytes.
pub type Hash = [u8; 32];

/// A located frame, read without holding the store lock.
pub struct FrameRef {
    file: Arc<File>,
    offset: u64,
    len: u32,
}

impl FrameRef {
    /// A read error is a miss, like `get`.
    pub fn read(&self) -> io::Result<Vec<u8>> {
        pack::read_frame(&self.file, self.offset, self.len)
    }
}

const SMALL_FRACTION: u64 = 10;
const FREQ_MAX: u8 = 3;

/// Ghosts are an admission hint: a truncated-key collision at worst
/// promotes one cold chunk, so 8 bytes suffice.
fn ghost_key(hash: &Hash) -> u64 {
    u64::from_le_bytes(hash[..8].try_into().expect("hash is 32 bytes"))
}

#[derive(Clone, Copy, PartialEq)]
enum Queue {
    Small,
    Main,
}

struct Entry {
    pack: u64,
    offset: u64,
    len: u32,
    freq: u8,
}

pub struct ChunkStore {
    dir: PathBuf,
    budget: u64,
    seal_bytes: u64,
    map: HashMap<Hash, Entry>,
    /// sealed pack id -> file size
    packs: HashMap<u64, u64>,
    /// Lazily opened read handles, dropped with their pack. The Arc
    /// keeps an evicted pack readable for in-flight FrameRefs.
    readers: HashMap<u64, Arc<File>>,
    small: VecDeque<u64>,
    main: VecDeque<u64>,
    /// Packs not worth evicting until a pin drops.
    parked: VecDeque<u64>,
    active_small: Option<PackWriter>,
    active_main: Option<PackWriter>,
    small_bytes: u64,
    main_bytes: u64,
    ghost: VecDeque<u64>,
    ghost_set: HashSet<u64>,
    pins: Arc<Mutex<Pins>>,
    next_id: u64,
}

#[derive(Default)]
struct Pins {
    counts: HashMap<Hash, u32>,
    /// A hash lost its last pin since the last eviction.
    released: bool,
}

/// Keeps a set of hashes exempt from eviction while alive.
pub struct PinGuard {
    pins: Arc<Mutex<Pins>>,
    hashes: Vec<Hash>,
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        let mut pins = self.pins.lock().unwrap();
        for h in &self.hashes {
            if let Some(n) = pins.counts.get_mut(h) {
                *n -= 1;
                if *n == 0 {
                    pins.counts.remove(h);
                    pins.released = true;
                }
            }
        }
    }
}

impl ChunkStore {
    pub fn open(dir: PathBuf, budget: u64) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        // 64 MiB packs for small budgets keep eviction fine-grained.
        let seal_bytes = (budget / 16).clamp(4 << 20, 256 << 20);
        let mut store = Self {
            dir,
            budget,
            seal_bytes,
            map: HashMap::new(),
            packs: HashMap::new(),
            readers: HashMap::new(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            parked: VecDeque::new(),
            active_small: None,
            active_main: None,
            small_bytes: 0,
            main_bytes: 0,
            ghost: VecDeque::new(),
            ghost_set: HashSet::new(),
            pins: Arc::default(),
            next_id: 0,
        };
        store.load()?;
        Ok(store)
    }

    /// Everything on disk loads into main with freq 0.
    fn load(&mut self) -> io::Result<()> {
        let mut ids: Vec<u64> = Vec::new();
        for e in fs::read_dir(&self.dir)? {
            let name = e?.file_name();
            // Only names the store itself writes.
            if let Some(name) = name.to_str()
                && let Some((hex, ext)) = name.split_once('.')
                && let Ok(id) = u64::from_str_radix(hex, 16)
                && name == format!("{id:016x}.{ext}")
                && matches!(ext, "pack" | "idx" | "idx.tmp")
            {
                // A crash can leave an index without its pack. A new
                // pack of that id would be read through it.
                self.next_id = self.next_id.max(id + 1);
                if ext == "pack" {
                    ids.push(id);
                } else if !pack::pack_path(&self.dir, id).exists() {
                    let _ = fs::remove_file(self.dir.join(name));
                }
            }
        }
        ids.sort_unstable();
        for id in ids {
            let entries = match pack::load_index(&self.dir, id) {
                Ok(entries) => entries,
                Err(e) if e.kind() == io::ErrorKind::NotFound => pack::recover(&self.dir, id)?,
                Err(e) => return Err(e),
            };
            let size = fs::metadata(pack::pack_path(&self.dir, id))?.len();
            for (hash, offset, len) in entries {
                self.map.insert(
                    hash,
                    Entry {
                        pack: id,
                        offset,
                        len,
                        freq: 0,
                    },
                );
            }
            self.packs.insert(id, size);
            self.main.push_back(id);
            self.main_bytes += size;
        }
        Ok(())
    }

    /// Existence only. No frequency bump, so probing for a Need
    /// does not fake reuse.
    pub fn contains(&self, hash: &Hash) -> bool {
        self.map.contains_key(hash)
    }

    /// Drop a chunk found corrupt or unreadable. The bytes stay dead in
    /// their pack until eviction. On reopen the pack index resurrects
    /// the entry, and the next import check forgets it again.
    pub fn forget(&mut self, hash: &Hash) {
        self.map.remove(hash);
    }

    /// Locate a frame for reading outside the store lock: the pread
    /// dominates get() and would otherwise convoy concurrent callers.
    pub fn locate(&mut self, hash: &Hash) -> Option<FrameRef> {
        let entry = self.map.get_mut(hash)?;
        entry.freq = (entry.freq + 1).min(FREQ_MAX);
        self.peek(hash)
    }

    pub fn peek(&mut self, hash: &Hash) -> Option<FrameRef> {
        let entry = self.map.get(hash)?;
        let (pack, offset, len) = (entry.pack, entry.offset, entry.len);
        let file = self.reader(pack).ok()?.clone();
        Some(FrameRef { file, offset, len })
    }

    /// Exempt `hashes` (present or admitted later) from eviction until
    /// the guard drops.
    pub fn pin(&self, hashes: impl IntoIterator<Item = Hash>) -> PinGuard {
        let hashes: Vec<Hash> = hashes.into_iter().collect();
        let mut pins = self.pins.lock().unwrap();
        for h in &hashes {
            *pins.counts.entry(*h).or_default() += 1;
        }
        drop(pins);
        PinGuard {
            pins: self.pins.clone(),
            hashes,
        }
    }

    /// Admit one zstd frame. A ghost hit goes straight to main.
    pub fn insert(&mut self, hash: Hash, frame: &[u8]) -> io::Result<()> {
        if self.map.contains_key(&hash) {
            return Ok(());
        }
        let queue = if self.ghost_remove(&hash) {
            Queue::Main
        } else {
            Queue::Small
        };
        let entry = self.append(queue, &hash, frame, 0)?;
        self.map.insert(hash, entry);
        // The chunk is stored, whatever becomes of the rest.
        if let Err(e) = self.seal_full(queue).and_then(|()| self.evict()) {
            tracing::warn!(error = %e, "chunk store cannot seal or evict a pack");
        }
        self.trim_ghost();
        Ok(())
    }

    fn append(&mut self, queue: Queue, hash: &Hash, frame: &[u8], freq: u8) -> io::Result<Entry> {
        let (dir, next_id) = (&self.dir, &mut self.next_id);
        let writer = match queue {
            Queue::Small => &mut self.active_small,
            Queue::Main => &mut self.active_main,
        };
        if writer.is_none() {
            let id = *next_id;
            *next_id += 1;
            *writer = Some(PackWriter::create(dir, id)?);
        }
        let w = writer.as_mut().unwrap();
        let before = w.len;
        let offset = w.append(hash, frame)?;
        let (pack, grown) = (w.id, w.len - before);
        match queue {
            Queue::Small => self.small_bytes += grown,
            Queue::Main => self.main_bytes += grown,
        }
        Ok(Entry {
            pack,
            offset,
            len: u32::try_from(frame.len()).expect("append checked the frame size"),
            freq,
        })
    }

    fn seal_full(&mut self, queue: Queue) -> io::Result<()> {
        let writer = match queue {
            Queue::Small => &self.active_small,
            Queue::Main => &self.active_main,
        };
        match writer {
            Some(w) if w.len >= self.seal_bytes => self.seal(queue),
            _ => Ok(()),
        }
    }

    /// A pack that fails here goes on without an index, so a restart
    /// checks each of its frames.
    fn seal(&mut self, queue: Queue) -> io::Result<()> {
        let writer = match queue {
            Queue::Small => &mut self.active_small,
            Queue::Main => &mut self.active_main,
        };
        let Some(w) = writer.take() else {
            return Ok(());
        };
        let (id, size) = (w.id, w.len);
        let sealed = w.seal(&self.dir);
        self.enqueue(queue, id, size);
        sealed
    }

    fn enqueue(&mut self, queue: Queue, id: u64, size: u64) {
        self.packs.insert(id, size);
        match queue {
            Queue::Small => self.small.push_back(id),
            Queue::Main => self.main.push_back(id),
        }
    }

    /// Down to the budget, or until pinned chunks fill at least half
    /// of every sealed pack in main.
    fn evict(&mut self) -> io::Result<()> {
        if mem::take(&mut self.pins.lock().unwrap().released) {
            self.main.append(&mut self.parked);
        }
        while self.small_bytes + self.main_bytes > self.budget {
            if self.small_bytes > self.budget / SMALL_FRACTION {
                if self.small.is_empty() {
                    self.seal(Queue::Small)?;
                }
                if let Some(id) = self.small.pop_front() {
                    self.retire(id, Queue::Small)
                        .inspect_err(|_| self.small.push_back(id))?;
                    continue;
                }
            }
            // With packs parked the active one fills up first, or each
            // chunk would get a pack of its own.
            if self.main.is_empty() && self.parked.is_empty() {
                self.seal(Queue::Main)?;
            }
            let Some(id) = self.main.pop_front() else {
                // Only parked packs, a little small data and the
                // active pack left.
                break;
            };
            self.retire(id, Queue::Main)
                .inspect_err(|_| self.main.push_back(id))?;
        }
        Ok(())
    }

    /// Bytes of a pack's chunks that are pinned, and that are only hot.
    fn weigh(&self, id: u64, entries: &[(Hash, u64, u32)]) -> (u64, u64) {
        let pins = self.pins.lock().unwrap();
        let (mut pinned, mut hot) = (0, 0);
        for (hash, offset, len) in entries {
            if let Some(e) = self.map.get(hash)
                && (e.pack, e.offset) == (id, *offset)
            {
                let bytes = pack::HEADER + u64::from(*len);
                if pins.counts.contains_key(hash) {
                    pinned += bytes;
                } else if e.freq > 0 {
                    hot += bytes;
                }
            }
        }
        (pinned, hot)
    }

    /// Evict one pack: small survivors (freq > 0) promote to main,
    /// the rest leave a ghost. Main survivors are copied forward with
    /// freq - 1 (S3-FIFO reinsertion as log compaction). A pack moves
    /// as it is if a copy would free nothing, or less than its pinned
    /// chunks weigh. After an error the pack holds what was not copied,
    /// and can be tried again.
    fn retire(&mut self, id: u64, queue: Queue) -> io::Result<()> {
        let entries = pack::load_index(&self.dir, id).unwrap_or_else(|_| {
            let owned = self.map.iter().filter(|(_, e)| e.pack == id);
            owned.map(|(h, e)| (*h, e.offset, e.len)).collect()
        });
        let size = self.packs[&id];
        let (pinned, hot) = self.weigh(id, &entries);
        let freed = size.saturating_sub(pinned + hot);
        if freed < pinned || (freed == 0 && hot > 0) {
            if queue == Queue::Small {
                self.small_bytes -= size;
                self.main_bytes += size;
            } else if hot == 0 {
                self.parked.push_back(id);
                return Ok(());
            } else {
                for (hash, ..) in &entries {
                    if let Some(e) = self.map.get_mut(hash)
                        && e.pack == id
                    {
                        e.freq = e.freq.saturating_sub(1);
                    }
                }
            }
            self.main.push_back(id);
            return Ok(());
        }
        let mut copies = Vec::new();
        let mut copied = Ok(());
        for (hash, offset, len) in entries {
            // Promotion rewrites entry.pack. Only current owners count.
            let Some(entry) = self.map.get(&hash) else {
                continue;
            };
            if (entry.pack, entry.offset) != (id, offset) {
                continue;
            }
            // PinGuard::drop waits for this lock, so no I/O under it.
            let pinned = self.pins.lock().unwrap().counts.contains_key(&hash);
            if entry.freq == 0 && !pinned {
                self.map.remove(&hash);
                if queue == Queue::Small {
                    self.ghost_push(hash);
                }
                continue;
            }
            let freq = match queue {
                Queue::Small => entry.freq,
                Queue::Main => entry.freq.saturating_sub(1),
            };
            let frame = self.frame(id, offset, len);
            if !pinned && frame.as_ref().is_err_and(pack::is_lost) {
                self.map.remove(&hash);
                continue;
            }
            match frame.and_then(|f| self.append(Queue::Main, &hash, &f, freq)) {
                Ok(copy) => copies.push((hash, copy)),
                Err(e) => {
                    copied = Err(e);
                    break;
                }
            }
        }
        // Fsync survivors before the map gives up their source, so a
        // crash never loses a chunk the map claims to have.
        if !copies.is_empty() {
            self.seal_full(Queue::Main)?;
            if let Some(w) = &self.active_main
                && let Err(e) = w.sync()
            {
                // Another fsync would pass and prove nothing.
                let (id, size) = (w.id, w.len);
                self.active_main = None;
                self.enqueue(Queue::Main, id, size);
                return Err(e);
            }
            self.map.extend(copies);
        }
        copied?;
        if let Err(e) = fs::remove_file(pack::pack_path(&self.dir, id))
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(e);
        }
        let _ = fs::remove_file(pack::index_path(&self.dir, id));
        self.readers.remove(&id);
        self.packs.remove(&id);
        match queue {
            Queue::Small => self.small_bytes -= size,
            Queue::Main => self.main_bytes -= size,
        }
        Ok(())
    }

    fn frame(&mut self, pack: u64, offset: u64, len: u32) -> io::Result<Vec<u8>> {
        let file = self.reader(pack)?.clone();
        pack::read_frame(&file, offset, len).inspect_err(|_| {
            self.readers.remove(&pack);
        })
    }

    fn reader(&mut self, pack: u64) -> io::Result<&Arc<File>> {
        if !self.readers.contains_key(&pack) {
            self.readers
                .insert(pack, Arc::new(pack::open_pack(&self.dir, pack)?));
        }
        Ok(self.readers.get(&pack).expect("just inserted"))
    }

    fn ghost_push(&mut self, hash: Hash) {
        let key = ghost_key(&hash);
        if self.ghost_set.insert(key) {
            self.ghost.push_back(key);
        }
    }

    fn ghost_remove(&mut self, hash: &Hash) -> bool {
        // Lazy removal: the queue entry stays and is skipped at trim.
        self.ghost_set.remove(&ghost_key(hash))
    }

    fn trim_ghost(&mut self) {
        let cap = self.map.len().max(1024);
        while self.ghost.len() > cap {
            let key = self.ghost.pop_front().unwrap();
            self.ghost_set.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests;
