//! The events of one output delivery, made again from the chunk cache
//! for a subscriber that joined after the replay buffer let go of them.

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use crate::chunker::{Recipe, decode_chunk};
use crate::chunkstore::PinGuard;
use crate::hub::chunkcache::ChunkCache;
use crate::proto::{OutputNar, attach_event};

/// How long after its build ends a client catching up can count on the
/// outputs staying in the hub's cache; without it, a client reading at
/// its own pace would keep them pinned. Not measured. Past it the
/// catch-up goes on while the chunks last, else the client resubmits.
pub(super) const CATCH_UP_PIN: Duration = Duration::from_mins(10);

/// What one delivery publishes, in this order and with nothing between:
/// each output's chunks in recipe order and its end, then each extra
/// path once it is imported.
pub(in crate::hub) struct Delivery {
    /// The number of its first event in the build's log.
    pub(super) start: usize,
    cache: Arc<ChunkCache>,
    /// Keeps the delivery's chunks in the cache until CATCH_UP_PIN after
    /// the build ends.
    pub(super) pin: Mutex<Option<PinGuard>>,
    outputs: Vec<(String, Recipe)>,
    extras: Vec<String>,
}

/// Release a finished build's outputs from the cache's pin once
/// CATCH_UP_PIN has passed, whoever still holds them.
pub(super) async fn unpin_after(delivery: Weak<Delivery>) {
    tokio::time::sleep(CATCH_UP_PIN).await;
    if let Some(delivery) = delivery.upgrade() {
        drop(delivery.pin.lock().unwrap().take());
    }
}

impl Delivery {
    pub(in crate::hub) fn new(
        cache: Arc<ChunkCache>,
        pin: PinGuard,
        outputs: Vec<(String, Recipe)>,
        extras: Vec<String>,
    ) -> Self {
        Self {
            start: 0,
            cache,
            pin: Mutex::new(Some(pin)),
            outputs,
            extras,
        }
    }

    /// Its event number `i`. None past its end and for a chunk the cache
    /// does not give back as the recipe names it. Reads a file.
    pub(super) fn event(&self, mut i: usize) -> Option<attach_event::Event> {
        for (path, recipe) in &self.outputs {
            if i > recipe.len() {
                i -= recipe.len() + 1;
                continue;
            }
            let mut out = OutputNar {
                store_path: path.clone(),
                zstd_nar_chunk: Vec::new(),
                eof: i == recipe.len(),
            };
            if let Some((hash, size)) = recipe.get(i) {
                let frame = self.cache.locate(hash)?.read().ok()?;
                decode_chunk(&frame, hash, *size).ok()?;
                out.zstd_nar_chunk = frame;
            }
            return Some(attach_event::Event::Output(out));
        }
        self.extras
            .get(i)
            .cloned()
            .map(attach_event::Event::AddedPath)
    }

    /// The output its event `i` is of; None for an extra path.
    pub(super) fn path(&self, mut i: usize) -> Option<&str> {
        for (path, recipe) in &self.outputs {
            if i <= recipe.len() {
                return Some(path);
            }
            i -= recipe.len() + 1;
        }
        None
    }
}
