//! The events of one output delivery, made again from the chunk cache
//! for a subscriber that joined after the replay buffer let go of them.

use std::sync::Arc;

use crate::chunker::{Recipe, decode_chunk};
use crate::chunkstore::PinGuard;
use crate::hub::chunkcache::ChunkCache;
use crate::proto::{OutputNar, attach_event};

/// What one delivery publishes, in this order and with nothing between:
/// each output's chunks in recipe order and its end, then each extra
/// path once it is imported.
pub(in crate::hub) struct Delivery {
    /// The number of its first event in the build's log.
    pub(super) start: usize,
    cache: Arc<ChunkCache>,
    /// Keeps the delivery's chunks in the cache.
    _pin: PinGuard,
    outputs: Vec<(String, Recipe)>,
    extras: Vec<String>,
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
            _pin: pin,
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
}
