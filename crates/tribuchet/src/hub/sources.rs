//! What a build consumes by content: its derivation's content-addressed
//! direct inputs, the input sources and the outputs of its input
//! derivations that are content-addressed (sources, as `builtins.path`
//! copies, but those `builtins.storePath` gives; fixed outputs, as
//! fetches give). Builds of one name that read other files this way
//! can run for very different times; the running time learned to
//! follow a build (placement/follows.rs) takes its runs by them.
//!
//! build.json names no derivation and its inputPaths are the inputs'
//! closure, not the inputs; the hub's daemon knows both: the derivation
//! whose output the build writes (QueryValidDerivers), its references
//! (its sources and input derivations), each input derivation's outputs
//! (QueryDerivationOutputMap), and which of those it consumes, those in
//! inputPaths, are content-addressed (their path info's `ca`).

use std::collections::HashSet;
use std::path::Path;

use harmonia_store_path::{StoreDir, StorePath};
use harmonia_store_remote::{DaemonStore as _, PooledConnectionGuard};
use sha2::{Digest, Sha256};

use super::state::HubState;
use crate::proto::{BuildRequest, BuildUsage};

/// What the lookup asks of a store; None where it does not say.
pub(in crate::hub) trait Store {
    /// The derivations whose output is `path`.
    async fn derivers(&mut self, path: &str) -> Option<Vec<String>>;
    /// `path`'s references, and whether it is content-addressed.
    async fn info(&mut self, path: &str) -> Option<(Vec<String>, bool)>;
    /// The outputs of derivation `drv` that the store knows a path of.
    async fn outputs(&mut self, drv: &str) -> Option<Vec<String>>;
}

/// The digest of the content-addressed direct inputs of `req`'s
/// derivation, sorted: None where it has none, or where `store` does not
/// say (an output already valid is no derivation's in build.json: Nix
/// gives the build a scratch path then).
pub(in crate::hub) async fn sources(store: &mut impl Store, req: &BuildRequest) -> Option<String> {
    let out = req
        .outputs
        .get("out")
        .or_else(|| req.outputs.values().next())?;
    // Of several, the first the store names: an output path is one
    // derivation's but where two give it alike.
    let drv = store.derivers(out).await?.into_iter().next()?;
    let (references, _) = store.info(&drv).await?;
    let consumed: HashSet<&str> = req.input_paths.iter().map(String::as_str).collect();
    let mut found = Vec::new();
    for r in references {
        // A source named *.drv is asked as a derivation; the store
        // does not say, so the build has no digest.
        if Path::new(&r).extension().is_none_or(|e| e != "drv") {
            // A source, unless `builtins.storePath` made it one.
            if store.info(&r).await?.1 {
                found.push(r);
            }
            continue;
        }
        for o in store.outputs(&r).await? {
            // An output the build does not consume need not be valid.
            if consumed.contains(o.as_str()) && store.info(&o).await?.1 {
                found.push(o);
            }
        }
    }
    found.sort_unstable();
    (!found.is_empty()).then(|| hex::encode(Sha256::digest(found.join("\n"))))
}

/// The hub's daemon as a Store, on one connection.
struct Daemon(PooledConnectionGuard, StoreDir);

impl Daemon {
    fn parse(&self, path: &str) -> Option<StorePath> {
        self.1.parse(path).ok()
    }

    fn shown(&self, path: &StorePath) -> String {
        self.1.display(path).to_string()
    }
}

impl Store for Daemon {
    async fn derivers(&mut self, path: &str) -> Option<Vec<String>> {
        let p = self.parse(path)?;
        let found = self.0.execute(|c| c.query_valid_derivers(&p)).await.ok()?;
        Some(found.iter().map(|d| self.shown(d)).collect())
    }

    async fn info(&mut self, path: &str) -> Option<(Vec<String>, bool)> {
        let p = self.parse(path)?;
        let info = self.0.execute(|c| c.query_path_info(&p)).await.ok()??;
        let references = info.references.iter().map(|r| self.shown(r)).collect();
        Some((references, info.ca.is_some()))
    }

    async fn outputs(&mut self, drv: &str) -> Option<Vec<String>> {
        let p = self.parse(drv)?;
        let map = (self.0)
            .execute(|c| c.query_derivation_output_map(&p))
            .await
            .ok()?;
        Some(map.values().flatten().map(|o| self.shown(o)).collect())
    }
}

/// A run of `req` that succeeded and was delivered, measured as
/// `usage`: learned by the digest of its sources from the hub's
/// daemon, which it waits on as staging's queries do.
pub(in crate::hub) async fn learn(state: &HubState, req: &BuildRequest, usage: &BuildUsage) {
    let sources = of(state, req).await;
    state.used.follow(req, usage, sources.as_deref());
}

/// `req`'s sources digest: None where it has none, or the daemon
/// knows none or takes no connection; the run is then learned by its
/// name alone.
async fn of(state: &HubState, req: &BuildRequest) -> Option<String> {
    let conn = state.daemon_pool.acquire().await;
    let conn = conn.inspect_err(|e| tracing::warn!("no content-addressed inputs read: {e}"));
    sources(&mut Daemon(conn.ok()?, StoreDir::default()), req).await
}

#[cfg(test)]
#[path = "sources/tests.rs"]
mod tests;
