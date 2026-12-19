//! TOML configuration for the long-running services (hub, worker).
//!
//! The services take a single `--config` path instead of command-line
//! flags so that a unit restart picks up settings changes without
//! editing the unit.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::thread;

use serde::Deserialize;

use crate::netpolicy::NetPolicy;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("reading config file {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("parsing config file {path}")]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
}

/// How the worker listener authenticates peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Auth {
    /// Mutual TLS against the `tribuchet ca` root (default).
    #[default]
    Mtls,
    /// No TLS; identity comes from tailscaled's LocalAPI `whois`.
    /// Transport security is the WireGuard tunnel.
    Tailscale,
}

pub fn load<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, Error> {
    let text = fs::read_to_string(path).map_err(|source| Error::Read {
        path: path.to_path_buf(),
        source,
    })?;
    toml::from_str(&text).map_err(|source| Error::Parse {
        path: path.to_path_buf(),
        source,
    })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct HubConfig {
    /// Worker authentication mode.
    #[serde(default)]
    pub auth: Auth,
    /// Unix socket `tribuchet attach` connects to.
    #[serde(default = "default_hub_socket")]
    pub socket: PathBuf,
    /// gRPC listen address for workers.
    #[serde(default = "default_hub_listen")]
    pub listen: String,
    /// Directory with the CA material and the hub TLS key pair.
    #[serde(default = "default_hub_config_dir")]
    pub config_dir: PathBuf,
    /// Seconds a build waits for a platform we expect a worker to
    /// (re)serve before declining (lets a patched Nix fall back to a
    /// local build). Covers the startup re-registration window and a
    /// worker's reconnect window; a never-seen platform declines at
    /// once.
    #[serde(default = "default_worker_grace_secs")]
    pub worker_grace_secs: u64,
    /// Optional address (e.g. 127.0.0.1:7438) for the Prometheus
    /// metrics endpoint; disabled when unset.
    #[serde(default)]
    pub metrics_listen: Option<String>,
    /// tailscaled LocalAPI socket (auth = tailscale).
    #[serde(default = "default_tailscale_socket")]
    pub tailscale_socket: PathBuf,
    /// When set, only nodes carrying one of these ACL tags may
    /// register as a worker (auth = tailscale).
    #[serde(default)]
    pub tailscale_allowed_tags: Vec<String>,
    /// When set, the hub rewrites a nix.conf fragment (the
    /// external-builders and max-jobs settings) whenever the
    /// connected-worker set changes, so a local nix-daemon offloads to
    /// whatever systems are available right now.
    #[serde(default)]
    pub nix_config: Option<NixConfig>,
    /// Disk budget for the staging chunk cache.
    #[serde(default = "default_chunk_cache_bytes")]
    pub chunk_cache_bytes: u64,
    /// Cache directory override. Defaults to XDG_CACHE_HOME/tribuchet.
    #[serde(default)]
    pub chunk_cache_dir: Option<PathBuf>,
}

fn default_chunk_cache_bytes() -> u64 {
    10 << 30
}

/// XDG_CACHE_HOME/tribuchet/chunks with the usual ~/.cache fallback.
pub fn default_chunk_cache_dir() -> PathBuf {
    let base = env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".cache")))
        .unwrap_or_else(|| PathBuf::from("/var/cache"));
    base.join("tribuchet").join("chunks")
}

/// A hub-maintained nix.conf fragment. A local nix.conf `include`s the
/// path; a systemd path unit watching it restarts nix-daemon to apply
/// changes (in-flight build children survive the restart).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct NixConfig {
    /// File the fragment is written to.
    pub path: PathBuf,
    /// external-builders `program`: the attach shim nix runs.
    pub attach_program: PathBuf,
    /// Percent to scale summed worker capacity by for the emitted
    /// max-jobs (200 = 2x). Oversubscription keeps every worker's queue
    /// fed regardless of the system mix nix admits into its single
    /// global slot pool, and hides the per-build dispatch round trip.
    #[serde(default = "default_oversubscribe_percent")]
    pub oversubscribe_percent: u32,
    /// Hard ceiling on the emitted max-jobs. Bounds the local-build
    /// burst if every worker vanishes and offloaded builds fall back
    /// to local execution.
    #[serde(default = "default_max_jobs_cap")]
    pub max_jobs_cap: u32,
}

fn default_oversubscribe_percent() -> u32 {
    200
}
fn default_max_jobs_cap() -> u32 {
    256
}

fn default_hub_socket() -> PathBuf {
    "/run/tribuchet/hub.sock".into()
}
fn default_hub_listen() -> String {
    "0.0.0.0:7437".into()
}
fn default_hub_config_dir() -> PathBuf {
    "/etc/tribuchet".into()
}
fn default_worker_grace_secs() -> u64 {
    30
}
fn default_tailscale_socket() -> PathBuf {
    "/var/run/tailscale/tailscaled.sock".into()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct WorkerConfig {
    /// Hub gRPC address, e.g. https://hub.example.org:7437 (mTLS) or
    /// http://hub:7437 (tailscale).
    pub hub: String,
    /// Hub authentication mode; must match the hub.
    #[serde(default)]
    pub auth: Auth,
    #[serde(default = "default_state_dir")]
    pub state_dir: PathBuf,
    /// Systems this worker builds for (default: host system).
    #[serde(default)]
    pub systems: Vec<String>,
    /// Explicit native system features to advertise, overriding the
    /// auto-detected defaults (`nixos-test`, `benchmark`, `big-parallel`,
    /// `kvm`, `uid-range`, `recursive-nix`).
    #[serde(default)]
    pub features: Option<Vec<String>>,
    /// Extra native system features appended to the advertised feature
    /// set (e.g. `["adreno-630"]`, `["cuda"]`).
    #[serde(default)]
    pub extra_features: Vec<String>,
    /// System features a derivation must require to be scheduled on this
    /// worker (mirrors Nix's mandatory-features; also advertised in
    /// `features`).
    #[serde(default)]
    pub mandatory_features: Vec<String>,
    /// Extra host paths bind-mounted into the Linux sandbox, using Nix's
    /// `extra-sandbox-paths` syntax: `/path`, `/path?` (optional),
    /// `/dst=/src`, or `/dst=/src?`. Device nodes (and `/dev` directories)
    /// are bound with device access; other files and directories are bound
    /// read-only, with `/nix/store` closures mounted automatically.
    #[serde(default)]
    pub extra_sandbox_paths: Vec<String>,
    #[serde(default = "default_ca_cert")]
    pub ca_cert: PathBuf,
    #[serde(default = "default_cert")]
    pub cert: PathBuf,
    #[serde(default = "default_key")]
    pub key: PathBuf,
    /// Kill builds running longer than this many seconds.
    #[serde(default = "default_build_timeout")]
    pub build_timeout_secs: u64,
    /// Kill builds producing no log output for this many seconds
    /// (Nix's max-silent-time); 0 disables.
    #[serde(default)]
    pub max_silent_time_secs: u64,
    /// Kill builds whose log exceeds this many bytes (Nix's
    /// max-log-size); 0 disables.
    #[serde(default)]
    pub max_log_size: u64,
    /// Static shell bound at /bin/sh inside the sandbox (Linux),
    /// e.g. a busybox sh; without it #!/bin/sh shebangs fail.
    #[serde(default)]
    pub sandbox_bin_sh: Option<PathBuf>,
    /// memory.max for each build's cgroup (Linux; needs a delegated
    /// cgroup, e.g. systemd Delegate=yes). Unlimited when unset.
    #[serde(default)]
    pub build_memory_max_bytes: Option<u64>,
    /// Concurrent build slots.
    #[serde(default = "default_max_jobs")]
    pub max_jobs: u32,
    /// Parallel nix-daemon connections importing staged input NARs.
    #[serde(default = "default_import_jobs")]
    pub import_jobs: u32,
    /// Disk budget for the input chunk store (dedup of staged NARs
    /// across builds).
    #[serde(default = "default_chunk_store_bytes")]
    pub chunk_store_bytes: u64,
    /// Emulated systems: system -> path of a static emulator binary
    /// (Linux, kernel 6.7+).
    #[serde(default)]
    pub emulate: BTreeMap<String, PathBuf>,
    /// Flow policy for the fixed-output build network: ordered
    /// allow/deny rules on destination address, protocol and port,
    /// evaluated when a build opens an outbound connection.
    #[serde(default)]
    pub fod_network: NetPolicy,
    /// Advertise the `recursive-nix` system feature so the hub routes
    /// derivations using it here. Requires the patched Nix on the
    /// client side (see `nix/patches/`).
    #[serde(default)]
    pub recursive_nix: bool,
    /// Confine builds with a Seatbelt profile (macOS only).
    #[serde(default)]
    pub sandbox: bool,
    /// Sockets of the per-uid build agents, one per pool user. The
    /// agent count bounds concurrent builds.
    #[serde(default)]
    pub agent_sockets: Vec<PathBuf>,
    /// Directory whose `*.sock` entries are appended to agent-sockets at
    /// startup, for hosts that size the agent count at boot.
    #[serde(default)]
    pub agent_sockets_dir: Option<PathBuf>,
    /// Number of agents the worker spawns and supervises itself, for
    /// hosts without systemd-managed agent units such as containers.
    /// Mutually exclusive with agent-sockets.
    #[serde(default)]
    pub spawn_agents: u32,
    /// First uid used by spawned agents. Agent i runs as uid base+i-1
    /// and maps the 65536-uid block starting at base+i*65536. Needs a
    /// root worker. Required on Linux. On macOS builds share the
    /// worker uid if unset.
    #[serde(default)]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub agent_uid_base: Option<u32>,
}

impl WorkerConfig {
    /// Override the TLS paths from `TRIBUCHET_CA_CERT`, `TRIBUCHET_CERT`
    /// and `TRIBUCHET_KEY`, e.g. for keys delivered by systemd
    /// `LoadCredential`.
    pub fn apply_env_overrides(&mut self) {
        for (var, field) in [
            ("TRIBUCHET_CA_CERT", &mut self.ca_cert),
            ("TRIBUCHET_CERT", &mut self.cert),
            ("TRIBUCHET_KEY", &mut self.key),
        ] {
            if let Some(v) = env::var_os(var) {
                *field = PathBuf::from(v);
            }
        }
    }
}

fn default_state_dir() -> PathBuf {
    "/var/lib/tribuchet/worker".into()
}
fn default_ca_cert() -> PathBuf {
    "/var/lib/tribuchet/tls/ca.crt".into()
}
fn default_cert() -> PathBuf {
    "/var/lib/tribuchet/tls/worker.crt".into()
}
fn default_key() -> PathBuf {
    "/var/lib/tribuchet/tls/worker.key".into()
}
fn default_build_timeout() -> u64 {
    24 * 3600
}
fn default_import_jobs() -> u32 {
    4
}
fn default_chunk_store_bytes() -> u64 {
    10 << 30
}
fn default_max_jobs() -> u32 {
    thread::available_parallelism()
        .ok()
        .and_then(|n| u32::try_from(n.get()).ok())
        .unwrap_or(1)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_overrides_tls_paths() {
        let mut cfg: WorkerConfig = toml::from_str("hub = \"https://hub:7437\"").unwrap();
        // SAFETY: test-only; no other thread reads the environment here.
        unsafe { env::set_var("TRIBUCHET_KEY", "/run/credentials/w/worker-key") };
        cfg.apply_env_overrides();
        unsafe { env::remove_var("TRIBUCHET_KEY") };
        assert_eq!(cfg.key, PathBuf::from("/run/credentials/w/worker-key"));
        assert_eq!(cfg.cert, default_cert());
    }

    #[test]
    fn worker_defaults_and_emulate_map() {
        let cfg: WorkerConfig = toml::from_str(
            r#"
            hub = "https://hub:7437"
            max-jobs = 2

            [emulate]
            aarch64-linux = "/nix/store/x-qemu/bin/qemu-aarch64"
            "#,
        )
        .unwrap();
        assert_eq!(cfg.hub, "https://hub:7437");
        assert_eq!(cfg.max_jobs, 2);
        assert_eq!(cfg.build_timeout_secs, 24 * 3600);
        assert_eq!(cfg.state_dir, PathBuf::from("/var/lib/tribuchet/worker"));
        assert_eq!(
            cfg.emulate.get("aarch64-linux"),
            Some(&PathBuf::from("/nix/store/x-qemu/bin/qemu-aarch64"))
        );
    }

    #[test]
    fn sandbox_defaults_off() {
        let parse =
            |body: &str| toml::from_str::<WorkerConfig>(&format!("hub = \"x\"\n{body}")).unwrap();
        assert!(!parse("").sandbox);
        assert!(parse("sandbox = true").sandbox);
    }

    #[test]
    fn worker_custom_features_and_sandbox_paths() {
        let cfg: WorkerConfig = toml::from_str(
            r#"
            hub = "http://hub:7437"
            features = ["big-parallel"]
            extra-features = ["adreno-630"]
            mandatory-features = ["adreno-630"]
            extra-sandbox-paths = ["/dev/kgsl-3d0?", "/dev/dri/renderD128?", "/run/opengl-driver/lib?"]
            "#,
        )
        .unwrap();
        assert_eq!(cfg.features, Some(vec!["big-parallel".to_owned()]));
        assert_eq!(cfg.extra_features, vec!["adreno-630".to_owned()]);
        assert_eq!(cfg.mandatory_features, vec!["adreno-630".to_owned()]);
        assert_eq!(
            cfg.extra_sandbox_paths,
            vec![
                "/dev/kgsl-3d0?".to_owned(),
                "/dev/dri/renderD128?".to_owned(),
                "/run/opengl-driver/lib?".to_owned(),
            ]
        );
    }

    #[test]
    fn unknown_keys_are_rejected() {
        let err = toml::from_str::<HubConfig>("max-jobs = 2").unwrap_err();
        assert!(err.to_string().contains("max-jobs"), "{err}");
    }
}
