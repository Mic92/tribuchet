//! Advertised system capabilities and feature probing.

use std::env::consts;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::thread;

use super::WorkerCtx;
use crate::config::WorkerConfig;
use crate::proto::{BUILDER_RPC, BuildAssignment, CLIENT_LIMITS, SystemCaps};

/// Nix's `uid-range` system feature: a full 65536-uid range with the
/// builder as in-namespace root (containers, systemd-nspawn).
pub(super) fn requires_uid_range(a: &BuildAssignment) -> bool {
    a.required_features.iter().any(|f| f == "uid-range")
}

/// System features this worker can honor, advertised to the hub for
/// scheduling. Mirrors Nix's defaults. Emulated systems get only the
/// baseline: kvm is an x86 device to an emulated guest, and uid-range
/// and recursive-nix under emulation are untested. uid-range needs the
/// delegated cgroup that spawned agents lack. The builder opens
/// /dev/kvm as a groupless block uid, so the node must be 0666.
fn local_features(native: bool, opts: &WorkerConfig, ctx: &WorkerCtx) -> Vec<String> {
    let mut features = vec![
        "nixos-test".to_owned(),
        "benchmark".to_owned(),
        "big-parallel".to_owned(),
        // Not Nix's: a client's limits are applied on every system.
        CLIENT_LIMITS.to_owned(),
    ];
    if cfg!(target_os = "linux") && native {
        if kvm_usable(Path::new("/dev/kvm")) {
            features.push("kvm".to_owned());
        }
        if opts.spawn_agents == 0 {
            features.push("uid-range".to_owned());
        }
        // A producer's listener reaches only an attach on this host.
        if ctx.handoffs.is_some() {
            features.push(BUILDER_RPC.to_owned());
        }
    }
    if native && opts.recursive_nix {
        features.push("recursive-nix".to_owned());
    }
    features
}

fn kvm_usable(dev: &Path) -> bool {
    dev.metadata()
        .is_ok_and(|m| m.permissions().mode() & 0o006 == 0o006)
}

/// Per-system capability list for Register; native systems get the
/// full feature set, emulated ones only the baseline.
pub(super) fn system_caps(opts: &WorkerConfig, ctx: &WorkerCtx) -> Vec<SystemCaps> {
    let native = local_features(true, opts, ctx);
    let emulated = local_features(false, opts, ctx);
    opts.systems
        .iter()
        .map(|s| SystemCaps {
            system: s.clone(),
            features: if ctx.emulators.contains_key(s) {
                emulated.clone()
            } else {
                native.clone()
            },
        })
        .collect()
}

/// The CPUs this worker's builds share, for Register: the worker's
/// own, as its affinity and CPU quota allow.
pub(super) fn cores() -> Option<u32> {
    let n = thread::available_parallelism().ok()?;
    u32::try_from(n.get()).ok()
}

/// Bytes of memory this worker's builds may use, for Register: MemTotal
/// of `meminfo`, or the `memory.max` of `cgroup` where that is lower,
/// as in a container, whose /proc/meminfo shows the host's memory.
/// None where meminfo does not read, as off Linux.
pub(super) fn build_memory(meminfo: &Path, cgroup: &Path) -> Option<u64> {
    let text = fs::read_to_string(meminfo).ok()?;
    let kib = text.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kib = kib.split_whitespace().next()?.parse::<u64>().ok()?;
    let total = kib.checked_mul(1024)?;
    let max = fs::read_to_string(cgroup.join("memory.max")).ok();
    let max = max.and_then(|m| m.trim().parse::<u64>().ok());
    Some(max.map_or(total, |m| m.min(total)))
}

pub fn host_system() -> String {
    let arch = consts::ARCH;
    let os = match consts::OS {
        "macos" => "darwin",
        os => os,
    };
    format!("{arch}-{os}")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn uid_range_detection() {
        let mut a = BuildAssignment::default();
        assert!(!requires_uid_range(&a));
        a.required_features = vec!["big-parallel".into(), "uid-range".into()];
        assert!(requires_uid_range(&a));
    }

    /// The hub hands a build with a client's limit only to a worker that
    /// advertises CLIENT_LIMITS, whatever the build's system.
    #[test]
    fn client_limits_are_advertised_for_every_system() {
        let opts: WorkerConfig = toml::from_str("hub = \"x\"").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
        for native in [true, false] {
            assert!(local_features(native, &opts, &ctx).contains(&CLIENT_LIMITS.to_owned()));
        }
    }

    #[test]
    fn recursive_nix_advertised_only_when_enabled_and_native() {
        let toml =
            |body: &str| toml::from_str::<WorkerConfig>(&format!("hub = \"x\"\n{body}")).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
        let off = toml("");
        assert!(!local_features(true, &off, &ctx).contains(&"recursive-nix".to_owned()));
        assert!(!local_features(false, &off, &ctx).contains(&"recursive-nix".to_owned()));

        let on = toml("recursive-nix = true");
        assert!(local_features(true, &on, &ctx).contains(&"recursive-nix".to_owned()));
        // emulated systems must not inherit the host's recursive-nix
        assert!(!local_features(false, &on, &ctx).contains(&"recursive-nix".to_owned()));
    }

    /// MemTotal where the cgroup has no limit (no file, or `max`) or one
    /// above it; the limit where it is lower; nothing without MemTotal,
    /// without a number after it, or where its bytes do not fit.
    #[test]
    fn build_memory_is_mem_total_or_a_lower_cgroup_limit() {
        let dir = tempfile::tempdir().unwrap();
        let meminfo = dir.path().join("meminfo");
        let memory = || build_memory(&meminfo, dir.path());
        assert_eq!(memory(), None, "no meminfo");
        fs::write(&meminfo, "MemFree: 1 kB\n").unwrap();
        assert_eq!(memory(), None, "no MemTotal line");
        fs::write(&meminfo, "MemTotal:\n").unwrap();
        assert_eq!(memory(), None, "MemTotal without a figure");
        fs::write(&meminfo, "MemTotal: many kB\n").unwrap();
        assert_eq!(memory(), None, "MemTotal that is no number");
        fs::write(&meminfo, "MemTotal: 18014398509481984 kB\n").unwrap();
        assert_eq!(memory(), None, "MemTotal beyond u64 bytes");
        fs::write(&meminfo, "MemFree: 1 kB\nMemTotal:       4096 kB\n").unwrap();
        assert_eq!(memory(), Some(4 << 20), "no memory.max");
        for (max, want) in [
            ("max\n", 4 << 20),
            ("1048576\n", 1 << 20),
            ("8388608\n", 4 << 20),
        ] {
            fs::write(dir.path().join("memory.max"), max).unwrap();
            assert_eq!(memory(), Some(want), "memory.max {max:?}");
        }
    }

    /// builder-rpc-v0 is advertised where, and only where, the worker
    /// serves the handoff socket, for its native system.
    #[test]
    fn builder_rpc_v0_only_with_the_handoff_socket() {
        let opts: WorkerConfig =
            toml::from_str("hub = \"x\"\nsystems = [\"x86_64-linux\", \"aarch64-linux\"]").unwrap();
        let advertised = |handoff: bool| {
            let dir = tempfile::tempdir().unwrap();
            let mut ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
            let c = Arc::get_mut(&mut ctx).unwrap();
            c.handoffs = handoff.then(Arc::default);
            c.emulators.insert("aarch64-linux".into(), "/qemu".into());
            (system_caps(&opts, &ctx).iter())
                .map(|c| c.features.iter().any(|f| f == BUILDER_RPC))
                .collect::<Vec<_>>()
        };
        assert_eq!(advertised(true), [cfg!(target_os = "linux"), false]);
        assert_eq!(advertised(false), [false, false]);
    }
}
