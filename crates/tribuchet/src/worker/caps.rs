//! Advertised system capabilities and feature probing.

use std::env::consts;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

use super::WorkerCtx;
use crate::config::WorkerConfig;
use crate::proto::{BuildAssignment, NETWORK, SystemCaps};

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
fn local_features(native: bool, opts: &WorkerConfig) -> Vec<String> {
    let mut features = vec![
        "nixos-test".to_owned(),
        "benchmark".to_owned(),
        "big-parallel".to_owned(),
    ];
    if cfg!(target_os = "linux") && native {
        if kvm_usable(Path::new("/dev/kvm")) {
            features.push("kvm".to_owned());
        }
        if opts.spawn_agents == 0 {
            features.push("uid-range".to_owned());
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
    caps_of(opts, &|s| ctx.emulators.contains_key(s), ctx.fod_isolation)
}

/// system_caps of a worker that emulates the systems `emulated` says,
/// and, whatever the system, NETWORK where a build with network gets a
/// network of its own (`fod_isolation`).
fn caps_of(
    opts: &WorkerConfig,
    emulated: &dyn Fn(&str) -> bool,
    fod_isolation: bool,
) -> Vec<SystemCaps> {
    let [native, foreign] = [true, false].map(|is_native| {
        let mut features = local_features(is_native, opts);
        if fod_isolation {
            features.push(NETWORK.to_owned());
        }
        features
    });
    opts.systems
        .iter()
        .map(|s| SystemCaps {
            system: s.clone(),
            features: if emulated(s.as_str()) {
                foreign.clone()
            } else {
                native.clone()
            },
        })
        .collect()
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
    use super::*;

    /// NETWORK is advertised for every system, emulated or not, just
    /// where a build with network gets a network of its own.
    #[test]
    fn network_is_advertised_where_a_build_with_network_gets_its_own() {
        let opts: WorkerConfig =
            toml::from_str("hub = \"x\"\nsystems = [\"x86_64-linux\", \"aarch64-linux\"]").unwrap();
        let advertised = |fod_isolation| {
            let caps = caps_of(&opts, &|s| s == "aarch64-linux", fod_isolation);
            caps.iter()
                .map(|c| c.features.contains(&NETWORK.to_owned()))
                .collect::<Vec<_>>()
        };
        assert_eq!(advertised(true), [true, true]);
        assert_eq!(advertised(false), [false, false]);
    }

    #[test]
    fn uid_range_detection() {
        let mut a = BuildAssignment::default();
        assert!(!requires_uid_range(&a));
        a.required_features = vec!["big-parallel".into(), "uid-range".into()];
        assert!(requires_uid_range(&a));
    }

    #[test]
    fn recursive_nix_advertised_only_when_enabled_and_native() {
        let toml =
            |body: &str| toml::from_str::<WorkerConfig>(&format!("hub = \"x\"\n{body}")).unwrap();
        let off = toml("");
        assert!(!local_features(true, &off).contains(&"recursive-nix".to_owned()));
        assert!(!local_features(false, &off).contains(&"recursive-nix".to_owned()));

        let on = toml("recursive-nix = true");
        assert!(local_features(true, &on).contains(&"recursive-nix".to_owned()));
        // emulated systems must not inherit the host's recursive-nix
        assert!(!local_features(false, &on).contains(&"recursive-nix".to_owned()));
    }
}
