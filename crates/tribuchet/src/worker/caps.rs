//! Advertised system capabilities and feature probing.

use std::collections::HashMap;
use std::env::consts;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use super::WorkerCtx;
use crate::config::WorkerConfig;
use crate::errors::{Result, err_msg};
use crate::proto::{BuildAssignment, SystemCaps};

/// Nix's `uid-range` system feature: a full 65536-uid range with the
/// builder as in-namespace root (containers, systemd-nspawn).
pub(super) fn requires_uid_range(a: &BuildAssignment) -> bool {
    a.required_features.iter().any(|f| f == "uid-range")
}

fn push_unique(dst: &mut Vec<String>, items: &[String]) {
    for item in items {
        if !dst.iter().any(|existing| existing == item) {
            dst.push(item.clone());
        }
    }
}

/// Reject invalid feature names and contradictions with runtime
/// toggles at worker startup, before connecting to the hub.
pub(super) fn validate_features(opts: &WorkerConfig) -> Result<()> {
    for (field, list) in [
        ("features", opts.features.as_deref().unwrap_or(&[])),
        ("extra-features", &opts.extra_features),
        ("mandatory-features", &opts.mandatory_features),
    ] {
        for f in list {
            if f.is_empty() || f.chars().any(char::is_whitespace) {
                return Err(err_msg(format!(
                    "invalid feature {f:?} in {field}: must be non-empty without whitespace"
                )));
            }
        }
    }
    let advertised = local_features(true, opts);
    let has_recursive = advertised.iter().any(|f| f == "recursive-nix");
    if has_recursive && !opts.recursive_nix {
        return Err(err_msg(
            "feature \"recursive-nix\" requires recursive-nix = true",
        ));
    }
    if opts.recursive_nix && !has_recursive {
        return Err(err_msg(
            "recursive-nix = true conflicts with explicit features omitting \"recursive-nix\"",
        ));
    }
    if !cfg!(target_os = "linux") && advertised.iter().any(|f| f == "uid-range") {
        return Err(err_msg(
            "feature \"uid-range\" is only supported on Linux workers",
        ));
    }
    if !opts.mandatory_features.is_empty() && !opts.emulate.is_empty() {
        return Err(err_msg(
            "mandatory-features cannot be combined with emulate (emulated systems cannot satisfy native mandatory features)",
        ));
    }
    Ok(())
}

/// System features this worker can honor, advertised to the hub for
/// scheduling. Mirrors Nix's defaults unless overridden via `features`,
/// then appends `extra-features` and `mandatory-features` on native
/// systems. Emulated systems get only the baseline: kvm is an x86
/// device to an emulated guest, and uid-range/recursive-nix under
/// emulation are untested.
fn local_features(native: bool, opts: &WorkerConfig) -> Vec<String> {
    if !native {
        return vec![
            "nixos-test".to_owned(),
            "benchmark".to_owned(),
            "big-parallel".to_owned(),
        ];
    }
    let mut features = if let Some(explicit) = &opts.features {
        let mut out = Vec::with_capacity(explicit.len());
        push_unique(&mut out, explicit);
        out
    } else {
        let mut out = vec![
            "nixos-test".to_owned(),
            "benchmark".to_owned(),
            "big-parallel".to_owned(),
        ];
        if cfg!(target_os = "linux") {
            if kvm_usable(Path::new("/dev/kvm")) {
                out.push("kvm".to_owned());
            }
            // uid-range needs the delegated cgroup that spawned agents lack.
            if opts.spawn_agents == 0 {
                out.push("uid-range".to_owned());
            }
        }
        if opts.recursive_nix {
            out.push("recursive-nix".to_owned());
        }
        out
    };
    push_unique(&mut features, &opts.extra_features);
    push_unique(&mut features, &opts.mandatory_features);
    features
}

fn mandatory_features(opts: &WorkerConfig) -> Vec<String> {
    let mut out = Vec::with_capacity(opts.mandatory_features.len());
    push_unique(&mut out, &opts.mandatory_features);
    out
}

/// The builder opens /dev/kvm as a groupless block uid, so the node
/// must be 0666.
fn kvm_usable(dev: &Path) -> bool {
    dev.metadata()
        .is_ok_and(|m| m.permissions().mode() & 0o006 == 0o006)
}

/// Per-system capability list for Register; native systems get the
/// full feature set (plus mandatory features), emulated ones only the
/// baseline. When mandatory features are configured, emulated systems
/// are omitted so general-purpose emulated builds cannot land on a
/// dedicated worker.
pub(super) fn system_caps(opts: &WorkerConfig, ctx: &WorkerCtx) -> Vec<SystemCaps> {
    system_caps_for(opts, &ctx.emulators)
}

fn system_caps_for(opts: &WorkerConfig, emulators: &HashMap<String, PathBuf>) -> Vec<SystemCaps> {
    let native = local_features(true, opts);
    let emulated = local_features(false, opts);
    let mandatory = mandatory_features(opts);
    opts.systems
        .iter()
        .filter(|s| mandatory.is_empty() || !emulators.contains_key(*s))
        .map(|s| {
            let is_emulated = emulators.contains_key(s);
            SystemCaps {
                system: s.clone(),
                features: if is_emulated {
                    emulated.clone()
                } else {
                    native.clone()
                },
                mandatory_features: if is_emulated {
                    Vec::new()
                } else {
                    mandatory.clone()
                },
            }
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

    fn parse(body: &str) -> WorkerConfig {
        toml::from_str(&format!("hub = \"x\"\n{body}")).unwrap()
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
        let off = parse("");
        assert!(!local_features(true, &off).contains(&"recursive-nix".to_owned()));
        assert!(!local_features(false, &off).contains(&"recursive-nix".to_owned()));

        let on = parse("recursive-nix = true");
        assert!(local_features(true, &on).contains(&"recursive-nix".to_owned()));
        // emulated systems must not inherit the host's recursive-nix
        assert!(!local_features(false, &on).contains(&"recursive-nix".to_owned()));
    }

    #[test]
    fn custom_extra_and_mandatory_features_are_applied_and_deduped() {
        let extra = parse(
            r#"
            extra-features = ["adreno-630", "big-parallel"]
            mandatory-features = ["adreno-630", "adreno-630"]
            "#,
        );
        let native = local_features(true, &extra);
        assert!(native.contains(&"adreno-630".to_owned()));
        assert_eq!(native.iter().filter(|f| *f == "big-parallel").count(), 1);
        assert_eq!(native.iter().filter(|f| *f == "adreno-630").count(), 1);
        assert_eq!(mandatory_features(&extra), vec!["adreno-630".to_owned()]);
        // emulated systems must not inherit host extra/mandatory hardware features
        assert!(!local_features(false, &extra).contains(&"adreno-630".to_owned()));

        let override_cfg = parse(
            r#"
            features = ["big-parallel"]
            mandatory-features = ["adreno-630"]
            "#,
        );
        assert_eq!(
            local_features(true, &override_cfg),
            vec!["big-parallel".to_owned(), "adreno-630".to_owned()]
        );
    }

    #[test]
    fn emulated_systems_omitted_when_mandatory_features_set() {
        let cfg = parse(
            r#"
            systems = ["aarch64-linux", "x86_64-linux"]
            mandatory-features = ["adreno-630"]
            "#,
        );
        let emulators = HashMap::from([("x86_64-linux".to_owned(), PathBuf::from("/bin/qemu"))]);
        let caps = system_caps_for(&cfg, &emulators);
        assert_eq!(caps.len(), 1);
        let native = &caps[0];
        assert_eq!(native.system, "aarch64-linux");
        assert!(native.features.contains(&"adreno-630".to_owned()));
        assert_eq!(native.mandatory_features, vec!["adreno-630".to_owned()]);

        let unrestricted = parse(r#"systems = ["aarch64-linux", "x86_64-linux"]"#);
        let unrestricted_caps = system_caps_for(&unrestricted, &emulators);
        let emu = unrestricted_caps
            .iter()
            .find(|c| c.system == "x86_64-linux")
            .unwrap();
        assert!(emu.mandatory_features.is_empty());
        assert!(emu.features.contains(&"big-parallel".to_owned()));
    }

    #[test]
    fn feature_validation_rejects_bad_names_and_inconsistent_toggles() {
        assert!(validate_features(&parse("")).is_ok());
        assert!(validate_features(&parse(r#"mandatory-features = ["adreno-630"]"#)).is_ok());
        assert!(validate_features(&parse(r#"mandatory-features = [""]"#)).is_err());
        assert!(validate_features(&parse(r#"extra-features = ["adreno 630"]"#)).is_err());
        assert!(validate_features(&parse(r#"extra-features = ["recursive-nix"]"#)).is_err());
        assert!(
            validate_features(&parse(
                "recursive-nix = true\nfeatures = [\"big-parallel\"]"
            ))
            .is_err()
        );
        assert!(
            validate_features(&parse(
                "recursive-nix = true\nfeatures = [\"big-parallel\", \"recursive-nix\"]"
            ))
            .is_ok()
        );
        assert!(
            validate_features(&parse(
                "mandatory-features = [\"adreno-630\"]\n[emulate]\nx86_64-linux = \"/bin/qemu\""
            ))
            .is_err()
        );
    }
}
