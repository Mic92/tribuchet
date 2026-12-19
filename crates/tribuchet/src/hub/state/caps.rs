//! Registered worker capabilities and hub-rendered nix.conf fragment.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::time::Instant;

use tonic::Status;

use crate::config::NixConfig;
use crate::fsutil::io_ctx;
use crate::proto::Register;

#[derive(Clone, Default)]
pub(in crate::hub) struct SystemFeatures {
    /// Features the worker honors for this system.
    pub(in crate::hub) features: HashSet<String>,
    /// Features a derivation must require to land on this worker.
    pub(in crate::hub) mandatory: HashSet<String>,
}

impl SystemFeatures {
    pub(in crate::hub) fn is_unrestricted(&self) -> bool {
        self.mandatory.is_empty()
    }
}

#[derive(Clone)]
pub(in crate::hub) struct WorkerCaps {
    /// Registered worker name, listed on the metrics port's /workers page.
    pub(in crate::hub) name: String,
    pub(in crate::hub) connected_at: Instant,
    /// system -> advertised and mandatory features the worker honors for it
    pub(in crate::hub) systems: HashMap<String, SystemFeatures>,
    /// Advisory concurrent-build capacity, summed to size the
    /// generated nix.conf max-jobs.
    pub(in crate::hub) max_jobs: u32,
}

impl WorkerCaps {
    /// Validate a worker's `Register` capabilities and build `WorkerCaps`.
    /// Rejects empty/whitespace feature names and unsatisfiable mandatory
    /// features (a mandatory feature not also advertised in `features`).
    pub(in crate::hub) fn from_register(register: &Register) -> Result<Self, Status> {
        let mut systems = HashMap::with_capacity(register.caps.len());
        for cap in &register.caps {
            let mut features = HashSet::with_capacity(cap.features.len());
            for f in &cap.features {
                if f.is_empty() || f.chars().any(char::is_whitespace) {
                    return Err(Status::invalid_argument(format!(
                        "invalid feature {f:?} for system {}",
                        cap.system
                    )));
                }
                features.insert(f.clone());
            }
            let mut mandatory = HashSet::with_capacity(cap.mandatory_features.len());
            for m in &cap.mandatory_features {
                if m.is_empty() || m.chars().any(char::is_whitespace) {
                    return Err(Status::invalid_argument(format!(
                        "invalid mandatory feature {m:?} for system {}",
                        cap.system
                    )));
                }
                if !features.contains(m) {
                    return Err(Status::invalid_argument(format!(
                        "mandatory feature {m:?} for system {} is not in advertised features",
                        cap.system
                    )));
                }
                mandatory.insert(m.clone());
            }
            systems.insert(
                cap.system.clone(),
                SystemFeatures {
                    features,
                    mandatory,
                },
            );
        }
        Ok(Self {
            name: register.worker_name.clone(),
            connected_at: Instant::now(),
            systems,
            max_jobs: register.max_jobs,
        })
    }

    pub(in crate::hub) fn serves(&self, system: &str, features: &[String]) -> bool {
        let Some(sys) = self.systems.get(system) else {
            return false;
        };
        features.iter().all(|f| sys.features.contains(f))
            && sys.mandatory.iter().all(|m| features.contains(m))
    }
}

/// nix.conf fragment for the connected workers: external-builders over
/// every served system, and max-jobs at the oversubscribed, capped
/// aggregate capacity. max-jobs is omitted with no workers, leaving the
/// base nix.conf default to govern local fallback builds.
pub(super) fn render_nix_config(caps: &HashMap<u64, WorkerCaps>, cfg: &NixConfig) -> String {
    let systems: BTreeSet<&str> = caps
        .values()
        .flat_map(|c| c.systems.keys().map(String::as_str))
        .collect();
    // System names are peer-supplied; Rust Debug is not valid JSON.
    let builders = serde_json::json!([{
        "systems": systems,
        "program": cfg.attach_program.to_string_lossy(),
        "args": [],
    }]);
    let mut out = format!("external-builders = {builders}\n");
    let capacity: u64 = caps.values().map(|c| u64::from(c.max_jobs)).sum();
    if capacity > 0 {
        let scaled = capacity * u64::from(cfg.oversubscribe_percent) / 100;
        let jobs = scaled.clamp(1, u64::from(cfg.max_jobs_cap));
        let _ = writeln!(out, "max-jobs = {jobs}");
    }
    out
}

pub(super) fn write_atomic(path: &Path, content: &str) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = fs::File::create(&tmp).map_err(io_ctx("creating", &tmp))?;
        f.write_all(content.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path).map_err(io_ctx("renaming into", path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::SystemCaps;

    fn sys(features: &[&str], mandatory: &[&str]) -> SystemFeatures {
        SystemFeatures {
            features: features.iter().map(|f| (*f).to_owned()).collect(),
            mandatory: mandatory.iter().map(|f| (*f).to_owned()).collect(),
        }
    }

    fn caps(system: &str, features: &[&str]) -> WorkerCaps {
        WorkerCaps {
            name: "w".into(),
            connected_at: Instant::now(),
            systems: [(system.to_owned(), sys(features, &[]))].into(),
            max_jobs: 1,
        }
    }

    #[test]
    fn nix_config_union_systems_and_capped_oversubscribed_jobs() {
        let cfg = NixConfig {
            path: "/run/x".into(),
            attach_program: "/nix/store/attach".into(),
            oversubscribe_percent: 200,
            max_jobs_cap: 256,
        };
        let mut workers = HashMap::new();
        workers.insert(1, {
            let mut c = caps("x86_64-linux", &[]);
            c.max_jobs = 100;
            c
        });
        workers.insert(2, {
            let mut c = caps("aarch64-linux", &[]);
            c.max_jobs = 50;
            c
        });
        let out = render_nix_config(&workers, &cfg);
        assert!(
            out.contains(r#""systems":["aarch64-linux","x86_64-linux"]"#),
            "{out}"
        );
        assert!(out.contains(r#""program":"/nix/store/attach""#), "{out}");
        // (100 + 50) * 2 = 300, clamped to the cap.
        assert!(out.contains("max-jobs = 256\n"), "{out}");
    }

    #[test]
    fn nix_config_json_escapes_peer_supplied_systems() {
        let cfg = NixConfig {
            path: "/run/x".into(),
            attach_program: r"/nix/store/at\tach".into(),
            oversubscribe_percent: 100,
            max_jobs_cap: 1,
        };
        let mut workers = HashMap::new();
        workers.insert(1, caps("x86_64-linux\u{2028}\"", &[]));
        let out = render_nix_config(&workers, &cfg);
        let json = out
            .strip_prefix("external-builders = ")
            .and_then(|s| s.lines().next())
            .unwrap();
        // Nix parses this as JSON; must be valid regardless of what a
        // worker registered or how the attach path is spelled.
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(v[0]["systems"][0], "x86_64-linux\u{2028}\"");
        assert_eq!(v[0]["program"], r"/nix/store/at\tach");
    }

    #[test]
    fn nix_config_without_workers_omits_max_jobs() {
        let cfg = NixConfig {
            path: "/run/x".into(),
            attach_program: "/nix/store/attach".into(),
            oversubscribe_percent: 200,
            max_jobs_cap: 256,
        };
        let out = render_nix_config(&HashMap::new(), &cfg);
        assert!(out.contains(r#""systems":[]"#), "{out}");
        // No worker -> leave max-jobs to the base nix.conf default so a
        // local fallback build is not run at the offload capacity.
        assert!(!out.contains("max-jobs"), "{out}");
    }

    #[test]
    fn worker_caps_feature_matching() {
        let caps = WorkerCaps {
            name: "w1".into(),
            connected_at: Instant::now(),
            systems: [
                ("x86_64-linux".to_owned(), sys(&["kvm"], &[])),
                ("aarch64-linux".to_owned(), sys(&[], &[])),
            ]
            .into(),
            max_jobs: 1,
        };
        assert!(caps.serves("x86_64-linux", &[]));
        assert!(caps.serves("x86_64-linux", &["kvm".into()]));
        assert!(!caps.serves("x86_64-linux", &["kvm".into(), "uid-range".into()]));
        assert!(caps.serves("aarch64-linux", &[]));
        // emulated system must not inherit the host's kvm
        assert!(!caps.serves("aarch64-linux", &["kvm".into()]));
        assert!(!caps.serves("i686-linux", &[]));
    }

    #[test]
    fn worker_caps_mandatory_feature_matching() {
        let gpu_worker = WorkerCaps {
            name: "comma".into(),
            connected_at: Instant::now(),
            systems: [(
                "aarch64-linux".to_owned(),
                sys(&["big-parallel", "adreno-630"], &["adreno-630"]),
            )]
            .into(),
            max_jobs: 1,
        };
        // Builds lacking the mandatory feature must not land on this worker.
        assert!(!gpu_worker.serves("aarch64-linux", &[]));
        assert!(!gpu_worker.serves("aarch64-linux", &["big-parallel".into()]));
        // Builds requiring the mandatory feature match.
        assert!(gpu_worker.serves("aarch64-linux", &["adreno-630".into()]));
        assert!(gpu_worker.serves(
            "aarch64-linux",
            &["adreno-630".into(), "big-parallel".into()]
        ));
        // Unadvertised features still fail even when mandatory is satisfied.
        assert!(!gpu_worker.serves("aarch64-linux", &["adreno-630".into(), "kvm".into()]));
    }

    #[test]
    fn from_register_validates_mandatory_subset_and_replaces_duplicates_atomically() {
        let bad = Register {
            worker_name: "w".into(),
            caps: vec![SystemCaps {
                system: "aarch64-linux".into(),
                features: vec!["big-parallel".into()],
                mandatory_features: vec!["adreno-630".into()],
            }],
            resumable_keys: vec![],
            max_jobs: 1,
        };
        assert!(WorkerCaps::from_register(&bad).is_err());

        let blank = Register {
            worker_name: "w".into(),
            caps: vec![SystemCaps {
                system: "aarch64-linux".into(),
                features: vec!["bad feature".into()],
                mandatory_features: vec![],
            }],
            resumable_keys: vec![],
            max_jobs: 1,
        };
        assert!(WorkerCaps::from_register(&blank).is_err());

        // Second entry for the same system replaces both features and mandatory.
        let dup = Register {
            worker_name: "w".into(),
            caps: vec![
                SystemCaps {
                    system: "aarch64-linux".into(),
                    features: vec!["adreno-630".into()],
                    mandatory_features: vec!["adreno-630".into()],
                },
                SystemCaps {
                    system: "aarch64-linux".into(),
                    features: vec!["big-parallel".into()],
                    mandatory_features: vec![],
                },
            ],
            resumable_keys: vec![],
            max_jobs: 1,
        };
        let parsed = WorkerCaps::from_register(&dup).unwrap();
        assert!(parsed.serves("aarch64-linux", &[]));
        assert!(!parsed.serves("aarch64-linux", &["adreno-630".into()]));
    }
}
