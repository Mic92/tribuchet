//! The machines file the hub keeps at nix-config's farm-path.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::render;
use crate::config::NixConfig;
use crate::hub::CapsGuard;
use crate::hub::state::{HubState, WorkerCaps, write_atomic};

/// A hub whose fragment is in `dir`, with farm-path set there when
/// `farm`, and the path of its machines file.
fn hub(dir: &Path, farm: bool) -> (Arc<HubState>, PathBuf) {
    let file = dir.join("farm.json");
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.nix_config = Some(NixConfig {
        path: dir.join("nix.conf"),
        attach_program: "/attach".into(),
        oversubscribe_percent: 150,
        max_jobs_cap: 256,
        farm_path: farm.then(|| file.clone()),
    });
    (Arc::new(state), file)
}

fn caps(name: &str, system: &str, features: &[&str], max_jobs: u32) -> WorkerCaps {
    let features = features.iter().map(|f| (*f).to_owned()).collect();
    WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [(system.to_owned(), features)].into(),
        max_jobs,
    }
}

/// One machine per known worker, ordered by name: its features less
/// unserved ones for each system, and the most job slots any of its
/// sessions has, scaled by the percent and not capped, at least 1; 0 for a
/// worker that left.
#[test]
fn known_workers_are_machines_with_scaled_job_slots() {
    let dir = tempfile::tempdir().unwrap();
    let (state, file) = hub(dir.path(), true);
    let left = CapsGuard::new(state.clone(), caps("c", "aarch64-linux", &[], 2));
    drop(left);
    let a = |max_jobs| {
        let advertised = ["kvm", "big-parallel", "recursive-nix"];
        let mut w = caps("a", "x86_64-linux", &advertised, max_jobs);
        w.systems.insert("i686-linux".to_owned(), HashSet::new());
        CapsGuard::new(state.clone(), w)
    };
    let (_small, _wide) = (a(3), a(1000));
    let _idle = CapsGuard::new(state, caps("b", "aarch64-linux", &[], 0));

    let arm = r#""systems":{"aarch64-linux":[]}"#;
    let x86 = r#""systems":{"i686-linux":[],"x86_64-linux":["big-parallel","kvm"]}"#;
    let want = format!(r#"[{{"jobs":1500,{x86}}},{{"jobs":1,{arm}}},{{"jobs":0,{arm}}}]"#);
    let want = format!("{{\"machines\":{want}}}\n");
    let machines = fs::read_to_string(file).unwrap_or_default();
    assert_eq!(machines, want, "three known workers");
}

/// The file follows a worker: written at its registration, left as it
/// is while its text does not change, at 0 once it left, and without it
/// once it is forgotten.
#[test]
fn the_file_follows_a_worker() {
    let dir = tempfile::tempdir().unwrap();
    let (state, file) = hub(dir.path(), true);
    let read = || fs::read_to_string(&file).unwrap_or_default();
    let at = |jobs: u32| {
        format!("{{\"machines\":[{{\"jobs\":{jobs},\"systems\":{{\"x86_64-linux\":[]}}}}]}}\n")
    };
    let worker = CapsGuard::new(state.clone(), caps("w", "x86_64-linux", &[], 2));
    assert_eq!(read(), at(3), "a worker is connected");

    let written = fs::metadata(&file).unwrap().ino();
    state.regen_nix_config();
    let kept = fs::metadata(&file).unwrap().ino();
    assert_eq!(kept, written, "nothing changed");

    drop(worker);
    assert_eq!(read(), at(0), "the worker left");
    state.known.forget("w", || false).unwrap();
    state.regen_nix_config();
    assert_eq!(read(), "{\"machines\":[]}\n", "the worker is forgotten");
}

/// Without farm-path the hub writes no machines file: the fragment's
/// directory holds the fragment alone.
#[test]
fn no_farm_path_writes_no_machines_file() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _) = hub(dir.path(), false);
    let _worker = CapsGuard::new(state, caps("w", "x86_64-linux", &[], 1));
    let names: Vec<_> = (fs::read_dir(dir.path()).unwrap())
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["nix.conf"], "a file beside the fragment");
}

/// A write never takes another file's temporary: a machines file beside a
/// fragment of its stem (hub.json, hub.conf) leaves hub.tmp alone.
#[test]
fn a_write_leaves_another_files_temporary_alone() {
    let dir = tempfile::tempdir().unwrap();
    let other = dir.path().join("hub.tmp");
    fs::write(&other, "the other write's").unwrap();
    write_atomic(&dir.path().join("hub.json"), "farm").unwrap();
    let left = fs::read_to_string(&other).unwrap_or_default();
    assert_eq!(left, "the other write's", "the other temporary");
}

/// Job slots that the percent takes past u32 are written as u32's largest,
/// the most a reader takes.
#[test]
fn job_slots_past_u32_are_clamped() {
    let known = BTreeMap::from([("w".to_owned(), BTreeMap::new())]);
    let sessions = HashMap::from([(1, caps("w", "x86_64-linux", &[], u32::MAX))]);
    let want = "{\"machines\":[{\"jobs\":4294967295,\"systems\":{}}]}\n";
    assert_eq!(render(&known, &sessions, 150), want, "clamped to u32");
}
