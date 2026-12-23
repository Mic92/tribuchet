//! Which systems and features a worker's capabilities serve.

use std::time::Instant;

use super::WorkerCaps;

#[test]
fn worker_caps_feature_matching() {
    let caps = WorkerCaps {
        name: "w1".into(),
        connected_at: Instant::now(),
        systems: [
            ("x86_64-linux".to_owned(), ["kvm".to_owned()].into()),
            ("aarch64-linux".to_owned(), [].into()),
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
