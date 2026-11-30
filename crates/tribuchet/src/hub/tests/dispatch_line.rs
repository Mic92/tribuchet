//! What the hub's lines about a build on its way to a worker carry.

use super::*;

const OUT: &str = "/nix/store/00000000000000000000000000000000-hello-2.12";
const DEV: &str = "/nix/store/00000000000000000000000000000000-hello-2.12-dev";
const LIB: &str = "/nix/store/00000000000000000000000000000000-hello-2.12-lib";

/// Build `n` of the fixtures, with these outputs.
fn with_outputs(n: usize, outputs: &[(&str, &str)]) -> Job {
    let mut build = job(n, Arc::new(Replay::default()));
    build.req.outputs = outputs
        .iter()
        .map(|(o, p)| ((*o).to_owned(), (*p).to_owned()))
        .collect();
    build
}

fn carries(line: &str, fields: &[&str]) {
    for field in fields {
        assert!(line.contains(field), "{field} missing from {line}");
    }
}

/// The line of a build taken off the queue names it by its `out` path
/// and carries the declaration it was admitted on as the worker sent
/// it, with what the hub had left of it and had sent once this build
/// was counted.
#[tokio::test(start_paused = true)]
async fn the_dispatch_line_names_the_build_and_the_declaration() {
    testlog::capture();
    let build = with_outputs(0, &[("dev", DEV), ("out", OUT)]);
    let mut s = session(vec![build], &[]).await;
    s.to_hub.send(request_job(3, Some(0))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
    let line = testlog::line("dispatching build");
    let out_path = format!("out_path={OUT:?}");
    let declared = ["capacity=3", "assignments=0", "free=2", "sent=1"];
    carries(&line, &[out_path.as_str(), "resumed=false"]);
    carries(&line, &declared);
    assert!(!line.contains("features="), "{line}");
}

/// A build the worker holds already goes to it by its key, whatever it
/// declared, and the line says so. This worker has declared nothing
/// yet: the line carries no count of assignments.
#[tokio::test(start_paused = true)]
async fn the_dispatch_line_says_that_the_worker_holds_the_build() {
    testlog::capture();
    let mut s = session(queued(1), &["k0"]).await;
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
    let line = testlog::line("dispatching build");
    carries(&line, &["resumed=true", "capacity=0", "free=0", "sent=1"]);
    assert!(!line.contains("assignments="), "{line}");
}

/// The line lists the system features a build requires, sorted, each
/// once. The fixture's worker offers none: the build goes to it by its
/// key.
#[tokio::test(start_paused = true)]
async fn the_dispatch_line_lists_the_required_features() {
    testlog::capture();
    let mut builds = queued(1);
    builds[0].features = ["kvm", "big-parallel", "kvm"].map(str::to_owned).into();
    let mut s = session(builds, &["k0"]).await;
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
    let line = testlog::line("dispatching build");
    carries(&line, &[r#"features="big-parallel,kvm""#]);
}

/// The line of a build as it is queued names it too: without an `out`
/// output, by its first output by name.
#[test]
fn the_queueing_line_names_the_build() {
    testlog::capture();
    submit::log_queued(&with_outputs(0, &[("lib", LIB), ("dev", DEV)]));
    let line = testlog::line("queueing build");
    carries(&line, &[format!("out_path={DEV:?}").as_str()]);
}
