//! The staging lines of a build name it: a worker's log holds the
//! staging of many builds at once.

use tokio::sync::oneshot;

use super::*;
use crate::hub::logged;
use crate::proto::{ChunkFrame, Manifest, PathInfoMsg};

const PATH: &str = "/nix/store/00000000000000000000000000000000-input";
const CHUNK: [u8; 32] = [7; 32];
const FIRST: &str = "0123456789abcdef0123456789abcdef";
const SECOND: &str = "fedcba9876543210fedcba9876543210";

fn build(ctx: &Arc<WorkerCtx>, id: &str) -> ActiveBuild {
    let assignment = BuildAssignment {
        build_id: id.into(),
        ..Default::default()
    };
    // No test here waits to be woken: the receiver may go.
    let (wake, _) = mpsc::unbounded_channel();
    ActiveBuild::new(assignment, ctx.clone(), wake).unwrap()
}

/// A build that claimed PATH and asked for its one chunk.
fn awaiting_a_chunk(ctx: &Arc<WorkerCtx>, id: &str) -> ActiveBuild {
    let mut b = build(ctx, id);
    assert!(b.claim(PATH));
    let manifest = Manifest {
        store_path: PATH.into(),
        info: Some(PathInfoMsg {
            nar_sha256: vec![0; 32],
            nar_size: 1,
            ..Default::default()
        }),
        hashes: CHUNK.to_vec(),
        sizes: vec![1],
        ..Default::default()
    };
    let (need, _) = b.feed_manifest(&manifest).unwrap();
    assert_eq!(need.unwrap().hashes, CHUNK);
    b
}

#[tokio::test]
async fn a_takeover_names_its_build() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    let (mut first, mut second) = (build(&ctx, FIRST), build(&ctx, SECOND));
    assert!(first.claim(PATH));
    assert!(!second.claim(PATH));
    first.settle_all(ClaimState::Failed);
    let line = logged("taking over input", || {
        second.woken(PATH).unwrap();
    });
    assert!(line.contains(&format!(" id={SECOND:?}")), "{line}");
}

/// The pool's answer for an import: the daemon refused the path and
/// the feeder found the chunk bad.
#[test]
fn an_import_staged_again_names_its_build() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    let mut b = awaiting_a_chunk(&ctx, FIRST);
    let (tx, result) = oneshot::channel();
    let outcome = (Err("refused".to_string()), vec![CHUNK]);
    tx.send(outcome).unwrap();
    b.imports.insert(PATH.into(), ImportHandle { result });
    let line = logged("staging failed import again", || {
        b.woken(PATH).unwrap();
    });
    assert!(line.contains(&format!(" id={FIRST:?}")), "{line}");
}

/// The hub ends the Need without the chunk: the build asks again.
#[test]
fn a_request_for_lost_chunks_names_its_build() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]);
    let mut b = awaiting_a_chunk(&ctx, FIRST);
    let eof = ChunkFrame {
        eof: true,
        ..Default::default()
    };
    let line = logged("chunks lost", || {
        b.feed_chunk(&eof).unwrap();
    });
    assert!(line.contains(&format!(" id={FIRST:?}")), "{line}");
}
