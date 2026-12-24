//! Which of a session's channels a staging's chunk frames take.

use std::time::Duration;

use zstd::bulk::compress;

use super::tests::{info, test_job};
use super::*;

/// The chunk frames that answer a Need, and their eof, take the
/// session's bulk channel and not the channel of everything else.
#[tokio::test]
async fn a_needs_frames_take_the_bulk_channel() {
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let (bulk, mut bulk_rx) = mpsc::channel(8);
    let sess = WorkerSession::new(chunkio::Bulk(bulk));
    let mut staging = Staging::new(&state, &job, &sess);
    let hash: Hash = [1; 32];
    let frame = compress(b"hello", 3).unwrap();
    state.chunks.admit(hash, &frame).unwrap();
    let path = "/nix/store/00000000000000000000000000000000-x";
    let recipe = Arc::new(vec![(hash, 5)]);
    staging.sent.push(Arc::new((info(path, &[]), recipe)));

    let (out_tx, mut out_rx) = mpsc::channel(8);
    let need = Need {
        build_id: job.id.clone(),
        hashes: hash.to_vec(),
        ..Default::default()
    };
    staging.handle_need(need, &out_tx).await.unwrap();
    while staging.busy() {
        staging.progress(&out_tx).await.unwrap();
    }

    let mut frames = Vec::new();
    while let Ok(m) = bulk_rx.try_recv() {
        match m.unwrap().msg {
            Some(hub_message::Msg::Chunk(c)) => frames.push((c.hash, c.eof)),
            // The build's tmp dir, with its first Need.
            Some(hub_message::Msg::TmpDir(_)) => {}
            other => panic!("on the bulk channel: {other:?}"),
        }
    }
    assert_eq!(frames, [(hash.to_vec(), false), (Vec::new(), true)]);
    assert!(out_rx.try_recv().is_err(), "a frame took the channel");
}
