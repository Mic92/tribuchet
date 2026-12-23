//! Which of a session's channels a staging's chunk frames take.

use std::time::Duration;

use zstd::bulk::compress;

use super::tests::{info, test_job};
use super::*;

/// The chunk frames that answer a Need, and their eof, take the channel
/// the staging is handed (run_job hands it the session's bulk), the one
/// its reader reads; none goes to a channel no one reads.
#[tokio::test]
async fn a_needs_frames_reach_the_channel_it_is_handed() {
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let (unread, mut unread_rx) = mpsc::channel(8);
    let sess = WorkerSession::new(chunkio::Bulk(unread));
    let mut staging = Staging::new(&state, &job, &sess).with_tmp_dir();
    let hash: Hash = [1; 32];
    let frame = compress(b"hello", 3).unwrap();
    state.chunks.admit(hash, &frame).unwrap();
    let path = "/nix/store/00000000000000000000000000000000-x";
    let recipe = Arc::new(vec![(hash, 5)]);
    staging.sent.push(Arc::new((info(path, &[]), recipe)));

    let (bulk, mut bulk_rx) = mpsc::channel(8);
    let need = Need {
        build_id: job.id.clone(),
        hashes: hash.to_vec(),
        ..Default::default()
    };
    staging.handle_need(need, &bulk).await.unwrap();
    while staging.busy() {
        staging.progress(&bulk).await.unwrap();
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
    assert!(
        unread_rx.try_recv().is_err(),
        "a frame took an unread channel"
    );
}
