//! Which of a session's channels a staging's chunk frames take.

use std::time::Duration;

use zstd::bulk::compress;

use super::tests::{info, test_job};
use super::*;
use crate::proto::CancelBuild;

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

/// A manifest computed while the session channel is full must still
/// reach the worker once it drains, though run_job's select! keeps
/// dropping progress() meanwhile, and run_job must not block on it.
#[tokio::test]
async fn manifest_survives_full_channel() {
    let state = HubState::for_test(Duration::from_secs(1));
    let job = test_job();
    let sess = WorkerSession::new(chunkio::Bulk(mpsc::channel(1).0));
    let mut staging = Staging::new(&state, &job, &sess);
    let path = "/nix/store/00000000000000000000000000000000-x";
    staging.computing.insert(path.into());
    staging.tasks.push(Box::pin(async move {
        Ok((info(path, &[]), Arc::new(Vec::new())))
    }));

    let (out_tx, mut out_rx) = mpsc::channel(1);
    let filler = hub_message::Msg::Cancel(CancelBuild::default());
    send(&out_tx, filler).await.unwrap();

    // Same shape as run_job's loop. The tick stands in for in_rx.
    let mut tick = tokio::time::interval(Duration::from_millis(5));
    let mut ticks = 0;
    while ticks < 10 {
        tokio::select! {
            r = staging.progress(&out_tx), if staging.busy() => r.unwrap(),
            _ = tick.tick() => ticks += 1,
        }
    }
    assert!(staging.busy(), "manifest lost");
    out_rx.recv().await.unwrap().unwrap();
    staging.progress(&out_tx).await.unwrap();
    drop(out_tx);
    match out_rx.recv().await.expect("manifest lost").unwrap().msg {
        Some(hub_message::Msg::Manifest(m)) => assert_eq!(m.store_path, path),
        other => panic!("expected manifest, got {other:?}"),
    }
    assert_eq!(staging.sent.len(), 1);
    assert!(!staging.computing.contains(path));
}
