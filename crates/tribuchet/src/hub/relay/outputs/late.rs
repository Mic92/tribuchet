//! A client that joins a build after the replay buffer let go of output
//! chunks the relay delivered.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use zstd::bulk::compress;

use super::{Announced, deliver_outputs};
use crate::chunkstore::Hash;
use crate::hub::state::{HubState, Job, Replay};
use crate::proto::{BuildRequest, ChunkFrame, OutputNar, attach_event, worker_message};

const OUT: &str = "/nix/store/00000000000000000000000000000000-out";

fn output(zstd_nar_chunk: Vec<u8>, eof: bool) -> attach_event::Event {
    attach_event::Event::Output(OutputNar {
        store_path: OUT.into(),
        zstd_nar_chunk,
        eof,
    })
}

/// The bound of the replay's tests: an hour of the paused clock, which
/// runs there only once nothing in the test can move any more.
#[tokio::test(start_paused = true)]
async fn a_client_that_joins_past_the_cap_after_a_delivery_gets_the_output_whole() {
    let bound = Duration::from_hours(1);
    assert!(tokio::time::timeout(bound, joins_late()).await.is_ok());
}

async fn joins_late() {
    let state = HubState::for_test(Duration::ZERO);
    let job = Job {
        id: "b1".into(),
        key: "k1".into(),
        req: BuildRequest::default(),
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        // Room for two or three of the events below.
        replay: Arc::new(Replay::capped(200)),
        listing: Mutex::default(),
        attempts: 0,
        queued_at: Instant::now(),
    };
    let (out_tx, _out_rx) = mpsc::channel(8);
    let (in_tx, mut in_rx) = mpsc::channel(8);
    let (mut hashes, mut sizes, mut frames) = (Vec::new(), Vec::new(), Vec::new());
    for i in 0..6 {
        let data = format!("chunk {i}").into_bytes();
        let hash: Hash = *blake3::hash(&data).as_bytes();
        let zstd = compress(&data, 3).unwrap();
        hashes.extend_from_slice(&hash);
        sizes.push(data.len() as u64);
        frames.push(zstd.clone());
        let c = ChunkFrame {
            build_id: job.id.clone(),
            hash: hash.to_vec(),
            zstd,
            eof: false,
        };
        in_tx.send(worker_message::Msg::Chunk(c)).await.unwrap();
    }
    let end = ChunkFrame {
        build_id: job.id.clone(),
        hash: Vec::new(),
        zstd: Vec::new(),
        eof: true,
    };
    in_tx.send(worker_message::Msg::Chunk(end)).await.unwrap();
    let announced = Announced::new(OUT.into(), &hashes, &sizes).unwrap();
    deliver_outputs(
        &state,
        &job,
        &out_tx,
        &mut in_rx,
        vec![announced],
        Vec::new(),
    )
    .await
    .unwrap();

    let mut late = job.replay.subscribe().await;
    job.replay.finish().await;
    let first = late.recv().await.unwrap().map(|ev| ev.event);
    assert!(
        matches!(first, Ok(Some(attach_event::Event::Log(_)))),
        "{first:?}"
    );
    for frame in frames {
        let ev = late.recv().await.unwrap().unwrap().event;
        assert_eq!(ev, Some(output(frame, false)));
    }
    let ev = late.recv().await.unwrap().unwrap().event;
    assert_eq!(ev, Some(output(Vec::new(), true)));
    assert!(late.recv().await.is_none());
}
