use std::fs;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::net::UnixListener;
use tokio::runtime::Runtime;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::Code;

use super::*;
use crate::config::NixConfig;
use crate::errors::chain;
use crate::hub::known::Known;
use crate::hub::placement::Room;
use crate::hub::serve::local_services;
use crate::hub::state::{Job, Replay, WorkerCaps};
use crate::hub::{CapsGuard, Router};
use crate::proto::{AttachEvent, BuildRequest, Register, attach_event};

/// A hub past its startup grace, which awaits a departed worker 30 s,
/// writing its nix.conf fragment and known workers under `dir`.
fn hub(dir: &Path) -> Arc<HubState> {
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.started_at = Instant::now().checked_sub(Duration::from_mins(1)).unwrap();
    state.nix_config = Some(NixConfig {
        path: dir.join("nix.conf"),
        attach_program: "/attach".into(),
        oversubscribe_percent: 100,
        max_jobs_cap: 1,
    });
    state.known = Known::open(&dir.join("known-workers"));
    Arc::new(state)
}

/// A worker `name` of x86_64-linux registers.
fn register(state: &Arc<HubState>, name: &str) -> CapsGuard {
    let caps = WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), [].into())].into(),
        max_jobs: 1,
    };
    let room = Room::new(Arc::default(), caps.clone(), &Router::default(), None);
    CapsGuard::new(state.clone(), caps, room)
}

/// The hub's answer to decommissioning `name`.
async fn retire(state: &Arc<HubState>, name: &str) -> Result<(), Code> {
    let svc = AdminSvc {
        state: state.clone(),
    };
    let worker_name = name.to_owned();
    let request = Request::new(DecommissionRequest { worker_name });
    (svc.decommission(request).await)
        .map(|_| ())
        .map_err(|s| s.code())
}

/// `tribuchet decommission` reaches the hub's HubAdmin over its socket and
/// says what the hub answered.
#[test]
fn the_command_reaches_the_hub_over_its_socket() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("hub.sock");
    let rt = Runtime::new().unwrap();
    let uds = (rt.block_on(async { UnixListener::bind(&socket) })).unwrap();
    let server = local_services(&hub(dir.path()));
    rt.spawn(server.serve_with_incoming(UnixListenerStream::new(uds)));
    let said = chain(&decommission(&socket, "w").unwrap_err());
    assert!(said.contains("no worker w is known"), "{said}");
}

/// An unknown worker, or a connected one, is not retired; a connected
/// one stays known.
#[tokio::test]
async fn only_a_known_absent_worker_is_decommissioned() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub(dir.path());
    assert_eq!(retire(&state, "w").await, Err(Code::NotFound));
    let _w = register(&state, "w");
    assert_eq!(retire(&state, "w").await, Err(Code::FailedPrecondition));
    let known = state.known.with_systems(|s| s.contains("x86_64-linux"));
    assert!(known, "a connected worker was forgotten");
}

/// A retired worker leaves the fragment and the known workers' file, and
/// is no longer awaited: a build only it served is answered at once.
#[tokio::test]
async fn a_decommissioned_worker_is_unlisted_forgotten_and_not_awaited() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub(dir.path());
    drop(register(&state, "w"));
    let fragment = || fs::read_to_string(dir.path().join("nix.conf")).unwrap();
    assert!(fragment().contains("x86_64-linux"), "{}", fragment());
    let replay = Arc::new(Replay::default());
    let job = Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        replay: replay.clone(),
        listing: Mutex::default(),
        attempts: 0,
        transport_losses: 0,
        loss: None,
        queued_at: Instant::now(),
    };
    state.queue.lock().await.push_back(job);
    state.fail_unservable().await;
    assert_eq!(state.queue.lock().await.len(), 1, "w is not awaited");

    assert_eq!(retire(&state, "w").await, Ok(()));
    assert!(!fragment().contains("x86_64-linux"), "{}", fragment());
    let reopened = Known::open(&dir.path().join("known-workers"));
    let stored = reopened.with_systems(|s| !s.is_empty());
    assert!(!stored, "w is still stored");
    assert!(state.queue.lock().await.is_empty(), "w is still awaited");
    match replay.subscribe().await.recv().await {
        Some(Ok(AttachEvent {
            event: Some(attach_event::Event::Error(e)),
        })) => assert!(e.contains("no connected worker"), "{e}"),
        other => panic!("expected an error event, got {other:?}"),
    }
}

/// The shadow's core is told of a decommission: it no longer counts the
/// retired worker among the known workers.
#[tokio::test]
async fn a_decommission_reaches_the_shadow() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub(dir.path());
    drop(register(&state, "w"));
    let worker_name = "w".to_owned();
    state.shadow.register(&Register {
        worker_name,
        ..Register::default()
    });
    assert!(state.shadow.knows("w"), "the core never knew w");
    assert_eq!(retire(&state, "w").await, Ok(()));
    assert!(!state.shadow.knows("w"), "the core still knows w");
}
