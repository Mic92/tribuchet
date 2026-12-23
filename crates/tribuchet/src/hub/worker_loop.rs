//! A worker's session at the hub: its Control and Session streams, the
//! loop that demuxes what it sends, and the loop that dispatches to it.

use std::collections::HashSet;
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::TcpConnectInfo;
use tonic::{Request, Response, Status, Streaming};

use super::link::{Half, beat, route_bulk};
use super::placement::{Room, Used, hand_over, wake_all};
use super::record::Of;
use super::relay::{self, WorkerSession};
use super::state::{HubState, WorkerCaps};
use super::{
    Admission, CapsGuard, PeerAuth, Router, WORKER_SILENCE_TIMEOUT, WorkerSvc, losses,
    supervise_job,
};
use crate::chunkio;
use crate::errors::{Result, chain};
use crate::proto::worker_hub_server::WorkerHub;
use crate::proto::{HubMessage, Register, WorkerMessage, attach_event, worker_message};
use crate::tailscale;

/// Demux worker messages to their builds and enforce the session-wide
/// silence deadline; closes every build channel on the way out.
pub(super) async fn route_loop(
    mut in_rx: mpsc::Receiver<WorkerMessage>,
    router: Router,
    admission: Arc<Mutex<Admission>>,
    state: Arc<HubState>,
    worker: u64,
) {
    loop {
        let m = match tokio::time::timeout(WORKER_SILENCE_TIMEOUT, in_rx.recv()).await {
            Err(_) => {
                tracing::warn!(
                    "worker sent nothing for {}s; assuming it is dead",
                    WORKER_SILENCE_TIMEOUT.as_secs()
                );
                break;
            }
            Ok(None) => break,
            Ok(Some(WorkerMessage { msg: Some(m) })) => m,
            Ok(Some(WorkerMessage { msg: None })) => continue,
        };
        state
            .metrics
            .count_msg(relay::msg_name(&m), m.encoded_len());
        if let worker_message::Msg::RequestJob(r) = &m {
            admission.lock().unwrap().declare(r);
            state.notify.notify_waiters();
            wake_all(&state.rooms);
            continue;
        }
        if let worker_message::Msg::Heartbeat(h) = &m {
            let keys: HashSet<String> = h.resumable_keys.iter().cloned().collect();
            state.beat(worker, keys.clone());
            state.held.lock().unwrap().insert(worker, keys);
            let changed = h.max_jobs.is_some_and(|jobs| {
                let mut caps = state.worker_caps.lock().unwrap();
                caps.get_mut(&worker)
                    .is_some_and(|c| mem::replace(&mut c.max_jobs, jobs) != jobs)
            });
            if changed {
                state.regen_nix_config();
            }
        }
        router.route(m).await;
    }
    router.close_all();
}

#[tonic::async_trait]
impl WorkerHub for WorkerSvc {
    type ControlStream = ReceiverStream<Result<HubMessage, Status>>;
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn control(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let remote = request
            .extensions()
            .get::<TcpConnectInfo>()
            .and_then(|i| i.remote_addr);
        let mut inbound = request.into_inner();
        let Some(WorkerMessage {
            msg: Some(worker_message::Msg::Register(mut register)),
        }) = inbound.message().await?
        else {
            return Err(Status::invalid_argument("first message must be Register"));
        };
        if let PeerAuth::Tailscale {
            socket,
            allowed_tags,
        } = self.auth.as_ref()
        {
            let Some(addr) = remote else {
                return Err(Status::unauthenticated("no peer address"));
            };
            let who = tailscale::whois(socket, addr).await.map_err(|e| {
                tracing::warn!(%addr, "tailscale whois failed: {}", chain(&e));
                Status::unauthenticated("peer is not on the tailnet")
            })?;
            if !allowed_tags.is_empty() && !who.tags.iter().any(|t| allowed_tags.contains(t)) {
                tracing::warn!(
                    node = who.node_name,
                    tags = ?who.tags,
                    "rejecting worker without an allowed tailscale tag"
                );
                return Err(Status::permission_denied(
                    "tailscale node tag not in tailscale-allowed-tags",
                ));
            }
            // The tailnet-asserted name is authoritative; the worker's
            // self-reported one would let any tailnet peer impersonate
            // another in logs and metrics.
            register.worker_name = who.node_name;
        }
        if register.session.is_empty() {
            return Err(Status::invalid_argument("Register names no session"));
        }
        tracing::info!(
            worker = register.worker_name,
            caps = ?register.caps,
            cores = register.cores,
            build_memory = register.build_memory,
            "worker registered"
        );

        let (out_tx, out_rx) = mpsc::channel::<Result<HubMessage, Status>>(64);
        let streams = self.pending.control(&register, inbound, out_tx);
        let state = self.state.clone();
        tokio::spawn(async move {
            if let Some((ctl, bulk)) = streams.await {
                worker_loop(state, register, ctl, bulk).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(out_rx)))
    }

    async fn session(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        self.pending.session(request).await
    }
}

/// The capabilities a worker registered, connected now.
fn caps_of(register: &Register) -> WorkerCaps {
    WorkerCaps {
        name: register.worker_name.clone(),
        connected_at: Instant::now(),
        systems: register
            .caps
            .iter()
            .map(|c| (c.system.clone(), c.features.iter().cloned().collect()))
            .collect(),
        max_jobs: register.max_jobs,
    }
}

/// A worker session: its Control, and its Session.
pub(super) async fn worker_loop(state: Arc<HubState>, register: Register, ctl: Half, bulk: Half) {
    let ((out_tx, in_rx), (bulk_tx, bulk_rx)) = (ctl, bulk);
    tokio::spawn(beat(out_tx.downgrade()));
    let caps = caps_of(&register);
    let admission = Arc::new(Mutex::new(Admission::default()));
    let router = Router::default();
    let (cores, memory) = (register.cores, register.build_memory);
    let room = Room::new(admission.clone(), caps.clone(), &router, cores, memory);
    let caps_guard = CapsGuard::new(state.clone(), caps.clone(), room);
    // Builds this worker still holds from before a hub restart; jobs
    // with these keys go to it regardless of capacity (their slots are
    // already occupied by them).
    let worker_id = caps_guard.id;
    let limit = register.build_timeout_secs.map(Duration::from_secs);
    state
        .build_timeouts
        .lock()
        .unwrap()
        .insert(worker_id, limit);
    state
        .held
        .lock()
        .unwrap()
        .insert(worker_id, register.resumable_keys.iter().cloned().collect());
    let mut route = tokio::spawn(route_loop(
        in_rx,
        router.clone(),
        admission.clone(),
        state.clone(),
        worker_id,
    ));
    let mut bulk = tokio::spawn(route_bulk(bulk_rx, router.clone()));
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(bulk_tx)));

    'outer: loop {
        let (job, resumed) = loop {
            if out_tx.is_closed() || route.is_finished() || bulk.is_finished() {
                break 'outer;
            }
            let name = &register.worker_name;
            // resumed builds already occupy their slot on the worker
            if let Some(job) = state.take_job_by_key(&caps, worker_id).await {
                let Some(job) = losses::settle(&state, job, name, true).await else {
                    continue;
                };
                admission.lock().unwrap().sent += 1;
                break (job, true);
            }
            let free = admission.lock().unwrap().free;
            if free > 0
                && let Some(job) = state.take_job(&caps, worker_id).await
            {
                let Some(job) = losses::settle(&state, job, name, false).await else {
                    continue;
                };
                let mut a = admission.lock().unwrap();
                a.free = a.free.saturating_sub(1);
                a.sent += 1;
                break (job, false);
            }
            // notify_waiters() wakes only current waiters; the timeout
            // closes the race between checking the queue and awaiting.
            tokio::select! {
                () = state.notify.notified() => {}
                () = caps_guard.room.wake.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = &mut route => break 'outer,
                _ = &mut bulk => break 'outer,
            }
        };
        tracing::info!(
            id = job.id,
            worker = register.worker_name,
            "dispatching build"
        );
        let (expected, k) = (state.used.expected(&job.req), Used::key(&job.req));
        let dispatched = admission
            .lock()
            .unwrap()
            .dispatched(resumed, expected, register.cores);
        let (of, worker) = (Of::new(&job), &register.worker_name);
        state.record.dispatch(&job.req, &of, worker, &dispatched);
        // Tell the attach client where its build runs.
        let told = attach_event::Event::Dispatched(register.worker_name.clone());
        let told = job.replay.publish(told);
        hand_over(&state.rooms, &caps_guard.room, told).await;
        state
            .metrics
            .observe_queue(&job.req.system, job.queued_at.elapsed());
        let in_rx = router.register(&job.id, (expected.milli, expected.bytes), expected.secs, k);
        wake_all(&state.rooms);
        tokio::spawn(supervise_job(
            state.clone(),
            job,
            router.clone(),
            out_tx.clone(),
            in_rx,
            (sess.clone(), admission.clone()),
            (worker_id, register.worker_name.clone()),
        ));
    }
    // Builds in flight fail through their closed router channels.
    route.abort();
    bulk.abort();
    router.close_all();
    drop(caps_guard);
    state.fail_unservable().await;
    tracing::info!(worker = register.worker_name, "worker disconnected");
}
