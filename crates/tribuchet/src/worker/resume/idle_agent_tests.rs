//! A rescan sets aside the free agents whose socket nothing listens on.

use std::fs;
use std::os::unix::net::UnixListener;
use std::pin::pin;
use std::task::{Context, Waker};

use super::rescan_agents;
use crate::worker::{WorkerCtx, agents::tests::spawn_agent};

/// One agent's socket listens. The other's file is what a stopped
/// socket unit leaves: bound once, its listener closed. Neither runs a
/// build. After a rescan the first is still free and the second down.
#[test]
fn a_rescan_sets_aside_a_free_agent_nothing_listens_on() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let (live, dead) = (dir.path().join("live.sock"), dir.path().join("dead.sock"));
    let _listener = UnixListener::bind(&live).expect("the live socket");
    drop(UnixListener::bind(&dead).expect("the dead socket"));
    let ctx = WorkerCtx::for_test(dir.path(), 2, vec![live.clone(), dead.clone()])
        .expect("a test worker");
    rescan_agents(&ctx, None);
    let seen = (ctx.agents.idle_sockets(), ctx.agents.down_sockets());
    assert_eq!(seen, (vec![live], vec![dead]), "free agents, down agents");
}

/// A live agent whose socket file was renamed after the bind is listed
/// under the old name: a rescan sets it aside, the probe reaches it and
/// it is free again. The session loop is woken as for any agent that
/// joins: a staged build that found no slot meanwhile would otherwise
/// wait for a wake that does not come.
#[test]
fn a_live_agent_set_aside_is_back_with_a_wake() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let (old, new) = (dir.path().join("old.sock"), dir.path().join("new.sock"));
    spawn_agent(&old, dir.path().join("a1")).expect("an agent");
    fs::rename(&old, &new).expect("the socket renamed");
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![new.clone()]).expect("a test worker");
    rescan_agents(&ctx, None);
    let seen = (ctx.agents.idle_sockets(), ctx.agents.down_sockets());
    assert_eq!(seen, (vec![new], vec![]), "free agents, down agents");
    let mut notified = pin!(ctx.slot_freed.notified());
    let mut cx = Context::from_waker(Waker::noop());
    let woken = notified.as_mut().poll(&mut cx);
    assert!(woken.is_ready(), "no wake for the agent that is back");
}

/// An agent that runs a build is not free, and is not set aside
/// whatever the table says of its socket.
#[test]
fn an_agent_that_runs_a_build_is_not_set_aside() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let socket = dir.path().join("1.sock");
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![socket.clone()]).expect("a test worker");
    ctx.agents.reserve(&socket);
    let aside = ctx.agents.set_aside(&socket);
    assert_eq!((aside, ctx.agents.usable()), (false, 1), "aside, usable");
}
