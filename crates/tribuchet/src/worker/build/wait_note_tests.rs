//! A build that waits for a build agent says so in its client's log:
//! once to each session that holds it while it waits, as soon as that
//! session has room, naming the worker as the hub knows it.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::timeout;

use super::{ActiveBuild, WorkerCtx};
use crate::errors::Result;
use crate::hub::testlog;
use crate::proto::{BuildAssignment, WorkerMessage, worker_message};
use crate::worker::resume::ResumableBuild;

const KEY: &str = "test-key";
const ID: &str = "0123456789abcdef0123456789abcde1";
const LATER_ID: &str = "0123456789abcdef0123456789abcde2";

fn note(name: &str) -> String {
    format!("tribuchet: no build agent on worker {name} is free or reachable; waiting for one\n")
}

/// A staged build in its worker's registry for the session behind
/// `out_tx`, as launch_build leaves it, from a hub that knows the worker
/// as `name`. Its worker has one agent, at down.sock.
fn launched(
    dir: &Path,
    out_tx: &mpsc::Sender<WorkerMessage>,
    name: &str,
) -> Result<(Arc<WorkerCtx>, ActiveBuild)> {
    let ctx = WorkerCtx::for_test(dir, 1, vec![dir.join("down.sock")])?;
    let (wake, _) = mpsc::unbounded_channel();
    let a = BuildAssignment {
        build_id: ID.into(),
        dedupe_key: KEY.into(),
        worker_name: name.into(),
        ..BuildAssignment::default()
    };
    let build = ActiveBuild::new(a, ctx.clone(), wake)?;
    ResumableBuild::insert(&ctx, KEY.into(), ID.into(), build.dir.clone(), None);
    let mut map = ctx.resumable.lock().unwrap();
    let e = map.get_mut(KEY).expect("just inserted");
    e.out_tx = Some(out_tx.clone());
    e.worker_name = name.into();
    drop(map);
    Ok((ctx, build))
}

/// The log chunks `rx` gets, as (build id, text), until no task can
/// run: on the paused clock the timeout elapses only then.
async fn told(rx: &mut mpsc::Receiver<WorkerMessage>) -> Vec<(String, String)> {
    let mut got = Vec::new();
    while let Ok(Some(m)) = timeout(Duration::from_secs(1), rx.recv()).await {
        let Some(worker_message::Msg::Log(l)) = &m.msg else {
            panic!("not a log chunk: {:?}", m.msg);
        };
        let text = String::from_utf8_lossy(&l.data).into_owned();
        got.push((l.build_id.clone(), text));
    }
    got
}

fn ids(notes: &[(String, String)]) -> Vec<&str> {
    notes.iter().map(|(id, _)| id.as_str()).collect()
}

/// The session the registry holds the build for is told, under the
/// build id it knows: an assignment that took the build over before
/// its wait began replaced both.
#[tokio::test(start_paused = true)]
async fn the_session_holding_the_build_is_told_under_its_build_id() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, mut rx) = mpsc::channel(4);
    let (ctx, build) = launched(dir.path(), &tx, "w")?;
    let (later_tx, mut later_rx) = mpsc::channel(4);
    {
        let mut map = ctx.resumable.lock().unwrap();
        let e = map.get_mut(KEY).expect("launched");
        e.build_id = LATER_ID.into();
        e.out_tx = Some(later_tx);
    }
    build.tell_waiting();
    assert_eq!(ids(&told(&mut later_rx).await), [LATER_ID]);
    assert_eq!(ids(&told(&mut rx).await), Vec::<&str>::new());
    Ok(())
}

/// The note names the worker as its hub knows it (in tailscale mode the
/// tailnet node name), not this host's own name.
#[tokio::test(start_paused = true)]
async fn the_note_names_the_worker_as_the_hub_knows_it() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, mut rx) = mpsc::channel(4);
    let (_ctx, build) = launched(dir.path(), &tx, "w-as-the-hub-knows-it")?;
    build.tell_waiting();
    let want = [(ID.to_owned(), note("w-as-the-hub-knows-it"))];
    assert_eq!(told(&mut rx).await, want);
    Ok(())
}

/// Lets every task run until none can: the paused clock moves only then.
async fn settle() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// A session whose queue is full is told once it has room, after what
/// it queued first; the build's start does not wait for that room
/// (tell_waiting returns on this task, which then makes the room).
#[tokio::test(start_paused = true)]
async fn a_full_session_is_told_once_it_has_room() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, mut rx) = mpsc::channel(1);
    let (_ctx, build) = launched(dir.path(), &tx, "w")?;
    tx.try_send(WorkerMessage::default()).expect("one place");
    build.tell_waiting();
    settle().await;
    assert_eq!(rx.recv().await, Some(WorkerMessage::default()));
    assert_eq!(ids(&told(&mut rx).await), [ID], "told once it had room");
    Ok(())
}

/// A session that takes over a waiting build is told too, under its
/// own build id and the worker's name as its hub knows it; the session
/// told before is not told again.
#[tokio::test(start_paused = true)]
async fn a_session_taking_over_a_waiting_build_is_told() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, mut rx) = mpsc::channel(4);
    let (ctx, build) = launched(dir.path(), &tx, "w")?;
    build.tell_waiting();
    assert_eq!(ids(&told(&mut rx).await), [ID]);
    let again = BuildAssignment {
        build_id: LATER_ID.into(),
        worker_name: "w-new".into(),
        ..build.assignment.clone()
    };
    let (new_tx, mut new_rx) = mpsc::channel(4);
    assert!(ctx.adopt_assignment(&again, &new_tx), "held");
    let notes = told(&mut new_rx).await;
    assert_eq!(ids(&notes), [LATER_ID], "the takeover");
    assert_eq!(notes[0].1, note("w-new"), "the takeover's name");
    assert_eq!(ids(&told(&mut rx).await), Vec::<&str>::new());
    Ok(())
}

/// A full session that takes the waiting build over again before it has
/// room is told once: the note pending from before the takeover is not
/// sent besides the takeover's.
#[tokio::test(start_paused = true)]
async fn a_wait_is_told_once_to_each_holding() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (tx, mut rx) = mpsc::channel(1);
    let (ctx, build) = launched(dir.path(), &tx, "w")?;
    tx.try_send(WorkerMessage::default()).expect("one place");
    build.tell_waiting();
    let again = BuildAssignment {
        build_id: LATER_ID.into(),
        ..build.assignment.clone()
    };
    assert!(ctx.adopt_assignment(&again, &tx), "held");
    settle().await;
    assert_eq!(rx.recv().await, Some(WorkerMessage::default()));
    assert_eq!(ids(&told(&mut rx).await), [LATER_ID], "told once");
    Ok(())
}

/// The wait's line says which wait it is: for the one agent leased by
/// another build, busy; for it down, unreachable. A line that said "free
/// or reachable" of both told neither.
#[tokio::test]
async fn the_wait_line_says_whether_the_agent_is_busy_or_unreachable() {
    for (down, slots, want) in [(false, 1, "busy"), (true, 0, "unreachable")] {
        testlog::capture();
        let dir = tempfile::tempdir().unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let (ctx, build) = launched(dir.path(), &tx, "w").unwrap();
        // Held to the end, as another build's lease.
        let other = if down {
            assert!(ctx.agents.mark_down(&dir.path().join("down.sock")));
            None
        } else {
            ctx.agents.lease()
        };
        assert_eq!(other.is_some(), !down);
        build.tell_waiting();
        let line = testlog::line("no build agent free or reachable");
        for field in [format!("slots={slots}"), format!(r#"agent_wait="{want}""#)] {
            assert!(line.contains(&field), "{field} in {line}");
        }
    }
}
