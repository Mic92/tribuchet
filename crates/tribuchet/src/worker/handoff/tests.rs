//! The handoff socket: the worker's half.

use std::net::Shutdown;
use std::os::unix::fs::{FileTypeExt, MetadataExt};

use super::*;
use crate::proto::BuildAssignment;
use crate::worker::WorkerCtx;
use crate::worker::resume::ResumableBuild;
use sandbox_proto::agent::HandoffRequest;

const KEY: &str = "k";
const TOKEN: &[u8] = &[1; 16];

/// A worker serving handoffs in `dir`, one run of KEY ready under TOKEN,
/// whose listener's inode is the second value; the handoff socket third.
fn served(dir: &Path) -> (Arc<Handoffs>, u64, PathBuf) {
    let handoffs = Arc::new(Handoffs::default());
    let path = dir.join("handoff.sock");
    serve(&path, None, handoffs.clone()).unwrap();
    let listener = UnixListener::bind(dir.join("rpc.sock")).unwrap();
    let inode = fs::metadata(format!("/dev/fd/{}", listener.as_raw_fd()))
        .unwrap()
        .ino();
    handoffs.ready(KEY, TOKEN, OwnedFd::from(listener), dir);
    (handoffs, inode, path)
}

/// What the handoff socket at `path` answers `token` with: a listener's
/// inode, once the fetch hung up and the worker closed its end, or the
/// error; no answer within 30 s is an error too.
fn fetch(path: &Path, token: &[u8]) -> Result<u64, String> {
    let conn = UnixStream::connect(path).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let req = call::Call::Handoff(HandoffRequest {
        token: token.to_vec(),
    });
    framing::send_call(&conn, req, &[]).unwrap();
    let (_, mut fds) = framing::recv_reply(&conn).map_err(|e| e.to_string())?;
    let fd = fds.pop().ok_or("no listener")?;
    conn.shutdown(Shutdown::Write).unwrap();
    let rest = io::Read::read(&mut &conn, &mut [0u8]).map_err(|e| e.to_string())?;
    assert_eq!(rest, 0, "the worker answered more");
    Ok(fs::metadata(format!("/dev/fd/{}", fd.as_raw_fd()))
        .unwrap()
        .ino())
}

/// The fds of this process that are the socket `inode`. /dev/fd lists
/// them on Linux (through /proc) and on macOS, which has no /proc; a
/// stat there is the socket's own on both.
fn copies(inode: u64) -> usize {
    (fs::read_dir("/dev/fd").unwrap().flatten())
        .filter_map(|f| fs::metadata(f.path()).ok())
        .filter(|m| m.file_type().is_socket() && m.ino() == inode)
        .count()
}

/// The listener goes only to the holder of its run's token, and
/// once; the worker keeps no copy after; the run's dir records it.
#[test]
fn handoff_needs_the_runs_token_and_happens_once() {
    let dir = tempfile::tempdir().unwrap();
    let (handoffs, inode, path) = served(dir.path());
    let wrong = fetch(&path, &[2; 16]).unwrap_err();
    assert!(wrong.contains(NO_SUCH_RUN), "{wrong}");
    assert!(!dir.path().join(HANDED_OFF).exists());
    assert_eq!(fetch(&path, TOKEN), Ok(inode));
    let recorded = dir.path().join(HANDED_OFF).exists();
    assert!(recorded, "the handoff was not recorded");
    assert_eq!(copies(inode), 0, "the worker kept a copy");
    let again = fetch(&path, TOKEN).unwrap_err();
    assert!(again.contains("handed off already"), "{again}");
    assert!(!handoffs.lapsed(KEY, dir.path()), "a handed-off run lapsed");
}

/// The worker keeps its copy of the listener until the fetch, holding its
/// own, hung up; the listener then serves the producer. Closed at once,
/// its only reference would be in flight, which macOS's unp_gc flushes.
/// The count while connected races a worker that closes right after
/// sending: nothing it does before that close is observable without
/// waiting, and a holding worker gets there only after the hang-up.
#[test]
fn the_listener_is_held_until_its_fetch_hung_up() {
    let dir = tempfile::tempdir().unwrap();
    let (_handoffs, inode, path) = served(dir.path());
    let conn = UnixStream::connect(&path).unwrap();
    let req = call::Call::Handoff(HandoffRequest {
        token: TOKEN.to_vec(),
    });
    framing::send_call(&conn, req, &[]).unwrap();
    let (_, mut fds) = framing::recv_reply(&conn).unwrap();
    let listener = UnixListener::from(fds.pop().expect("no listener"));
    assert_eq!(
        copies(inode),
        2,
        "the worker let go before the fetch hung up"
    );
    conn.shutdown(Shutdown::Write).unwrap();
    let rest = io::Read::read(&mut &conn, &mut [0u8]).unwrap();
    assert_eq!(rest, 0, "the worker answered more");
    assert_eq!(copies(inode), 1, "the worker kept a copy");
    let mut producer = UnixStream::connect(dir.path().join("rpc.sock")).unwrap();
    io::Write::write_all(&mut producer, b"rpc").unwrap();
    let (mut accepted, _) = listener.accept().unwrap();
    let mut got = [0; 3];
    io::Read::read_exact(&mut accepted, &mut got).unwrap();
    assert_eq!(&got, b"rpc", "what the producer sent");
}

/// The hub's dispatch of a resume gives its attach a token of its
/// own, which the worker takes in place of the first.
#[test]
fn a_resume_retokens_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let (handoffs, inode, path) = served(dir.path());
    handoffs.retoken(KEY, &[3; 16]);
    assert!(fetch(&path, TOKEN).is_err(), "the old token still served");
    assert_eq!(fetch(&path, &[3; 16]), Ok(inode));
}

/// A failed send records no handoff and keeps the listener for
/// the next request; a restarted worker (no entry) finds a run lapsed
/// unless its dir records the handoff.
#[test]
fn a_handoff_is_recorded_only_after_its_send() {
    let dir = tempfile::tempdir().unwrap();
    let (handoffs, inode, _) = served(dir.path());
    let (key, listener) = handoffs.take(TOKEN).unwrap();
    handoffs.handed(&key, Err(listener));
    assert!(
        !dir.path().join(HANDED_OFF).exists(),
        "recorded before a send"
    );
    assert_eq!(copies(inode), 1, "the listener was not kept");
    let (key, listener) = handoffs.take(TOKEN).expect("not offered again");
    drop(listener);
    handoffs.handed(&key, Ok(()));
    let restarted = Handoffs::default();
    assert!(
        !restarted.lapsed(KEY, dir.path()),
        "a recorded handoff lapsed"
    );
    let other = tempfile::tempdir().unwrap();
    assert!(
        restarted.lapsed(KEY, other.path()),
        "an unrecorded run did not lapse"
    );
}

/// A listener no attach fetched by its
/// deadline is closed, so the producer's connect() is refused rather than
/// queued, and the run lapses; one fetched in time never does. Closed is
/// read from this process's fds: a connect would also reach a copy that a
/// parallel test's fork holds until its exec.
#[test]
fn the_deadline_closes_an_unfetched_listener() {
    let dir = tempfile::tempdir().unwrap();
    let handoffs = Handoffs::default();
    let path = dir.path().join("rpc.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let inode = fs::metadata(format!("/dev/fd/{}", listener.as_raw_fd()))
        .unwrap()
        .ino();
    handoffs.ready(KEY, TOKEN, OwnedFd::from(listener), dir.path());
    assert!(
        !handoffs.lapsed(KEY, dir.path()),
        "lapsed before its deadline"
    );
    assert!(UnixStream::connect(&path).is_ok(), "not listening");
    handoffs.runs.lock().unwrap().get_mut(KEY).unwrap().deadline = Some(Instant::now());
    assert!(
        handoffs.lapsed(KEY, dir.path()),
        "not lapsed at its deadline"
    );
    assert_eq!(copies(inode), 0, "the lapsed listener is still open");
}

/// An empty token names no run, not even one given none (by a hub
/// that predates producers): no listener goes out for it.
#[test]
fn an_empty_token_names_no_run() {
    let dir = tempfile::tempdir().unwrap();
    let handoffs = Arc::new(Handoffs::default());
    let path = dir.path().join("handoff.sock");
    serve(&path, None, handoffs.clone()).unwrap();
    let listener = UnixListener::bind(dir.path().join("rpc.sock")).unwrap();
    handoffs.ready(KEY, &[], OwnedFd::from(listener), dir.path());
    let got = fetch(&path, &[]);
    let refused = got.as_ref().is_err_and(|e| e.contains(NO_SUCH_RUN));
    assert!(refused, "an empty token was served: {got:?}");
}

/// The hub tells attach a run's token at Started, which the worker
/// sends once it expects the run, before the agent started its builder
/// (which may wait for an agent): a request that comes first waits for
/// the listener, and is served once it came; one for a run that ended
/// first is refused. A token of no run expected here is refused at once.
#[test]
fn a_request_before_the_run_is_ready_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let handoffs = Arc::new(Handoffs::default());
    let path = dir.path().join("handoff.sock");
    serve(&path, None, handoffs.clone()).unwrap();
    let early = |token: &'static [u8]| {
        let path = path.clone();
        thread::spawn(move || fetch(&path, token))
    };
    handoffs.expect(KEY, TOKEN, dir.path());
    handoffs.expect("ended", &[2; 16], dir.path());
    let (asked, ended) = (early(TOKEN), early(&[2; 16]));
    thread::sleep(Duration::from_millis(200));
    let listener = UnixListener::bind(dir.path().join("rpc.sock")).unwrap();
    let inode = fs::metadata(format!("/dev/fd/{}", listener.as_raw_fd()))
        .unwrap()
        .ino();
    handoffs.ready(KEY, TOKEN, OwnedFd::from(listener), dir.path());
    handoffs.forget("ended");
    assert_eq!(asked.join().unwrap(), Ok(inode), "the early request");
    let ended = ended.join().unwrap().unwrap_err();
    assert!(ended.contains(NO_SUCH_RUN), "a run that ended: {ended}");
    let unknown = fetch(&path, &[3; 16]).unwrap_err();
    assert!(unknown.contains(NO_SUCH_RUN), "{unknown}");
}

/// A resume retokens a run whose listener no attach fetched
/// yet: its attach is told the new token now, so the listener waits
/// HANDOFF_DEADLINE from the resume, not from the run's start. One handed
/// off never lapses either way.
#[test]
fn a_resume_gives_an_unfetched_listener_its_deadline_again() {
    let dir = tempfile::tempdir().unwrap();
    let (handoffs, inode, path) = served(dir.path());
    handoffs.runs.lock().unwrap().get_mut(KEY).unwrap().deadline = Some(Instant::now());
    handoffs.retoken(KEY, &[3; 16]);
    assert!(
        !handoffs.lapsed(KEY, dir.path()),
        "lapsed at the start's deadline after a resume"
    );
    assert_eq!(fetch(&path, &[3; 16]), Ok(inode));
}

/// A worker serves the handoff socket only where its config names one,
/// at mode 0660: its owner and its group (handoff-gid) reach it.
#[test]
fn the_handoff_socket_is_served_only_where_set_for_its_group() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("handoff.sock");
    let config = |extra: String| -> WorkerConfig {
        toml::from_str(&format!("hub = \"http://hub\"\n{extra}")).unwrap()
    };
    let unset = start(&config(String::new())).unwrap();
    assert!(unset.is_none(), "served with no handoff-socket");
    let set = start(&config(format!(
        "handoff-socket = {:?}",
        path.display().to_string()
    )));
    assert!(set.is_ok_and(|h| h.is_some()), "not served where set");
    let served = UnixStream::connect(&path).is_ok();
    assert!(served, "nothing serves the socket");
    let answer = fetch(&path, TOKEN).unwrap_err();
    assert!(answer.contains(NO_SUCH_RUN), "{answer}");
    let mode = fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o660, "the socket's mode");
}

/// A connection that sends no request is answered, and so let go, once
/// RECV_TIMEOUT passed: no serving thread waits on it for ever.
#[test]
fn a_silent_connection_is_let_go() {
    let dir = tempfile::tempdir().unwrap();
    let handoffs = Arc::new(Handoffs::default());
    let path = dir.path().join("handoff.sock");
    serve(&path, None, handoffs).unwrap();
    let conn = UnixStream::connect(&path).unwrap();
    conn.set_read_timeout(Some(RECV_TIMEOUT + Duration::from_secs(5)))
        .unwrap();
    let answer = framing::recv_reply(&conn)
        .map(drop)
        .map_err(|e| e.to_string());
    let answered = answer
        .as_ref()
        .is_err_and(|e| e.contains("expected a handoff request"));
    assert!(answered, "the silent connection was held: {answer:?}");
}

/// A later dispatch of a run held here is adopted under the token the hub
/// gave that dispatch's attach, which the listener then goes to.
#[test]
fn an_adoption_retokens_its_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    let handoffs = Arc::new(Handoffs::default());
    Arc::get_mut(&mut ctx).unwrap().handoffs = Some(handoffs.clone());
    let listener = UnixListener::bind(dir.path().join("rpc.sock")).unwrap();
    handoffs.ready(KEY, TOKEN, OwnedFd::from(listener), dir.path());
    ResumableBuild::insert(&ctx, KEY.into(), "b1".into(), dir.path().into(), None);
    let a = BuildAssignment {
        build_id: "b2".into(),
        dedupe_key: KEY.into(),
        handoff_token: vec![3; 16],
        ..Default::default()
    };
    let (out_tx, _out_rx) = tokio::sync::mpsc::channel(8);
    assert_eq!(ctx.adopt_assignment(&a, &out_tx), Some(false));
    assert!(handoffs.take(&[3; 16]).is_ok(), "not under the new token");
    // Gone from the registry, the log tailer stops.
    ctx.resumable.lock().unwrap().clear();
}
