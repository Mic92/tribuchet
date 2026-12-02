//! The `held` phase (nix/tests/phase-held.nix): a worker restarted while a
//! running build's agent is busy in a long Finish, or stopped from outside
//! Tribuchet. The test makes the work long by stopping the userns helper
//! the agent waits on (SIGSTOP from the test, never the agent itself). A
//! build whose agent does not answer Adopt within AGENT_ANSWER (7 s) is
//! held until it does or its deadline passes, its client told it waits;
//! an agent busy in Finish answers.

use std::time::Instant;

use crate::harness::{Node, count, journal, run, succeed, wait_until_succeeds, write_file};

const AGENTS: &str = "/sys/fs/cgroup/system.slice/system-tribuchet\\x2dagent.slice";
const WORKER: &str = "tribuchet-worker";
const HELD: &str = "re-adopting build from its agent";
const ADOPTED: &str = "adopted running build";
const NOTE: &str = "does not answer; waiting for it";

/// How long the test waits for a helper to be caught (the 180 s the test
/// already waited), and so how long the catcher tries.
const CAUGHT: u64 = 180;

/// Stops (SIGSTOP) the agent's userns helper doing `$1` as soon as it runs,
/// for `$2` seconds at most, and records its pids. The pattern is split so
/// this script's own command line never matches it.
const CATCH: &str = r#"op=$1
pat="__agent""_fs [^ ]* $op "
end=$((SECONDS + $2))
until pkill -STOP -f "$pat"; do [ $SECONDS -lt $end ] || exit 1; done
pgrep -f "$pat" > /tmp/caught-$op"#;

/// Runs build `name` from the hub in the background, its client's output
/// and exit status in /tmp/held-NAME.{out,rc}.
fn launch(name: &str) {
    let unit = format!("held-{name}");
    let cmd = format!("nix-build /etc/tt/held-{name}.nix --no-out-link");
    succeed(
        Node::Hub,
        &format!(
            "systemd-run --unit={unit} bash -lc '{cmd} > /tmp/{unit}.out 2>&1; \
             echo $? > /tmp/{unit}.rc'"
        ),
    );
}

fn seen(pattern: &str) -> i64 {
    count(Node::Worker, WORKER, pattern)
}

/// A shell test that the worker logged `pattern` more than `n` times.
fn more_than(pattern: &str, n: i64) -> String {
    let journal = journal(WORKER);
    format!("[ $({journal} | grep -c '{pattern}') -gt {n} ]")
}

/// Whether build `name` ended with 0, within 300 s, and its output is
/// complete.
fn ok(name: &str) -> bool {
    wait_until_succeeds(Node::Hub, &format!("test -s /tmp/held-{name}.rc"), 300);
    let rc = succeed(Node::Hub, &format!("cat /tmp/held-{name}.rc"));
    let out = format!("test -e $(tail -n 1 /tmp/held-{name}.out)/ok");
    rc.trim() == "0" && run(Node::Hub, &out).code == 0
}

fn told(name: &str) -> bool {
    run(Node::Hub, &format!("grep -q '{NOTE}' /tmp/held-{name}.out")).code == 0
}

fn catch(op: &str) {
    write_file(Node::Worker, "/tmp/catch.sh", CATCH);
    succeed(
        Node::Worker,
        &format!("systemd-run --unit=catch-{op} bash -l /tmp/catch.sh {op} {CAUGHT}"),
    );
}

/// Waits for `catch(op)` to have stopped a helper, and shows the agents'
/// processes: the helper stopped (T), its agent not.
fn caught(op: &str) {
    wait_until_succeeds(
        Node::Worker,
        &format!("! systemctl is-active -q catch-{op} && test -s /tmp/caught-{op}"),
        CAUGHT,
    );
    let ps = succeed(
        Node::Worker,
        "ps -eo pid,ppid,stat,args | grep -E '[t]ribuchet agent|[_]_agent_fs' | cut -c1-160",
    );
    eprintln!("[held] {op} helper stopped:\n{ps}");
}

fn release(op: &str) {
    succeed(Node::Worker, &format!("kill -CONT $(cat /tmp/caught-{op})"));
}

fn restart() -> Instant {
    succeed(Node::Worker, &format!("systemctl restart {WORKER}"));
    Instant::now()
}

fn show(name: &str) {
    let lines = succeed(
        Node::Worker,
        &format!(
            "{} | grep -E 're-adopting|adopted|cancelled|joined|registered' | cut -c1-400 || true",
            journal(WORKER)
        ),
    );
    let out = succeed(Node::Hub, &format!("cut -c1-300 /tmp/held-{name}.out"));
    eprintln!("[held] {name}: worker journal:\n{lines}\n[held] {name}: client:\n{out}");
}

/// A worker restarted while F's agent is in Finish, its make-readable
/// helper stopped: the agent still answers Adopt, the Finish on a thread
/// of its own, so F is adopted at once, held never and its client told
/// nothing; F succeeds once the helper goes on.
#[test]
fn a_busy_finish() {
    let (held0, adopted0) = (seen(HELD), seen(ADOPTED));
    catch("make-readable");
    launch("F");
    caught("make-readable");
    let t = restart();
    let either = format!(
        "{} || {}",
        more_than(HELD, held0),
        more_than(ADOPTED, adopted0)
    );
    wait_until_succeeds(Node::Worker, &either, 60);
    eprintln!(
        "[held] F: held or adopted {:?} after the restart",
        t.elapsed()
    );
    // Long past AGENT_ANSWER, the helper still stopped.
    succeed(Node::Worker, "sleep 15");
    let while_busy = (seen(HELD) > held0, seen(ADOPTED) > adopted0, told("F"));
    // Stopped, not gone: no kill sweep of another call killed it.
    let alive = run(Node::Worker, "kill -0 $(cat /tmp/caught-make-readable)").code == 0;
    assert!(alive, "a kill sweep killed Finish's helper");
    release("make-readable");
    let done = ok("F");
    show("F");
    assert_eq!(
        (while_busy, done),
        ((false, true, false), true),
        "F (held, adopted, client told) while its agent was busy in Finish; F succeeded"
    );
}

/// A worker restarted while S's agent is stopped (SIGSTOP from outside):
/// S is held to its deadline (the worker's build timeout), its client
/// told, and adopted once the agent is continued.
#[test]
fn b_stopped_agent() {
    let (held0, adopted0) = (seen(HELD), seen(ADOPTED));
    let builds = format!("find '{AGENTS}' -mindepth 2 -maxdepth 2 -name 'build-*'");
    succeed(Node::Worker, &format!("{builds} > /tmp/builds-before"));
    launch("S");
    // S's build cgroup: the one not there before it was launched.
    let new = format!("{builds} | grep -vxF -f /tmp/builds-before");
    wait_until_succeeds(Node::Worker, &new, 120);
    let cg = succeed(Node::Worker, &new);
    let agent = cg
        .lines()
        .next()
        .unwrap()
        .rsplit('/')
        .nth(1)
        .unwrap()
        .to_owned();
    let signal = |s: &str| format!("systemctl kill --kill-whom=main --signal={s} '{agent}'");
    succeed(Node::Worker, &signal("SIGSTOP"));
    let t = restart();
    wait_until_succeeds(Node::Worker, &more_than(HELD, held0), 60);
    eprintln!("[held] S: held {:?} after the restart", t.elapsed());
    succeed(Node::Worker, "sleep 15");
    let while_stopped = (seen(ADOPTED) > adopted0, told("S"));
    succeed(Node::Worker, &signal("SIGCONT"));
    wait_until_succeeds(Node::Worker, &more_than(ADOPTED, adopted0), 60);
    eprintln!("[held] S: adopted {:?} after the restart", t.elapsed());
    let done = ok("S");
    show("S");
    assert_eq!(
        (while_stopped, done),
        ((false, true), true),
        "S (adopted, client told) while its agent was stopped; S succeeded"
    );
}
