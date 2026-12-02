//! The `history` phase (nix/tests/phase-history.nix): what builds of a
//! stem used steers the next one, whatever it declares, from the hub's
//! build record across a restart and a kill. Two workers, the worker
//! VM's and one on the hub VM, three agents on two cores each. Once a
//! `hot` build (both cores busy) and a `nap` (no core) have run, the hub
//! is restarted, then killed; a `hot` build then runs on one worker, two
//! naps go to the other, which that hot build leaves less full, and a
//! second hot build follows them there, the naps using no core. Without
//! the record's fold every build is the prior one core: the second nap
//! ties the two workers, and goes to either, and wherever it went the
//! second hot build fails the test.

use crate::harness::{Node, ended, journal, submit_placed, succeed, wait_until_succeeds};

/// Wait until both workers' sessions with the running hub have declared
/// their free slots: in its journal since it last started.
fn both_declared() {
    let declared = "[ $(journalctl -a _SYSTEMD_INVOCATION_ID=$(systemctl show -p InvocationID \
                    --value tribuchet-hub) | sed 's/\\x1b\\[[0-9;]*m//g' | grep 'capacity declared' \
                    | grep -o 'session=[0-9]*' | sort -u | wc -l) -ge 2 ]";
    wait_until_succeeds(Node::Hub, declared, 120);
}

/// The record, where hub.toml's [placement] record puts it
/// (nix/tests/phase-history.nix).
const RECORD: &str = "/var/lib/tt-history/record.sqlite";

/// The rows of the record, once the hub runs again.
fn rows() -> String {
    wait_until_succeeds(Node::Hub, "systemctl is-active tribuchet-hub.service", 60);
    let sql = format!("sqlite3 {RECORD} 'SELECT count(*) FROM result'");
    succeed(Node::Hub, &sql).trim().to_owned()
}

/// Restart the hub, which commits its record as it stops and folds it
/// as it starts; then kill it, and the next folds it still: a committed
/// row survives a kill.
fn restart() {
    succeed(Node::Hub, "systemctl restart tribuchet-hub.service");
    assert_eq!(rows(), "2", "the record after a restart");
    succeed(Node::Hub, "systemctl kill -s KILL tribuchet-hub.service");
    wait_until_succeeds(
        Node::Hub,
        "[ $(systemctl show -p NRestarts --value tribuchet-hub.service) -ge 1 ]",
        60,
    );
    assert_eq!(rows(), "2", "the record after a kill");
}

/// Submit build `name` of /etc/tt/`kind`.nix, running `secs` seconds;
/// the worker that holds it.
fn launch(kind: &str, name: &str, secs: u32) -> String {
    submit_placed(
        name,
        &format!(
            "nix-build /etc/tt/{kind}.nix --argstr name {name} --arg secs {secs} --no-out-link"
        ),
    )
}

// Its name has no `build_`, which the builds phase selects.
#[test]
fn a_learned_hot_one_goes_where_the_naps_are() {
    succeed(
        Node::Hub,
        "install -d /etc/tribuchet/tls \
         && install -m 0644 /root/ca/worker.crt /root/ca/ca.crt /etc/tribuchet/tls/ \
         && install -m 0600 /root/ca/worker.key /etc/tribuchet/tls/ \
         && systemctl start tribuchet-worker",
    );
    both_declared();
    // Placement weighs by the cores each worker registered: 2, not its 3
    // agents.
    let registered = format!(
        "[ $({} | grep 'worker registered' | grep -cw 'cores=2') -ge 2 ]",
        journal("tribuchet-hub")
    );
    succeed(Node::Hub, &registered);
    // What a hot build and a nap use, from one of each.
    launch("hot", "hot-0", 10);
    launch("nap", "nap-0", 10);
    assert_eq!([ended("hot-0", 120), ended("nap-0", 120)], ["0", "0"]);
    restart();
    // Each run's profile, as its worker's arbiter sampled it, is in the
    // record by its result. Over its running time the hot build ran 2
    // threads, the nap none: a 10 s run's point is one 200 ms sample, and
    // a nap's shell is runnable at instants as it starts and ends. The hot
    // build's points' CPU times sum to its result's, and their running
    // times, which leave frozen time out, to about its wall time.
    let of = |name: &str, value: &str, list: &str| {
        let sql = format!(
            "SELECT {value} FROM profile p JOIN result r ON r.id = p.result, \
             json_each(p.{list}) j, json_each(p.running_usec) t \
             WHERE j.key = t.key AND r.name = '{name}'"
        );
        let out = succeed(Node::Hub, &format!("sqlite3 -readonly {RECORD} \"{sql}\""));
        out.trim()
            .parse::<i64>()
            .unwrap_or_else(|_| panic!("{name} {value}: {out:?}"))
    };
    let threads = "sum(j.value * t.value) / sum(t.value)";
    let (hot, nap) = (
        of("hot-0", threads, "runnable_milli"),
        of("nap-0", threads, "runnable_milli"),
    );
    assert!(hot >= 1500 && nap <= 500, "profiles: hot {hot}, nap {nap}");
    let unsummed = of("hot-0", "max(r.cpu_usec) - sum(j.value)", "cpu_usec");
    assert_eq!(unsummed, 0, "hot-0's CPU points do not sum to its cpu_usec");
    let ran = of("hot-0", "max(r.wall_ms)", "running_usec");
    let covered = of("hot-0", "sum(j.value) / 1000", "running_usec");
    assert!(
        covered * 10 >= ran * 8 && covered <= ran + 2000,
        "hot-0's points cover {covered} ms of its {ran} ms"
    );
    both_declared();
    // 120 s builds: the placements below take seconds, and each counts
    // the builds before it only while they run.
    let busy = launch("hot", "hot-1", 120);
    for nap in ["nap-1a", "nap-1b"] {
        let to = launch("nap", nap, 120);
        println!("[history] {nap}: {to}");
        assert_ne!(to, busy, "{nap} went to the hot build's worker");
    }
    let to = launch("hot", "hot-2", 120);
    println!("[history] hot-2: {to}");
    assert_ne!(to, busy, "both hot builds on one worker");
    for name in ["hot-1", "nap-1a", "nap-1b", "hot-2"] {
        assert_eq!(ended(name, 300), "0", "{name}");
    }
}
