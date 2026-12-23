//! The `daemon` phase: what the hub does when Nix's real daemon refuses
//! the hub (hub/relay/daemon.rs). Each build has an input only the hub
//! has, so the worker asks for it and the hub queries its daemon for it.
//! Which failure fails a build and which is waited out, by what the hub
//! saw, is the hub's unit tests' (hub/relay/daemon/tests.rs); these give
//! them the real daemon's side: its journal's refusal of the hub's user, a
//! close before the handshake when it cannot fork, and what its journal
//! says of an OOM kill in its unit. Each case sets its daemon up and puts
//! it back; they share the hub's daemon, so they run one at a time.

use std::panic::catch_unwind;
use std::thread;

use crate::harness::{
    Node, assert_journal, bash, count, ended, more_than, run, submit, succeed, wait_until_succeeds,
    write_file,
};

/// The hub's daemon as a case set it up, put back by its command when
/// dropped, however the case ends: a case that fails leaves the next
/// ones none of its setup.
struct SetUp(String);

impl SetUp {
    fn new(setup: &str, back: &str) -> Self {
        let back = Self(back.into());
        succeed(Node::Hub, setup);
        back
    }
}

impl Drop for SetUp {
    fn drop(&mut self) {
        // A panic while a failed case unwinds would abort the run.
        if thread::panicking() {
            run(Node::Hub, &self.0);
        } else {
            succeed(Node::Hub, &self.0);
        }
    }
}

/// A case that fails puts the daemon back all the same: here one that
/// capped its tasks.
#[test]
fn a_case_that_fails_puts_its_daemon_back() {
    let property = "systemctl set-property --runtime nix-daemon.service";
    let failed = catch_unwind(|| {
        let _capped = SetUp::new(
            &format!("{property} TasksMax=7"),
            &format!("{property} TasksMax=infinity"),
        );
        panic!("the case fails, as this test means it to");
    });
    assert!(failed.is_err());
    let tasks = succeed(
        Node::Hub,
        "systemctl show -p TasksMax --value nix-daemon.service",
    );
    assert_eq!(
        tasks.trim(),
        "infinity",
        "the failed case's cap outlived it"
    );
}

/// Asks for tt-`name` as root on the store itself (the daemon may refuse
/// root), submitted as the unit `name`. It requires a feature the worker
/// has; unless `can_local`, this client's store lacks it, so its Nix
/// cannot build it, and the case cannot pass by the hub building it.
fn ask(name: &str, can_local: bool) {
    let expr = format!(
        r#"derivation {{
  name = "tt-{name}";
  system = "x86_64-linux";
  requiredSystemFeatures = [ "big-parallel" ];
  builder = builtins.storePath "{bash}" + "/bin/bash";
  args = [ "-c" "read -r x < ${{builtins.toFile "input-{name}" "{name}"}}; echo $x > $out" ];
}}"#,
        bash = bash(),
    );
    write_file(Node::Hub, &format!("/root/{name}.nix"), &expr);
    let features = (!can_local).then_some("?system-features=uid-range");
    let store = format!("local{}", features.unwrap_or_default());
    let build = format!("nix-build /root/{name}.nix --no-out-link --store \"{store}\"");
    submit(name, &build);
}

/// Its exit status and output, once it ended.
fn outcome(name: &str, secs: u64) -> (String, String) {
    let rc = ended(name, secs);
    (rc, succeed(Node::Hub, &format!("cat /tmp/{name}.out")))
}

/// A daemon refusing the hub's user, root, closes each new connection
/// before the handshake: a client whose Nix cannot build it fails, told
/// what the daemon's journal says. Once root is let in, the next build
/// succeeds: each build judges its own. The daemon's workers go too
/// (KillMode=process keeps them across a restart): one left from an
/// earlier case served the hub's pooled connection, and the build
/// succeeded through it.
#[test]
fn refused_user() {
    let dropin = "/run/systemd/system/nix-daemon.service.d";
    let refusing = SetUp::new(
        &format!(
            "mkdir -p /run/refuse {dropin} && \
             printf 'include /etc/nix/nix.conf\\nallowed-users = nobody\\ntrusted-users =\\n' \
               > /run/refuse/nix.conf && \
             printf '[Service]\\nEnvironment=NIX_CONF_DIR=/run/refuse\\n' > {dropin}/refuse.conf && \
             systemctl daemon-reload && {{ systemctl kill --signal=SIGKILL nix-daemon.service || true; }} \
             && systemctl restart nix-daemon"
        ),
        &format!(
            "rm {dropin}/refuse.conf && systemctl daemon-reload && systemctl restart nix-daemon"
        ),
    );
    ask("refused", false);
    let (rc, log) = outcome("refused", 300);
    assert_ne!(rc, "0", "refused succeeded: {log}");
    assert!(
        log.contains("does not let the hub's user root connect, as its journal says"),
        "{log}"
    );
    assert_journal(
        Node::Hub,
        "nix-daemon",
        "is not allowed to connect to the Nix daemon",
    );

    drop(refusing);
    ask("fixed", false);
    let (rc, log) = outcome("fixed", 180);
    assert_eq!(rc, "0", "{log}");
}

/// A daemon that cannot fork a worker (its unit's TasksMax 1) closes each
/// new connection alike, its journal naming no refusal of the hub's user,
/// as the hub says: the build waits and succeeds once the daemon can fork.
#[test]
fn forkless() {
    // Socket-activated: started by a query, so that it has made the
    // threads it starts with (TasksMax counts them) before the cap.
    let capped = SetUp::new(
        "NIX_REMOTE=daemon nix-store -q --hash $(readlink -f /run/current-system) && \
         systemctl set-property --runtime nix-daemon.service TasksMax=1",
        "systemctl set-property --runtime nix-daemon.service TasksMax=infinity",
    );
    // Its workers, the hub's pooled connections' among them, killed (a
    // worker's SIGTERM may be blocked): each new connection needs a fork.
    let pid: u32 = succeed(
        Node::Hub,
        "systemctl show -p MainPID --value nix-daemon.service",
    )
    .trim()
    .parse()
    .unwrap();
    assert!(pid > 1, "nix-daemon's main pid {pid}");
    succeed(Node::Hub, &format!("pkill -KILL -P {pid} || true"));
    let unrefused = "names no refusal of the hub.s user root: waiting";
    let waits = count(Node::Hub, "tribuchet-hub", unrefused);
    ask("forkless", true);
    // Three attempts, each a close its journal does not call a refusal,
    // and the daemon's own word that it could not fork: then the build
    // must still be waiting. Nix says "unable to fork" up to 2.35 and
    // "unable to vfork" from 2.36 on Linux.
    let three = more_than("tribuchet-hub", unrefused, waits + 2);
    wait_until_succeeds(Node::Hub, &three, 300);
    wait_until_succeeds(
        Node::Hub,
        &more_than("nix-daemon", "unable to v\\?fork", 0),
        60,
    );
    assert_ne!(
        run(Node::Hub, "test -e /tmp/forkless.rc").code,
        0,
        "ended while no worker could fork: {}",
        succeed(Node::Hub, "cat /tmp/forkless.out")
    );
    drop(capped);
    let (rc, log) = outcome("forkless", 300);
    assert_eq!(rc, "0", "{log}");
}

/// What systemd writes to nix-daemon's journal when the kernel OOM-kills in
/// its unit, read as the hub reads it: the first line of OOM in
/// hub/relay/daemon/tests.rs, where a drop then waits and evidence.rs reads
/// no crash, and no daemon worker that crashed. The hog runs at OOM score 1000.
#[test]
fn oom_kill_in_the_daemons_unit() {
    let since = succeed(Node::Hub, "date +%s");
    let _capped = SetUp::new(
        "sysctl -w vm.panic_on_oom=0 && systemctl start nix-daemon.service && \
         systemctl set-property --runtime nix-daemon.service MemoryMax=64M",
        "systemctl set-property --runtime nix-daemon.service MemoryMax=infinity",
    );
    run(
        Node::Hub,
        "bash -c 'echo $$ > /sys/fs/cgroup/system.slice/nix-daemon.service/cgroup.procs \
         && echo 1000 > /proc/self/oom_score_adj && head -c 256M /dev/zero | tail -n 1 >/dev/null'",
    );
    let read = format!(
        "journalctl --quiet --no-pager --output=cat --unit nix-daemon.service --since=@{}",
        since.trim()
    );
    let oom = "nix-daemon.service: The kernel OOM killer killed some processes in this unit.";
    wait_until_succeeds(
        Node::Hub,
        &format!("[ $({read} | grep -cxF '{oom}') -gt 0 ]"),
        30,
    );
    let journal = succeed(Node::Hub, &read);
    assert!(!journal.contains(" crashed"), "{journal}");
}
