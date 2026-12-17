//! The CPU arbiter on the real kernel's freezer: three sections of the
//! `lifecycle` sequence, run while the worker (2 CPUs, 2 slots, an agent
//! per CPU) has nothing else to build. Each wait is for a state; its
//! bound only ends a form that never reaches it, and no length of time
//! is asserted. Which build is frozen when, from what the arbiter
//! samples, is its unit tests'.

use std::collections::HashSet;

use crate::harness::{Node, bash, build_usage, run, succeed, wait_until_succeeds, write_file};

/// Seconds after which a build that was never told to stop fails.
const BOUND: u64 = 900;

/// Succeeds on a node where none of the builds below runs.
const NONE_RUNS: &str = "! pgrep -f 'arbiter-[a-f]-marke[r]'";

/// Six builds, `a` to `f`, each 5 processes spinning until `stop`
/// exists in its build directory: parallel for as long as it runs.
const BUILDS: &str = r#"let
  mk = name: derivation {
    name = "tt-arbiter-" + name;
    system = "x86_64-linux";
    builder = builtins.storePath "@bash@" + "/bin/bash";
    args = [ "-c" (": arbiter-" + name + "-marker; "
      + "spin() { while [ ! -e stop ]; do [ $SECONDS -lt @BOUND@ ] || exit 1; done; }; "
      + "p=; for i in 1 2 3 4 5; do spin & p=\"$p $!\"; done; "
      + "for q in $p; do wait $q || exit 1; done; echo ok > $out") ];
  };
in builtins.listToAttrs
  (map (n: { name = n; value = mk n; }) [ "a" "b" "c" "d" "e" "f" ])
"#;

/// A running build: its name, its builder's pid on the worker and its
/// build cgroup.
struct Build {
    name: &'static str,
    pid: String,
    cgroup: String,
}

impl Build {
    /// The command that succeeds while cgroup.events reads `frozen <n>`.
    fn frozen(&self, n: u8) -> String {
        format!("grep -qx 'frozen {n}' '{}/cgroup.events'", self.cgroup)
    }

    /// Tell it to end.
    fn stop(&self) {
        succeed(Node::Worker, &format!("touch /proc/{}/cwd/stop", self.pid));
    }

    /// `frozen_ms` and `wall_ms` of the hub's usage line of this build.
    fn usage(&self) -> (i64, i64) {
        build_usage(self.cgroup.rsplit("build-").next().unwrap())
    }
}

/// Ask for build `name` as a client of its own and wait for its builder.
fn start(name: &'static str, round: u32) -> Build {
    let files = format!("/tmp/arbiter-{name}");
    succeed(
        Node::Hub,
        &format!(
            "rm -f {files}.ok {files}.done && systemd-run --unit=arbiter-{name}-{round} bash -lc \
             'nix-build /root/arbiter.nix -A {name} --no-out-link > {files}.out 2> {files}.err \
             && touch {files}.ok; touch {files}.done'"
        ),
    );
    // bracket trick: do not match the pgrep wrapper's own cmdline
    let builder = format!("pgrep -of 'arbiter-{name}-marke[r]'");
    wait_until_succeeds(Node::Worker, &builder, 120);
    // The build cgroup: the builder's, cut at its build-<id>.
    let found = succeed(
        Node::Worker,
        &format!(
            "pid=$({builder})\n\
             cg=/sys/fs/cgroup$(cut -d: -f3- /proc/$pid/cgroup)\n\
             [[ $cg == */build-* ]]\n\
             id=${{cg#*/build-}}\n\
             echo \"$pid ${{cg%\"$id\"}}${{id%%/*}}\""
        ),
    );
    let (pid, cgroup) = found.trim().split_once(' ').expect("pid and cgroup");
    Build {
        name,
        pid: pid.to_owned(),
        cgroup: cgroup.to_owned(),
    }
}

/// Start `older`, then `younger` once the worker's clock reads a later
/// second than when `older` was seen running: builds lead by the second
/// they started in.
fn pair(older: &'static str, younger: &'static str, round: u32) -> (Build, Build) {
    wait_until_succeeds(Node::Worker, NONE_RUNS, 120);
    let older = start(older, round);
    succeed(
        Node::Worker,
        "s=$(date +%s); until [ $(date +%s) -gt $s ]; do sleep 0.1; done",
    );
    (older, start(younger, round))
}

/// Wait until one of the two is frozen: it is the younger, and the older
/// was never frozen.
fn wait_younger_frozen(older: &Build, younger: &Build) {
    let either = format!("{} || {}", older.frozen(1), younger.frozen(1));
    wait_until_succeeds(Node::Worker, &either, 120);
    let state = succeed(
        Node::Worker,
        &format!(
            "grep -hx 'frozen [01]' '{o}/cgroup.events' '{y}/cgroup.events' | tr '\\n' ' '; \
             grep frozen_usec '{o}/cgroup.stat.local'",
            o = older.cgroup,
            y = younger.cgroup
        ),
    );
    assert_eq!(
        state.trim(),
        "frozen 0 frozen 1 frozen_usec 0",
        "the older ({}), the younger ({}), the older's frozen time",
        older.name,
        younger.name
    );
}

/// Both builds end, succeeding; their outputs are deleted, so that the
/// same two builds can be asked for again.
fn both_succeed(builds: [&Build; 2]) {
    for b in builds {
        let files = format!("/tmp/arbiter-{}", b.name);
        wait_until_succeeds(Node::Hub, &format!("test -e {files}.done"), 120);
        let built = run(Node::Hub, &format!("test -e {files}.ok")).code == 0;
        let err = succeed(Node::Hub, &format!("cat {files}.err"));
        assert!(built, "{} did not succeed: {err}", b.name);
    }
    succeed(
        Node::Hub,
        "nix-store --delete $(cat /tmp/arbiter-a.out /tmp/arbiter-b.out)",
    );
}

/// Who may write build F's cgroup.freeze: its agent, the file's owner,
/// and root. Neither the worker nor L's agent nor F's build can open it
/// to write, nor F's build L's; the worker holds a write-only handle on
/// it, from the agent. Each probe writes 0: none freezes, and the one
/// that is let through is L's agent's on L's, which is not frozen.
fn a_builds_freeze_is_its_agents_to_write(l: &str, f: &str) {
    let uid_of = |path: &str| {
        succeed(Node::Worker, &format!("stat -c %u {path}"))
            .trim()
            .to_owned()
    };
    let pid = |unit: &str| format!("/proc/$(systemctl show -P MainPID '{unit}')");
    let agent = |cgroup: &str| uid_of(&pid(cgroup.rsplit('/').nth(1).unwrap()));
    let (worker, f_agent, l_agent) = (uid_of(&pid("tribuchet-worker")), agent(f), agent(l));
    let f_build = uid_of(&format!("'{f}'"));
    let uids = [&worker, &f_agent, &l_agent, &f_build];
    assert_eq!(
        uids.iter().collect::<HashSet<_>>().len(),
        4,
        "worker, F's and L's agents, F's build: {uids:?}"
    );
    let write = |who: &str, cgroup: &str| {
        run(
            Node::Worker,
            &format!(
                "setpriv --reuid={who} --regid={who} --clear-groups \
                 sh -c 'echo 0 > \"{cgroup}/cgroup.freeze\"'"
            ),
        )
    };
    for (who, uid, (whose, cgroup)) in [
        ("the worker", &worker, ("F's", f)),
        ("L's agent", &l_agent, ("F's", f)),
        ("F's build", &f_build, ("F's", f)),
        ("F's build", &f_build, ("L's", l)),
    ] {
        let o = write(uid, cgroup);
        assert!(
            o.code != 0 && o.combined().contains("Permission denied"),
            "{who} opened {whose} cgroup.freeze to write: {} {}",
            o.code,
            o.combined()
        );
    }
    let owner = uid_of(&format!("'{f}/cgroup.freeze'"));
    assert_eq!(owner, f_agent, "the owner of F's cgroup.freeze");
    // The handle: the worker's fds on F's cgroup.freeze, all write-only.
    let flags = succeed(
        Node::Worker,
        &format!(
            "p={}; for fd in $p/fd/*; do [ \"$(readlink $fd)\" = \"{f}/cgroup.freeze\" ] \
             && awk '/^flags/ {{print $2}}' $p/fdinfo/${{fd##*/}}; done; true",
            pid("tribuchet-worker")
        ),
    );
    let modes: Vec<i64> = flags
        .split_whitespace()
        .filter_map(|o| i64::from_str_radix(o, 8).ok())
        .map(|o| o & 3)
        .collect();
    assert!(
        !modes.is_empty() && modes.iter().all(|&m| m == 1),
        "the worker's fds on F's cgroup.freeze, by access mode: {modes:?}"
    );
    let o = write(&l_agent, l);
    assert_eq!(o.code, 0, "L's agent could not write L's: {}", o.combined());
}

/// Sections (i) and (ii): of two parallel builds the younger is frozen
/// while the older fills every CPU, and thawed once it no longer does;
/// both succeed; and only a build's agent and root may write its
/// cgroup.freeze. The same two builds are then asked for again, the
/// other one first: the one started first leads both times, which no
/// order of their keys gives.
pub fn the_oldest_parallel_build_leads() {
    let expr = BUILDS
        .replace("@bash@", &bash())
        .replace("@BOUND@", &BOUND.to_string());
    write_file(Node::Hub, "/root/arbiter.nix", &expr);
    for (older, younger, round) in [("a", "b", 1), ("b", "a", 2)] {
        let (l, f) = pair(older, younger, round);
        wait_younger_frozen(&l, &f);
        if round == 1 {
            a_builds_freeze_is_its_agents_to_write(&l.cgroup, &f.cgroup);
        }
        // The hub's usage line says how long each was frozen: the younger
        // for the 1 ms its cgroup has counted by now at the least, and
        // for no longer than it ran; the older not at all.
        let counted = "awk '/^frozen_usec/ && $2 >= 1000 { f = 1 } END { exit !f }'";
        let counted = format!("{counted} '{}/cgroup.stat.local'", f.cgroup);
        wait_until_succeeds(Node::Worker, &counted, 60);
        l.stop();
        wait_until_succeeds(Node::Worker, &f.frozen(0), 60);
        f.stop();
        both_succeed([&l, &f]);
        let ((frozen, wall), older) = (f.usage(), l.usage());
        assert!((1..=wall).contains(&frozen), "{frozen} of {wall} ms");
        assert_eq!(older.0, 0, "the older ({}) was frozen", l.name);
    }
}

/// Both builds are gone from the worker and both clients have ended. A
/// client whose worker is away for longer than the hub's grace is
/// failed, or handed its build back to run on the hub (the sequence's
/// stop section retries for that reason): a build that runs there is
/// told to stop too, and how these clients ended is not asserted.
fn both_end(builds: [&Build; 2]) {
    for b in builds {
        let n = b.name;
        let ended = format!(
            "for p in $(pgrep -f 'arbiter-{n}-marke[r]'); do \
             touch /proc/$p/cwd/stop || true; done; \
             test -e /tmp/arbiter-{n}.done"
        );
        wait_until_succeeds(Node::Hub, &ended, 120);
    }
    wait_until_succeeds(Node::Worker, NONE_RUNS, 120);
}

/// Section (iii): no freeze outlives its worker, with two builds of
/// its own a round. F, frozen behind L, is thawed once the worker is
/// killed and kept down: by its agent as the lease ends (ExecStopPost
/// cleared); frozen again as root, by the next worker as it adopts it
/// (its rule thaws only what it froze, and freezes no build that
/// shows no demand); and, in a second round with F's agent stopped,
/// by the worker unit's ExecStopPost as root.
pub fn no_freeze_outlives_its_worker() {
    let dropin = "/run/systemd/system/tribuchet-worker.service.d";
    let state = "systemctl show -P ActiveState tribuchet-worker";
    let restart = format!(
        "rm {dropin}/down.conf && systemctl daemon-reload \
         && systemctl reset-failed tribuchet-worker && systemctl start tribuchet-worker"
    );
    for (older, younger, round, agent_stopped) in [("c", "d", 3, false), ("e", "f", 4, true)] {
        let (l, f) = pair(older, younger, round);
        wait_younger_frozen(&l, &f);
        let agent = f.cgroup.rsplit('/').nth(1).unwrap();
        let signal = |s: &str| format!("systemctl kill --kill-whom=main --signal={s} '{agent}'");
        let (stop, clear) = if agent_stopped {
            (signal("SIGSTOP"), "")
        } else {
            ("true".to_owned(), "ExecStopPost=\\n")
        };
        succeed(
            Node::Worker,
            &format!(
                "{stop} && mkdir -p {dropin} \
                 && printf '[Service]\\nRestart=no\\n{clear}' > {dropin}/down.conf \
                 && systemctl daemon-reload \
                 && systemctl kill --kill-whom=main --signal=SIGKILL tribuchet-worker"
            ),
        );
        if !agent_stopped {
            let post = succeed(
                Node::Worker,
                "systemctl show -P ExecStopPost tribuchet-worker",
            );
            assert!(post.trim().is_empty(), "ExecStopPost not cleared: {post}");
        }
        // Thawed by its agent, or with that stopped by ExecStopPost.
        wait_until_succeeds(Node::Worker, &f.frozen(0), 60);
        wait_until_succeeds(Node::Worker, &format!("test \"$({state})\" = failed"), 60);
        l.stop();
        if agent_stopped {
            succeed(Node::Worker, &format!("{} && {restart}", signal("SIGCONT")));
        } else {
            // Frozen again as root, as root may leave it: the next
            // worker thaws it as it adopts it.
            let freeze = format!("echo 1 > '{}/cgroup.freeze'", f.cgroup);
            succeed(Node::Worker, &freeze);
            wait_until_succeeds(Node::Worker, &f.frozen(1), 60);
            succeed(Node::Worker, &restart);
            wait_until_succeeds(Node::Worker, &f.frozen(0), 60);
        }
        f.stop();
        both_end([&l, &f]);
    }
}
