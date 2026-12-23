//! A build's limits count its running time, not the time its cgroup is
//! frozen: a section of the `lifecycle` sequence, run while the worker
//! has nothing else to build, on a kernel that counts a cgroup's frozen
//! time (cgroup.stat.local, Linux 6.18).

use crate::harness::{
    Node, bash, build_usage, run, succeed, succeed_t, wait_until_succeeds, write_file,
};

/// The client's max-silent-time, and how long the build must find
/// itself stopped before it ends.
const SILENT: u64 = 15;
/// The client's timeout, from the builder's start: the freeze must begin
/// within it, which is the one thing here that has to happen in time.
const TIMEOUT: u64 = 25;
/// Seconds root keeps the build frozen: longer than both limits.
const FROZEN: u64 = 30;

pub fn frozen_time() {
    // The build writes a line a second, so it is never silent while it
    // runs, and ends once two looks at the clock are SILENT apart.
    let expr = format!(
        r#"derivation {{
  name = "tt-frozen";
  system = "x86_64-linux";
  builder = builtins.storePath "{bash}" + "/bin/bash";
  args = [ "-c" ": frozen-build-marker; t=0; while s=$SECONDS; [ $((s - t)) -lt {SILENT} ]; do [ $s = $t ] || echo $s; t=$s; done; echo done > $out" ];
}}
"#,
        bash = bash(),
    );
    write_file(Node::Hub, "/root/frozen.nix", &expr);
    succeed(
        Node::Hub,
        &format!(
            "systemd-run --unit=frozenbuild bash -lc 'nix-build /root/frozen.nix --no-out-link \
             --option timeout {TIMEOUT} --option max-silent-time {SILENT} > /tmp/frozen.out 2>&1 \
             && touch /tmp/frozen.ok; touch /tmp/frozen.done'"
        ),
    );
    // bracket trick: do not match the pgrep wrapper's own cmdline
    let builder = "pgrep -of 'frozen-build-marke[r]'";
    wait_until_succeeds(Node::Worker, builder, 60);
    // Root freezes the build's cgroup, which is the builder's own, and
    // thaws it once both limits have passed by the wall clock.
    let id = succeed_t(
        Node::Worker,
        &format!(
            "cg=/sys/fs/cgroup$(cut -d: -f3- /proc/$({builder})/cgroup)\n\
             [[ $cg == */build-* ]]\n\
             echo \"${{cg##*/build-}}\"\n\
             echo 1 > \"$cg/cgroup.freeze\"\n\
             sleep {FROZEN}\n\
             echo 0 > \"$cg/cgroup.freeze\" || true"
        ),
        FROZEN + 30,
    );
    wait_until_succeeds(Node::Hub, "test -e /tmp/frozen.done", 60);
    let built = run(Node::Hub, "test -e /tmp/frozen.ok").code == 0;
    let out = succeed(Node::Hub, "cat /tmp/frozen.out");
    assert!(
        built,
        "frozen {FROZEN}s with timeout {TIMEOUT} and max-silent-time {SILENT}: {out}"
    );
    // The hub's usage line counts the whole freeze, from root's write of
    // 1 to its write of 0, and no longer than the build ran.
    let (frozen, wall) = build_usage(id.trim());
    let whole = i64::try_from(FROZEN * 1000).unwrap();
    assert!((whole..=wall).contains(&frozen), "{frozen} of {wall} ms");
}
