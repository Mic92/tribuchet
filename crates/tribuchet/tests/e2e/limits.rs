//! A client's `timeout` and `max-silent-time` are the worker's to count,
//! over the build's running time: a section of the `lifecycle` sequence,
//! run while the worker has two slots and nothing else to build.

use std::time::Instant;

use crate::harness::{Node, bash, run, succeed, wait_until_succeeds, write_file};

/// Seconds the two holders keep the worker's slots.
const HOLD: u64 = 45;
/// The queued build's timeout: shorter than its wait behind the holders,
/// longer than its own run.
const TIMEOUT: u64 = 15;

/// `nix-build` of attribute `attr` with `args` on the hub: its exit code
/// and output.
fn nix_build(attr: &str, args: &str) -> (i32, String) {
    let cmd = format!("nix-build /root/limits.nix -A {attr} --no-out-link {args}");
    let code = run(Node::Hub, &format!("{cmd} > /tmp/limits.out 2>&1")).code;
    (code, succeed(Node::Hub, "cat /tmp/limits.out"))
}

pub fn client_limits() {
    // Each build is silent and busy-waits `secs` of wall clock.
    let expr = format!(
        r#"let
  bash = builtins.storePath "{bash}";
  mk = name: secs: derivation {{
    name = "tt-limits-" + name;
    system = "x86_64-linux";
    builder = bash + "/bin/bash";
    args = [ "-c" (": limits-" + name + "-marker; while [ $SECONDS -lt "
      + toString secs + " ]; do :; done; echo done > $out") ];
  }};
in {{
  holders = [ (mk "hold-a" {HOLD}) (mk "hold-b" {HOLD}) ];
  queued = mk "queued" 0;
  timeout = mk "timeout" 30;
  silent = mk "silent" 30;
  plain = mk "plain" 0;
}}
"#,
        bash = bash(),
    );
    write_file(Node::Hub, "/root/limits.nix", &expr);
    let mut problems = Vec::new();

    // The time a build waits for a worker is not its running time: with
    // both slots held, a build asked for with a timeout shorter than that
    // wait is not ended by it.
    succeed(
        Node::Hub,
        "rm -f /tmp/limits-hold.ok && systemd-run --unit=limitshold bash -lc \
         'nix-build /root/limits.nix -A holders --no-out-link --max-jobs 2; touch /tmp/limits-hold.ok'",
    );
    // bracket trick: do not match the pgrep wrapper's own cmdline
    let holding = "[ $(pgrep -fc 'limits-hold-[ab]-marke[r]') -ge 2 ]";
    wait_until_succeeds(Node::Worker, holding, 60);
    let asked = Instant::now();
    let (code, out) = nix_build("queued", &format!("--option timeout {TIMEOUT}"));
    let took = asked.elapsed().as_secs();
    if code != 0 || took <= TIMEOUT {
        problems.push(format!(
            "queued behind the holders with timeout {TIMEOUT}: exit {code} after {took}s\n{out}"
        ));
    }
    wait_until_succeeds(Node::Hub, "test -f /tmp/limits-hold.ok", 120);

    // A build that runs past its client's limit is ended by the worker,
    // which says so; Nix's own messages differ.
    for (attr, limit, why) in [
        ("timeout", "timeout", "build timed out"),
        (
            "silent",
            "max-silent-time",
            "build produced no output for 5s",
        ),
    ] {
        let (code, out) = nix_build(attr, &format!("--option {limit} 5"));
        if code == 0 || !out.contains(&format!("tribuchet worker error: {why}")) {
            problems.push(format!("{attr} with {limit} 5: exit {code}\n{out}"));
        }
    }

    // An external builder whose ready line does not say `timeouts` leaves
    // the count to Nix: this one runs 30 s and Nix ends it at the timeout.
    let plain = "/tmp/limits-plain-builder";
    let script = format!(
        "#!{}/bin/bash\nprintf '\\2\\n' >&2\nwhile [ $SECONDS -lt 30 ]; do :; done\nexit 1",
        bash()
    );
    write_file(Node::Hub, plain, &script);
    succeed(Node::Hub, &format!("chmod 755 {plain}"));
    let builders = format!(r#"[{{"systems":["x86_64-linux"],"program":"{plain}","args":[]}}]"#);
    let args = format!("--option timeout 5 --option external-builders '{builders}'");
    let (code, out) = nix_build("plain", &args);
    if code == 0 || !out.contains("timed out after 5 seconds") {
        problems.push(format!("plain builder with timeout 5: exit {code}\n{out}"));
    }
    assert!(problems.is_empty(), "client limits: {problems:#?}");
}
