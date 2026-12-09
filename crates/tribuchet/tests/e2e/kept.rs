//! A build held from before a hub restart, in the lifecycle sequence
//! after the worker's restart (two slots).

use crate::harness::{
    Node, bash, count, journal, run, succeed, succeed_t, wait_until_succeeds, write_file,
};

/// Held by key on the worker across a hub restart, a build whose client
/// went is never given up, though work waits for its slot, and a client
/// asking 60 s later joins it (hub/clientless_tests.rs).
pub fn a_held_build_runs_to_completion() {
    let assigned = count(Node::Worker, "tribuchet-worker", "build assigned");
    let resumed = count(Node::Worker, "tribuchet-worker", "build resumed");
    let cancels = count(Node::Hub, "tribuchet-hub", "cancelling");
    succeed(
        Node::Hub,
        "systemd-run --unit=kept1 bash -lc 'nix-build /etc/tt/kept.nix --no-out-link'",
    );
    wait_until_succeeds(Node::Worker, "pgrep -f 'kept-marker-runnin[g]'", 60);
    succeed(Node::Hub, "systemctl kill --signal=SIGKILL kept1");
    let registered = count(Node::Hub, "tribuchet-hub", "worker registered");
    succeed(Node::Hub, "systemctl restart tribuchet-hub");
    let more = format!(
        "[ $({} | grep -c 'worker registered') -gt {registered} ]",
        journal("tribuchet-hub")
    );
    wait_until_succeeds(Node::Hub, &more, 90);
    // Work for each other slot and one more, 60 s each.
    let cancel = succeed(
        Node::Hub,
        "grep -o '/nix/store/[^ ]*-cancel.nix' /etc/tt/kept.nix",
    );
    for w in ["w1", "w2", "w3"] {
        let expr = format!(
            "import {} {{ bash = \"{}\"; name = \"{w}\"; seconds = 60; }}",
            cancel.trim(),
            bash()
        );
        write_file(Node::Hub, &format!("/root/{w}.nix"), &expr);
        succeed(
            Node::Hub,
            &format!("systemd-run --unit={w} nix-build /root/{w}.nix"),
        );
    }
    succeed(Node::Hub, "sleep 30");
    let runs = |w: &str| run(Node::Worker, &format!("pgrep -f '{w}-marker-runnin[g]'")).code == 0;
    assert!(
        ["w1", "w2", "w3"].iter().any(|w| !runs(w)),
        "no work waited"
    );
    succeed(Node::Hub, "sleep 30");
    assert!(runs("kept"), "the held build was given up");
    let out = succeed_t(Node::Hub, "nix-build /etc/tt/kept.nix --no-out-link", 180);
    succeed(Node::Hub, &format!("grep -q kept-done {}", out.trim()));
    assert_eq!(
        count(Node::Worker, "tribuchet-worker", "build resumed"),
        resumed + 1,
        "not resumed"
    );
    assert_eq!(
        count(Node::Hub, "tribuchet-hub", "cancelling"),
        cancels,
        "given up"
    );
    let idle = "! systemctl is-active -q w1 w2 w3";
    wait_until_succeeds(Node::Hub, idle, 120);
    // kept's one fresh assignment and the three works': it never ran again.
    assert_eq!(
        count(Node::Worker, "tribuchet-worker", "build assigned"),
        assigned + 4,
        "kept ran again"
    );
}
