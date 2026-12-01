//! The `spread` phase (nix/tests/phase-spread.nix): a heavy big-parallel
//! build submitted while another runs goes to the other worker, which
//! it leaves less full. Two workers, the worker VM's and the hub VM's,
//! each with two agents on two cores.

use crate::harness::{Node, ended, journal, submit_placed, succeed, wait_until_succeeds};

/// Rounds of: submit `a`; once its worker holds it, submit `b`.
const ROUNDS: usize = 3;

fn launch(name: &str) -> String {
    submit_placed(
        name,
        &format!("nix-build /etc/tt/heavy.nix --argstr name {name} --no-out-link"),
    )
}

// Its name has no `build_`, which the builds phase selects.
#[test]
fn a_second_heavy_goes_to_the_other_worker() {
    succeed(
        Node::Hub,
        "install -d /etc/tribuchet/tls \
         && install -m 0644 /root/ca/worker.crt /root/ca/ca.crt /etc/tribuchet/tls/ \
         && install -m 0600 /root/ca/worker.key /etc/tribuchet/tls/ \
         && systemctl start tribuchet-worker",
    );
    // Both sessions have declared their free slots, so the hub knows
    // the other worker's idle agents when b comes.
    let declared = format!(
        "[ $({} | grep 'capacity declared' | grep -o 'session=[0-9]*' | sort -u | wc -l) -ge 2 ]",
        journal("tribuchet-hub")
    );
    wait_until_succeeds(Node::Hub, &declared, 60);
    for round in 0..ROUNDS {
        let [a, b] = ["a", "b"].map(|n| format!("spread-{n}-{round}"));
        let to = [launch(&a), launch(&b)];
        assert_eq!(
            [ended(&a, 120), ended(&b, 120)],
            ["0", "0"],
            "round {round}"
        );
        println!("[spread] round {round}: {to:?}");
        assert_ne!(
            to[0], to[1],
            "round {round}: both heavy builds on one worker"
        );
    }
}
