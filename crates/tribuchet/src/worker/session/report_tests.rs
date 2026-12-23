//! The heartbeat reports a staging that never finishes.

use std::panic::catch_unwind;

use super::*;
use crate::hub::testlog;
use crate::report::REPORT;

/// The state of the test's one agent.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Agent {
    Free,
    /// Leased by the build reported.
    Own,
    /// Leased by another build.
    Leased,
    Down,
}

/// A staged build is reported once per REPORT by the heartbeat, with
/// what it waits for in its one agent: none while the agent is free or
/// its own, one free while another build leases it, one to answer while
/// it is down. Nothing a second short of REPORT, nothing again until the
/// next.
#[tokio::test(start_paused = true)]
async fn the_heartbeat_reports_a_staging_once_per_report() {
    let cases = [
        (Agent::Free, 1, "no"),
        (Agent::Own, 1, "no"),
        (Agent::Leased, 1, "busy"),
        (Agent::Down, 0, "unreachable"),
    ];
    for (agent, slots, waiting) in cases {
        let line = reported(agent).await;
        for field in [
            r#"id="0123456789abcdef0123456789abcdef""#,
            "negotiated=false",
            "tmp_dir_done=false",
            "pending=0",
            "parked=0",
            "importing=0",
            "waits=0",
            "needs_outstanding=0",
            &format!("slots={slots}"),
            &format!(r#"agent_wait="{waiting}""#),
        ] {
            assert!(line.contains(field), "{field} in {line} ({agent:?})");
        }
    }
}

/// The "build not started" line of the test above, with its `agent`.
async fn reported(agent: Agent) -> String {
    let dir = tempfile::tempdir().unwrap();
    let down = dir.path().join("down.sock");
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![down.clone()]).unwrap();
    if agent == Agent::Down {
        assert!(ctx.agents.mark_down(&down));
    }
    // Held to the end, as another build's lease.
    let _other = (agent == Agent::Leased).then(|| ctx.agents.lease().unwrap());
    let a = BuildAssignment {
        build_id: "0123456789abcdef0123456789abcdef".into(),
        dedupe_key: "k".into(),
        ..BuildAssignment::default()
    };
    let (wake, _) = mpsc::unbounded_channel();
    let mut build = ActiveBuild::new(a, ctx.clone(), wake).unwrap();
    if agent == Agent::Own {
        build.lease = ctx.agents.lease();
    }
    let active = &mut HashMap::from([("b".to_string(), build)]);
    let none = || catch_unwind(|| testlog::line("build not started")).is_err();
    let second = Duration::from_secs(1);
    testlog::capture();
    tokio::time::advance(REPORT.saturating_sub(second)).await;
    beat(active, &ctx);
    assert!(none(), "a line before REPORT ({agent:?})");
    tokio::time::advance(second).await;
    beat(active, &ctx);
    let line = testlog::line("build not started");
    testlog::capture();
    tokio::time::advance(REPORT.saturating_sub(second)).await;
    beat(active, &ctx);
    assert!(none(), "a second line before the next REPORT ({agent:?})");
    line
}
