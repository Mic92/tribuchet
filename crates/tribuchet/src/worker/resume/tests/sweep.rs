//! The rescan of the agent sockets.

use super::*;

/// A socket added to agent-sockets-dir after startup joins the
/// pool, up to max-jobs.
#[test]
fn rescan_adds_new_agent_sockets() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let agents = dir.path().join("agents");
    fs::create_dir(&agents)?;
    spawn_agent(&agents.join("1.sock"), dir.path().join("a1"))?;
    let ctx = WorkerCtx::for_test(dir.path(), 2, agent_sockets_in(&agents)?)?;
    assert_eq!(ctx.jobs(), 1);
    for i in 2..=3 {
        spawn_agent(
            &agents.join(format!("{i}.sock")),
            dir.path().join(format!("a{i}")),
        )?;
    }
    rescan_agents(&ctx, Some(&agents));
    assert_eq!(ctx.agents.usable(), 3);
    assert_eq!(ctx.jobs(), 2);
    Ok(())
}
