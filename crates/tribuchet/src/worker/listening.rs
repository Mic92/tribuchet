//! Free build agents whose socket nothing listens on. A stopped socket
//! unit leaves its file behind (agents::unreachable), and a free agent
//! is otherwise found dead only by the build started on it. The
//! kernel's table of unix sockets tells without a connection, which
//! would activate the agent. It lists the sockets of the reader's
//! network namespace, each under the path it was bound by.

use std::fs;
use std::path::{Path, PathBuf};

use super::WorkerCtx;

/// Set aside the free agents with no listening socket in `table`,
/// /proc/net/unix's text. The rescan's probe returns one that answers.
pub(super) fn set_aside(ctx: &WorkerCtx, table: &str) {
    let listening = listening(table);
    for socket in ctx.agents.idle_sockets() {
        if !listens(&socket, &listening) && !spaced(&socket) && ctx.agents.set_aside(&socket) {
            tracing::warn!(
                "nothing listens on build agent {}; not leasing builds to it",
                socket.display()
            );
        }
    }
}

/// Whether one of the `listening` paths is `socket`'s: it has
/// `socket`'s file name, and both resolve to the same file or it is
/// relative. sockpath binds a path that is too long by its file name
/// alone, and whose socket such an entry is cannot be told.
fn listens(socket: &Path, listening: &[PathBuf]) -> bool {
    let own = fs::canonicalize(socket).ok();
    let named = |l: &&PathBuf| l.file_name() == socket.file_name();
    let same = |l: &PathBuf| l.is_relative() || (own.is_some() && fs::canonicalize(l).ok() == own);
    listening.iter().filter(named).any(same)
}

/// Whether `socket`'s path holds whitespace, which /proc/net/unix
/// prints raw: a newline splits its line. One not found listening is
/// left to the build started on it rather than set aside.
fn spaced(socket: &Path) -> bool {
    socket.to_string_lossy().contains(char::is_whitespace)
}

/// The paths of the listening sockets in `table`. A line is `Num
/// RefCount Protocol Flags Type St Inode Path`: seven fields padded
/// with spaces, then, after one space, the path as it was bound.
fn listening(table: &str) -> Vec<PathBuf> {
    let path = |line: &str| {
        let (mut fields, mut rest) = ([""; 7], line);
        for field in &mut fields {
            (*field, rest) = rest.trim_start().split_once(' ')?;
        }
        // Flags is 00010000 (__SO_ACCEPTCON) on a socket that listens.
        (fields[3] == "00010000").then(|| PathBuf::from(rest))
    };
    table.lines().filter_map(path).collect()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;
    use crate::errors::Result;

    /// The paths of the listening sockets, as they were bound: after
    /// the inode and one space, leading spaces kept. Not listed: the
    /// header, a socket that does not listen, one without a path.
    #[test]
    fn the_listening_sockets_are_read_as_bound() {
        let row = |flags: &str, rest: &str| {
            format!("ffff8881: 00000002 00000000 {flags} 0001 01 {rest}\n")
        };
        let table = [
            "Num       RefCount Protocol Flags    Type St Inode Path\n".to_owned(),
            row("00010000", "12345 /run/a/1.sock"),
            row("00000000", "12345 /run/a/2.sock"),
            row("00010000", " 1234 /run/a/3 x.sock"),
            row("00010000", "12345  5.sock"),
            row("00010000", "12345"),
        ]
        .concat();
        let want = ["/run/a/1.sock", "/run/a/3 x.sock", " 5.sock"].map(PathBuf::from);
        assert_eq!(listening(&table), want, "listening paths");
    }

    /// Six free agents under real/ and a table as /proc/net/unix
    /// writes it. Set aside: 2 (its socket does not listen) and 3 (a
    /// socket of its name listens in another directory; that inode is
    /// padded). Free: 1 (bound through the symlink alias/), 4, " 5"
    /// and 6 (bound by their file names alone; 6's file is gone). The
    /// header and a socket without a path are passed over.
    #[test]
    fn free_agents_nothing_listens_on_are_set_aside() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (real, alias) = (dir.path().join("real"), dir.path().join("alias"));
        fs::create_dir(&real)?;
        symlink(&real, &alias)?;
        let names = ["1.sock", "2.sock", "3.sock", "4.sock", " 5.sock", "6.sock"];
        let agents = names.map(|name| real.join(name));
        for socket in &agents[..5] {
            fs::write(socket, "")?;
        }
        fs::write(dir.path().join("3.sock"), "")?;
        let (alias, top) = (alias.display(), dir.path().display());
        let row = |flags: &str, rest: &str| {
            format!("ffff8881: 00000002 00000000 {flags} 0001 01 {rest}\n")
        };
        let table = [
            "Num       RefCount Protocol Flags    Type St Inode Path\n".to_owned(),
            row("00010000", &format!("12345 {alias}/1.sock")),
            row("00000000", &format!("12345 {alias}/2.sock")),
            row("00010000", &format!(" 1234 {top}/3.sock")),
            row("00010000", "12345 4.sock"),
            row("00010000", "12345  5.sock"),
            row("00010000", "12345 6.sock"),
            row("00000000", "12345"),
        ]
        .concat();
        let ctx = WorkerCtx::for_test(dir.path(), 6, agents.to_vec())?;
        set_aside(&ctx, &table);
        let aside = [1, 2].map(|i| agents[i].clone());
        assert_eq!(ctx.agents.down_sockets(), aside, "agents set aside");
        Ok(())
    }

    /// An agent configured as a symlink of another name than the socket
    /// file it points to. The table lists the socket under its own
    /// name, not the agent's: the agent is set aside (and the rescan's
    /// probe returns it).
    #[test]
    fn an_agent_that_is_a_symlink_of_another_name_is_set_aside() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (bound, agent) = (dir.path().join("a.sock"), dir.path().join("1.sock"));
        fs::write(&bound, "").expect("socket file");
        symlink(&bound, &agent).expect("symlink");
        let listed = bound.display();
        let table = format!("ffff8881: 00000002 00000000 00010000 0001 01 12345 {listed}\n");
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![agent.clone()]).expect("worker context");
        set_aside(&ctx, &table);
        assert_eq!(ctx.agents.down_sockets(), [agent], "symlinked agent kept");
    }

    /// An agent whose path holds a newline, which the table prints raw,
    /// so its line is split and no entry matches it: the agent is left
    /// to the build started on it, not set aside.
    #[test]
    fn an_agent_whose_path_holds_a_newline_is_left_to_its_start() {
        let dir = tempfile::tempdir().expect("tempdir");
        let agent = dir.path().join("1\nx.sock");
        fs::write(&agent, "").expect("socket file");
        let listed = agent.display();
        let table = format!("ffff8881: 00000002 00000000 00010000 0001 01 12345 {listed}\n");
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![agent]).expect("worker context");
        set_aside(&ctx, &table);
        let down = ctx.agents.down_sockets();
        assert_eq!(
            down,
            Vec::<PathBuf>::new(),
            "agent with a newline set aside"
        );
    }
}
