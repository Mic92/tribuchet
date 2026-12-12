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
        if !listens(&socket, &listening) && ctx.agents.set_aside(&socket) {
            tracing::warn!(
                "nothing listens on build agent {}; not leasing builds to it",
                socket.display()
            );
        }
    }
}

/// Whether one of the `listening` paths is `socket`'s: it has the name
/// of the file `socket` resolves to, and resolves to that file or is
/// relative. sockpath binds a path that is too long by its file name
/// alone, and whose socket such an entry is cannot be told.
fn listens(socket: &Path, listening: &[PathBuf]) -> bool {
    let Ok(own) = fs::canonicalize(socket) else {
        return false;
    };
    let named = |l: &&PathBuf| l.file_name() == own.file_name();
    let same = |l: &PathBuf| l.is_relative() || fs::canonicalize(l).is_ok_and(|p| p == own);
    listening.iter().filter(named).any(same)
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

    /// Six free agents under real/ and a table as /proc/net/unix
    /// writes it. Set aside: 2 (its socket does not listen), 3 (a
    /// socket of its name listens in another directory; that inode is
    /// padded) and 6 (its file is gone, though a socket of its name
    /// listens). Free: 1 (bound through the symlink alias/), 4 and
    /// " 5" (bound by their file names alone). The header and a socket
    /// without a path are passed over.
    #[test]
    fn free_agents_nothing_listens_on_are_set_aside() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let (real, alias) = (dir.path().join("real"), dir.path().join("alias"));
        fs::create_dir(&real).expect("real/");
        symlink(&real, &alias).expect("alias/");
        let names = ["1.sock", "2.sock", "3.sock", "4.sock", " 5.sock", "6.sock"];
        let agents = names.map(|name| real.join(name));
        for socket in &agents[..5] {
            fs::write(socket, "").expect("an agent's socket file");
        }
        fs::write(dir.path().join("3.sock"), "").expect("the other 3.sock");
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
        let ctx = WorkerCtx::for_test(dir.path(), 6, agents.to_vec()).expect("a test worker");
        set_aside(&ctx, &table);
        let aside = [1, 2, 5].map(|i| agents[i].clone());
        assert_eq!(ctx.agents.down_sockets(), aside, "agents set aside");
    }

    /// An agent configured as a symlink of another name than the socket
    /// file it points to. The table lists the socket under its own
    /// name: the agent is not set aside.
    #[test]
    fn an_agent_that_is_a_symlink_of_another_name_is_kept() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let (bound, agent) = (dir.path().join("a.sock"), dir.path().join("1.sock"));
        fs::write(&bound, "").expect("the bound socket file");
        symlink(&bound, &agent).expect("the agent's symlink");
        let listed = bound.display();
        let table = format!("ffff8881: 00000002 00000000 00010000 0001 01 12345 {listed}\n");
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![agent]).expect("a test worker");
        set_aside(&ctx, &table);
        assert_eq!(
            ctx.agents.down_sockets(),
            Vec::<PathBuf>::new(),
            "symlinked agent set aside"
        );
    }
}
