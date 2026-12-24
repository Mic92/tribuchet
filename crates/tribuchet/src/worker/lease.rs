//! Build leases: a slot and the agent its build runs on, taken and given
//! back together.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;

use sandbox_proto::agent::StartRequest;
use tokio::sync::Notify;

use super::agents::{self, AgentBuild};
use crate::errors::{Result, chain, err_msg};
use crate::fsutil::io_ctx;

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    /// Not asked yet.
    New,
    /// It did not answer. `rescan` asks again.
    Down,
    /// Connected; a thread of its own waits for the answer.
    Asked,
    /// Asked again after it was down.
    AskedAgain,
    /// It answered, and holds no build.
    Free,
    Leased,
}

struct Agents {
    states: BTreeMap<PathBuf, State>,
    /// Also counts a lease that waits for an agent.
    leases: usize,
    max_jobs: usize,
}

/// The build agents. One is free only once it answered, `ask` or the
/// Cleanup of its last build.
pub(super) struct Pool {
    agents: Mutex<Agents>,
    /// agent-sockets-dir.
    dir: Option<PathBuf>,
    /// An agent is free or a build was cancelled, for `Lease::agent`.
    look: Condvar,
    /// The free slots may have changed, for the session loop.
    pub(super) changed: Notify,
}

/// The slots, read together.
pub(super) struct Room {
    /// Slots to tell the hub about: an agent that connected but has not
    /// answered yet counts, so a worker start does not read as 0. One that
    /// was down does not, so an agent that keeps failing does not move it.
    pub(super) max_jobs: usize,
    /// Slots with an agent that answered.
    pub(super) usable: usize,
    pub(super) free: usize,
    pub(super) leases: usize,
}

impl Agents {
    fn count(&self, state: State) -> usize {
        self.states.values().filter(|s| **s == state).count()
    }

    fn room(&self) -> Room {
        let answered = self.count(State::Free) + self.count(State::Leased);
        let usable = self.max_jobs.min(answered);
        Room {
            max_jobs: self.max_jobs.min(answered + self.count(State::Asked)),
            usable,
            free: usable.saturating_sub(self.leases),
            leases: self.leases,
        }
    }

    fn take_free(&mut self) -> Option<PathBuf> {
        let (socket, state) = self.states.iter_mut().find(|(_, s)| **s == State::Free)?;
        *state = State::Leased;
        Some(socket.clone())
    }
}

impl Pool {
    pub(super) fn new(sockets: Vec<PathBuf>, dir: Option<PathBuf>, max_jobs: usize) -> Arc<Self> {
        Arc::new(Self {
            agents: Mutex::new(Agents {
                states: sockets.into_iter().map(|s| (s, State::New)).collect(),
                leases: 0,
                max_jobs,
            }),
            dir,
            look: Condvar::new(),
            changed: Notify::new(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Agents> {
        self.agents.lock().unwrap()
    }

    pub(super) fn room(&self) -> Room {
        self.lock().room()
    }

    /// A free slot and its agent.
    pub(super) fn lease(self: &Arc<Self>) -> Option<Lease> {
        let mut agents = self.lock();
        if agents.room().free == 0 {
            return None;
        }
        let socket = agents.take_free()?;
        agents.leases += 1;
        Some(Lease {
            pool: self.clone(),
            agent: Some(socket),
            clean: true,
            configured: true,
        })
    }

    /// The lease of a build that runs on `socket` already: it holds a slot
    /// whether one is free or not, and `socket` may have left the config.
    pub(super) fn lease_running(self: &Arc<Self>, socket: &Path) -> Lease {
        let mut agents = self.lock();
        let was = agents.states.insert(socket.to_path_buf(), State::Leased);
        agents.leases += 1;
        Lease {
            pool: self.clone(),
            agent: Some(socket.to_path_buf()),
            clean: false,
            configured: was.is_some(),
        }
    }

    /// Ask the agents that are new or did not answer, also the sockets new
    /// in agent-sockets-dir. Waits for none.
    pub(super) fn rescan(self: &Arc<Self>) {
        // Not under the lock, which the session loop needs.
        let found = self.dir.as_deref().map(sockets_in);
        let mut agents = self.lock();
        match found {
            Some(Ok(found)) => {
                for socket in found {
                    agents.states.entry(socket).or_insert(State::New);
                }
            }
            Some(Err(e)) => tracing::warn!("listing agent-sockets-dir: {e}"),
            None => {}
        }
        let idle: Vec<_> = agents
            .states
            .iter()
            .filter(|(_, s)| matches!(s, State::New | State::Down))
            .map(|(socket, _)| socket.clone())
            .collect();
        for socket in idle {
            self.ask(&mut agents, socket);
        }
    }

    /// Free `socket` once its agent answers. The wait has no limit and
    /// needs none: it holds up nothing but this agent, and ends when the
    /// agent answers or dies.
    fn ask(self: &Arc<Self>, agents: &mut Agents, socket: PathBuf) {
        let was = agents.states.insert(socket.clone(), State::Down);
        let conn = match agents::connect_now(&socket) {
            Ok(conn) => conn,
            Err(e) => {
                if was != Some(State::Down) {
                    tracing::warn!("{}; leasing no builds to it", chain(&e));
                }
                return;
            }
        };
        let asked = if was == Some(State::Down) {
            State::AskedAgain
        } else {
            State::Asked
        };
        agents.states.insert(socket.clone(), asked);
        let pool = self.clone();
        thread::spawn(move || {
            let answer = agents::make_ready(&socket, &conn);
            match &answer {
                Ok(()) => tracing::info!(agent = %socket.display(), "build agent joined"),
                Err(e) if asked == State::AskedAgain => {
                    tracing::debug!(agent = %socket.display(), "build agent: {}", chain(e));
                }
                Err(e) => tracing::warn!(agent = %socket.display(), "build agent: {}", chain(e)),
            }
            let state = answer.map_or(State::Down, |()| State::Free);
            pool.lock().states.insert(socket, state);
            pool.wake();
        });
    }

    /// Have the waiting leases and the session loop look again. Taking the
    /// lock first catches a lease between its look and its wait.
    pub(super) fn wake(&self) {
        drop(self.lock());
        self.look.notify_all();
        self.changed.notify_one();
    }
}

/// A slot and the agent its build runs on. Dropping it gives both back.
pub(super) struct Lease {
    pool: Arc<Pool>,
    /// None once it did not answer, until another is free.
    agent: Option<PathBuf>,
    /// The agent holds no build: not yet started, or its Cleanup succeeded.
    clean: bool,
    configured: bool,
}

impl Lease {
    /// Start the build on the lease's agent, or on the next one free if
    /// that one does not answer.
    pub(super) fn start(
        &mut self,
        req: &StartRequest,
        tmp_pack: &Path,
        log: &fs::File,
        cancelled: impl Fn() -> bool,
    ) -> Result<(PathBuf, AgentBuild)> {
        loop {
            let socket = self.agent(&req.build_id, &cancelled)?;
            // Its own file offset per attempt: an agent that died partway
            // through reading the pack has advanced the last one.
            let pack = fs::File::open(tmp_pack).map_err(io_ctx("opening", tmp_pack))?;
            match AgentBuild::start(&socket, req, &pack, log) {
                Err(e) if agents::unreachable(&e) => {
                    tracing::warn!(id = req.build_id, "{}; trying another agent", chain(&e));
                    self.pool.lock().states.insert(socket, State::Down);
                    self.agent = None;
                    // The session has told the hub of this slot.
                    self.pool.wake();
                }
                started => return started.map(|build| (socket, build)),
            }
        }
    }

    /// The agent for a Start: the lease's, or the next one free, waited
    /// for. None once the build is cancelled.
    fn agent(&mut self, id: &str, cancelled: &impl Fn() -> bool) -> Result<PathBuf> {
        let mut told = false;
        let mut agents = self.pool.lock();
        loop {
            if cancelled() {
                return Err(err_msg("build cancelled"));
            }
            if let Some(socket) = self.agent.take().or_else(|| agents.take_free()) {
                self.agent = Some(socket.clone());
                self.clean = false;
                return Ok(socket);
            }
            if !told {
                tracing::warn!(id, "no build agent answers or is free; waiting");
                told = true;
            }
            agents = self.pool.look.wait(agents).unwrap();
        }
    }

    /// Remove the build's scratch dir and outputs from its agent.
    pub(super) fn cleanup(&mut self, build_id: &str) -> Result<()> {
        if let Some(socket) = &self.agent {
            agents::cleanup(socket, build_id)?;
            self.clean = true;
        }
        Ok(())
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut agents = self.pool.lock();
        agents.leases -= 1;
        if let Some(socket) = self.agent.take() {
            if !self.configured {
                agents.states.remove(&socket);
            } else if self.clean {
                agents.states.insert(socket, State::Free);
            } else {
                self.pool.ask(&mut agents, socket);
            }
        }
        drop(agents);
        self.pool.wake();
    }
}

/// The `*.sock` entries of agent-sockets-dir.
pub(super) fn sockets_in(dir: &Path) -> io::Result<Vec<PathBuf>> {
    Ok(fs::read_dir(dir)?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "sock"))
        .collect())
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use sandbox_proto::framing;

    use super::*;
    use crate::sockpath;
    use crate::worker::agents::tests::{spawn_test_agent, start_request};

    /// One agent is gone since it answered, the next dies partway through
    /// reading the pack: the third unpacks the whole pack.
    #[test]
    fn a_build_moves_on_from_agents_that_do_not_answer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (live, pack) = spawn_test_agent(dir.path())?;
        let (gone, dying) = (dir.path().join("1.sock"), dir.path().join("2.sock"));
        drop(sockpath::bind(&gone)?);
        let listener = sockpath::bind(&dying)?;
        let reader = thread::spawn(move || -> Result<()> {
            let (conn, _) = listener.accept()?;
            let (_, fds) = framing::recv_call(&conn)?;
            let mut pack = fs::File::from(fds.into_iter().next().unwrap());
            Ok(pack.read_exact(&mut [0; 4])?)
        });
        let pool = Pool::new(vec![gone, dying, live.clone()], None, 3);
        for state in pool.lock().states.values_mut() {
            *state = State::Free;
        }
        let build_id = "00000000000000000000000000000002";
        let req = start_request(build_id, "true".into(), vec![]);
        let log = fs::File::create(dir.path().join("build.log"))?;
        let mut lease = pool.lease().unwrap();
        let (socket, build) = lease.start(&req, &pack, &log, || false)?;
        reader.join().unwrap()?;
        assert_eq!(socket, live);
        assert_eq!(build.wait_exit()?.exit_code, 0);
        assert_eq!(pool.room().usable, 1);
        lease.cleanup(build_id)
    }
}
