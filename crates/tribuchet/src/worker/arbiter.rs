//! CPU arbitration among a worker's builds: Inelastic-First by freezing.
//! The oldest parallel build (by its persisted start; ties by key) leads;
//! while it keeps every CPU busy, the other parallel builds are frozen,
//! thawing at the first 200 ms sample it leaves slack or ends, however
//! long that is: no bound on a build's frozen time. Always on, with no
//! way to turn it off, wherever the kernel counts each cgroup's frozen
//! time (cgroup.stat.local frozen_usec, Linux 6.18), which the builds'
//! running time needs ([`super::frozen`]): on a host without that count
//! it is off, and the worker says so at start. Every build with a cgroup
//! of its own takes part, whatever it declares. Builds are not held
//! frozen that together pin more than the memory caps above them, or the
//! host, leave room for ([`memory`]). The worker freezes and thaws a
//! build only through the write-only handle on its cgroup.freeze that
//! the build's agent sends with the lease, and opens none itself (a
//! worker that is not root cannot). A build whose agent sends none is
//! not frozen. The agent thaws the build when the lease ends, so no
//! freeze outlives the worker that made it; and should the sampling
//! thread end, it thaws every build and the arbiter is off from then on.

mod memory;
mod policy;
mod profile;
mod sample;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::errors::{Result, chain};
use crate::proto::BuildProfile;
use crate::worker::frozen::{build_cgroup, frozen_usec};
use crate::worker::resume::ResumeState;
use policy::{Action, Policy};

const SAMPLE_EVERY: Duration = Duration::from_millis(200);
/// Samples in the demand mean: one second.
const WINDOW: usize = 5;
/// How long a freeze asked for may take to be reached before it is
/// undone; uninterruptible sleep can delay it.
const FREEZE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Arbiter {
    /// Samples and freezes; false on a host that counts no frozen time,
    /// and once the sampling thread has ended.
    enabled: AtomicBool,
    /// A build with a cgroup came without a handle, which is said once.
    unhandled: AtomicBool,
    state: Mutex<State>,
    /// Where the memory test reads (a test's own tree in tests).
    memory: memory::Roots,
}

struct State {
    builds: HashMap<String, Tracked>,
    policy: Policy,
}

/// A running build, keyed by dedupe key.
struct Tracked {
    build_id: String,
    cgroup: Option<PathBuf>,
    /// Its cgroup.freeze, write-only, from its agent; none where it has
    /// no cgroup, and it is then never frozen.
    freeze: Option<File>,
    order: u64,
    /// May be frozen: it has a handle, and no freeze of it went unreached.
    eligible: bool,
    samples: VecDeque<u32>,
    /// Its run as sampled (profile.rs), and when it was last sampled with
    /// its cgroup's frozen and CPU time then, in µs.
    profile: profile::Profile,
    last: (Instant, u64, u64),
    /// Asked to be frozen, and not thawed since.
    frozen: bool,
    /// When a freeze not yet reached was asked for.
    unreached: Option<Instant>,
}

impl Tracked {
    /// Sample it at `at`, its cgroup's frozen and CPU time `frozen` and
    /// `cpu` µs: the running and CPU time since the last sample, and
    /// `runnable` (None while frozen) and `memory`.
    fn sample(&mut self, at: Instant, frozen: u64, cpu: u64, runnable: Option<u32>, memory: u64) {
        let (was, was_frozen, was_cpu) = self.last;
        let elapsed =
            u64::try_from(at.saturating_duration_since(was).as_micros()).unwrap_or(u64::MAX);
        let running = elapsed.saturating_sub(frozen.saturating_sub(was_frozen));
        let used = cpu.saturating_sub(was_cpu);
        self.profile
            .push(profile::Sample::new(running, used, runnable, memory));
        self.last = (at.max(was), frozen.max(was_frozen), cpu.max(was_cpu));
    }

    /// Write `state` ("1" freezes, "0" thaws) to its cgroup.freeze; false,
    /// said, if it cannot be.
    fn ask(&self, state: &str) -> bool {
        let Some(mut freeze) = self.freeze.as_ref() else {
            return false;
        };
        let written = freeze.write_all(state.as_bytes());
        if let Err(e) = &written {
            tracing::warn!(id = self.build_id, "writing {state} to cgroup.freeze: {e}");
        }
        written.is_ok()
    }

    /// Thaw it.
    fn thaw(&mut self) {
        self.ask("0");
        self.frozen = false;
        self.unreached = None;
        tracing::info!(id = self.build_id, frozen = false, "arbiter applied");
    }
}

/// Untracks its build when its supervision ends.
pub(super) struct Untrack {
    arbiter: Arc<Arbiter>,
    key: String,
}

impl Untrack {
    /// The build's profile, for its usage report once it has exited:
    /// None unless the arbiter sampled it; else a last sample takes it to
    /// now, so that its CPU times sum to its cgroup's.
    pub(super) fn profile(&self) -> Option<BuildProfile> {
        let mut state = self.arbiter.lock();
        let t = state.builds.get_mut(&self.key)?;
        if t.profile.is_empty() {
            return None;
        }
        if let Some(cg) = t.cgroup.clone()
            && let Some(cpu) = sample::cpu_usec(&cg)
        {
            let frozen = frozen_usec(&cg).unwrap_or(0);
            t.sample(Instant::now(), frozen, cpu, None, 0);
        }
        t.profile.report()
    }
}

impl Drop for Untrack {
    fn drop(&mut self) {
        self.arbiter.lock().builds.remove(&self.key);
    }
}

/// Stops the arbiter when the sampling ends, however it ends: the
/// sampling thread is the only thawer while the worker lives.
struct StopAtEnd<'a>(&'a Arbiter);

impl Drop for StopAtEnd<'_> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Sample and decide at each time `wait` returns, for good; if that
/// ends (a panic), no build is left frozen and the arbiter is off.
fn run(arbiter: &Arbiter, mut wait: impl FnMut() -> Instant) {
    let _stop = StopAtEnd(arbiter);
    loop {
        let now = wait();
        arbiter.tick(now);
    }
}

impl Arbiter {
    /// This host's arbiter: a thread samples the tracked builds and applies
    /// the policy every 200 ms, unless the kernel counts no frozen time
    /// (sample::require_frozen_time), a capability of the host, not a
    /// choice: then it is off, and a warning says why.
    pub(super) fn new() -> Arc<Self> {
        let cgroup = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
        let release = rustix::system::uname()
            .release()
            .to_string_lossy()
            .into_owned();
        let counted = sample::require_frozen_time(&cgroup, &release);
        let ncpus = thread::available_parallelism()
            .ok()
            .and_then(|n| u32::try_from(n.get()).ok())
            .unwrap_or(1);
        Self::start(counted, ncpus, || {
            thread::sleep(SAMPLE_EVERY);
            Instant::now()
        })
    }

    /// An arbiter for `ncpus` CPUs sampling at each time `wait` returns,
    /// on its own thread; off, saying why, unless frozen time is `counted`.
    fn start(
        counted: Result<()>,
        ncpus: u32,
        wait: impl FnMut() -> Instant + Send + 'static,
    ) -> Arc<Self> {
        if let Err(e) = counted {
            tracing::warn!("CPU arbiter off on this host: {}", chain(&e));
            return Self::off();
        }
        let arbiter = Self::with_cpus(true, ncpus);
        tracing::info!(ncpus, "CPU arbiter on");
        let a = arbiter.clone();
        thread::spawn(move || run(&a, wait));
        arbiter
    }

    /// An arbiter that freezes nothing: on a host that cannot count frozen
    /// time, and in tests.
    pub(super) fn off() -> Arc<Self> {
        Self::with_cpus(false, 1)
    }

    fn with_cpus(enabled: bool, ncpus: u32) -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(enabled),
            unhandled: AtomicBool::new(false),
            state: Mutex::new(State {
                builds: HashMap::new(),
                policy: Policy::new(ncpus),
            }),
            memory: memory::Roots::system(),
        })
    }

    /// The state, also after a panic elsewhere left the lock poisoned:
    /// the arbiter must still thaw.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Turn the arbiter off and thaw every build that has a handle,
    /// whether or not a freeze of it was asked for.
    fn stop(&self) {
        self.enabled.store(false, Ordering::Relaxed);
        tracing::error!("the CPU arbiter's sampling ended: thawing every build; off");
        for t in self.lock().builds.values_mut() {
            t.thaw();
        }
    }

    /// Track a build with `freeze`, its cgroup.freeze as its agent sent it.
    pub(super) fn track(self: &Arc<Self>, st: &ResumeState, freeze: Option<File>) -> Untrack {
        let cgroup = build_cgroup(st.pid, &st.build_id);
        let id = &st.build_id;
        self.insert(&st.dedupe_key, id, st.started_unix, cgroup, freeze);
        Untrack {
            arbiter: self.clone(),
            key: st.dedupe_key.clone(),
        }
    }

    /// Whether the build keyed `key` is tracked, and with a handle.
    #[cfg(test)]
    pub(super) fn tracks(&self, key: &str) -> Option<bool> {
        let state = self.lock();
        state.builds.get(key).map(|t| t.freeze.is_some())
    }

    /// Give the build keyed `key` a sample of `cpu` µs, as a tick would;
    /// whether it is tracked.
    #[cfg(test)]
    pub(super) fn sampled(&self, key: &str, cpu: u64) -> bool {
        let mut state = self.lock();
        let Some(t) = state.builds.get_mut(key) else {
            return false;
        };
        let at = t.last.0;
        t.sample(at, 0, cpu, Some(1), 0);
        true
    }

    /// An adopted build an earlier worker froze was thawed by its agent as
    /// that worker's lease ended; one still frozen (as root may leave it) is
    /// thawed here, whether the arbiter is on or off.
    fn insert(
        &self,
        key: &str,
        id: &str,
        order: u64,
        cgroup: Option<PathBuf>,
        freeze: Option<File>,
    ) {
        let t = Tracked {
            build_id: id.to_owned(),
            eligible: cgroup.is_some() && freeze.is_some(),
            cgroup,
            freeze,
            order,
            samples: VecDeque::with_capacity(WINDOW),
            profile: profile::Profile::default(),
            // A cgroup counts from its creation: CPU time before the
            // worker tracks the build lands in its first sample.
            last: (Instant::now(), 0, 0),
            frozen: false,
            unreached: None,
        };
        let cg = t.cgroup.as_deref();
        if self.enabled.load(Ordering::Relaxed)
            && cg.is_some()
            && t.freeze.is_none()
            && !self.unhandled.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                id,
                "a build came with no handle on its cgroup.freeze, as from an agent older than this worker: such builds are not frozen"
            );
        }
        if cg.and_then(sample::freeze_requested) == Some(true) {
            t.ask("0");
        }
        self.lock().builds.insert(key.to_owned(), t);
    }

    /// One sample: read every build's demand without the lock, then decide
    /// and write each build's cgroup.freeze under it. Nothing once off.
    fn tick(&self, now: Instant) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        let dirs: Vec<(String, PathBuf)> = self
            .lock()
            .builds
            .iter()
            .filter_map(|(key, t)| Some((key.clone(), t.cgroup.clone()?)))
            .collect();
        // Demand, the memory it would pin frozen (memory.rs), and whether
        // a freeze asked for is reached.
        let available = memory::available(&self.memory);
        let counts: Vec<_> = dirs
            .into_iter()
            .map(|(key, cg)| {
                let held = memory::held(&cg, &self.memory);
                let reached = sample::frozen_reached(&cg);
                let times = sample::cpu_usec(&cg).map(|cpu| (frozen_usec(&cg).unwrap_or(0), cpu));
                (key, sample::runnable_threads(&cg), held, reached, times)
            })
            .collect();
        let mut state = self.lock();
        let State { builds, policy, .. } = &mut *state;
        let mut held = HashMap::new();
        for (key, runnable, h, reached, times) in counts {
            let Some(t) = builds.get_mut(&key) else {
                continue;
            };
            // Frozen since the last sample (asked then), its runnable
            // count is the freeze, not its demand; a build whose cgroup is
            // gone has ended.
            if let Some((frozen, cpu)) = times {
                let current = h.as_ref().and_then(|h| h.current).unwrap_or(0);
                t.sample(now, frozen, cpu, (!t.frozen).then_some(runnable), current);
            }
            if t.samples.len() == WINDOW {
                t.samples.pop_front();
            }
            t.samples.push_back(runnable);
            if let Some(h) = h {
                held.insert(key, h);
            }
            // A freeze not reached in FREEZE_TIMEOUT is undone and not
            // asked again: tasks that do not reach the freezer would keep
            // the build half-stopped while its clock counted it frozen.
            if let Some(asked) = t.unreached {
                if reached {
                    t.unreached = None;
                    tracing::info!(id = t.build_id, frozen = true, "arbiter applied");
                } else if now.duration_since(asked) >= FREEZE_TIMEOUT {
                    t.ask("0");
                    (t.frozen, t.unreached, t.eligible) = (false, None, false);
                    tracing::warn!(
                        id = t.build_id,
                        "freezer state not reached; not frozen again"
                    );
                }
            }
        }
        // The frozen builds' pins, then the freezes asked for, each in
        // order, against what memory leaves (memory.rs): a frozen build
        // that does not fit is thawed, a freeze that does not is not made.
        let mut budget = memory::Budget::new(available);
        let mut unfit: Vec<(&String, &Tracked)> = builds.iter().filter(|(_, t)| t.frozen).collect();
        unfit.sort_by_key(|(key, t)| (t.order, *key));
        unfit.retain(|(key, _)| !budget.take(held.get(*key)));
        let view: Vec<policy::Build> = builds
            .iter()
            .map(|(key, t)| policy::Build {
                key,
                order: t.order,
                eligible: t.eligible && !unfit.iter().any(|(k, _)| *k == key),
                runnable: t.samples.back().copied().unwrap_or(0),
                mean: sample::mean(&t.samples),
                frozen: t.frozen,
            })
            .collect();
        let mut actions = policy.step(now, &view);
        actions.sort_by_key(|a| builds.get_key_value(a.key()).map(|(k, t)| (t.order, k)));
        for action in actions {
            let Some(t) = builds.get_mut(action.key()) else {
                continue;
            };
            match action {
                Action::Thaw(_) => t.thaw(),
                Action::Freeze(_) if budget.take(held.get(action.key())) => {
                    if t.ask("1") {
                        (t.frozen, t.unreached) = (true, Some(now));
                    } else {
                        t.eligible = false;
                    }
                }
                Action::Freeze(_) => {}
            }
        }
    }
}
