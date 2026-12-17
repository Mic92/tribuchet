//! Where the hub feeds the core: one entry point per event or policy choice.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use super::{CLIENTS, Client, Mirror, Shadow, Sys, answers, id, key, serves};
use crate::hub::semantics::{self as sem, Answer, Event, Outcome, Phase};
use crate::hub::state::Job;
use crate::proto::{Register, RunId};

impl Shadow {
    /// A client asks for `key`; it leaves as the returned Client drops.
    pub(in crate::hub) fn submit(self: &Arc<Self>, k: &str, sys: Sys, can_local: bool) -> Client {
        let mut c = Client::untracked();
        let Some(key) = key(k) else { return c };
        (c.key, c.id) = (key, CLIENTS.fetch_add(1, Relaxed) + 1);
        self.with(|m| {
            let sys = m.system(sys.0, sys.1);
            c.shadow = Some(self.clone());
            m.feed(
                "submit",
                &[],
                vec![Event::Submit {
                    key,
                    client: c.id,
                    sys,
                    can_local,
                }],
            );
        });
        c
    }

    /// No worker serves `key`, and the hub defers the client, whether or
    /// not its Nix can build the key: the core's Defer (D2).
    pub(in crate::hub) fn declined(&self, k: &str, sys: Sys, can_local: bool) {
        self.with(|m| {
            let (Some(key), sys) = (key(k), m.system(sys.0, sys.1)) else {
                return;
            };
            let client = CLIENTS.fetch_add(1, Relaxed) + 1;
            let evs = vec![
                Event::Submit {
                    key,
                    client,
                    sys,
                    can_local,
                },
                Event::Defer { key, client },
                Event::Leave { key, client },
            ];
            m.feed("no capable worker", &[(key, Answer::Defer)], evs);
        });
    }

    /// A worker registers with every run it holds; a run it lost is absent.
    pub(in crate::hub) fn register(&self, r: &Register) {
        self.with(|m| {
            let worker = m.name(&r.worker_name);
            m.caps.insert(worker, r.caps.clone());
            let on = |(s, (system, f)): (&u32, &(String, Vec<String>))| {
                serves(&r.caps, system, f).then_some(*s)
            };
            let serves = m.systems.iter().filter_map(on).collect();
            let held = (r.held.iter()).filter_map(|h| m.held(h)).collect();
            let mut evs = m.lost(&r.lost);
            evs.push(Event::Register {
                worker,
                serves,
                held,
            });
            m.feed("register", &[], evs);
        });
    }

    /// A worker's heartbeat lists the runs it `lost` (Mirror::lost).
    pub(in crate::hub) fn lost(&self, lost: &[RunId]) {
        if !lost.is_empty() {
            self.with(|m| {
                let evs = m.lost(lost);
                m.feed("lost", &[], evs);
            });
        }
    }

    pub(in crate::hub) fn assigned(&self, run: &RunId, k: &str, worker: &str) {
        self.with(|m| {
            let (Some(key), worker) = (key(k), m.name(worker)) else {
                return;
            };
            // With no build waiting, no Place can follow it.
            if !m.hub.builds.contains_key(&key) {
                return;
            }
            let run = (run.epoch, run.seq);
            if let Some(old) = m.pending_of.insert(key, run) {
                m.pending.remove(&old);
            }
            m.pending.insert(run, (key, worker));
        });
    }

    /// The worker asks for the inputs of `run`: it stages it afresh.
    pub(in crate::hub) fn need(&self, run: Option<&RunId>) {
        self.with(|m| _ = id("need", run).and_then(|r| m.bind("need", r)));
    }

    pub(in crate::hub) fn started(&self, run: Option<&RunId>) {
        let now = Some(Phase::Started);
        self.with(|m| {
            m.on_run("started", id("started", run), &[], |run| Event::Ran {
                run,
                now,
            });
        });
    }

    /// The worker no longer holds `run` (unlisted).
    pub(in crate::hub) fn gone(&self, point: &str, run: Option<&RunId>) {
        self.with(|m| {
            m.on_run(point, id(point, run), &[], |run| Event::Ran {
                run,
                now: None,
            });
        });
    }

    /// `run`'s result, `code`, comes; `waiting` of `job`'s clients read it.
    pub(in crate::hub) fn result(&self, job: &Job, run: Option<&RunId>, code: i32, waiting: usize) {
        let o = if code == 0 {
            Outcome::Built
        } else {
            Outcome::Failed(code)
        };
        let today = if code == 0 {
            vec![]
        } else {
            answers(job, Answer::Give(o), waiting)
        };
        let now = Some(Phase::Finished(o));
        self.with(|m| {
            m.on_run("result", id("result", run), &today, |run| Event::Ran {
                run,
                now,
            });
        });
    }

    /// The hub holds `run`'s outputs and answers Built to `waiting` clients.
    pub(in crate::hub) fn fetched(&self, job: &Job, run: Option<&RunId>, waiting: usize) {
        let today = answers(job, Answer::Give(Outcome::Built), waiting);
        self.with(|m| {
            m.on_run("fetched", id("fetched", run), &today, |run| {
                Event::Fetched { run }
            });
        });
    }

    /// The worker answers assignment `assigned` with `held`, a run of `k` it
    /// holds already, which the assignment now stands for (Adopt).
    pub(in crate::hub) fn resumed(&self, assigned: Option<&RunId>, held: Option<&RunId>, k: &str) {
        self.with(|m| {
            let a = assigned.map(|a| (a.epoch, a.seq));
            if let Some(a) = a {
                m.answered(a);
            }
            let (Some(h), Some(key)) = (id("resumed", held), key(k)) else {
                return;
            };
            let run = m.run(h);
            if let Some(a) = a {
                m.link(a, run);
            }
            let other = |m: &Mirror| (m.hub.builds.get(&key)).is_some_and(|b| b.live != Some(run));
            let mut evs = vec![Event::Ran {
                run,
                now: Some(Phase::Started),
            }];
            if other(m) {
                evs.insert(0, Event::Adopt { key, run });
            }
            let out = m.feed("resumed", &[], evs);
            if other(m) {
                m.diverged(
                    "resumed",
                    &[key],
                    "the core refuses the adoption",
                    &[],
                    &out,
                );
            }
        });
    }

    /// The hub cancels `run`, a cause it knows (Abort).
    pub(in crate::hub) fn abort(&self, point: &str, run: Option<&RunId>) {
        self.with(|m| {
            let Some(r) = run.map(|r| (r.epoch, r.seq)) else {
                return;
            };
            m.answered(r);
            if let Some(&run) = m.runs.get(&r) {
                m.feed(point, &[], vec![Event::Abort { run }]);
            }
        });
    }

    /// The hub cannot carry `job` (its verdict at `point`): it refuses the
    /// clients still waiting, those whose Nix builds the key deferred first,
    /// and cancels its run (L12); `waiting` others are refused.
    pub(in crate::hub) fn cannot(&self, job: &Job, point: &str, waiting: usize) {
        let today = answers(job, Answer::Refuse, waiting);
        self.with(|m| {
            let Some(key) = key(&job.key) else { return };
            m.feed(point, &today, vec![Event::Cannot { key }]);
        });
    }

    /// The hub sends the `clients` of `job` back to their own Nix (exit 222)
    /// at `point`: a loss cap, or its own verdict.
    pub(in crate::hub) fn deferred(&self, point: &str, job: &Job, clients: &[sem::Client]) {
        self.with(|m| {
            let Some(key) = key(&job.key) else { return };
            let defer = |&client| Event::Defer { key, client };
            let today = vec![(key, Answer::Defer); clients.len()];
            m.feed(point, &today, clients.iter().map(defer).collect());
        });
    }
}
