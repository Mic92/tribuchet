//! Where the hub feeds the core: one entry point per event or policy choice.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use super::{CLIENTS, Client, Shadow, Sys, key, serves};
use crate::hub::semantics::Event;
use crate::proto::Register;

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
}
