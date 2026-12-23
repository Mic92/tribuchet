use super::*;

use std::slice;

use crate::hub::placement::share;

const GIB: u64 = 1 << 30;

/// The clients a build is routed for; None is the unnamed.
type Owners = Vec<Option<Arc<str>>>;

/// A session of `cores` registered cores (else max-jobs 2) routing a
/// build of each weight, in milli-cores, for its clients.
fn routing(
    state: &Arc<HubState>,
    cores: Option<u32>,
    builds: Vec<(u64, Vec<Option<Arc<str>>>)>,
) -> CapsGuard {
    let builds = builds.into_iter().map(|(w, o)| ((w, 0), o)).collect();
    sized(state, (cores, None), builds)
}

/// The same with the memory its worker registered, routing builds of
/// milli-cores and bytes.
fn sized(
    state: &Arc<HubState>,
    (cores, memory): (Option<u32>, Option<u64>),
    builds: Vec<((u64, u64), Owners)>,
) -> CapsGuard {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 2,
    };
    let router = Router::default();
    for (n, (weight, owners)) in builds.into_iter().enumerate() {
        drop(router.register(&n.to_string(), weight, owners));
    }
    let admission = Arc::new(Mutex::new(declared(0, 1, Some(0))));
    let room = Room::new(admission, caps.clone(), &router, cores, memory);
    CapsGuard::new(state.clone(), caps, room)
}

/// Of 10 cores (8 registered, 2 by max-jobs), a holds 3 (two builds,
/// one also for the unnamed), the unnamed 1, b none. A build's share
/// is the least among its clients.
#[test]
fn a_dispatch_reads_the_least_share_among_its_clients() {
    let state = hub();
    let (a, b): (Option<Arc<str>>, Option<Arc<str>>) = (Some("a".into()), Some("b".into()));
    let _x = routing(&state, Some(8), vec![(2000, vec![a.clone()])]);
    let _y = routing(&state, None, vec![(1000, vec![a.clone(), None])]);
    let of = |owners: &[Option<Arc<str>>]| share(&state.rooms, owners).to_string();
    assert_eq!(of(slice::from_ref(&a)), "0.3");
    assert_eq!(of(&[None, a.clone()]), "0.1");
    assert_eq!(of(&[a, b]), "0");
    assert_eq!(of(&[]), "0");
}

/// A share is dominant: of a client's cores and memory, the larger
/// part. Of 32 cores and 64 GiB, "mem" holds 1 core and 32 GiB, a half;
/// "cpu" 8 cores and 1 GiB, a quarter.
#[test]
fn a_share_is_the_dominant_resource() {
    let state = hub();
    let mem: Option<Arc<str>> = Some("mem".into());
    let cpu: Option<Arc<str>> = Some("cpu".into());
    let builds = vec![
        ((1000, 32 * GIB), vec![mem.clone()]),
        ((8000, GIB), vec![cpu.clone()]),
    ];
    let _x = sized(&state, (Some(32), Some(64 * GIB)), builds);
    let of = |owner: &Option<Arc<str>>| share(&state.rooms, slice::from_ref(owner)).to_string();
    assert_eq!(of(&mem), "0.5");
    assert_eq!(of(&cpu), "0.25");
}

/// A worker that registered no memory counts none, in the total or in
/// its builds' shares: a client holding 1 core and 32 GiB there holds
/// 1 of the farm's 64 cores.
#[test]
fn a_worker_without_memory_counts_none() {
    let state = hub();
    let c: Option<Arc<str>> = Some("c".into());
    let _x = sized(&state, (Some(32), Some(64 * GIB)), Vec::new());
    let builds = vec![((1000, 32 * GIB), vec![c.clone()])];
    let _y = sized(&state, (Some(32), None), builds);
    let share = share(&state.rooms, slice::from_ref(&c));
    assert_eq!(share.to_string(), "0.015625");
}

/// On a farm whose workers registered no memory, or none to use (0), a
/// share is of cores alone.
#[test]
fn a_farm_without_memory_shares_cores() {
    for memory in [None, Some(0)] {
        let state = hub();
        let c: Option<Arc<str>> = Some("c".into());
        let builds = vec![((1000, GIB), vec![c.clone()])];
        let _x = sized(&state, (Some(32), memory), builds);
        let share = share(&state.rooms, slice::from_ref(&c));
        assert_eq!(share.to_string(), "0.03125", "{memory:?}");
    }
}
