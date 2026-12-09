use super::*;

use std::slice;

use crate::hub::placement::share;

/// A session of `cores` registered cores (else max-jobs 2) routing a
/// build of each weight, in milli-cores, for its clients.
fn routing(
    state: &Arc<HubState>,
    cores: Option<u32>,
    builds: Vec<(u64, Vec<Option<Arc<str>>>)>,
) -> CapsGuard {
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: state.started_at,
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 2,
    };
    let router = Router::default();
    for (n, (weight, owners)) in builds.into_iter().enumerate() {
        drop(router.register(&n.to_string(), (weight, 0), owners));
    }
    let admission = Arc::new(Mutex::new(declared(0, 1, Some(0))));
    let room = Room::new(admission, caps.clone(), &router, cores, None);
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
