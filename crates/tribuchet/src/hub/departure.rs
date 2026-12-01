//! What another task sees of a worker while its session ends.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread;

use super::*;

/// A session's end records the departure while the worker is still in
/// the connected set. The test poisons `departed`, so the end stops
/// where it records, and looks at the set there: another task still
/// finds the worker connected, so it never finds it neither connected
/// nor departed.
#[test]
fn a_departure_is_recorded_while_the_worker_is_still_connected() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 1,
    };
    let guard = CapsGuard::new(state.clone(), caps);
    let id = guard.id;
    let poisoner = state.clone();
    thread::spawn(move || {
        let _departed = poisoner.departed.lock().unwrap();
        panic!("poisons the departures");
    })
    .join()
    .unwrap_err();
    catch_unwind(AssertUnwindSafe(|| drop(guard))).unwrap_err();
    assert!(
        state.worker_caps.lock().unwrap().contains_key(&id),
        "the worker left the connected set before its departure was recorded"
    );
}
