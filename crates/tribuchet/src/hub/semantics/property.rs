//! The random histories and the property over them.

use std::cell::RefCell;

use proptest::arbitrary::any;
use proptest::collection::vec;
use proptest::strategy::{Just, Strategy};
use proptest::test_runner::{Config, TestRunner};
use proptest::{prop_assert, prop_oneof};

use super::*;

fn act() -> impl Strategy<Value = Act> {
    let w = 0..3usize;
    prop_oneof![
        3 => (0..4u32, 0..3u32, any::<bool>()).prop_map(|(k, c, l)| Act::Submit(k, c, l)),
        1 => (0..4u32, 0..3u32).prop_map(|(k, c)| Act::Leave(k, c)),
        1 => (0..4u32, 0..3u32).prop_map(|(k, c)| Act::Bound(k, c)),
        1 => (0..4u32, any::<bool>()).prop_map(|(k, ok)| Act::Unread(k, ok)),
        2 => w.clone().prop_map(Act::Connect),
        1 => w.clone().prop_map(Act::Down),
        2 => w.clone().prop_map(Act::Crash),
        6 => w.clone().prop_map(Act::Deliver),
        5 => (w.clone(), 0..4usize).prop_map(|(w, i)| Act::Start(w, i)),
        4 => (w.clone(), 0..4usize, any::<bool>()).prop_map(|(w, i, ok)| Act::Finish(w, i, ok)),
        2 => (w.clone(), 0..4usize).prop_map(|(w, i)| Act::Reap(w, i)),
        3 => (0..64usize).prop_map(Act::Replay),
        2 => w.clone().prop_map(Act::Fetched),
        1 => (w.clone(), 0..4usize).prop_map(|(w, i)| Act::BogusFetched(w, i)),
        1 => (0..64usize).prop_map(Act::Contradict),
        1 => Just(Act::HubRestart),
        5 => (0..4u32, w.clone()).prop_map(|(k, w)| Act::Place(k, w)),
        2 => (0..8usize, 0..8u32).prop_map(|(i, k)| Act::Adopt(i, k)),
        2 => (0..8usize).prop_map(Act::Abort),
        1 => (0..4u32, 0..3u32).prop_map(|(k, c)| Act::Defer(k, c)),
        1 => (0..4u32).prop_map(Act::Refuse),
        1 => (0..4u32).prop_map(Act::Cannot),
        1 => w.clone().prop_map(Act::Suspect),
        1 => w.prop_map(Act::Decommission),
    ]
}

/// Every law after every step of any history under any policy; progress (a
/// fair end answers every client still waiting); and the histories reach
/// every answer, an isolation and a lost key's unread outcome, so no law holds
/// vacuously.
#[test]
fn every_history_refines_local_building() {
    let seen = RefCell::new([0; 7]);
    let mut runner = TestRunner::new(Config::with_cases(4000));
    let result = runner.run(&vec(act(), 0..80), |acts| {
        let world = World::run(&acts);
        let mut seen = seen.borrow_mut();
        (0..7).for_each(|i| seen[i] += usize::from(world.answers[i] > 0));
        prop_assert!(
            world.open.is_empty(),
            "progress: unanswered {:?}",
            world.open
        );
        Ok(())
    });
    result.unwrap();
    let seen = seen.into_inner();
    eprintln!(
        "histories with Give Failed, Give Built, Defer, Refuse, isolation, unread lift, \
         verdict: {seen:?}"
    );
    assert!(seen.iter().all(|n| *n > 40), "a case no history reaches");
}
