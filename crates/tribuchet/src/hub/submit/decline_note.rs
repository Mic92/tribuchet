//! A declined client is told why, in its build's log, before the exit code.

use std::sync::Arc;
use std::time::Duration;

use super::AttachSvc;
use crate::hub::state::HubState;
use crate::proto::attach_event::Event;

/// What a hub with no worker, past its startup window, answers a
/// submission for `system` and `features` with: each log event as its
/// text, any other event by its name. The stream ends with the answer.
async fn answer(system: &str, features: &[&str]) -> Vec<String> {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let features: Vec<String> = features.iter().map(|f| (*f).to_owned()).collect();
    let declined = AttachSvc { state }
        .await_capable_worker(system, &features)
        .await
        .expect("no worker serves it");
    let mut events = declined.into_inner().into_inner();
    let mut texts = Vec::new();
    while let Some(ev) = events.recv().await {
        texts.push(match ev.unwrap().event.unwrap() {
            Event::Log(data) => String::from_utf8(data).unwrap(),
            other => format!("{other:?}"),
        });
    }
    texts
}

#[tokio::test]
async fn a_declined_client_is_told_why_before_the_exit_code() {
    assert_eq!(
        answer("aarch64-linux", &[]).await,
        [
            "tribuchet: no connected worker builds for system aarch64-linux; \
             the hub declines the build\n",
            "ExitCode(222)",
        ]
    );
    assert_eq!(
        answer("x86_64-linux", &["kvm", "big-parallel"]).await,
        [
            "tribuchet: no connected worker builds for system x86_64-linux \
             with the required features kvm, big-parallel; the hub declines the build\n",
            "ExitCode(222)",
        ]
    );
}
