//! What the hub learns of dependants (placement/follows.rs), as metrics.

use super::histogram::{Series, observe, render_histogram};
use super::metric;
use crate::hub::state::HubState;

/// Seconds learned to follow a name, a minute to a day: a queued build
/// is passed only by builds within the longest of them.
const BELOW: &[f64] = &[
    60.0, 300.0, 900.0, 1800.0, 3600.0, 7200.0, 14400.0, 28800.0, 43200.0, 86400.0,
];

/// The runs learned from with an input a run here made (matched) and
/// without (unmatched); and by system the seconds learned to follow each
/// name something followed, the paths the queue's order compares
/// (placement/order.rs), so that its bound can be watched.
pub(super) fn render(out: &mut String, state: &HubState) {
    let (followed, matched, unmatched) = state.used.dependants();
    let below = Series::default();
    for (system, secs) in followed {
        observe(&below, BELOW, &system, secs);
    }
    let help = "Seconds learned to follow each name: its builds' path in the queue's order.";
    render_histogram(out, "tribuchet_hub_below_seconds", help, BELOW, &below);
    let help =
        "Succeeded runs with (matched) and without (unmatched) an input a run on this hub made.";
    for (which, n) in [("matched", matched), ("unmatched", unmatched)] {
        let name = format!("tribuchet_hub_dependants_{which}_total");
        metric(out, &name, "counter", help, n);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::super::render as scrape;
    use crate::hub::state::HubState;
    use crate::proto::{BuildRequest, BuildUsage};

    /// A run of `name` for `secs` seconds that succeeded, with the output
    /// of `input` in its closure.
    fn ran(state: &HubState, name: &str, secs: u64, input: Option<&str>) {
        let store = "/nix/store/00000000000000000000000000000000";
        let req = BuildRequest {
            system: "x86_64-linux".into(),
            outputs: [("out".to_owned(), format!("{store}-{name}"))].into(),
            input_paths: input.map(|i| format!("{store}-{i}")).into_iter().collect(),
            ..Default::default()
        };
        let usage = BuildUsage {
            wall_ms: secs * 1000,
            ..Default::default()
        };
        state.used.learn(&req, &usage);
    }

    /// The metrics count the runs by whether they named a producer run
    /// here, and give by system the seconds learned to follow each name
    /// something follows (lib, not app or leaf).
    #[tokio::test]
    async fn the_metrics_count_runs_that_named_a_producer() {
        let state = HubState::for_test(Duration::ZERO);
        ran(&state, "lib-1", 1, None);
        ran(&state, "leaf-1", 1, None);
        ran(&state, "app-1", 120, Some("lib-1"));
        let text = scrape(&state).await;
        let lines = [
            "tribuchet_hub_dependants_unmatched_total 2",
            "tribuchet_hub_dependants_matched_total 1",
            "tribuchet_hub_below_seconds_bucket{system=\"x86_64-linux\",le=\"60\"} 0",
            "tribuchet_hub_below_seconds_bucket{system=\"x86_64-linux\",le=\"300\"} 1",
            "tribuchet_hub_below_seconds_bucket{system=\"x86_64-linux\",le=\"86400\"} 1",
            "tribuchet_hub_below_seconds_count{system=\"x86_64-linux\"} 1",
            "tribuchet_hub_below_seconds_sum{system=\"x86_64-linux\"} 120",
        ];
        for line in lines {
            assert!(text.lines().any(|l| l == line), "{line} not in {text}");
        }
    }
}
