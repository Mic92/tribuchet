//! Builds the hub declines (exit 222), and what the client's Nix says of
//! building them itself (canBuildLocally), which the hub is told.

use crate::harness::{Node, assert_journal, succeed};

/// The hub declined the build of `drv` for `system`, told by its client
/// that its Nix would build it itself or not (`can_local`), as Nix wrote in
/// each build.json for it (nix/test.nix keeps a copy of each).
pub(crate) fn declined(drv: &str, system: &str, can_local: bool) {
    let said = succeed(
        Node::Hub,
        &format!(
            "grep -l '{drv}' /var/lib/tt-buildjson/* | xargs -r grep -ho '\"canBuildLocally\":[a-z]*' \
             | sort -u"
        ),
    );
    let said = said.trim().replace("\"canBuildLocally\":", "");
    assert_eq!(said, can_local.to_string());
    let line = format!("no capable worker; declining.*{system}.*can_local={can_local}");
    assert_journal(Node::Hub, "tribuchet-hub", &line);
}
