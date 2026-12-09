//! A build gets the system-call answers a build by the worker's own
//! nix-daemon gets in the same VM: those of Nix's filter (extended
//! attributes ENOTSUP, setuid/setgid mode changes EPERM, the i386 ABI
//! allowed) and nothing narrower from the agent's unit.

use crate::harness::{Node, succeed};

#[test]
fn build_syscalls() {
    let build = |node, variant: &str| {
        succeed(
            node,
            &format!(
                // a failed build fails here, with its log, not as empty answers
                "out=$(nix-build /etc/tt/syscalls.nix --argstr variant {variant} --option substituters '' --no-out-link) && cat \"$out\""
            ),
        )
    };
    let answers = build(Node::Hub, "tribuchet");
    for line in [
        "setxattr EOPNOTSUPP",
        "lsetxattr EOPNOTSUPP",
        "fsetxattr EOPNOTSUPP",
        "getxattr EOPNOTSUPP",
        "lgetxattr EOPNOTSUPP",
        "fgetxattr EOPNOTSUPP",
        "listxattr EOPNOTSUPP",
        "llistxattr EOPNOTSUPP",
        "flistxattr EOPNOTSUPP",
        "chmod-setuid EPERM",
        "chmod-setgid EPERM",
        "fchmod-setuid EPERM",
        "fchmodat-setgid EPERM",
        "fchmodat2-setuid EPERM",
        "chmod-plain ok",
        "i386-getpid ok",
    ] {
        assert!(
            answers.lines().any(|l| l == line),
            "{line} not in:\n{answers}"
        );
    }
    assert_eq!(answers, build(Node::Worker, "stock"));
}
