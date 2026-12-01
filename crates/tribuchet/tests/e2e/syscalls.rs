//! A build gets the answers of Nix's system-call filter: extended
//! attributes ENOTSUP, setuid/setgid mode changes EPERM, the i386 ABI
//! allowed.

use crate::harness::{Node, succeed};

#[test]
fn build_syscalls() {
    let answers = succeed(
        Node::Hub,
        // a failed build fails here, with its log, not as empty answers
        "out=$(nix-build /etc/tt/syscalls.nix --no-out-link) && cat \"$out\"",
    );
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
}
