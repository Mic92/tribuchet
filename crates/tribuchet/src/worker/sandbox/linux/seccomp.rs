//! Nix's build-sandbox system-call filter (`setupSeccomp` in Nix's
//! linux-derivation-builder.cc), rule for rule through the same
//! library, so a build gets the answers a stock Nix build gets.

use std::io;

use libseccomp::error::SeccompError;
use libseccomp::{
    ScmpAction, ScmpArch, ScmpArgCompare, ScmpCompareOp, ScmpFilterContext, ScmpSyscall,
};

pub(super) fn load() -> io::Result<()> {
    // no_new_privs, which libseccomp also sets, is already on
    rules()
        .and_then(|ctx| ctx.load())
        .map_err(|e| io::Error::other(format!("seccomp: {e}")))
}

fn rules() -> Result<ScmpFilterContext, SeccompError> {
    let mut ctx = ScmpFilterContext::new(ScmpAction::Allow)?;
    // The compat ABIs a native build can run code for: the filter kills
    // a system call of an architecture it lacks. Nix only prints an
    // error when it cannot add ARM; this fails the build instead.
    #[cfg(target_arch = "x86_64")]
    ctx.add_arch(ScmpArch::X86)?.add_arch(ScmpArch::X32)?;
    #[cfg(target_arch = "aarch64")]
    ctx.add_arch(ScmpArch::Arm)?;
    // No setuid/setgid files. The mode is argument 1 of chmod and
    // fchmod, argument 2 of fchmodat and fchmodat2.
    for perm in [libc::S_ISUID, libc::S_ISGID].map(u64::from) {
        for (call, arg) in [
            ("chmod", 1),
            ("fchmod", 1),
            ("fchmodat", 2),
            ("fchmodat2", 2),
        ] {
            ctx.add_rule_conditional(
                ScmpAction::Errno(libc::EPERM),
                ScmpSyscall::from_name(call)?,
                &[ScmpArgCompare::new(
                    arg,
                    ScmpCompareOp::MaskedEqual(perm),
                    perm,
                )],
            )?;
        }
    }
    // No extended attributes or ACLs: NARs cannot represent them.
    for call in [
        "listxattr",
        "llistxattr",
        "flistxattr",
        "getxattr",
        "lgetxattr",
        "fgetxattr",
        "setxattr",
        "lsetxattr",
        "fsetxattr",
    ] {
        ctx.add_rule(
            ScmpAction::Errno(libc::ENOTSUP),
            ScmpSyscall::from_name(call)?,
        )?;
    }
    Ok(ctx)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ffi::CString;
    use std::io::Seek;
    use std::os::unix::ffi::OsStrExt;
    use std::{fs, io, ptr, thread};

    use super::{ScmpArch, SeccompError, load, rules};

    /// The filter names the compat ABIs of the machine it is built for:
    /// a system call of an ABI it lacks is killed.
    #[test]
    fn the_filter_names_the_compat_abis() -> Result<(), SeccompError> {
        let abis: &[ScmpArch] = if cfg!(target_arch = "x86_64") {
            &[ScmpArch::X86, ScmpArch::X32]
        } else if cfg!(target_arch = "aarch64") {
            &[ScmpArch::Arm]
        } else {
            &[]
        };
        let ctx = rules()?;
        for &abi in abis {
            assert!(ctx.is_arch_present(abi)?, "{abi:?}");
        }
        Ok(())
    }

    /// The built filter as libseccomp lists it, by the name of each ABI
    /// it names: every call with its conditions and answers, and as
    /// `default` the ABI's default action.
    fn listed() -> io::Result<BTreeMap<String, BTreeMap<String, Vec<String>>>> {
        let mut file = tempfile::tempfile()?;
        rules()
            .and_then(|ctx| ctx.export_pfc(&file))
            .map_err(io::Error::other)?;
        file.rewind()?;
        let rule = |text: &str| {
            let (call, rest) = text.split_once('"')?;
            // after the call's number and its test; a 64-bit ABI lists
            // each half of an argument, the upper one first
            let lines = rest.trim_end().lines().skip(2).map(str::trim);
            let lines = lines.take_while(|l| !l.starts_with('#'));
            let lines = lines.map(|l| l.replace(".lo32", ""));
            Some((call.to_owned(), lines.collect()))
        };
        let abi = |text: &str| {
            let name = text.split(' ').next().unwrap_or_default();
            // the default action, listed after the rules, reads as a rule
            let text = text.replace("# default action", "# filter for syscall \"default\"\n");
            let rules = text.split("# filter for syscall \"").skip(1);
            (name.to_owned(), rules.filter_map(rule).collect())
        };
        let listing = io::read_to_string(file)?;
        Ok(listing
            .split("# filter for arch ")
            .skip(1)
            .map(abi)
            .collect())
    }

    /// The built filter holds Nix's rules and no other, and allows every
    /// other call, for every ABI it names. This reads the filter and
    /// makes none of the calls, so it does not depend on the machine or
    /// on a filter around the test.
    #[test]
    fn the_filter_holds_nix_rules() -> io::Result<()> {
        let mode = |arg: u8, wide: bool| {
            let bits = [libc::S_ISUID, libc::S_ISGID];
            let rule = |bit| {
                [
                    format!("if ($a{arg} & 0x{bit:08x} == {bit})"),
                    format!("action ERRNO({});", libc::EPERM),
                ]
            };
            // a 64-bit ABI lists the argument's upper half first; Nix's
            // rules bind none of its bits
            let upper = wide.then(|| format!("if ($a{arg}.hi32 & 0x00000000 == 0)"));
            let rules = bits.into_iter().flat_map(rule);
            upper.into_iter().chain(rules).collect::<Vec<_>>()
        };
        let modes = [
            ("chmod", 1),
            ("fchmod", 1),
            ("fchmodat", 2),
            ("fchmodat2", 2),
        ];
        let xattrs = [
            "listxattr",
            "llistxattr",
            "flistxattr",
            "getxattr",
            "lgetxattr",
            "fgetxattr",
            "setxattr",
            "lsetxattr",
            "fsetxattr",
        ];
        let enotsup = vec![format!("action ERRNO({});", libc::ENOTSUP)];
        let allow = vec!["action ALLOW;".to_owned()];
        let nix = |wide| {
            modes
                .into_iter()
                .map(|(call, arg)| (call, mode(arg, wide)))
                .chain(xattrs.into_iter().map(|call| (call, enotsup.clone())))
                .chain([("default", allow.clone())])
                .map(|(call, rule)| (call.to_owned(), rule))
                .collect::<BTreeMap<_, _>>()
        };
        let abis = listed()?;
        assert!(!abis.is_empty());
        for (name, abi) in abis {
            let wide = ["x86_64", "aarch64"].contains(&name.as_str());
            assert_eq!(abi, nix(wide), "{name}");
        }
        Ok(())
    }

    /// The errno, if any, of a setuid chmod, a setgid chmod, a plain
    /// chmod, setxattr and listxattr on `path`.
    fn answers(path: &CString) -> [Option<i32>; 5] {
        let p = path.as_ptr();
        let errno = |failed: bool| {
            failed
                .then(|| io::Error::last_os_error().raw_os_error())
                .flatten()
        };
        // SAFETY: `p` is NUL-terminated and outlives every call
        unsafe {
            [
                errno(libc::chmod(p, 0o4755) < 0),
                errno(libc::chmod(p, 0o2755) < 0),
                errno(libc::chmod(p, 0o755) < 0),
                errno(libc::setxattr(p, c"user.t".as_ptr(), p.cast(), 1, 0) < 0),
                errno(libc::listxattr(p, ptr::null_mut(), 0) < 0),
            ]
        }
    }

    /// A thread that loads the filter gets Nix's answers. This is the
    /// test that `load` loads: a filter that is not loaded passes it
    /// where an outer filter already gives all five answers, as in a
    /// build sandbox of Nix 2.35 or newer; a wrong errno fails anywhere.
    #[test]
    fn a_thread_under_the_filter_gets_nix_answers() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("f");
        fs::write(&file, "")?;
        let path = CString::new(file.as_os_str().as_bytes())?;
        // a thread of its own: the filter stays on the thread that loads it
        let filtered = thread::spawn(move || load().map(|()| answers(&path)))
            .join()
            .map_err(|_| io::Error::other("the probe thread panicked"))??;
        let (eperm, enotsup) = (Some(libc::EPERM), Some(libc::ENOTSUP));
        assert_eq!(filtered, [eperm, eperm, None, enotsup, enotsup]);
        Ok(())
    }
}
