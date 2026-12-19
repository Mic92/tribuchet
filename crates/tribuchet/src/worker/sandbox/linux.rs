//! Linux sandbox implementation: namespaces, bind mounts, pivot_root.

use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::{SandboxSpec, binfmt};

use super::{Error, step};

use crate::fsutil::io_ctx;

#[path = "linux/stage.rs"]
mod stage;
pub(crate) use stage::probe_mount_setattr;
pub use stage::setup_stage;

/// Prepare the on-disk sandbox root and finalize the spec. Only the
/// scratch store is created on disk because outputs must survive the
/// namespace. The rest of the root lives on the in-namespace tmpfs,
/// so nothing stale persists across builds.
pub fn prepare_root(spec: &mut SandboxSpec) -> Result<(), Error> {
    let root = &spec.root;
    fs::create_dir_all(root.join("nix/store"))
        .map_err(io_ctx("creating", &root.join("nix/store")))?;
    dev_binds(&mut spec.binds_dev, &spec.binds_ro);
    if spec.network {
        // Host CA bundle at the standard path for TLS fetches, like
        // Nix's fixed-output setup.
        let ca = Path::new("/etc/ssl/certs/ca-certificates.crt");
        let already = spec
            .binds_ro
            .iter()
            .chain(&spec.binds_dev)
            .any(|(_, dst)| dst == ca);
        if !already && let Ok(real) = ca.canonicalize() {
            spec.binds_ro.push((real, ca.to_path_buf()));
        }
    }
    spec.binds_ro.sort_by(|a, b| a.1.cmp(&b.1));
    spec.binds_dev.sort_by(|a, b| a.1.cmp(&b.1));
    // The agent cannot chown to the leased range: the sandbox root is
    // recreated on an in-namespace tmpfs instead (mount_filesystems),
    // and the on-disk store dir the build still writes its outputs
    // into is opened up. The build dir is already owned by the leased
    // range; the group-restricted state dir keeps other users out.
    {
        fs::set_permissions(root.join("nix/store"), fs::Permissions::from_mode(0o1777))
            .map_err(io_ctx("setting permissions on", &root.join("nix/store")))?;
    }
    Ok(())
}

/// Sandbox root skeleton: directories, /etc files, /dev symlinks.
/// Runs only on the build's in-namespace tmpfs root.
fn write_skeleton(spec: &SandboxSpec) -> Result<(), Error> {
    let root = &spec.root;
    for sub in [
        "nix/store",
        "build",
        "dev",
        "dev/shm",
        "dev/pts",
        "proc",
        "sys/fs/cgroup",
        "etc",
        "tmp",
    ] {
        fs::create_dir_all(root.join(sub)).map_err(io_ctx("creating", &root.join(sub)))?;
    }
    fs::write(
        root.join("etc/passwd"),
        "root:x:0:0:Nix build user:/build:/noshell\n\
         nixbld:x:1000:100:Nix build user:/build:/noshell\n\
         nobody:x:65534:65534:Nobody:/:/noshell\n",
    )?;
    fs::write(
        root.join("etc/group"),
        "root:x:0:\nnixbld:x:100:\nnogroup:x:65534:\n",
    )?;
    fs::write(
        root.join("etc/hosts"),
        "127.0.0.1 localhost\n::1 localhost\n",
    )?;
    for (link, target) in [
        ("dev/fd", "/proc/self/fd"),
        ("dev/stdin", "/proc/self/fd/0"),
        ("dev/stdout", "/proc/self/fd/1"),
        ("dev/stderr", "/proc/self/fd/2"),
        ("dev/ptmx", "/dev/pts/ptmx"),
    ] {
        symlink(target, root.join(link))?;
    }
    if spec.network {
        // Like Nix's fixed-output setup: name resolution via files
        // and DNS only, host resolver/services/hosts copied in.
        fs::write(
            root.join("etc/nsswitch.conf"),
            "hosts: files dns\nservices: files\n",
        )?;
        for f in ["services", "hosts"] {
            if let Ok(data) = fs::read(Path::new("/etc").join(f)) {
                fs::write(root.join("etc").join(f), data)
                    .map_err(io_ctx("writing", &root.join("etc").join(f)))?;
            }
        }
        if spec.net_isolation {
            // presto-pasta answers DNS on the gateway addresses; point
            // the sandbox at them, not the host resolv.conf whose
            // nameserver may be an unreachable loopback stub.
            let net = presto_pasta::Config::default();
            let conf = format!("nameserver {}\nnameserver {}\n", net.gateway4, net.gateway6);
            fs::write(root.join("etc/resolv.conf"), conf)
                .map_err(io_ctx("writing", &root.join("etc/resolv.conf")))?;
        } else if let Ok(data) = fs::read("/etc/resolv.conf") {
            fs::write(root.join("etc/resolv.conf"), data)
                .map_err(io_ctx("writing", &root.join("etc/resolv.conf")))?;
        }
    }
    Ok(())
}

/// Mount points for the cwd, bind targets and symlinked store inputs
/// inside the sandbox root. Like `write_skeleton`, runs only on the
/// tmpfs root.
fn create_mount_points(spec: &SandboxSpec) -> Result<(), Error> {
    // The shipped tmp dir is mounted at the request's sandbox build
    // dir; pre-create the mount point inside the private root.
    fs::create_dir_all(
        spec.root.join(
            Path::new(&spec.cwd)
                .strip_prefix("/")
                .unwrap_or(Path::new(&spec.cwd)),
        ),
    )?;
    // Pre-create bind targets matching the source type.
    for (src, dst) in spec.binds_ro.iter().chain(&spec.binds_dev) {
        let target = spec.root.join(dst.strip_prefix("/").unwrap_or(dst));
        if target.exists() || target.symlink_metadata().is_ok() {
            continue;
        }
        if src.is_dir() {
            fs::create_dir_all(&target).map_err(io_ctx("creating", &target))?;
        } else {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).map_err(io_ctx("creating", parent))?;
            }
            fs::File::create(&target).map_err(io_ctx("creating", &target))?;
        }
    }

    // Symlink store objects cannot be bind-mounted (the mount would
    // resolve them); recreate them inside the private root instead.
    for (dst, target) in &spec.symlink_inputs {
        let link = spec.root.join(dst.strip_prefix("/").unwrap_or(dst));
        if link.symlink_metadata().is_ok() {
            continue;
        }
        if let Some(parent) = link.parent() {
            fs::create_dir_all(parent).map_err(io_ctx("creating", parent))?;
        }
        symlink(target, &link)
            .map_err(step(format!("creating symlink input {}", link.display())))?;
    }
    Ok(())
}

/// Like Nix: bind-mount the host device nodes instead of mknod'ing
/// copies (impossible in a leased user namespace anyway). The mounts
/// are read-only, so a sandbox mapping a host uid that owns a node
/// cannot chmod/chown it; device I/O is unaffected by MS_RDONLY.
fn dev_binds(binds_dev: &mut Vec<(PathBuf, PathBuf)>, binds_ro: &[(PathBuf, PathBuf)]) {
    let mut devices = vec!["null", "zero", "full", "random", "urandom", "tty"];
    // Nix's `kvm` system feature (VM builds, NixOS tests).
    if Path::new("/dev/kvm").exists() {
        devices.push("kvm");
    }
    for dev in devices {
        let host = PathBuf::from("/dev").join(dev);
        if !binds_dev
            .iter()
            .chain(binds_ro)
            .any(|(_, dst)| dst == &host)
        {
            binds_dev.push((host.clone(), host));
        }
    }
}

pub fn command(spec: &SandboxSpec) -> Result<Command, Error> {
    if spec.emulator.is_some() && binfmt::register_line(&spec.system).is_none() {
        return Err(Error::UnknownBinfmt(spec.system.clone()));
    }

    // see setup_stage() for why builds re-exec this binary. Resolve it
    // in the worker: the reaper execs this argv, and it outlives worker
    // reloads, so it must not resolve the binary in its own context.
    let exe = env::current_exe().map_err(step("resolving worker binary path"))?;
    let mut cmd = Command::new(exe);
    cmd.arg(SETUP_STAGE_ARG);
    Ok(cmd)
}

pub const SETUP_STAGE_ARG: &str = "__sandbox_setup";

/// The spec travels via the setup stage's stdin.
pub const SPEC_VIA_STDIN: bool = true;

pub fn setup_error_file(root: &Path) -> PathBuf {
    root.with_file_name("setup-error")
}

/// Where the PID-1 shim records the builder's exit code. Next to the
/// sandbox root (like the setup-error file), so the builder cannot
/// forge it.
pub fn exit_status_file(root: &Path) -> PathBuf {
    root.with_file_name("exit-status")
}

/// Setup-stage failure message, written by the stage before the host
/// filesystem became unreachable. Read by the worker when the build
/// exits nonzero.
pub fn setup_error_detail(spec: &SandboxSpec) -> Option<String> {
    fs::read_to_string(setup_error_file(&spec.root))
        .ok()
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use std::io;

    use nix::unistd;
    use rustix::mount::{MountFlags, mount, mount_bind_recursive};
    use rustix::process::{Pid, WaitOptions, getegid, geteuid, waitpid};
    use rustix::thread::{UnshareFlags, unshare_unsafe};

    use super::*;

    #[test]
    fn dev_binds_skips_destinations_already_in_dev_or_ro() {
        let mut binds_dev = vec![(PathBuf::from("/dev/null"), PathBuf::from("/dev/null"))];
        let binds_ro = vec![(PathBuf::from("/etc/hosts"), PathBuf::from("/dev/zero"))];
        dev_binds(&mut binds_dev, &binds_ro);
        assert_eq!(
            binds_dev
                .iter()
                .filter(|(_, d)| d == Path::new("/dev/null"))
                .count(),
            1
        );
        assert!(
            binds_dev.iter().all(|(_, d)| d != Path::new("/dev/zero")),
            "destination already in binds_ro must not also be added to binds_dev"
        );
        assert!(
            binds_dev
                .iter()
                .any(|(_, d)| d == Path::new("/dev/urandom"))
        );
    }

    /// Recursive bind + `mount_setattr(AT_RECURSIVE)` locks nested writable
    /// submounts read-only while keeping device I/O working on `binds_dev`.
    #[test]
    fn mount_setattr_locks_nested_submounts_readonly_and_allows_dev_io() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let uid = geteuid().as_raw();
        let gid = getegid().as_raw();
        match unsafe { unistd::fork() }.unwrap() {
            unistd::ForkResult::Child => {
                let code = (|| -> io::Result<i32> {
                    if unsafe { unshare_unsafe(UnshareFlags::NEWUSER | UnshareFlags::NEWNS) }
                        .is_err()
                    {
                        // Restricted environment without unprivileged userns.
                        return Ok(77);
                    }
                    fs::write("/proc/self/setgroups", "deny")?;
                    fs::write("/proc/self/uid_map", format!("0 {uid} 1"))?;
                    fs::write("/proc/self/gid_map", format!("0 {gid} 1"))?;

                    let src = root.join("src");
                    let dst = root.join("dst");
                    let null_dst = root.join("null");
                    fs::create_dir(&src)?;
                    fs::create_dir(&dst)?;
                    fs::File::create(&null_dst)?;

                    mount("tmpfs", &src, "tmpfs", MountFlags::empty(), None)?;
                    let sub = src.join("sub");
                    fs::create_dir(&sub)?;
                    mount("tmpfs", &sub, "tmpfs", MountFlags::empty(), None)?;

                    mount_bind_recursive(&src, &dst)?;
                    stage::set_mount_attrs_recursive(
                        &dst,
                        libc::MOUNT_ATTR_RDONLY | libc::MOUNT_ATTR_NOSUID | libc::MOUNT_ATTR_NODEV,
                    )?;
                    if fs::write(dst.join("top"), b"x").is_ok() {
                        return Ok(2);
                    }
                    if fs::write(dst.join("sub/nested"), b"x").is_ok() {
                        return Ok(3);
                    }

                    mount_bind_recursive("/dev/null", &null_dst)?;
                    stage::set_mount_attrs_recursive(
                        &null_dst,
                        libc::MOUNT_ATTR_RDONLY | libc::MOUNT_ATTR_NOSUID,
                    )?;
                    fs::OpenOptions::new().write(true).open(&null_dst)?;
                    Ok(0)
                })()
                .unwrap_or(1);
                unsafe { libc::_exit(code) }
            }
            unistd::ForkResult::Parent { child } => {
                let pid = Pid::from_raw(child.as_raw());
                let (_, status) = waitpid(pid, WaitOptions::empty()).unwrap().unwrap();
                let code = status.exit_status().unwrap_or(99);
                assert!(
                    code == 0 || code == 77,
                    "mount_setattr userns check failed with exit code {code}"
                );
            }
        }
    }
}
