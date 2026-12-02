//! The nix.conf fragment's file, written off the runtime.

use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;

use super::{HubState, render_nix_config};
use crate::fsutil::io_ctx;

/// A write of the fragment that `regen_nix_config` asked for, made when
/// this is dropped: on a blocking thread, or, once a stopping runtime
/// drops its blocking tasks unrun, on the thread that drops it. So a
/// hub that stops still writes its workers' departures.
pub(super) struct FragmentWrite(pub(super) Arc<HubState>);

impl Drop for FragmentWrite {
    fn drop(&mut self) {
        let Some(cfg) = &self.0.nix_config else {
            return;
        };
        // One writer at a time, each rendering once it has its turn: the
        // last one renders after every change that asked for a write, so
        // concurrent register/deregister never leave stale content behind.
        let _turn = self.0.nix_writers.lock().unwrap();
        let content = render_nix_config(&self.0.worker_caps.lock().unwrap(), cfg);
        // Skip the write, and the daemon restart the watching path unit
        // would trigger, when nothing changed (e.g. a worker reconnects
        // with the same capabilities).
        if fs::read_to_string(&cfg.path).is_ok_and(|cur| cur == content) {
            return;
        }
        if let Err(e) = write_atomic(&cfg.path, &content) {
            tracing::warn!(
                error = %e,
                path = %cfg.path.display(),
                "failed to write nix.conf fragment"
            );
        }
    }
}

/// Replace `path` with `content` at once: written beside it, synced,
/// renamed, and the rename synced with its directory.
fn write_atomic(path: &Path, content: &str) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = fs::File::create(&tmp).map_err(io_ctx("creating", &tmp))?;
        f.write_all(content.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path).map_err(io_ctx("renaming into", path))?;
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty());
    let dir = dir.unwrap_or(Path::new("."));
    (fs::File::open(dir).and_then(|d| d.sync_all())).map_err(io_ctx("syncing", dir))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::config::NixConfig;
    use crate::hub::state::WorkerCaps;

    fn hub_with_fragment(path: &Path) -> Arc<HubState> {
        let mut state = HubState::for_test(Duration::ZERO);
        state.nix_config = Some(NixConfig {
            path: path.into(),
            attach_program: "/attach".into(),
            oversubscribe_percent: 100,
            max_jobs_cap: 1,
        });
        Arc::new(state)
    }

    /// A write that does not finish holds neither the register or
    /// deregister that asked for it, nor the runtime's one worker
    /// thread, nor `worker_caps`, which every servability check locks.
    /// A FIFO stands for such a file: it opens for writing without
    /// blocking only once the write reads it, and that read waits while
    /// this test keeps it open. A second write, asked for with the
    /// first, renders at its turn: with the worker registered meanwhile.
    #[test]
    fn a_stuck_nix_conf_write_holds_neither_its_caller_nor_worker_caps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nix.conf");
        nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU).unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let state = hub_with_fragment(&path);
        let (tx, rx) = mpsc::channel();
        let (caller, done) = (state.clone(), tx.clone());
        rt.spawn_blocking(move || {
            caller.regen_nix_config();
            caller.regen_nix_config();
            let _ = done.send(());
        });
        let wait = Duration::from_secs(10);
        let end = Instant::now() + wait;
        let mut nonblocking = fs::OpenOptions::new();
        nonblocking.write(true).custom_flags(libc::O_NONBLOCK);
        let mut writer = nonblocking.open(&path);
        while writer.is_err() && Instant::now() < end {
            thread::sleep(Duration::from_millis(10));
            writer = nonblocking.open(&path);
        }
        let returned = rx.recv_timeout(wait).is_ok();
        rt.spawn(async move {
            let _ = tx.send(());
        });
        let runtime_free = rx.recv_timeout(wait).is_ok();
        let worker = WorkerCaps {
            name: "w".into(),
            connected_at: Instant::now(),
            systems: [("x86_64-linux".into(), [].into())].into(),
            max_jobs: 1,
        };
        let caps = state.worker_caps.try_lock();
        let caps_free = caps.map(|mut c| c.insert(0, worker)).is_ok();
        let turn_held = state.nix_writers.try_lock().is_err();
        // Let the read go, and the writes end before the directory does.
        let stuck = writer.is_ok();
        drop(writer);
        rt.shutdown_timeout(wait);
        assert!(stuck, "the fragment's file was never opened for reading");
        assert!(returned, "regen_nix_config waited on the file");
        assert!(runtime_free, "the stuck write sat on a runtime worker");
        assert!(caps_free, "worker_caps was held across the write");
        assert!(turn_held, "a second write would not wait for the first");
        let newest = fs::symlink_metadata(&path).unwrap().is_file()
            && fs::read_to_string(&path).unwrap().contains("x86_64-linux");
        assert!(newest, "the second write did not render at its turn");
    }

    /// A write asked for once the runtime runs no blocking task any more,
    /// as a worker's departure is when the hub stops, is still made.
    #[test]
    fn a_nix_conf_write_asked_of_a_stopped_runtime_is_still_made() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nix.conf");
        let rt = tokio::runtime::Runtime::new().unwrap();
        let handle = rt.handle().clone();
        drop(rt);
        let _rt = handle.enter();
        hub_with_fragment(&path).regen_nix_config();
        assert!(fs::read_to_string(&path).is_ok_and(|c| c.starts_with("external-builders")));
    }

    /// An atomic write syncs its directory after the rename, so the new
    /// name survives a crash: a directory it cannot open to sync (here
    /// searchable and writable, not readable) fails the write. Root reads
    /// it all the same, so the test shows nothing as root and is skipped.
    #[test]
    fn an_atomic_write_fails_if_it_cannot_sync_its_directory() {
        if rustix::process::geteuid().is_root() {
            return;
        }
        let t = tempfile::tempdir().unwrap();
        let d = t.path().join("d");
        fs::create_dir(&d).unwrap();
        fs::set_permissions(&d, fs::Permissions::from_mode(0o300)).unwrap();
        let res = write_atomic(&d.join("f"), "x");
        fs::set_permissions(&d, fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(fs::read_to_string(d.join("f")).unwrap(), "x");
        assert!(res.is_err(), "the rename's directory went unsynced");
    }
}
