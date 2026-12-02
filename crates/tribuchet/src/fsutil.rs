use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

#[derive(Debug, thiserror::Error)]
#[error("{step} {path}")]
pub struct Error {
    step: &'static str,
    path: PathBuf,
    #[source]
    source: io::Error,
}

fn step(step: &'static str, path: &Path) -> impl Fn(io::Error) -> Error {
    let path = path.to_path_buf();
    move |source| Error {
        step,
        path: path.clone(),
        source,
    }
}

/// Prefix "step /path" onto an io::Error, preserving its ErrorKind;
/// std's fs errors carry no path.
pub fn io_ctx(step: &'static str, path: &Path) -> impl FnOnce(io::Error) -> io::Error {
    move |e| io::Error::new(e.kind(), format!("{step} {}: {e}", path.display()))
}

/// Replace `path` with `content` at once: written beside it, synced,
/// renamed, and the rename synced with its directory.
pub fn write_atomic(path: &Path, content: &str) -> io::Result<()> {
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

/// Write a secret file atomically with mode 0600: created via a temp
/// file so it is never world-readable (fs::write + chmod would race)
/// and a torn write cannot leave a short key behind.
pub fn write_secret(path: &Path, data: &[u8]) -> Result<(), Error> {
    let tmp = path.with_extension("tmp");
    let _ = fs::remove_file(&tmp);
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(step("creating", &tmp))?;
    f.write_all(data).map_err(step("writing", &tmp))?;
    f.sync_all().map_err(step("syncing", &tmp))?;
    fs::rename(&tmp, path).map_err(step("renaming into", path))?;
    Ok(())
}

/// `remove_dir_all` that chmods read-only directories first.
#[cfg_attr(target_os = "linux", allow(dead_code))]
pub fn force_remove_dir_all(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
        r => return r,
    }
    let mut stack = vec![path.to_path_buf()];
    while let Some(p) = stack.pop() {
        let Ok(meta) = fs::symlink_metadata(&p) else {
            continue;
        };
        if meta.is_dir() {
            let _ = fs::set_permissions(&p, fs::Permissions::from_mode(meta.mode() | 0o700));
            if let Ok(rd) = fs::read_dir(&p) {
                stack.extend(rd.flatten().map(|e| e.path()));
            }
        }
    }
    fs::remove_dir_all(path)
}

/// Remove whatever is at `path` without following a symlink at `path`.
pub fn remove_path_all(path: &Path) {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => {
            let _ = fs::remove_dir_all(path);
        }
        Ok(_) => {
            let _ = fs::remove_file(path);
        }
        Err(_) => {}
    }
}

/// The number after `key`, a line's first word, in a file of "key value"
/// lines: cgroup stat files, /proc/meminfo.
pub fn stat_field(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|l| {
        let mut words = l.split_whitespace();
        (words.next()? == key).then(|| words.next()?.parse().ok())?
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn a_stat_field_is_the_number_after_its_whole_key() {
        let text = "file_mapped 9\nfile 7\nMemAvailable:    2048 kB\nbad x\n";
        assert_eq!(stat_field(text, "file"), Some(7));
        assert_eq!(stat_field(text, "MemAvailable:"), Some(2048));
        for key in ["fil", "MemAvailable", "bad", "absent"] {
            assert_eq!(stat_field(text, key), None, "{key}");
        }
    }

    #[test]
    fn force_remove_read_only_tree() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path().join("ro/inner");
        fs::create_dir_all(&d).unwrap();
        fs::write(d.join("f"), b"x").unwrap();
        fs::set_permissions(t.path().join("ro/inner"), fs::Permissions::from_mode(0o555)).unwrap();
        fs::set_permissions(t.path().join("ro"), fs::Permissions::from_mode(0o555)).unwrap();
        force_remove_dir_all(&t.path().join("ro")).unwrap();
        assert!(!t.path().join("ro").exists());
    }
}
