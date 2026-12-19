//! Parsing, validation and resolution of Linux `extra-sandbox-paths`.

use std::fs;
use std::io;
use std::os::unix::fs::FileTypeExt as _;
use std::path::{Component, Path, PathBuf};

use super::{Error, SandboxSpec};
use crate::store::{STORE_DIR, valid_store_path};
use crate::worker::pins::{self, StoreDb};

struct ExtraPath {
    dst: PathBuf,
    src: PathBuf,
    optional: bool,
}

/// Destinations either overmounted by later pseudo-filesystem mounts
/// or pre-populated with symlinks by `write_skeleton` (which bind
/// mounting would dereference into the host namespace).
fn is_reserved_dst(dst: &Path) -> bool {
    const EXACT: [&str; 5] = [
        "/dev/fd",
        "/dev/stdin",
        "/dev/stdout",
        "/dev/stderr",
        "/dev/ptmx",
    ];
    const PREFIXES: [&str; 4] = ["/proc", "/dev/shm", "/dev/pts", "/sys/fs/cgroup"];
    EXACT.iter().any(|p| dst == Path::new(p))
        || PREFIXES
            .iter()
            .any(|p| dst == Path::new(p) || dst.starts_with(p))
}

fn invalid_path(raw: &str, detail: &str) -> Error {
    Error::Step {
        step: format!("invalid extra-sandbox-path {raw:?}: {detail}"),
        source: io::Error::new(io::ErrorKind::InvalidInput, detail),
    }
}

fn parse_extra_sandbox_path(raw: &str) -> Result<ExtraPath, Error> {
    let (body, optional) = match raw.strip_suffix('?') {
        Some(s) => (s, true),
        None => (raw, false),
    };
    let (dst_str, src_str) = match body.split_once('=') {
        Some((d, s)) => (d, s),
        None => (body, body),
    };
    let dst = PathBuf::from(dst_str);
    let src = PathBuf::from(src_str);
    if dst_str.split('/').any(|seg| seg == ".") {
        return Err(invalid_path(
            raw,
            "destination must be a normalized absolute path without '.' or '..'",
        ));
    }
    let mut has_normal = false;
    for c in dst.components() {
        match c {
            Component::RootDir => {}
            Component::Normal(_) => has_normal = true,
            _ => {
                return Err(invalid_path(
                    raw,
                    "destination must be a normalized absolute path without '.' or '..'",
                ));
            }
        }
    }
    if !dst.is_absolute() || !has_normal {
        return Err(invalid_path(
            raw,
            "destination must be a non-root absolute path",
        ));
    }
    if is_reserved_dst(&dst) {
        return Err(invalid_path(
            raw,
            "destination conflicts with a sandbox-managed mount or symlink",
        ));
    }
    if !src.is_absolute() {
        return Err(invalid_path(raw, "source must be an absolute path"));
    }
    Ok(ExtraPath { dst, src, optional })
}

/// Fail fast at worker startup on malformed entries or missing
/// non-optional paths instead of accepting builds and failing them.
pub fn validate_extra_sandbox_paths(entries: &[String]) -> Result<(), Error> {
    for raw in entries {
        let entry = parse_extra_sandbox_path(raw)?;
        for prefix in ["/tmp", "/var/tmp", "/home", "/root"] {
            if entry.src == Path::new(prefix) || entry.src.starts_with(prefix) {
                tracing::warn!(
                    path = %entry.src.display(),
                    "extra-sandbox-path under {prefix} may differ between worker and agent mount namespaces"
                );
                break;
            }
        }
        if !entry.optional {
            fs::canonicalize(&entry.src).map_err(|source| Error::Step {
                step: format!("resolving extra-sandbox-path {}", entry.src.display()),
                source,
            })?;
        }
    }
    Ok(())
}

/// Top-level `/nix/store/<hash>-<name>` store path enclosing `path`, if any.
fn store_root_of(path: &Path) -> Option<String> {
    let rel = path.strip_prefix(STORE_DIR).ok()?;
    let Component::Normal(first) = rel.components().next()? else {
        return None;
    };
    let candidate = format!("{STORE_DIR}/{}", first.to_string_lossy());
    valid_store_path(STORE_DIR, &candidate).then_some(candidate)
}

fn dst_taken(spec: &SandboxSpec, dst: &Path) -> bool {
    spec.binds_ro.iter().any(|(_, d)| d == dst)
        || spec.binds_dev.iter().any(|(_, d)| d == dst)
        || spec.symlink_inputs.iter().any(|(d, _)| d == dst)
        || spec.outputs.iter().any(|o| Path::new(o) == dst)
}

/// Resolve Nix-style `extra-sandbox-paths` entries into read-only or
/// device binds, mounting `/nix/store` closures for resolved store
/// sources (e.g. NixOS's `/run/opengl-driver/lib`).
pub(super) fn apply_extra_sandbox_paths(
    spec: &mut SandboxSpec,
    entries: &[String],
) -> Result<(), Error> {
    if entries.is_empty() {
        return Ok(());
    }
    let db = StoreDb::open_readonly(pins::nix_db_path());
    apply_with_db(spec, entries, db.as_ref().map_err(ToString::to_string))
}

fn apply_with_db(
    spec: &mut SandboxSpec,
    entries: &[String],
    db: Result<&StoreDb, String>,
) -> Result<(), Error> {
    let mut store_roots: Vec<String> = Vec::new();
    for raw in entries {
        let entry = parse_extra_sandbox_path(raw)?;
        let real = match fs::canonicalize(&entry.src) {
            Ok(p) => p,
            Err(e) if e.kind() == io::ErrorKind::NotFound && entry.optional => continue,
            Err(source) => {
                return Err(Error::Step {
                    step: format!("resolving extra-sandbox-path {}", entry.src.display()),
                    source,
                });
            }
        };
        let meta = match fs::metadata(&real) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound && entry.optional => continue,
            Err(source) => {
                return Err(Error::Step {
                    step: format!("stat extra-sandbox-path {}", real.display()),
                    source,
                });
            }
        };
        if !dst_taken(spec, &entry.dst) {
            let ft = meta.file_type();
            let is_dev = ft.is_char_device()
                || ft.is_block_device()
                || (ft.is_dir() && (real == Path::new("/dev") || real.starts_with("/dev/")));
            if is_dev {
                spec.binds_dev.push((real.clone(), entry.dst));
            } else {
                spec.binds_ro.push((real.clone(), entry.dst));
            }
        }
        if let Some(root) = store_root_of(&real)
            && !store_roots.contains(&root)
        {
            store_roots.push(root);
        }
    }
    add_store_closures(spec, &store_roots, db)?;
    Ok(())
}

fn add_store_closures(
    spec: &mut SandboxSpec,
    roots: &[String],
    db: Result<&StoreDb, String>,
) -> Result<(), Error> {
    if roots.is_empty() {
        return Ok(());
    }
    let db = db.map_err(|e| Error::Step {
        step: "opening nix store db for extra-sandbox-paths closure".into(),
        source: io::Error::other(e),
    })?;
    let paths = pins::closure(db, roots).map_err(|e| Error::Step {
        step: "resolving extra-sandbox-paths store closure".into(),
        source: io::Error::other(e.to_string()),
    })?;
    for p in paths {
        let dst = PathBuf::from(&p);
        if dst_taken(spec, &dst) {
            continue;
        }
        if dst.is_symlink() {
            if let Ok(target) = fs::read_link(&dst) {
                spec.symlink_inputs.push((dst, target));
            }
        } else {
            spec.binds_ro.push((dst.clone(), dst));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::os::unix::fs::symlink;
    use std::{error, result, slice};

    use harmonia_store_path::{StoreDir, StorePath};
    use harmonia_store_path_info::{NarHash, UnkeyedValidPathInfo};

    use super::*;

    type TestResult<T> = result::Result<T, Box<dyn error::Error>>;

    #[test]
    fn rejects_relative_traversal_root_and_reserved_destinations() {
        for bad in [
            "",
            "?",
            "/foo=",
            "=/foo",
            "relative/path",
            "/dst=relative/src",
            "/",
            "/=/tmp",
            "/foo/../bar=/etc/hosts",
            "/foo/./bar=/etc/hosts",
            "/proc/cpuinfo",
            "/dev/shm/x",
            "/dev/pts/0",
            "/dev/fd",
            "/dev/ptmx",
            "/sys/fs/cgroup/foo",
        ] {
            assert!(
                parse_extra_sandbox_path(bad).is_err(),
                "expected {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn parses_plain_optional_mapped_and_mapped_optional() -> TestResult<()> {
        let a = parse_extra_sandbox_path("/dev/dri/renderD128")?;
        assert_eq!(a.dst, Path::new("/dev/dri/renderD128"));
        assert_eq!(a.src, Path::new("/dev/dri/renderD128"));
        assert!(!a.optional);

        let b = parse_extra_sandbox_path("/run/opengl-driver/lib=/opt/gl?")?;
        assert_eq!(b.dst, Path::new("/run/opengl-driver/lib"));
        assert_eq!(b.src, Path::new("/opt/gl"));
        assert!(b.optional);
        Ok(())
    }

    #[test]
    fn binds_files_devices_dev_dirs_and_dedups_across_lists() -> TestResult<()> {
        let host = tempfile::tempdir()?;
        let driver_dir = host.path().join("opengl-driver");
        fs::create_dir(&driver_dir)?;
        let driver_link = host.path().join("driver-link");
        symlink(&driver_dir, &driver_link)?;
        let file = host.path().join("f");
        fs::write(&file, b"hi")?;
        let missing = host.path().join("missing");

        let mut spec = SandboxSpec::default();
        let entries = vec![
            format!("/run/opengl-driver/lib={}?", driver_link.display()),
            format!("/mapped-missing={}?", missing.display()),
            "/dev/null?".to_owned(),
            // Cross-list collision: /dev/null already in binds_dev, must not enter binds_ro.
            format!("/dev/null={}", file.display()),
            format!("{}", file.display()),
        ];
        apply_with_db(&mut spec, &entries, Err("no db".into()))?;

        let canon_dir = fs::canonicalize(&driver_dir)?;
        let canon_file = fs::canonicalize(&file)?;
        assert!(
            spec.binds_ro
                .iter()
                .any(|(s, d)| s == &canon_dir && d == Path::new("/run/opengl-driver/lib"))
        );
        assert!(
            spec.binds_ro
                .iter()
                .any(|(s, d)| s == &canon_file && d == &file)
        );
        assert!(
            spec.binds_dev
                .iter()
                .any(|(s, d)| s == Path::new("/dev/null") && d == Path::new("/dev/null"))
        );
        assert!(
            spec.binds_ro
                .iter()
                .all(|(_, d)| d != Path::new("/dev/null"))
        );
        Ok(())
    }

    #[test]
    fn startup_validation_rejects_missing_non_optional_but_allows_optional() -> TestResult<()> {
        let host = tempfile::tempdir()?;
        let missing = host.path().join("absent");
        assert!(validate_extra_sandbox_paths(&[format!("{}?", missing.display())]).is_ok());
        assert!(validate_extra_sandbox_paths(&[missing.display().to_string()]).is_err());
        assert!(validate_extra_sandbox_paths(&["/dev/null".to_owned()]).is_ok());
        Ok(())
    }

    #[test]
    fn store_root_extracts_top_store_path() {
        let h = "00000000000000000000000000000000";
        assert_eq!(
            store_root_of(Path::new(&format!("/nix/store/{h}-gl/lib/libGL.so"))).as_deref(),
            Some(format!("/nix/store/{h}-gl").as_str())
        );
        assert_eq!(store_root_of(Path::new("/etc/hosts")), None);
        assert_eq!(store_root_of(Path::new("/nix/store/not-a-hash")), None);
    }

    #[test]
    fn store_closure_binds_dependencies_without_clobbering_outputs() -> TestResult<()> {
        let store_dir = StoreDir::default();
        let mut db = StoreDb::open_memory()?;
        let mk = |n: u8, name: &str| -> (String, StorePath) {
            let p = format!("/nix/store/{n:032}-{name}");
            (p.clone(), store_dir.parse(&p).unwrap())
        };
        let mut reg = |sp: &StorePath, refs: &[&StorePath]| {
            let info = UnkeyedValidPathInfo {
                deriver: None,
                nar_hash: NarHash::from_slice(&[0u8; 32]).unwrap(),
                references: refs.iter().map(|r| (*r).clone()).collect::<BTreeSet<_>>(),
                registration_time: None,
                nar_size: 1,
                ultimate: false,
                signatures: BTreeSet::new(),
                ca: None,
                store_dir: store_dir.clone(),
            };
            db.register_valid_path(&store_dir, sp, &info).unwrap();
        };
        let (gl, sp_gl) = mk(1, "opengl-drivers");
        let (mesa, sp_mesa) = mk(2, "mesa");
        let (out, sp_out) = mk(3, "scratch-out");
        reg(&sp_out, &[]);
        reg(&sp_mesa, &[&sp_out]);
        reg(&sp_gl, &[&sp_mesa]);

        let mut spec = SandboxSpec {
            outputs: vec![out.clone()],
            ..SandboxSpec::default()
        };
        add_store_closures(&mut spec, slice::from_ref(&gl), Ok(&db))?;
        assert!(spec.binds_ro.iter().any(|(_, d)| d == Path::new(&gl)));
        assert!(spec.binds_ro.iter().any(|(_, d)| d == Path::new(&mesa)));
        assert!(spec.binds_ro.iter().all(|(_, d)| d != Path::new(&out)));

        // Missing DB must fail when store roots need closure resolution.
        assert!(add_store_closures(&mut spec, slice::from_ref(&gl), Err("missing".into())).is_err());
        Ok(())
    }
}
