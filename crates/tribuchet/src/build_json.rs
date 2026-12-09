//! Parser for the build.json document written by Nix's external-builders
//! feature (version 1). See
//! `nix/src/libstore/unix/build/external-derivation-builder.cc`.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::Deserialize;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("reading {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("parsing build.json")]
    Parse(#[from] serde_json::Error),
    #[error("unsupported build.json version {0}")]
    UnsupportedVersion(u32),
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildJson {
    pub version: u32,
    pub builder: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub top_tmp_dir: PathBuf,
    pub tmp_dir_in_sandbox: PathBuf,
    pub store_dir: String,
    #[serde(default)]
    pub real_store_dir: Option<String>,
    pub system: String,
    pub input_paths: Vec<String>,
    /// Output name -> scratch store path. The same scratch paths must be
    /// populated on the client; Nix rewrites and registers them afterwards.
    pub outputs: BTreeMap<String, String>,
    /// Nix's timeout and max-silent-time, 0 for none, which Nix leaves to
    /// an external builder whose ready line says so
    /// (nix/patches/external-builders-timeouts.patch); absent, Nix
    /// enforces them itself.
    #[serde(default)]
    pub timeout: u64,
    #[serde(default)]
    pub max_silent_time: u64,
    /// Whether Nix builds the derivation itself if attach declines it,
    /// by the rule it then applies; absent from a Nix that does not say
    /// (nix/patches/external-builders-can-build-locally.patch).
    #[serde(default)]
    pub can_build_locally: Option<bool>,
}

impl BuildJson {
    pub fn load(path: &Path) -> Result<Self, Error> {
        let data = fs::read_to_string(path).map_err(|source| Error::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let parsed: Self = serde_json::from_str(&data)?;
        if parsed.version != 1 {
            return Err(Error::UnsupportedVersion(parsed.version));
        }
        Ok(parsed)
    }

    pub fn attrs(&self) -> Option<serde_json::Value> {
        self.env.get("NIX_ATTRS_JSON_FILE")?;
        let data = fs::read(self.top_tmp_dir.join("build/.attrs.json")).ok()?;
        serde_json::from_slice(&data).ok()
    }

    /// Fixed-output or `__impure`, like Nix's `!isSandboxed()`.
    pub fn network_allowed(&self, attrs: Option<&serde_json::Value>) -> bool {
        flag(&self.env, attrs, "NIX_OUTPUT_CHECKED") || flag(&self.env, attrs, "__impure")
    }

    /// Whether the client's Nix builds it once declined (canLocal), as Nix
    /// says; never one with `network`, which would run in the client host's
    /// own network. None if Nix does not say.
    pub fn can_local(&self, network: bool) -> Option<bool> {
        self.can_build_locally.map(|nix| nix && !network)
    }
}

/// A boolean derivation attr from the env (`"1"`) or structured attrs.
pub fn flag(env: &BTreeMap<String, String>, attrs: Option<&serde_json::Value>, name: &str) -> bool {
    env.get(name).map(String::as_str) == Some("1")
        || attrs
            .and_then(|a| a.get(name))
            .and_then(serde_json::Value::as_bool)
            == Some(true)
}

/// `requiredSystemFeatures` from the plain env var or structured attrs.
pub fn required_system_features(
    env: &BTreeMap<String, String>,
    attrs: Option<&serde_json::Value>,
) -> Vec<String> {
    if let Some(features) = env.get("requiredSystemFeatures") {
        return features.split_whitespace().map(str::to_owned).collect();
    }
    if let Some(features) = attrs
        .and_then(|a| a.get("requiredSystemFeatures"))
        .and_then(|v| v.as_array())
    {
        return features
            .iter()
            .filter_map(|f| f.as_str().map(str::to_owned))
            .collect();
    }
    Vec::new()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn system_features_from_plain_env() {
        let env = BTreeMap::from([(
            "requiredSystemFeatures".to_owned(),
            "kvm big-parallel".to_owned(),
        )]);
        assert_eq!(
            required_system_features(&env, None),
            ["kvm", "big-parallel"]
        );
    }

    #[test]
    fn system_features_from_structured_attrs() {
        let attrs = serde_json::json!({"requiredSystemFeatures": ["kvm"]});
        assert_eq!(
            required_system_features(&BTreeMap::new(), Some(&attrs)),
            ["kvm"]
        );
        assert!(required_system_features(&BTreeMap::new(), None).is_empty());
    }

    pub(crate) fn doc(env: &serde_json::Value) -> BuildJson {
        serde_json::from_value(serde_json::json!({
            "version": 1,
            "builder": "/bin/sh",
            "args": [],
            "env": env,
            "topTmpDir": "/tmp/x",
            "tmpDirInSandbox": "/build",
            "storeDir": "/nix/store",
            "system": "x86_64-linux",
            "inputPaths": [],
            "outputs": {},
        }))
        .unwrap()
    }

    #[test]
    fn network_detection() {
        assert!(!doc(&serde_json::json!({})).network_allowed(None));
        assert!(doc(&serde_json::json!({"NIX_OUTPUT_CHECKED": "1"})).network_allowed(None));
        assert!(!doc(&serde_json::json!({"outputHash": "sha256-..."})).network_allowed(None));
        assert!(doc(&serde_json::json!({"__impure": "1"})).network_allowed(None));
        let attrs = serde_json::json!({"__impure": true});
        assert!(doc(&serde_json::json!({})).network_allowed(Some(&attrs)));
    }

    /// The build's timeouts are read under the keys a patched Nix writes
    /// them; an unpatched Nix writes neither, which reads as none.
    #[test]
    fn timeouts_are_read_where_a_patched_nix_writes_them() {
        let unpatched = doc(&serde_json::json!({}));
        assert_eq!((unpatched.timeout, unpatched.max_silent_time), (0, 0));
        let patched: BuildJson = serde_json::from_str(
            r#"{"version": 1, "builder": "/bin/sh", "args": [], "env": {},
                "topTmpDir": "/tmp/x", "tmpDirInSandbox": "/build",
                "storeDir": "/nix/store", "system": "x86_64-linux",
                "inputPaths": [], "outputs": {},
                "timeout": 600, "maxSilentTime": 60}"#,
        )
        .unwrap();
        assert_eq!((patched.timeout, patched.max_silent_time), (600, 60));
    }

    /// canLocal is what Nix wrote, absent if it wrote none, and false for
    /// a build with network whatever Nix says.
    #[test]
    fn can_local_is_what_nix_says_but_never_for_a_build_with_network() {
        let mut got = Vec::new();
        for said in [Some(true), Some(false), None] {
            let mut doc = doc(&serde_json::json!({}));
            doc.can_build_locally = said;
            got.push([false, true].map(|network| doc.can_local(network)));
        }
        let want = [[Some(true), Some(false)], [Some(false); 2], [None; 2]];
        assert_eq!(got, want);
        let written: BuildJson = serde_json::from_str(
            r#"{"version": 1, "builder": "/bin/sh", "args": [], "env": {},
                "topTmpDir": "/tmp/x", "tmpDirInSandbox": "/build",
                "storeDir": "/nix/store", "system": "x86_64-linux",
                "inputPaths": [], "outputs": {}, "canBuildLocally": false}"#,
        )
        .unwrap();
        assert_eq!(written.can_build_locally, Some(false));
    }
}
