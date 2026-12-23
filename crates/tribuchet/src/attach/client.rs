//! Who asked for a build, as attach names its client.

use std::fs;
use std::os::unix::process::parent_id;

/// The client build.json names, else the nix-daemon connection running
/// this attach: Nix runs an external builder from the process serving
/// the connection that asked for the build, so its parent, by boot, pid
/// and start time (a pid is reused), names that client. None where
/// /proc does not say.
pub(super) fn named(told: Option<String>) -> Option<String> {
    told.or_else(|| connection_of(parent_id()))
}

/// Process `pid` by boot, pid and start time (clock ticks since boot).
fn connection_of(pid: u32) -> Option<String> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    Some(format!("{}/{pid}/{}", boot.trim(), started(&stat)?))
}

/// Field 22 of a /proc/<pid>/stat text, the start time, counted after
/// the parenthesised command, which may hold spaces and parentheses.
fn started(stat: &str) -> Option<&str> {
    stat.rsplit_once(')')?.1.split_whitespace().nth(19)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_start_time_is_read_after_the_command() {
        let fields: Vec<String> = (3..=52).map(|n| n.to_string()).collect();
        let stat = format!("7 (a b) (c)) {}", fields.join(" "));
        assert_eq!(started(&stat), Some("22"));
        assert_eq!(started("7 (a) S 1"), None);
    }

    /// build.json's client as told; without one, the parent of this
    /// process by this boot, the same at each read.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_request_names_its_client() {
        assert_eq!(named(Some("asked".into())).as_deref(), Some("asked"));
        let parent = named(None).expect("/proc names the parent");
        assert_eq!(named(None).as_deref(), Some(parent.as_str()));
        let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap();
        let this = format!("{}/{}/", boot.trim(), parent_id());
        assert!(parent.starts_with(&this), "{parent} is not of {this}");
    }
}
