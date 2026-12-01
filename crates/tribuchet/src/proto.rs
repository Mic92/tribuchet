//! Generated gRPC types for the tribuchet protocol.
#![allow(
    clippy::pedantic,
    clippy::large_enum_variant,
    reason = "tonic-generated code"
)]

tonic::include_proto!("tribuchet.v1");

/// gRPC message size cap. Metadata messages (BuildRequest, BuildAssignment)
/// carry the whole input closure; tonic's 4 MiB default rejects large
/// but legitimate closures.
pub const MAX_MSG_SIZE: usize = 64 * 1024 * 1024;

/// Exit code the shim returns when the hub declines a build (no capable
/// worker); a patched Nix treats it as "build locally instead".
pub const DECLINE_EXIT_CODE: i32 = 222;

/// The feature of a worker that applies a client's limits
/// (BuildAssignment's `timeout_secs` and `max_silent_secs`). Not a Nix
/// system feature: the hub requires it for a build that carries a limit,
/// and the prefix keeps it apart from those a derivation names itself.
/// Under the same name a hub's response says that it passes limits on.
pub const CLIENT_LIMITS: &str = "tribuchet-client-limits";

/// Cap on a single NAR transfer in either direction, enforced by both
/// hub and worker; a `truncate -s 1P $out` build would otherwise tie
/// up the peer and fill its disk.
pub const MAX_NAR_BYTES: u64 = 64 * 1024 * 1024 * 1024;

/// Cap on input re-request rounds per build, enforced by both ends;
/// the missing set shrinks each round, so a hub that cannot deliver
/// fails the build instead of looping.
pub const MAX_RESEND_ROUNDS: u32 = 3;

impl TmpDirArchive {
    pub fn chunk(build_id: &str, zstd_chunk: Vec<u8>) -> Self {
        Self {
            build_id: build_id.into(),
            zstd_chunk,
            eof: false,
        }
    }

    pub fn eof(build_id: &str) -> Self {
        Self {
            build_id: build_id.into(),
            zstd_chunk: Vec::new(),
            eof: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    /// timeout_secs = 600 as field 15 (tag 15 << 3 | varint = 0x78;
    /// 600 = 0xd8 0x04) and max_silent_secs = 60 as field 16
    /// (tag 16 << 3 = 128 = 0x80 0x01; 60 = 0x3c); 14 is left for the
    /// worker's name.
    #[test]
    fn build_assignment_limits_use_fields_15_and_16() {
        const WIRE: [u8; 6] = [0x78, 0xd8, 0x04, 0x80, 0x01, 0x3c];
        let a = BuildAssignment::decode(&WIRE[..]).unwrap();
        assert_eq!(a.max_silent_secs, 60);
        assert_eq!(a.timeout_secs, 600);
        assert_eq!(a.encode_to_vec(), WIRE);
    }
}
