//! A decline after output was unpacked is a plain failure.

use std::vec::IntoIter;

use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use super::*;
use crate::proto::AttachEvent;
use crate::proto::attach_hub_server::{AttachHub, AttachHubServer};

/// A hub that ends every build with this exit code.
struct Exits(i32);

#[tonic::async_trait]
impl AttachHub for Exits {
    type BuildStream = tokio_stream::Iter<IntoIter<Result<AttachEvent, Status>>>;

    async fn build(
        &self,
        _: Request<Streaming<BuildMessage>>,
    ) -> Result<Response<Self::BuildStream>, Status> {
        let exit = AttachEvent {
            event: Some(attach_event::Event::ExitCode(self.0)),
        };
        Ok(Response::new(tokio_stream::iter(vec![Ok(exit)])))
    }
}

/// What attach makes of a build of `out` that a hub ends with `code`.
async fn outcome(dir: &Path, code: i32, out: &Path) -> Result<Outcome> {
    let socket = dir.join(format!("hub-{code}.sock"));
    if !socket.exists() {
        let listener = tokio::net::UnixListener::bind(&socket)?;
        let svc = AttachHubServer::new(Exits(code));
        let hub = Server::builder().add_service(svc);
        let incoming = UnixListenerStream::new(listener);
        tokio::spawn(hub.serve_with_incoming(incoming));
    }
    let expected = [out.to_string_lossy().into_owned()];
    let mut written = HashSet::new();
    attempt_build(
        &BuildRequest::default(),
        &[],
        connect(&socket).await,
        &expected,
        dir,
        &mut written,
        None,
    )
    .await
}

/// Nix clears nothing before building a declined build: one whose output
/// path already holds a tree (unpacked before a hub restart) fails.
#[tokio::test]
async fn a_decline_over_unpacked_output_fails() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let res = outcome(dir.path(), DECLINE_EXIT_CODE, &out).await;
    let passed = matches!(res, Ok(Outcome::Done(DECLINE_EXIT_CODE)));
    assert!(passed, "an empty output path's decline not passed on");

    fs::write(&out, b"unpacked").unwrap();
    let res = outcome(dir.path(), DECLINE_EXIT_CODE, &out).await;
    assert!(res.is_err(), "a decline over unpacked output passed on");
    let res = outcome(dir.path(), 0, &out).await;
    let passed = matches!(res, Ok(Outcome::Done(0)));
    assert!(passed, "a success not passed on");
}
