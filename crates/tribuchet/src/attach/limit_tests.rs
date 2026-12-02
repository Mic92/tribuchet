//! A client's limits and a hub predating them.

use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use super::*;
use crate::proto::AttachEvent;
use crate::proto::attach_hub_server::{AttachHub, AttachHubServer};

/// A hub predating the limits: its response does not say that it passes
/// them on. It ends every build at once, with success.
struct OldHub;

#[tonic::async_trait]
impl AttachHub for OldHub {
    type BuildStream = tokio_stream::Once<Result<AttachEvent, Status>>;

    async fn build(
        &self,
        _: Request<Streaming<BuildMessage>>,
    ) -> Result<Response<Self::BuildStream>, Status> {
        let event = Some(attach_event::Event::ExitCode(0));
        Ok(Response::new(tokio_stream::once(Ok(AttachEvent { event }))))
    }
}

/// attach declines a build with a limit that such a hub would drop, so
/// that Nix counts it in its own build; a build without one is that
/// hub's as before.
#[tokio::test]
async fn a_limit_is_not_left_to_a_hub_predating_limits() {
    let (ours, hubs) = tokio::io::duplex(1 << 16);
    tokio::spawn(
        Server::builder()
            .add_service(AttachHubServer::new(OldHub))
            .serve_with_incoming(tokio_stream::once(Ok::<_, io::Error>(hubs))),
    );
    let mut ours = Some(TokioIo::new(ours));
    let dial = service_fn(move |_: Uri| {
        let io = ours.take().ok_or_else(|| io::Error::other("dialled twice"));
        async move { io }
    });
    let channel = Endpoint::from_static("http://hub.invalid")
        .connect_with_connector(dial)
        .await
        .unwrap();
    for (timeout_secs, max_silent_secs, code) in [
        (600, 0, DECLINE_EXIT_CODE),
        (0, 60, DECLINE_EXIT_CODE),
        (0, 0, 0),
    ] {
        let req = BuildRequest {
            timeout_secs,
            max_silent_secs,
            ..Default::default()
        };
        let mut written = HashSet::new();
        let attempt = attempt_build(
            &req,
            b"",
            Ok(channel.clone()),
            &[],
            Path::new("."),
            &mut written,
            None,
        );
        let done = tokio::time::timeout(Duration::from_mins(1), attempt).await;
        let Ok(Ok(Outcome::Done(got))) = done else {
            panic!("no answer from the hub");
        };
        assert_eq!(got, code, "limits {timeout_secs}, {max_silent_secs}");
    }
}
