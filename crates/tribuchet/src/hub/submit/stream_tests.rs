//! The submission stream as the attach service reads it: a message
//! that is neither the request nor a tmp dir chunk.

use std::io;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tonic::transport::{Endpoint, Server, Uri};
use tower::service_fn;

use super::*;
use crate::proto::TmpDirChunk;
use crate::proto::attach_hub_client::AttachHubClient;

/// What the attach service of a hub answers the submission `msgs`
/// with, sent over a connection in memory.
async fn submit(msgs: Vec<BuildMessage>) -> Result<Streaming<AttachEvent>, Status> {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let svc = attach_hub_server::AttachHubServer::new(AttachSvc { state });
    let (client, server) = tokio::io::duplex(1 << 16);
    tokio::spawn(
        Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::once(Ok::<_, io::Error>(server))),
    );
    let mut client = Some(client);
    let channel = Endpoint::from_static("http://hub.invalid")
        .connect_with_connector(service_fn(move |_: Uri| {
            let io = client.take().map(TokioIo::new);
            async move { io.ok_or_else(|| io::Error::other("connected once")) }
        }))
        .await
        .unwrap();
    let mut hub = AttachHubClient::new(channel);
    let events = hub.build(tokio_stream::iter(msgs)).await?;
    Ok(events.into_inner())
}

/// A submission is the request, then tmp dir chunks to their eof. A
/// message whose tag the oneof does not list decodes as no message,
/// and a submission with one after its request is refused as
/// malformed: the hub does not skip what it does not know, even when
/// the tmp dir follows whole.
#[tokio::test]
async fn a_message_the_hub_does_not_know_fails_the_submission() {
    // Tag 15, length-delimited: a message the oneof does not list.
    let unknown = BuildMessage::decode(&[0x7a, 0x02, 0x0a, 0x00][..]).unwrap();
    assert_eq!(unknown, BuildMessage { msg: None });
    let request = BuildMessage {
        msg: Some(build_message::Msg::Request(BuildRequest::default())),
    };
    let tmp_dir = BuildMessage {
        msg: Some(build_message::Msg::TmpDir(TmpDirChunk {
            zstd_chunk: vec![],
            eof: true,
        })),
    };
    let Err(refused) = submit(vec![request, unknown, tmp_dir]).await else {
        panic!("not refused");
    };
    let said = "malformed submission stream: expected tmp dir archive chunks";
    assert_eq!(refused.message(), said);
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
}
