//! `tribuchet attach`: shim executed by Nix (external-builders).
//!
//! Parses build.json, submits the build to the local hub over a unix
//! socket, streams logs to stderr, and unpacks returned output NARs at
//! the scratch output paths (identical on client and worker; Nix
//! performs self-reference rewriting and registration afterwards).
//! Exits with the builder's exit code.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Once;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::sync::mpsc;
use tonic::Code;
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

use crate::build_json::{BuildJson, flag, required_system_features};
use crate::chunkio;
use crate::errors::{Error, Result, chain, err_ctx, err_msg};
use crate::nar;
use crate::proto::{
    BuildMessage, BuildRequest, CLIENT_LIMITS, DECLINE_EXIT_CODE, MAX_MSG_SIZE, OutputNar,
    TmpDirChunk, attach_event, attach_hub_client::AttachHubClient, build_message,
};
use crate::rt;
use crate::tmpdir;

pub fn run(build_json: &Path, socket: &Path) -> Result<()> {
    let build = BuildJson::load(build_json)?;
    let rt = rt::runtime("trib-attach").map_err(err_ctx("creating the tokio runtime"))?;
    let code = rt.block_on(run_async(build, socket.to_owned(), build_json.to_owned()))?;
    // Unix exposes only the low 8 bits of the exit status; never let a
    // nonzero code collapse to an observed 0.
    process::exit(if code != 0 && code.trailing_zeros() >= 8 {
        1
    } else {
        code
    });
}

/// Reconnect budget across the whole build: a restarting hub is back
/// within seconds, and the worker holds finished results for resume
/// far longer than this.
const RECONNECT_ATTEMPTS: u32 = 30;
const RECONNECT_DELAY: Duration = Duration::from_secs(2);

async fn run_async(build: BuildJson, socket: PathBuf, build_json_path: PathBuf) -> Result<i32> {
    if build
        .real_store_dir
        .as_deref()
        .is_some_and(|r| r != build.store_dir)
    {
        tracing::info!("diverted store; declining so Nix builds locally");
        return Ok(DECLINE_EXIT_CODE);
    }
    let attrs = build.attrs();
    let told = build.fixed_output(attrs.as_ref());
    let fixed_output = sends_fixed_output(told);
    let required_features = required_system_features(&build.env, attrs.as_ref());
    let local_networking = flag(&build.env, attrs.as_ref(), "__darwinAllowLocalNetworking");
    let can_local = sends_can_local(told, build.can_build_locally);
    tracing::info!(fixed_output, can_local, system = %build.system, "submitting build");
    let req = BuildRequest {
        system: build.system,
        builder: build.builder,
        args: build.args,
        env: build.env.into_iter().collect(),
        outputs: build.outputs.into_iter().collect(),
        input_paths: build.input_paths,
        tmp_dir_in_sandbox: build.tmp_dir_in_sandbox.to_string_lossy().into_owned(),
        store_dir: build.store_dir,
        fixed_output,
        required_features,
        local_networking,
        timeout_secs: build.timeout,
        max_silent_secs: build.max_silent_time,
        can_local,
    };
    // Packed once and resent verbatim on every reconnect attempt.
    // Nix places everything the builder consumes in topTmpDir/build.
    let tmp_dir_pack = tokio::task::spawn_blocking({
        let dir = build.top_tmp_dir.join("build");
        move || tmpdir::pack_zstd_dir(&dir)
    })
    .await??;
    let expected_outputs: Vec<String> = req.outputs.values().cloned().collect();
    let top_tmp_dir = build_json_path
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_owned);

    // The hub holds no durable state: when it restarts mid-build we
    // reconnect and resubmit the identical request. Its dedupe key
    // matches the build still running on the worker, which resumes
    // instead of building twice.
    let mut attempts = 0u32;
    let mut written = HashSet::new();
    loop {
        match attempt_build(
            &req,
            &tmp_dir_pack,
            connect(&socket).await,
            &expected_outputs,
            &top_tmp_dir,
            &mut written,
        )
        .await?
        {
            Outcome::Done(code) => {
                if let Some(hint) = untold_hint(told, code) {
                    eprintln!("tribuchet: {hint}");
                }
                return Ok(code);
            }
            Outcome::Retry(e) => {
                attempts += 1;
                if attempts > RECONNECT_ATTEMPTS {
                    return Err(err_ctx("giving up reconnecting to the hub")(e));
                }
                eprintln!(
                    "tribuchet: hub connection lost ({}); reconnecting",
                    chain(&e)
                );
                tokio::time::sleep(RECONNECT_DELAY).await;
            }
        }
    }
}

/// Whether attach sends a build build_json `told` of as fixed-output:
/// only one at the path of the hash it declares (BuildJson::fixed_output).
fn sends_fixed_output(told: Option<bool>) -> bool {
    told == Some(true)
}

/// The canLocal attach sends for a build build_json `told` of, whose Nix
/// wrote `nix`: false for any declaring a content hash, at its path or
/// not, which the client's Nix would build in its host's network; for
/// any other, what Nix wrote.
fn sends_can_local(told: Option<bool>, nix: Option<bool>) -> Option<bool> {
    told.map_or(nix, |_| Some(false))
}

/// The line for the log of a build that ended with `code`, as
/// fixed_output `told` it: one declaring a hash it is not at gets no
/// network (DESIGN.md, Known limitations), whether its builder ran or a
/// worker failed first. Nix checks its output's hash only after attach
/// exits, so whatever its code, but a decline, which Nix then builds.
fn untold_hint(told: Option<bool>, code: i32) -> Option<&'static str> {
    let hint = "tribuchet gives it no network: it found its output not at a path it derives \
                from the outputHash it declares (as under --check, --rebuild or --repair); it \
                derives none for git hashing or a hash it cannot read (DESIGN.md)";
    (told == Some(false) && code != DECLINE_EXIT_CODE).then_some(hint)
}

#[cfg(test)]
mod fod_tests;

enum Outcome {
    Done(i32),
    /// Transport-level failure: hub restarting or briefly unreachable.
    /// Build failures never take this path.
    Retry(Error),
}

/// gRPC channel over the hub's local unix socket; tonic only knows
/// HTTP URIs, so the connector ignores the URI and dials the path.
async fn connect(socket: &Path) -> Result<tonic::transport::Channel> {
    let socket = socket.to_owned();
    Endpoint::try_from("http://hub.invalid")?
        .initial_stream_window_size(Some(chunkio::H2_STREAM_WINDOW))
        .initial_connection_window_size(Some(chunkio::H2_CONNECTION_WINDOW))
        .connect_with_connector(service_fn(move |_: Uri| {
            let socket = socket.clone();
            async move {
                Ok::<_, io::Error>(TokioIo::new(tokio::net::UnixStream::connect(socket).await?))
            }
        }))
        .await
        .map_err(err_ctx("connecting to hub socket"))
}

/// The submission stream: the request, then the tmp dir entries with
/// its eof marker.
fn submission(req: &BuildRequest, tmp_dir_pack: &[u8]) -> Vec<BuildMessage> {
    let tmp_dir = |zstd_chunk: Vec<u8>, eof| BuildMessage {
        msg: Some(build_message::Msg::TmpDir(TmpDirChunk { zstd_chunk, eof })),
    };
    let mut msgs = vec![BuildMessage {
        msg: Some(build_message::Msg::Request(req.clone())),
    }];
    msgs.extend(
        tmp_dir_pack
            .chunks(chunkio::CHUNK_SIZE)
            .map(|c| tmp_dir(c.to_vec(), false)),
    );
    msgs.push(tmp_dir(Vec::new(), true));
    msgs
}

async fn attempt_build(
    req: &BuildRequest,
    tmp_dir_pack: &[u8],
    hub: Result<Channel>,
    expected_outputs: &[String],
    top_tmp_dir: &Path,
    written: &mut HashSet<String>,
) -> Result<Outcome> {
    let channel = match hub {
        Ok(c) => c,
        Err(e) => return Ok(Outcome::Retry(e)),
    };
    let mut client = AttachHubClient::new(channel)
        .max_decoding_message_size(MAX_MSG_SIZE)
        .max_encoding_message_size(MAX_MSG_SIZE);

    // Ready marker for Nix; emitted only after a hub connection
    // exists so persistent connect failures surface as setup errors,
    // not build failures.
    ready_marker()?;

    let mut stream = match client
        .build(tokio_stream::iter(submission(req, tmp_dir_pack)))
        .await
    {
        Ok(s) if limits_dropped(req, s.metadata()) => {
            tracing::info!("hub does not take the build's limits; declining so Nix counts them");
            return Ok(Outcome::Done(DECLINE_EXIT_CODE));
        }
        Ok(s) => s.into_inner(),
        Err(e) if retryable(&e) => {
            return Ok(Outcome::Retry(err_ctx("submitting build")(e)));
        }
        Err(e) => return Err(err_ctx("submitting build")(e)),
    };

    let mut unpackers: HashMap<String, Unpacker> = HashMap::default();
    // BTreeSet dedupes events replayed across reconnects and gives
    // result.json a stable order.
    let mut added_paths: BTreeSet<String> = BTreeSet::new();

    loop {
        let ev = match stream.message().await {
            Ok(Some(ev)) => ev,
            // Stream ended or broke without a result: the hub went
            // away; clean up partial output trees and resubmit.
            Ok(None) => {
                cleanup_unpackers(&mut unpackers).await;
                return Ok(Outcome::Retry(err_msg(
                    "hub closed event stream without a result",
                )));
            }
            Err(e) if retryable(&e) => {
                cleanup_unpackers(&mut unpackers).await;
                return Ok(Outcome::Retry(err_ctx("event stream")(e)));
            }
            Err(e) => {
                cleanup_unpackers(&mut unpackers).await;
                return Err(err_ctx("build event stream")(e));
            }
        };
        match ev.event {
            Some(attach_event::Event::Log(data)) => {
                io::stderr().write_all(&data)?;
            }
            Some(attach_event::Event::Output(out)) => {
                let path = out.store_path.clone();
                handle_output_chunk(&mut unpackers, expected_outputs, out).await?;
                written.insert(path);
            }
            Some(attach_event::Event::AddedPath(path)) => {
                added_paths.insert(path);
            }
            Some(attach_event::Event::Dispatched(worker)) => {
                eprintln!("tribuchet: building on {worker}");
            }
            Some(attach_event::Event::OutputRestart(path)) => {
                // The previous worker attempt died mid-NAR; the next
                // attempt streams this output again from the start.
                if let Some((tx, task)) = unpackers.remove(&path) {
                    drop(tx);
                    let _ = task.await;
                }
            }
            Some(attach_event::Event::ExitCode(code)) => {
                if !unpackers.is_empty() {
                    return Err(err_msg("hub closed build with unfinished output transfers"));
                }
                if code == DECLINE_EXIT_CODE {
                    // Nix now builds it itself, without clearing the
                    // output paths first: some of its builders write in
                    // place. Leave nothing there of ours.
                    for path in written.drain() {
                        remove_tree(Path::new(&path));
                    }
                    refuse_decline_over_output(expected_outputs)?;
                }
                if code == 0 && !added_paths.is_empty() {
                    write_result_json(top_tmp_dir, &added_paths)?;
                }
                return Ok(Outcome::Done(code));
            }
            Some(attach_event::Event::Error(e)) => {
                cleanup_unpackers(&mut unpackers).await;
                return Err(err_msg(format!("remote build failed: {e}")));
            }
            None => {}
        }
    }
}

/// A patched Nix builds a declined build locally without first clearing
/// its output paths, so a decline while one holds a tree attach did not
/// write (and so did not remove) is a plain failure.
fn refuse_decline_over_output(expected: &[String]) -> Result<()> {
    match expected.iter().find(|p| fs::symlink_metadata(p).is_ok()) {
        Some(p) => Err(err_msg(format!("hub declined after {p} was unpacked"))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod decline_tests;
#[cfg(test)]
mod limit_tests;

/// Deliberate hub rejections (no capable worker, bad request, output
/// path conflict) are final; everything else is the transport dying
/// around a hub restart and worth resubmitting.
fn retryable(status: &tonic::Status) -> bool {
    !matches!(
        status.code(),
        Code::FailedPrecondition
            | Code::InvalidArgument
            | Code::PermissionDenied
            | Code::NotFound
            | Code::AlreadyExists
            | Code::ResourceExhausted
            | Code::Unimplemented
    )
}

/// Whether `req` carries a limit that the hub answering with `response`
/// would drop: a hub that passes limits on says so (CLIENT_LIMITS), one
/// predating them ignores the request's fields, and Nix has left them to us.
fn limits_dropped(req: &BuildRequest, response: &MetadataMap) -> bool {
    (req.timeout_secs > 0 || req.max_silent_secs > 0) && !response.contains_key(CLIENT_LIMITS)
}

/// Print Nix's \x02 ready marker exactly once, however many
/// reconnect attempts the build takes. The word after it tells a Nix
/// with nix/patches/external-builders-timeouts.patch to leave the build's
/// timeouts to us; any other Nix reads the marker alone.
fn ready_marker() -> Result<()> {
    static ONCE: Once = Once::new();
    let mut res = Ok(());
    ONCE.call_once(|| {
        res = io::stderr()
            .write_all(b"\x02timeouts\n")
            .map_err(Into::into);
    });
    res
}

/// (chunk sender, unpack task) for one in-flight output transfer.
type Unpacker = (mpsc::Sender<Vec<u8>>, tokio::task::JoinHandle<Result<()>>);

fn remove_tree(path: &Path) {
    let _ = fs::remove_dir_all(path);
    let _ = fs::remove_file(path);
}

/// Unpack directly into the output path. Nix holds the path lock and
/// deletes invalid leftovers before the next builder run; a killed
/// attach leaves nothing behind that Nix does not already clean up.
async fn handle_output_chunk(
    unpackers: &mut HashMap<String, Unpacker>,
    expected: &[String],
    out: OutputNar,
) -> Result<()> {
    if !expected.contains(&out.store_path) {
        return Err(err_msg(format!(
            "hub sent unexpected output {}",
            out.store_path
        )));
    }
    let (tx, _) = unpackers.entry(out.store_path.clone()).or_insert_with(|| {
        let (tx, rx) = mpsc::channel::<Vec<u8>>(8);
        let dest = PathBuf::from(&out.store_path);
        // An earlier attempt in this process may have left a partial
        // tree here; the re-delivered NAR replaces it.
        remove_tree(&dest);
        let task =
            tokio::spawn(
                async move { nar::unpack_zstd_chunks(rx, &dest).await.map_err(Into::into) },
            );
        (tx, task)
    });
    if !out.zstd_nar_chunk.is_empty() && tx.send(out.zstd_nar_chunk).await.is_err() {
        // The unpacker only stops early on error; report that error.
        let (_, task) = unpackers.remove(&out.store_path).unwrap();
        let err = task
            .await?
            .err()
            .unwrap_or_else(|| err_msg("unpacker exited before eof"));
        return Err(err_ctx(format!("unpacking output {}", out.store_path))(err));
    }
    if out.eof {
        let (tx, task) = unpackers.remove(&out.store_path).unwrap();
        drop(tx);
        task.await??;
        tracing::debug!(path = out.store_path, "output unpacked");
    }
    Ok(())
}

/// Sidecar the patched external-derivation-builder reads to extend
/// addedPaths before the output reference scan.
fn write_result_json(top_tmp_dir: &Path, added: &BTreeSet<String>) -> Result<()> {
    let path = top_tmp_dir.join("result.json");
    let body = serde_json::json!({ "addedPaths": added });
    fs::write(&path, serde_json::to_vec(&body)?)
        .map_err(err_ctx(format!("writing {}", path.display())))
}

/// Stop in-flight unpackers; partial trees stay at the output paths
/// and are removed before the next unpack of the same path, or by a
/// decline.
async fn cleanup_unpackers(unpackers: &mut HashMap<String, Unpacker>) {
    for (_, (tx, task)) in unpackers.drain() {
        drop(tx);
        let _ = task.await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::vec::IntoIter;

    use tokio_stream::wrappers::UnixListenerStream;
    use tonic::transport::Server;
    use tonic::{Request, Response, Status, Streaming};

    use super::*;
    use crate::proto::AttachEvent;
    use crate::proto::attach_hub_server::{AttachHub, AttachHubServer};

    /// zstd-compressed NAR of a single regular file, as the hub streams it.
    fn zstd_nar_of_file(dir: &Path, body: &[u8]) -> Vec<u8> {
        let src = dir.join("src");
        fs::write(&src, body).unwrap();
        let nar = nar::pack::to_vec(&src).unwrap();
        zstd::encode_all(&nar[..], 3).unwrap()
    }

    async fn deliver(
        unpackers: &mut HashMap<String, Unpacker>,
        out: &str,
        chunk: Vec<u8>,
    ) -> Result<()> {
        let expected = vec![out.to_owned()];
        handle_output_chunk(
            unpackers,
            &expected,
            OutputNar {
                store_path: out.to_owned(),
                zstd_nar_chunk: chunk,
                eof: false,
            },
        )
        .await?;
        handle_output_chunk(
            unpackers,
            &expected,
            OutputNar {
                store_path: out.to_owned(),
                zstd_nar_chunk: Vec::new(),
                eof: true,
            },
        )
        .await
    }

    /// Regression: a leftover tree at the output path (earlier attempt in
    /// this process) must be replaced, not fail with EEXIST.
    #[tokio::test]
    async fn replaces_existing_output_path() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let out_str = out.to_string_lossy().into_owned();
        fs::create_dir(&out).unwrap();
        fs::write(out.join("stale"), b"junk").unwrap();

        let chunk = zstd_nar_of_file(dir.path(), b"fresh");
        let mut unpackers = HashMap::default();
        deliver(&mut unpackers, &out_str, chunk).await.unwrap();

        assert!(unpackers.is_empty());
        assert_eq!(fs::read(&out).unwrap(), b"fresh");
    }

    /// A hub answering each build with the next of its scripts of events,
    /// and all after the last with the last.
    struct Scripted(Mutex<Vec<Vec<attach_event::Event>>>);

    #[tonic::async_trait]
    impl AttachHub for Scripted {
        type BuildStream = tokio_stream::Iter<IntoIter<Result<AttachEvent, Status>>>;

        async fn build(
            &self,
            request: Request<Streaming<BuildMessage>>,
        ) -> Result<Response<Self::BuildStream>, Status> {
            let mut submission = request.into_inner();
            while let Ok(Some(_)) = submission.message().await {}
            let event = |e| Ok(AttachEvent { event: Some(e) });
            let mut scripts = self.0.lock().unwrap();
            let script = if scripts.len() > 1 {
                scripts.remove(0)
            } else {
                scripts[0].clone()
            };
            let events: Vec<_> = script.into_iter().map(event).collect();
            Ok(Response::new(tokio_stream::iter(events)))
        }
    }

    /// The socket of a hub in `dir` answering its builds with `scripts`.
    fn hub(dir: &Path, scripts: Vec<Vec<attach_event::Event>>) -> PathBuf {
        let socket = dir.join("hub.sock");
        let incoming = UnixListenerStream::new(tokio::net::UnixListener::bind(&socket).unwrap());
        let scripted = Scripted(Mutex::new(scripts));
        tokio::spawn(
            Server::builder()
                .add_service(AttachHubServer::new(scripted))
                .serve_with_incoming(incoming),
        );
        socket
    }

    /// A build declined after one output was delivered and another in
    /// part (OutputRestart for both, then exit 222) leaves neither tree,
    /// nor one written in part to a hub gone before: Nix builds it next,
    /// in place on Darwin or without a sandbox. The hub goes away once,
    /// and run_async connects again.
    #[tokio::test]
    async fn a_decline_leaves_no_output_tree_attach_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let outs = ["earlier", "whole", "part"].map(|o| dir.path().join(o));
        let [earlier, whole, part] = outs.map(|o| o.to_string_lossy().into_owned());
        let chunk = zstd_nar_of_file(dir.path(), b"output");
        let output = |path: &str, chunk: &[u8], eof| {
            attach_event::Event::Output(OutputNar {
                store_path: path.to_owned(),
                zstd_nar_chunk: chunk.to_vec(),
                eof,
            })
        };
        let gone = vec![output(&earlier, &chunk, false)];
        let declining = vec![
            output(&whole, &chunk, false),
            output(&whole, &[], true),
            output(&part, &chunk, false),
            attach_event::Event::OutputRestart(whole.clone()),
            attach_event::Event::OutputRestart(part.clone()),
            attach_event::Event::ExitCode(DECLINE_EXIT_CODE),
        ];
        let socket = hub(dir.path(), vec![gone, declining]);
        let top = dir.path().join("top");
        fs::create_dir_all(top.join("build")).unwrap();
        let build = serde_json::json!({
            "version": 1, "builder": "", "args": [], "env": {}, "inputPaths": [],
            "topTmpDir": top, "tmpDirInSandbox": "/build", "storeDir": "/nix/store",
            "system": "x86_64-linux",
            "outputs": {"earlier": earlier, "whole": whole, "part": part},
        });
        let build = serde_json::from_value(build).unwrap();
        let code = run_async(build, socket, top.join("build.json"))
            .await
            .unwrap();
        assert_eq!(code, DECLINE_EXIT_CODE);
        let left = [earlier, whole, part].map(|p| fs::symlink_metadata(&p).map(|_| p).ok());
        assert_eq!(left, [None, None, None], "trees left");
    }
}
