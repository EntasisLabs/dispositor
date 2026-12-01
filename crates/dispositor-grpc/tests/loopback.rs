use dispositor::{IntegrationPlan, NativeEcho, Options, Sdk, contracts::ResolvedTransform};
use dispositor_grpc::{
    AttemptClient,
    DeliveryOutcome::*,
    MAX_MESSAGE_BYTES, MAX_PAYLOAD_BYTES, Receiver,
    v1::{SubmitRequest, SubmitResponse, receiver_client::ReceiverClient, receiver_server},
};
use http_body_util::{BodyExt, Full};
use prost::Message;
use rusqlite::Connection;
use serde_json::json;
use std::{
    future,
    net::SocketAddr,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::Instant,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    transport::{Channel, Endpoint, Server},
};
use tower::ServiceExt;

const PATH: &str = "/dispositor.admission.v1.Receiver/Submit";
const DOCKET: &str = include_str!("../../../examples/transports/grpc/receiver.yaml");

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(3)
}

fn open(path: &Path, options: Options) -> Sdk {
    let sdk = Sdk::open(path.to_str().unwrap(), options).unwrap();
    for digest in ["fixture-a", "fixture-b"] {
        sdk.register_transform(
            ResolvedTransform {
                entrypoint: "echo".into(),
                artifact_digest: digest.into(),
            },
            Arc::new(NativeEcho),
        )
        .unwrap();
    }
    sdk
}

struct Host {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}
impl Host {
    async fn native(sdk: Sdk, plan: IntegrationPlan) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, wait) = oneshot::channel();
        let task = tokio::spawn(async move {
            Receiver::new(sdk, plan)
                .unwrap()
                .serve(listener, async {
                    let _ = wait.await;
                })
                .await
                .unwrap();
        });
        Self { addr, stop, task }
    }
    async fn stop(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), self.task)
            .await
            .unwrap()
            .unwrap();
    }
    async fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .connect()
            .await
            .unwrap()
    }
}

fn request(key: &str, payload: Vec<u8>) -> SubmitRequest {
    SubmitRequest {
        event_key: key.into(),
        record_id: "synthetic-record".into(),
        json_payload: payload,
    }
}

// Raw HTTP/2 lets tests control when they observe the gRPC body and trailers;
// tonic's Channel would also enforce grpc-timeout on the client side.
async fn raw_channel(
    addr: SocketAddr,
) -> hyper::client::conn::http2::SendRequest<tonic::body::BoxBody> {
    let io = hyper_util::rt::TokioIo::new(tokio::net::TcpStream::connect(addr).await.unwrap());
    let (sender, connection) =
        hyper::client::conn::http2::handshake(hyper_util::rt::TokioExecutor::new(), io)
            .await
            .unwrap();
    tokio::spawn(connection);
    sender
}

fn raw_request(bytes: Vec<u8>) -> http::Request<tonic::body::BoxBody> {
    http::Request::post(PATH)
        .header("content-type", "application/grpc")
        .body(tonic::body::boxed(Full::new(tonic::codegen::Bytes::from(
            bytes,
        ))))
        .unwrap()
}

fn frame(bytes: Vec<u8>) -> Vec<u8> {
    let mut framed = vec![0];
    framed.extend(u32::try_from(bytes.len()).unwrap().to_be_bytes());
    framed.extend(bytes);
    framed
}

#[tokio::test]
async fn oversize_invalid_and_non_unary_requests_do_not_write_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("ledger.db");
    let sdk = open(&db, Options::default());
    let plan = sdk.activate_yaml(DOCKET).await.unwrap();
    let host = Host::native(sdk.clone(), plan).await;
    let channel = host.channel().await;
    let mut client = ReceiverClient::new(channel.clone());
    for len in [MAX_PAYLOAD_BYTES + 1, MAX_MESSAGE_BYTES + 1] {
        let status = client
            .submit(request("oversize", vec![b' '; len]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "admission message too large");
    }
    let status = client
        .submit(request("bad-json", b"synthetic-secret-not-json".to_vec()))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "invalid admission request");
    let valid = frame(request("extra-frame", b"{}".to_vec()).encode_to_vec());
    let mut extra = valid.clone();
    extra.extend(valid);
    let response = channel.clone().oneshot(raw_request(extra)).await.unwrap();
    assert_eq!(
        Status::from_header_map(response.headers()).unwrap().code(),
        Code::InvalidArgument
    );
    let response = channel
        .oneshot(raw_request(frame(vec![0xff])))
        .await
        .unwrap();
    assert_eq!(
        Status::from_header_map(response.headers())
            .unwrap()
            .message(),
        "admission unavailable"
    );
    assert!(sdk.inspect().await.unwrap().jobs.is_empty());
    assert_eq!(
        Connection::open(db)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM runtime_job", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(client);
    host.stop().await;
}

#[tokio::test]
async fn uncertain_write_then_same_key_replay_is_stable_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("ledger.db");
    let sdk = open(&db, Options::default());
    let plan = sdk.activate_yaml(DOCKET).await.unwrap();
    let fault = Connection::open(&db).unwrap();
    fault.execute_batch("CREATE TRIGGER fixture_fail BEFORE INSERT ON runtime_job BEGIN SELECT RAISE(ABORT, 'synthetic private SQLite error'); END;").unwrap();
    let host = Host::native(sdk.clone(), plan.clone()).await;
    let payload = json!({"fake": 42});
    let req = request("stable-event", serde_json::to_vec(&payload).unwrap());
    let mut client = ReceiverClient::new(host.channel().await);
    let rejected = client.submit(req.clone()).await.unwrap_err();
    assert_eq!(rejected.code(), Code::Unavailable);
    assert_eq!(
        rejected.message(),
        "admission outcome unavailable; retry with the same event key"
    );
    assert_eq!(
        AttemptClient::new(host.addr)
            .unwrap()
            .send(&req.event_key, &req.record_id, &payload, deadline())
            .await,
        Unknown
    );
    assert!(sdk.inspect().await.unwrap().jobs.is_empty());
    fault.execute_batch("DROP TRIGGER fixture_fail").unwrap();
    drop(fault);
    // Wait only for HTTP headers, then discard the stream before reading the
    // admission ID or final gRPC status. There is no application-level receipt.
    let mut wire_request = raw_request(frame(req.encode_to_vec()));
    *wire_request.uri_mut() = format!("http://{}{PATH}", host.addr).parse().unwrap();
    let response = raw_channel(host.addr)
        .await
        .send_request(wire_request)
        .await
        .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    assert!(!response.headers().contains_key("grpc-status"));
    drop(response);
    let view = sdk.inspect().await.unwrap();
    assert_eq!(view.jobs.len(), 1);
    assert_eq!(view.jobs[0].revision.as_ref(), Some(&plan.revision().0));
    let admitted_id = view.jobs[0].id.clone();
    drop(client);
    host.stop().await;
    drop(sdk);

    let reopened = open(&db, Options::default());
    let host = Host::native(reopened.clone(), plan.clone()).await;
    let mut client = ReceiverClient::new(host.channel().await);
    let reply = client.submit(req.clone()).await.unwrap().into_inner();
    assert_eq!(reply.admission_id, admitted_id);
    assert_eq!(reply.event_key, req.event_key);
    assert_eq!(
        AttemptClient::new(host.addr)
            .unwrap()
            .send(&req.event_key, &req.record_id, &payload, deadline())
            .await,
        Confirmed
    );
    assert_eq!(reopened.inspect().await.unwrap().jobs.len(), 1);
    drop(client);
    host.stop().await;
}

#[tokio::test]
async fn stale_listener_is_fenced_and_cannot_replay_or_admit() {
    let dir = tempfile::tempdir().unwrap();
    let sdk = open(&dir.path().join("ledger.db"), Options::default());
    let before = sdk.activate_yaml(DOCKET).await.unwrap();
    let host = Host::native(sdk.clone(), before.clone()).await;
    let mut client = ReceiverClient::new(host.channel().await);
    let recorded = request("recorded", b"{}".to_vec());
    let first = client.submit(recorded.clone()).await.unwrap().into_inner();
    let after = sdk
        .activate_yaml(&DOCKET.replace("fixture-a", "fixture-b"))
        .await
        .unwrap();
    assert_ne!(after.revision(), before.revision());
    for req in [recorded.clone(), request("not-recorded", b"{}".to_vec())] {
        let error = client.submit(req).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(error.message(), "receiver revision is no longer active");
    }
    assert_eq!(
        AttemptClient::new(host.addr)
            .unwrap()
            .send("not-recorded", "synthetic-record", &json!({}), deadline())
            .await,
        RetryableRejection
    );
    assert_eq!(sdk.inspect().await.unwrap().jobs.len(), 1);
    drop(client);
    host.stop().await;
    let replacement = Host::native(sdk.clone(), after).await;
    let mut client = ReceiverClient::new(replacement.channel().await);
    assert_eq!(client.submit(recorded).await.unwrap().into_inner(), first);
    assert_eq!(sdk.inspect().await.unwrap().jobs.len(), 1);
    drop(client);
    replacement.stop().await;
}

#[tokio::test]
async fn stalled_bodies_share_a_global_limit_and_expire_before_admission() {
    let dir = tempfile::tempdir().unwrap();
    let sdk = open(&dir.path().join("ledger.db"), Options::default());
    let plan = sdk.activate_yaml(DOCKET).await.unwrap();
    let host = Host::native(sdk.clone(), plan).await;
    let channels = [raw_channel(host.addr).await, raw_channel(host.addr).await];
    let data = frame(request("never-dispatched", b"{}".to_vec()).encode_to_vec());
    let mut attempts = JoinSet::new();
    for index in 0..10 {
        let mut channel = channels[index % 2].clone();
        // Send a complete message frame, but withhold the end of the HTTP/2
        // request body. The receiver cannot yet know it contains only one frame.
        let body =
            Full::new(tonic::codegen::Bytes::from(data.clone())).with_trailers(future::pending());
        let request = http::Request::post(format!("http://{}{PATH}", host.addr))
            .header("content-type", "application/grpc")
            .header("grpc-timeout", "1S")
            .body(tonic::body::boxed(body))
            .unwrap();
        attempts.spawn(async move {
            let response = channel.send_request(request).await.unwrap();
            Status::from_header_map(response.headers()).unwrap().code()
        });
    }
    let (expired, shed) = tokio::time::timeout(Duration::from_secs(3), async {
        let (mut expired, mut shed) = (0, 0);
        while let Some(result) = attempts.join_next().await {
            match result.unwrap() {
                Code::DeadlineExceeded => expired += 1,
                Code::ResourceExhausted => shed += 1,
                code => panic!("unexpected status: {code:?}"),
            }
        }
        (expired, shed)
    })
    .await
    .unwrap();
    assert_eq!((expired, shed), (8, 2));
    assert!(sdk.inspect().await.unwrap().jobs.is_empty());
    let mut client = ReceiverClient::new(host.channel().await);
    assert!(
        client
            .submit(request("after-timeout", b"{}".to_vec()))
            .await
            .is_ok()
    );
    assert_eq!(sdk.inspect().await.unwrap().jobs.len(), 1);
    drop((channels, client));
    host.stop().await;
}

#[derive(Clone, Default)]
struct RecordingPeer(Arc<Mutex<Vec<SubmitRequest>>>);

#[tonic::async_trait]
impl receiver_server::Receiver for RecordingPeer {
    async fn submit(
        &self,
        request: Request<SubmitRequest>,
    ) -> Result<Response<SubmitResponse>, Status> {
        assert!(request.metadata().contains_key("grpc-timeout"));
        let request = request.into_inner();
        let call = {
            let mut calls = self.0.lock().unwrap();
            calls.push(request.clone());
            calls.len()
        };
        match call {
            1 => {
                let mut status = Status::resource_exhausted("fixture busy");
                status
                    .metadata_mut()
                    .insert("dispositor-rejection", "retryable".parse().unwrap());
                Err(status)
            }
            2 => {
                let mut status = Status::invalid_argument("fixture rejected");
                status
                    .metadata_mut()
                    .insert("dispositor-rejection", "permanent".parse().unwrap());
                Err(status)
            }
            3 => Err(Status::unavailable("fixture receipt missing")),
            4 => Ok(Response::new(SubmitResponse {
                admission_id: format!("dsp-{}", "0".repeat(64)),
                event_key: "wrong-event".into(),
            })),
            5 => future::pending().await,
            _ => panic!("unexpected attempt"),
        }
    }
}

#[tokio::test]
async fn outbound_uses_one_rpc_per_attempt_with_stable_identity_and_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, wait) = oneshot::channel();
    let peer = RecordingPeer::default();
    let service = receiver_server::ReceiverServer::new(peer.clone());
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = wait.await;
            })
            .await
            .unwrap();
    });
    let host = Host { addr, stop, task };
    let client = AttemptClient::new(host.addr).unwrap();
    let payload = json!({"fake": "sample"});
    for (index, expected) in [
        RetryableRejection,
        PermanentRejection,
        Unknown,
        Unknown,
        Unknown,
    ]
    .into_iter()
    .enumerate()
    {
        let at = if index == 4 {
            Instant::now() + Duration::from_millis(400)
        } else {
            deadline()
        };
        assert_eq!(
            client
                .send("stable-outbound", "synthetic-record", &payload, at)
                .await,
            expected
        );
        assert_eq!(peer.0.lock().unwrap().len(), index + 1);
    }
    assert_eq!(
        client
            .send(
                "stable-outbound",
                "synthetic-record",
                &payload,
                Instant::now()
            )
            .await,
        RetryableRejection
    );
    assert_eq!(
        client
            .send(
                "stable-outbound",
                "synthetic-record",
                &json!("x".repeat(MAX_PAYLOAD_BYTES)),
                deadline()
            )
            .await,
        PermanentRejection
    );
    assert_eq!(
        *peer.0.lock().unwrap(),
        vec![request("stable-outbound", serde_json::to_vec(&payload).unwrap()); 5]
    );
    host.stop().await;
    assert_eq!(
        client
            .send("stable-outbound", "synthetic-record", &payload, deadline())
            .await,
        RetryableRejection
    );
}
