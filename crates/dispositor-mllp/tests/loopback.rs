use dispositor::{
    IntegrationPlan, NativeEcho, Options, Sdk,
    contracts::{DeliveryOutcome, ResolvedTransform},
};
use dispositor_mllp::{OutboundLimits, Receiver, ReceiverLimits, send_once};
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(2);
const YAML: &str = include_str!("../../../examples/transports/mllp/native-webhook.yaml");
const HL7: &str = include_str!("../../../examples/transports/mllp/synthetic.hl7.txt");
const LOOPBACK: &str = "127.0.0.1:0";
const ID: &str = "fixture-001";

fn body(id: &str) -> String {
    HL7.replace('\n', "\r").replace(ID, id)
}

// Independent fixture encoding and frame reader: no adapter codec is reused.
fn framed(body: &str) -> Vec<u8> {
    [&[0x0b][..], body.as_bytes(), &[0x1c, 0x0d]].concat()
}

async fn read_frame(socket: &mut TcpStream) -> Vec<u8> {
    timeout(WAIT, async {
        assert_eq!(socket.read_u8().await.unwrap(), 0x0b);
        let mut payload = Vec::new();
        loop {
            let byte = socket.read_u8().await.unwrap();
            if byte == 0x1c {
                assert_eq!(socket.read_u8().await.unwrap(), 0x0d);
                return payload;
            }
            assert!(payload.len() < 4096);
            payload.push(byte);
        }
    })
    .await
    .expect("fixture read deadline")
}

async fn expect_ack(socket: &mut TcpStream, code: &str, id: &str) {
    let payload = read_frame(socket).await;
    assert!(payload.len() <= 512);
    let hl7 = String::from_utf8(payload).unwrap();
    let mut segments = hl7.strip_suffix('\r').unwrap().split('\r');
    let msh = segments.next().unwrap().split('|').collect::<Vec<_>>();
    assert_eq!(&msh[..3], ["MSH", "^~\\&", "DISPOSITOR"]);
    assert_eq!(msh[6].len(), 14); // timestamp
    assert_eq!(msh[8], "ACK");
    assert!(msh[9].starts_with("ack-"));
    assert_eq!(segments.next().unwrap(), format!("MSA|{code}|{id}"));
    assert!(segments.next().is_none());
}

async fn expect_closed(socket: &mut TcpStream) {
    match timeout(WAIT, socket.read_u8()).await.unwrap() {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
            ) => {}
        other => panic!("expected close without another response, got {other:?}"),
    }
}

struct Ledger {
    _dir: tempfile::TempDir,
    path: String,
    options: Options,
    sdk: Sdk,
}

impl Ledger {
    fn new(options: Options) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir
            .path()
            .join("mllp.sqlite")
            .into_os_string()
            .into_string()
            .unwrap();
        let sdk = Sdk::open(&path, options.clone()).unwrap();
        for digest in ["synthetic-echo-v1", "synthetic-echo-v2"] {
            sdk.register_transform(
                ResolvedTransform {
                    entrypoint: "echo".into(),
                    artifact_digest: digest.into(),
                },
                Arc::new(NativeEcho),
            )
            .unwrap();
        }
        Self {
            _dir: dir,
            path,
            options,
            sdk,
        }
    }

    async fn plan(&self) -> IntegrationPlan {
        self.sdk.activate_yaml(YAML).await.unwrap()
    }

    async fn persisted(&self) -> Vec<dispositor::JobInspection> {
        dispositor::ops::InspectionLedger::open(&self.path)
            .unwrap()
            .inspect()
            .await
            .unwrap()
            .jobs
    }
}

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl Server {
    async fn start(receiver: Receiver) -> Self {
        let listener = TcpListener::bind(LOOPBACK).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            receiver
                .serve(listener, async {
                    let _ = rx.await;
                })
                .await
        });
        Self { addr, stop, task }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
    }

    async fn connect(&self) -> TcpStream {
        TcpStream::connect(self.addr).await.unwrap()
    }
}

fn receiver(
    ledger: &Ledger,
    plan: IntegrationPlan,
    peer: &str,
    limits: ReceiverLimits,
) -> Receiver {
    Receiver::new(
        ledger.sdk.clone(),
        plan,
        "127.0.0.1".parse().unwrap(),
        peer,
        limits,
    )
    .unwrap()
}

#[tokio::test]
async fn split_coalesced_replay_and_peer_scope_are_durable_before_ack() {
    let ledger = Ledger::new(Options::default());
    let plan = ledger.plan().await;
    let server = Server::start(receiver(
        &ledger,
        plan.clone(),
        "trusted-a",
        ReceiverLimits::default(),
    ))
    .await;
    let mut stream = server.connect().await;
    let first = framed(&body(ID));
    let (prefix, last_cr) = first.split_at(first.len() - 1);
    stream.write_all(prefix).await.unwrap();
    assert!(
        timeout(Duration::from_millis(30), stream.read_u8())
            .await
            .is_err(),
        "no ACK before the final framing byte"
    );
    assert!(ledger.persisted().await.is_empty());
    stream
        .write_all(&[last_cr, &first, &framed(&body("fixture-002"))].concat())
        .await
        .unwrap();
    expect_ack(&mut stream, "AA", ID).await;
    let committed = ledger.persisted().await;
    assert!(
        !committed.is_empty(),
        "ACK implies committed job visible to a new SDK"
    );
    expect_ack(&mut stream, "AA", ID).await;
    expect_ack(&mut stream, "AA", "fixture-002").await;
    let jobs = ledger.persisted().await;
    assert_eq!(jobs.len(), 2);
    assert!(
        jobs.iter()
            .all(|job| job.revision.as_deref() == Some(&plan.revision().0)
                && job.completed_attempts == 0)
    );
    // The untrusted MSH sender is unchanged; only the host peer binding changes.
    let second = Server::start(receiver(
        &ledger,
        plan,
        "trusted-b",
        ReceiverLimits::default(),
    ))
    .await;
    assert_eq!(
        send_once(second.addr, ID, &body(ID), OutboundLimits::default()).await,
        DeliveryOutcome::Confirmed
    );
    assert_eq!(ledger.persisted().await.len(), 3);
    drop(stream);
    server.stop().await;
    second.stop().await;
}

#[tokio::test]
async fn failed_admission_and_stale_revision_never_ack_accept() {
    let ledger = Ledger::new(Options {
        max_pending: 1,
        max_body_bytes: 256,
        ..Options::default()
    });
    let plan = ledger.plan().await;
    let server = Server::start(receiver(
        &ledger,
        plan.clone(),
        "trusted",
        ReceiverLimits::default(),
    ))
    .await;
    let mut client = server.connect().await;
    let oversized_json = body("oversize") + "NTE|" + &"x".repeat(256) + "\r";
    client.write_all(&framed(&oversized_json)).await.unwrap();
    expect_ack(&mut client, "AR", "oversize").await;
    assert!(ledger.persisted().await.is_empty());
    client.write_all(&framed(&body(ID))).await.unwrap();
    expect_ack(&mut client, "AA", ID).await;
    let original = ledger.persisted().await.pop().unwrap().id;
    client.write_all(&framed(&body("capacity"))).await.unwrap();
    expect_ack(&mut client, "AE", "capacity").await;
    client.write_all(&framed(&body(ID))).await.unwrap();
    expect_ack(&mut client, "AA", ID).await; // replay checks identity before capacity
    let active = ledger
        .sdk
        .activate_yaml(&YAML.replace("synthetic-echo-v1", "synthetic-echo-v2"))
        .await
        .unwrap();
    assert_ne!(plan.revision(), active.revision());
    client
        .write_all(&[framed(&body(ID)), framed(&body("stale-fresh"))].concat())
        .await
        .unwrap();
    expect_ack(&mut client, "AE", ID).await; // fence even for replay
    expect_ack(&mut client, "AE", "stale-fresh").await;
    let jobs = ledger.persisted().await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, original);
    assert_eq!(
        jobs[0].revision.as_deref(),
        Some(plan.revision().0.as_str())
    );
    drop(client);
    server.stop().await;
    let new = Server::start(receiver(
        &ledger,
        active,
        "trusted",
        ReceiverLimits::default(),
    ))
    .await;
    assert_eq!(
        send_once(new.addr, ID, &body(ID), OutboundLimits::default()).await,
        DeliveryOutcome::Confirmed
    );
    assert_eq!(ledger.persisted().await[0].id, original);
    new.stop().await;
}

#[tokio::test]
async fn lost_ack_after_commit_replays_same_job_on_restart() {
    let ledger = Ledger::new(Options::default());
    let plan = ledger.plan().await;
    let server = Server::start(receiver(
        &ledger,
        plan.clone(),
        "trusted",
        ReceiverLimits::default(),
    ))
    .await;
    let proxy = TcpListener::bind(LOOPBACK).await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let upstream = server.addr;
    let relay = tokio::spawn(async move {
        let (mut client, _) = timeout(WAIT, proxy.accept()).await.unwrap().unwrap();
        let request = read_frame(&mut client).await;
        let mut receiver = TcpStream::connect(upstream).await.unwrap();
        receiver
            .write_all(&framed(std::str::from_utf8(&request).unwrap()))
            .await
            .unwrap();
        expect_ack(&mut receiver, "AA", ID).await;
        // Do not forward the positive ACK to the sender.
    });
    assert_eq!(
        send_once(proxy_addr, ID, &body(ID), OutboundLimits::default()).await,
        DeliveryOutcome::Unknown
    );
    relay.await.unwrap();
    server.stop().await;
    let jobs = ledger.persisted().await;
    assert_eq!(jobs.len(), 1);
    let job = &jobs[0].id;
    let Ledger {
        _dir,
        path,
        options,
        sdk,
    } = ledger;
    drop(sdk);
    let sdk = Sdk::open(&path, options.clone()).unwrap();
    let ledger = Ledger {
        _dir,
        path,
        options,
        sdk,
    };
    let restarted = Server::start(receiver(
        &ledger,
        plan,
        "trusted",
        ReceiverLimits::default(),
    ))
    .await;
    assert_eq!(
        send_once(restarted.addr, ID, &body(ID), OutboundLimits::default()).await,
        DeliveryOutcome::Confirmed
    );
    let after = ledger.persisted().await;
    assert_eq!(after.len(), 1);
    assert_eq!(&after[0].id, job);
    assert_eq!(after[0].completed_attempts, 0);
    restarted.stop().await;
}

#[tokio::test]
async fn sqlite_write_failure_closes_without_an_ack() {
    let ledger = Ledger::new(Options::default());
    let plan = ledger.plan().await;
    let db = rusqlite::Connection::open(&ledger.path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER synthetic_insert_failure BEFORE INSERT ON runtime_job
                      BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END;",
    )
    .unwrap();
    let server = Server::start(receiver(
        &ledger,
        plan,
        "trusted",
        ReceiverLimits::default(),
    ))
    .await;
    let mut client = server.connect().await;
    client.write_all(&framed(&body(ID))).await.unwrap();
    expect_closed(&mut client).await;
    assert!(ledger.persisted().await.is_empty());
    db.execute_batch("DROP TRIGGER synthetic_insert_failure;")
        .unwrap();
    assert_eq!(
        send_once(server.addr, ID, &body(ID), OutboundLimits::default()).await,
        DeliveryOutcome::Confirmed
    );
    assert_eq!(ledger.persisted().await.len(), 1);
    server.stop().await;
}

#[tokio::test]
async fn malformed_oversized_partial_and_untrusted_input_are_not_admitted() {
    let ledger = Ledger::new(Options::default());
    let plan = ledger.plan().await;
    let limits = ReceiverLimits {
        max_frame_bytes: body(ID).len(),
        ..ReceiverLimits::default()
    };
    let server = Server::start(receiver(&ledger, plan.clone(), "trusted", limits)).await;
    let cases = [
        b"noise".to_vec(),
        b"\x0b\x0b".to_vec(),
        b"\x0bMSH\x1c!".to_vec(),
        b"\x0b\xff\x1c\r".to_vec(),
        framed(&body("bad:id")),
        framed(&(body(ID) + "\r")), // one byte larger than the limit
        framed(&body(ID).replace('\r', "\n")),
    ];
    for bytes in cases {
        let mut client = server.connect().await;
        client.write_all(&bytes).await.unwrap();
        expect_closed(&mut client).await;
    }
    let mut partial = server.connect().await;
    partial.write_all(b"\x0bMSH").await.unwrap();
    partial.shutdown().await.unwrap();
    expect_closed(&mut partial).await;
    let untrusted = Server::start(
        Receiver::new(
            ledger.sdk.clone(),
            plan,
            "192.0.2.1".parse().unwrap(),
            "other",
            limits,
        )
        .unwrap(),
    )
    .await;
    expect_closed(&mut untrusted.connect().await).await;
    assert!(ledger.persisted().await.is_empty());
    assert_eq!(
        send_once(server.addr, ID, &body(ID), OutboundLimits::default()).await,
        DeliveryOutcome::Confirmed
    );
    assert_eq!(ledger.persisted().await.len(), 1); // exact frame limit is accepted
    server.stop().await;
    untrusted.stop().await;
}

#[tokio::test]
async fn connection_and_response_counts_are_bounded() {
    let ledger = Ledger::new(Options::default());
    let limits = ReceiverLimits {
        max_connections: 1,
        max_frames_per_connection: 2,
        ..ReceiverLimits::default()
    };
    let server = Server::start(receiver(&ledger, ledger.plan().await, "trusted", limits)).await;
    let mut first = server.connect().await;
    first.write_all(&framed(&body(ID))).await.unwrap();
    expect_ack(&mut first, "AA", ID).await;
    let mut queued = server.connect().await;
    queued.write_all(&framed(&body("queued"))).await.unwrap();
    assert!(
        timeout(Duration::from_millis(30), queued.read_u8())
            .await
            .is_err()
    );
    assert_eq!(ledger.persisted().await.len(), 1);
    first
        .write_all(&[framed(&body("second")), framed(&body("beyond-cap"))].concat())
        .await
        .unwrap();
    expect_ack(&mut first, "AA", "second").await;
    expect_closed(&mut first).await;
    expect_ack(&mut queued, "AA", "queued").await;
    assert_eq!(ledger.persisted().await.len(), 3);
    drop(queued);
    server.stop().await;
}

#[tokio::test]
async fn idle_and_incomplete_frame_work_deadlines_close_without_admission() {
    let ledger = Ledger::new(Options::default());
    let plan = ledger.plan().await;
    let idle_limits = ReceiverLimits {
        idle_timeout: Duration::from_millis(50),
        ..ReceiverLimits::default()
    };
    let idle = Server::start(receiver(&ledger, plan.clone(), "trusted", idle_limits)).await;
    expect_closed(&mut idle.connect().await).await;
    idle.stop().await;
    let frame_limits = ReceiverLimits {
        work_timeout: Duration::from_millis(60),
        idle_timeout: WAIT * 2,
        ..ReceiverLimits::default()
    };
    let frame = Server::start(receiver(&ledger, plan, "trusted", frame_limits)).await;
    let mut stream = frame.connect().await;
    stream.write_all(b"\x0bMSH").await.unwrap();
    // Client wait is shorter than the listener's idle limit: only work expiry
    // can close this partial frame in time.
    expect_closed(&mut stream).await;
    assert!(ledger.persisted().await.is_empty());
    frame.stop().await;
}

#[tokio::test]
async fn outbound_one_attempt_correlates_replies_and_preserves_uncertainty() {
    use DeliveryOutcome::*;
    let valid_ack = |code: &str, id: &str| {
        framed(&format!(
            "MSH|^~\\&|FIXTURE||||20260101000000||ACK|ack-fixture|P|2.5.1\rMSA|{code}|{id}\r"
        ))
    };
    let cases = [
        (Some(valid_ack("AA", ID)), Confirmed),
        (Some(valid_ack("AE", ID)), RetryableRejection),
        (Some(valid_ack("AR", ID)), PermanentRejection),
        (Some(valid_ack("AA", "different-id")), Unknown),
        (Some(valid_ack("CA", ID)), Unknown),
        (Some(framed(&"x".repeat(513))), Unknown),
        (Some(b"\x0bMSH\x1c!".to_vec()), Unknown),
        (Some(Vec::new()), Unknown), // disconnect after receiving full frame
        (None, Unknown),             // peer reads full frame and leaves ACK pending
    ];
    for (reply, expected) in cases {
        let listener = TcpListener::bind(LOOPBACK).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let fixture = tokio::spawn(async move {
            let (mut socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
            assert_eq!(read_frame(&mut socket).await, body(ID).as_bytes());
            match reply {
                Some(bytes) if !bytes.is_empty() => {
                    let (head, tail) = bytes.split_at(bytes.len() - 1);
                    socket.write_all(head).await.unwrap();
                    tokio::task::yield_now().await;
                    // Oversized ACK may already have been rejected.
                    let _ = socket.write_all(tail).await;
                }
                Some(_) => {}
                None => expect_closed(&mut socket).await,
            }
            drop(socket);
            assert!(
                timeout(Duration::from_millis(25), listener.accept())
                    .await
                    .is_err(),
                "unexpected hidden retry"
            );
        });
        let budget = OutboundLimits {
            timeout: Duration::from_millis(250),
            ..OutboundLimits::default()
        };
        assert_eq!(send_once(addr, ID, &body(ID), budget).await, expected);
        fixture.await.unwrap();
    }
    let unused = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = unused.local_addr().unwrap();
    assert_eq!(
        send_once(addr, "not-ms h10", &body(ID), OutboundLimits::default()).await,
        PermanentRejection
    );
    assert!(
        timeout(Duration::from_millis(25), unused.accept())
            .await
            .is_err(),
        "local validation must not connect"
    );
    drop(unused);
    assert_eq!(
        send_once(addr, ID, &body(ID), OutboundLimits::default()).await,
        RetryableRejection
    );
}

#[tokio::test]
async fn graceful_shutdown_closes_idle_clients_without_waiting_for_idle_timeout() {
    let ledger = Ledger::new(Options::default());
    let server = Server::start(receiver(
        &ledger,
        ledger.plan().await,
        "trusted",
        ReceiverLimits::default(),
    ))
    .await;
    let mut stream = server.connect().await;
    stream.write_all(&framed(&body(ID))).await.unwrap();
    expect_ack(&mut stream, "AA", ID).await;
    server.stop().await; // fixture join budget is shorter than idle timeout
    expect_closed(&mut stream).await;
    assert_eq!(ledger.persisted().await.len(), 1);
}
