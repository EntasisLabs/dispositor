//! Real child daemons, compiled packages, WASI transforms and SQLite ledgers.
use dispositor::ops::InspectionLedger;
use dispositor_grpc::{AttemptClient, DeliveryOutcome};
use serde_json::{Value, json};
use std::{
    fs,
    net::SocketAddr,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Instant, sleep, timeout},
};

const MESSAGE: &str = "MSH|^~\\&|SEND|LAB|RECV|LAB|20260101000000||ADT^A01|original|P|2.5\rPID|1\r";
const DOCKET: &str = "name: sample\nversion: 1.0.0\ntype: receiver\nplugin_location: inert.dll\n";

struct Fixture {
    dir: tempfile::TempDir,
    binding: Value,
}
impl Fixture {
    fn new() -> Self {
        let mut f = Self {
            dir: tempfile::tempdir().unwrap(),
            binding: Value::Null,
        };
        let payload =
            json!({"data":{"hl7":MESSAGE,"synthetic":true},"meta":{},"error":null}).to_string();
        let escaped = payload
            .bytes()
            .map(|b| format!("\\{b:02x}"))
            .collect::<String>();
        let wasm = wat::parse_str(format!(r#"(module
            (import "wasi_snapshot_preview1" "fd_write" (func $write (param i32 i32 i32 i32) (result i32)))
            (memory (export "memory") 1)
            (data (i32.const 32) "{escaped}")
            (func (export "_start")
                (i32.store (i32.const 0) (i32.const 32))
                (i32.store (i32.const 4) (i32.const {}))
                (drop (call $write (i32.const 1) (i32.const 0) (i32.const 1) (i32.const 8)))))"#, payload.len())).unwrap();
        let p = f.dir.path();
        fs::write(p.join("fixture.wasm"), wasm).unwrap();
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../dispositor-grapheme/fixtures/normalize-a.gr");
        let published = f
            .cli()
            .arg("bundle-publish")
            .arg(p.join("bundles"))
            .arg(source)
            .args(["Normalize", "core", "echo"])
            .arg(p.join("fixture.wasm"))
            .output()
            .unwrap();
        assert!(
            published.status.success(),
            "{}",
            String::from_utf8_lossy(&published.stderr)
        );
        let reference: Value = serde_json::from_slice(&published.stdout).unwrap();
        fs::write(
            p.join("policy.json"),
            json!({reference["module_digest"].as_str().unwrap():["core.echo"]}).to_string(),
        )
        .unwrap();
        f.binding = json!({"version":1,"tenant":"fixture","entrypoint":"Normalize","bundle_digest":reference["artifact_digest"]});
        f
    }
    fn cli(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_dispositord"));
        cmd.env("DISPOSITOR_BUNDLE_DIR", self.dir.path().join("bundles"))
            .env(
                "DISPOSITOR_MODULE_POLICY",
                self.dir.path().join("policy.json"),
            );
        cmd
    }
    fn write(&self, ingress: &str, destinations: &str) {
        let text =
            format!("{DOCKET}receiver: {ingress}\nforwarding:\n  destinations:\n{destinations}");
        let path = self.dir.path();
        fs::write(
            path.join("next"),
            json!({"docket_yaml":text,"binding":self.binding}).to_string(),
        )
        .unwrap();
        fs::rename(path.join("next"), path.join("receiver.json")).unwrap();
    }
    fn run(&self) -> Command {
        let mut cmd = self.cli();
        cmd.arg("run-keryx")
            .arg(self.dir.path().join("receiver.json"))
            .arg(self.dir.path().join("db"))
            .args(["127.0.0.1:0", "1"]);
        cmd
    }
    async fn start(&self, mut cmd: Command) -> (Host, String) {
        let log = self.dir.path().join("host.log");
        let mut host = Host(
            cmd.stdout(Stdio::null())
                .stderr(fs::File::create(&log).unwrap())
                .spawn()
                .unwrap(),
        );
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let text = fs::read_to_string(&log).unwrap();
            if let Some(addr) = text
                .lines()
                .find_map(|s| s.strip_prefix("dispositord fixture listening on "))
            {
                return (host, format!("http://{addr}"));
            }
            assert!(
                host.0.try_wait().unwrap().is_none() && Instant::now() < until,
                "{text}"
            );
            sleep(Duration::from_millis(20)).await;
        }
    }
    fn ledger(&self) -> InspectionLedger {
        InspectionLedger::open(self.dir.path().join("db").to_str().unwrap()).unwrap()
    }
}
struct Host(Child);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Host {
    async fn graceful(&mut self) {
        assert!(
            Command::new("kill")
                .args(["-TERM", &self.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
}
fn free() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}
fn receiver(kind: &str, profile: &str, address: SocketAddr, extra: &str) -> String {
    format!("{{type: {kind}, native: {{profile: {profile}, listen: '{address}'{extra}}}}}")
}
fn target(name: &str, kind: &str, profile: &str, address: SocketAddr) -> String {
    format!(
        "    - name: {name}\n      type: {kind}\n      native: {{profile: {profile}, address: '{address}'}}\n      timeout_seconds: 1\n      retry_policy: {{max_attempts: 3, initial_delay_seconds: 2, max_delay_seconds: 2, backoff_strategy: exponential}}\n"
    )
}
async fn eventual<T>(mut get: impl AsyncFnMut() -> Option<T>) -> T {
    timeout(Duration::from_secs(12), async {
        loop {
            if let Some(result) = get().await {
                return result;
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("condition did not converge")
}
fn frame(text: &str) -> Vec<u8> {
    [b"\x0b", text.as_bytes(), b"\x1c\r"].concat()
}
async fn read_frame(stream: &mut TcpStream) -> Option<String> {
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(4), async {
        loop {
            let b = stream.read_u8().await.ok()?;
            if b == 0x1c {
                return String::from_utf8(bytes).ok();
            }
            bytes.push(b);
            assert!(bytes.len() < 65536);
        }
    })
    .await
    .unwrap_or(None)
}

#[tokio::test]
async fn loopback_native_reload_restart_and_ambiguity() {
    let fixture = Fixture::new();
    let down = Fixture::new();
    let downstream = free();
    let grpc = receiver("grpc", "grpc", downstream, "");
    down.write(
        &grpc,
        "    - {name: unserved, type: http, url: 'http://127.0.0.1:1/'}\n",
    );
    let (_down_host, _) = down.start(down.run()).await;
    let rx = free();
    let ingress = receiver(
        "tcp",
        "mllp",
        rx,
        ", peer_ip: 127.0.0.1, peer_id: fixture-peer",
    );
    let sink = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap();
    let destinations =
        target("mllp", "tcp", "mllp", sink_addr) + &target("rpc", "grpc", "grpc", downstream);
    fixture.write(&ingress, &destinations);
    let (host, http) = fixture.start(fixture.run()).await;
    let bypass = reqwest::Client::new()
        .post(format!("{http}/webhooks/fixture/sample"))
        .header("Idempotency-Key", "bypass")
        .json(&json!({"id":"bypass"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bypass.status(), 404);

    let mut socket = TcpStream::connect(rx).await.unwrap();
    socket.write_all(&frame(MESSAGE)).await.unwrap();
    assert!(
        read_frame(&mut socket)
            .await
            .unwrap()
            .contains("MSA|AA|original")
    );
    let sdk = fixture.ledger();
    let initial = sdk.inspect().await.unwrap();
    let revision = initial.active[0].2.clone();
    assert_eq!(
        initial
            .jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("record"))
            .count(),
        1
    );
    let (mut first, _) = timeout(Duration::from_secs(5), sink.accept())
        .await
        .unwrap()
        .unwrap();
    let sent = read_frame(&mut first).await.unwrap();
    let control = sent.split('|').nth(9).unwrap();
    assert_eq!(control.len(), 64);
    assert_ne!(control, "original");
    drop(first); // peer got the message, but no ACK reached the daemon
    eventual(async || {
        sdk.inspect().await.unwrap().jobs.into_iter().find(|j| {
            j.destination.as_deref() == Some("mllp")
                && j.error
                    .as_deref()
                    .is_some_and(|e| e.contains("unknown outcome"))
        })
    })
    .await;

    // New endpoint/profile must not rewrite an already queued retry.
    fixture.write(
        &receiver("grpc", "grpc", rx, ""),
        &target("mllp", "tcp", "mllp", free()),
    );
    eventual(async || (sdk.inspect().await.unwrap().active[0].2 != revision).then_some(())).await;
    // The old TCP connection can no longer produce a positive admission ACK.
    if socket
        .write_all(&frame(&MESSAGE.replace("original", "stale")))
        .await
        .is_ok()
    {
        assert!(
            !read_frame(&mut socket)
                .await
                .is_some_and(|s| s.contains("MSA|AA|"))
        );
    }
    drop(socket);
    drop(host); // hard restart, while durable retry refers to the old revision
    fixture.write(&ingress, &target("mllp", "tcp", "mllp", free()));
    let (mut restarted, _) = fixture.start(fixture.run()).await;
    let mut replay = TcpStream::connect(rx).await.unwrap();
    replay.write_all(&frame(MESSAGE)).await.unwrap();
    assert!(
        read_frame(&mut replay)
            .await
            .unwrap()
            .contains("MSA|AA|original")
    );
    assert_eq!(
        sdk.inspect()
            .await
            .unwrap()
            .jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("record"))
            .count(),
        1
    );
    let (mut second, _) = timeout(Duration::from_secs(8), sink.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read_frame(&mut second).await.as_deref(),
        Some(sent.as_str())
    );
    second
        .write_all(&frame(
            &MESSAGE
                .replace("original", "ack")
                .replace("ADT^A01", "ACK")
                .replace("PID|1", &format!("MSA|AA|{control}")),
        ))
        .await
        .unwrap();
    let delivered = eventual(async || {
        sdk.inspect()
            .await
            .unwrap()
            .jobs
            .into_iter()
            .find(|j| j.destination.as_deref() == Some("mllp") && j.state == "Succeeded")
    })
    .await;
    assert_eq!(delivered.revision.as_deref(), Some(revision.as_str()));
    assert_eq!(delivered.completed_attempts, 2);
    let rpc = eventual(async || {
        sdk.inspect()
            .await
            .unwrap()
            .jobs
            .into_iter()
            .find(|j| j.destination.as_deref() == Some("rpc") && j.state == "Succeeded")
    })
    .await;
    let peer = down.ledger();
    let admitted = peer.inspect().await.unwrap();
    assert_eq!(
        admitted
            .jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("record"))
            .count(),
        1
    );
    assert_eq!(
        AttemptClient::new(downstream)
            .unwrap()
            .send(
                &rpc.id,
                &rpc.id,
                &json!({"hl7":MESSAGE,"synthetic":true}),
                Instant::now() + Duration::from_secs(3)
            )
            .await,
        DeliveryOutcome::Confirmed
    );
    assert_eq!(
        peer.inspect()
            .await
            .unwrap()
            .jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("record"))
            .count(),
        1
    );
    restarted.graceful().await;
    assert!(TcpStream::connect(rx).await.is_err());
}

#[tokio::test]
#[ignore = "requires the disposable broker from examples/transports/rabbitmq/run.sh"]
async fn rabbitmq_daemon_grant_and_durable_replay() {
    use lapin::{Connection, ConnectionProperties, options::*, types::FieldTable};
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;
    let port = std::env::var("P10_RABBITMQ_PORT").unwrap();
    let address = format!("127.0.0.1:{port}");
    let uri = format!("amqp://p10fixture:p10synthetic@{address}/%2f");
    let conn = Connection::connect(&uri, ConnectionProperties::default())
        .await
        .unwrap();
    let ch = conn.create_channel().await.unwrap();
    for queue in ["p10.runtime.in", "p10.runtime.out"] {
        ch.queue_declare(
            queue.into(),
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await
        .unwrap();
    }
    let fixture = Fixture::new();
    let config = format!("{{address: '{address}', vhost: '/', credential_ref: fixture}} ");
    let ingress = format!(
        "{{type: rabbitmq, native: {{profile: rabbitmq, broker: {config}, queue: p10.runtime.in, namespace: test, prefetch: 1}}}}"
    );
    fixture.write(&ingress, &format!("    - name: sink\n      type: rabbitmq\n      native: {{profile: rabbitmq, broker: {config}, exchange: '', routing_key: p10.runtime.out}}\n    - name: unroutable\n      type: rabbitmq\n      native: {{profile: rabbitmq, broker: {config}, exchange: '', routing_key: p10.runtime.absent}}\n"));
    let missing = fixture.run().output().unwrap();
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("scoped credential grant"));
    assert!(!fixture.dir.path().join("db").exists());
    let file = fixture.dir.path().join("credentials");
    fs::write(
        &file,
        r#"{"username":"p10fixture","password":"p10synthetic"}"#,
    )
    .unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let command = || {
        let mut cmd = fixture.run();
        for (direction, resource) in [
            ("in", &["p10.runtime.in", "test"][..]),
            ("out", &["sink", "", "p10.runtime.out"][..]),
            ("out", &["unroutable", "", "p10.runtime.absent"][..]),
        ] {
            let digest = Sha256::digest(
                serde_json::to_vec(&(
                    direction, "fixture", "sample", resource, &address, "/", "fixture",
                ))
                .unwrap(),
            );
            cmd.env(format!("DISPOSITOR_AMQP_FILE_{digest:X}"), &file);
        }
        cmd
    };
    let (mut host, _) = fixture.start(command()).await;
    let db = rusqlite::Connection::open(fixture.dir.path().join("db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_admission BEFORE INSERT ON runtime_job BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END;").unwrap();
    let limit = Duration::from_secs(3);
    let broker = dispositor_rabbitmq::Broker::new(uri, limit, limit).unwrap();
    let publisher =
        dispositor_rabbitmq::Publisher::new(broker, "".into(), "p10.runtime.in".into()).unwrap();
    let publish = || publisher.publish("event-one", br#"{"synthetic":true}"#);
    assert_eq!(publish().await.outcome, DeliveryOutcome::Confirmed);
    // Observe the failed intake session before releasing the fault. If it ACKed
    // without a durable write, nothing would redeliver and the test would time out.
    eventual(async || {
        fs::read_to_string(fixture.dir.path().join("host.log"))
            .unwrap()
            .contains("session ended")
            .then_some(())
    })
    .await;
    assert!(fixture.ledger().inspect().await.unwrap().jobs.is_empty());
    db.execute_batch("DROP TRIGGER fail_admission").unwrap();
    let sdk = fixture.ledger();
    let delivered = eventual(async || {
        sdk.inspect()
            .await
            .unwrap()
            .jobs
            .into_iter()
            .find(|j| j.destination.as_deref() == Some("sink") && j.state == "Succeeded")
    })
    .await;
    let rejected = eventual(async || {
        sdk.inspect()
            .await
            .unwrap()
            .jobs
            .into_iter()
            .find(|j| j.destination.as_deref() == Some("unroutable") && j.state == "DeadLetter")
    })
    .await;
    assert_eq!(rejected.completed_attempts, 1);
    assert_eq!(
        rejected.error.as_deref(),
        Some("delivery permanent rejection")
    );
    let received = ch
        .basic_get("p10.runtime.out".into(), BasicGetOptions { no_ack: true })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        received
            .delivery
            .properties
            .message_id()
            .as_ref()
            .unwrap()
            .as_str(),
        delivered.id
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&received.delivery.data).unwrap(),
        json!({"hl7":MESSAGE,"synthetic":true})
    );
    host.graceful().await;
    assert!(
        ch.basic_get("p10.runtime.in".into(), BasicGetOptions::default())
            .await
            .unwrap()
            .is_none(),
        "committed intake was not ACKed"
    );
    assert_eq!(publish().await.outcome, DeliveryOutcome::Confirmed);
    let (mut host, _) = fixture.start(command()).await;
    eventual(async || {
        let status = ch
            .queue_declare(
                "p10.runtime.in".into(),
                QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .unwrap();
        (status.consumer_count() == 1 && status.message_count() == 0).then_some(())
    })
    .await;
    host.graceful().await;
    assert!(
        ch.basic_get("p10.runtime.in".into(), BasicGetOptions::default())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(sdk.inspect().await.unwrap().jobs.len(), 3);
    assert!(
        ch.basic_get("p10.runtime.out".into(), BasicGetOptions::default())
            .await
            .unwrap()
            .is_none()
    );
}

#[test]
fn unsafe_native_configuration_does_not_create_ledger() {
    let f = Fixture::new();
    let dest =
        "    - {name: sink, type: grpc, native: {profile: grpc, address: '127.0.0.1:7991'}}\n";
    for ingress in [
        "{type: grpc, native: {profile: grpc, listen: '0.0.0.0:7992'}}",
        "{type: grpc, native: {profile: grpc, listen: '127.0.0.1:7992', tls: false}}",
        "{type: http, native: {profile: grpc, listen: '127.0.0.1:7992'}}",
        "{type: grpc}",
    ] {
        f.write(ingress, dest);
        assert!(!f.run().output().unwrap().status.success(), "{ingress}");
        assert!(!f.dir.path().join("db").exists());
    }
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    f.write(
        &receiver("grpc", "grpc", held.local_addr().unwrap(), ""),
        dest,
    );
    let output = f.run().output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("receiver.native.listen: could not bind")
    );
    assert!(!f.dir.path().join("db").exists());
}

#[tokio::test]
async fn p11_desired_native_and_http_cutover_rejection_and_restart() {
    let fixture = Fixture::new();
    let held = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blocked = held.local_addr().unwrap();
    let rx = free();
    let native = |name: &str, address: SocketAddr| {
        let ingress = receiver(
            "tcp",
            "mllp",
            address,
            ", peer_ip: 127.0.0.1, peer_id: fixture-peer",
        );
        let docket = format!(
            "{}receiver: {ingress}\nforwarding:\n  destinations:\n    - {{name: sink, type: http, url: 'http://127.0.0.1:1/'}}\n",
            DOCKET.replace("name: sample", &format!("name: {name}"))
        );
        json!({"kind":"receiver","package":{"docket_yaml":docket,"binding":fixture.binding}})
    };
    let http = |name: &str, path: &str| {
        let ingress = format!("{{type: http, endpoint: '/webhooks/fixture/{name}'}}");
        let docket = format!(
            "{}receiver: {ingress}\nforwarding:\n  destinations:\n    - {{name: sink, type: http, url: 'http://127.0.0.1:1/{path}'}}\n",
            DOCKET.replace("name: sample", &format!("name: {name}"))
        );
        json!({"kind":"receiver","package":{"docket_yaml":docket,"binding":fixture.binding}})
    };
    let first = vec![
        native("sample", rx),
        http("one", "old"),
        http("two", "removed"),
    ];
    let second = vec![
        native("moved", rx),
        http("one", "new"),
        http("three", "added"),
    ];
    let manifest = fixture.dir.path().join("desired.json");
    let write = |entries: &[Value]| {
        let next = manifest.with_extension("next");
        fs::write(
            &next,
            json!({"version":1,"retirement":"drain","dockets":entries}).to_string(),
        )
        .unwrap();
        fs::rename(next, &manifest).unwrap();
    };
    let cmd = || {
        let mut c = fixture.cli();
        c.arg("run-desired")
            .arg(&manifest)
            .arg(fixture.dir.path().join("db"))
            .args(["127.0.0.1:0", "1"]);
        c
    };
    let receive_http = async |base: &str, route: &str, key: &str| {
        reqwest::Client::new()
            .post(format!("{base}/webhooks/fixture/{route}"))
            .header("Idempotency-Key", key)
            .json(&json!({"id":key,"payload":{"synthetic":true}}))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    };
    let mllp = async |control: &str| {
        let mut socket = TcpStream::connect(rx).await.ok()?;
        socket
            .write_all(&frame(&MESSAGE.replace("original", control)))
            .await
            .ok()?;
        let ack = read_frame(&mut socket).await?;
        ack.contains(&format!("MSA|AA|{control}")).then_some(())
    };
    write(&first);
    let (mut host, base) = fixture.start(cmd()).await;
    eventual(async || mllp("before").await).await;
    assert_eq!(receive_http(&base, "one", "before").await, 202);
    let sdk = fixture.ledger();
    let original = sdk.inspect().await.unwrap().active;
    let rejection = async |text: &str| {
        eventual(async || {
            fs::read_to_string(fixture.dir.path().join("host.log"))
                .ok()?
                .contains(text)
                .then_some(())
        })
        .await
    };
    for (entries, message) in [
        (
            vec![first[0].clone(), http("one", "new"), native("conflict", rx)],
            "colliding TCP listeners",
        ),
        (
            vec![
                first[0].clone(),
                http("one", "new"),
                native("conflict", blocked),
            ],
            "could not bind",
        ),
    ] {
        write(&entries);
        rejection(message).await;
        assert_eq!(sdk.inspect().await.unwrap().active, original);
        assert_eq!(
            receive_http(&base, "two", message.split(' ').next().unwrap()).await,
            202
        );
        assert_eq!(mllp(message.split(' ').next().unwrap()).await, Some(()));
    }
    write(&second);
    let revised = eventual(async || {
        let active = sdk.inspect().await.unwrap().active;
        active
            .iter()
            .any(|(_, scope, _)| scope == "three")
            .then_some(active)
    })
    .await;
    assert_eq!(
        revised
            .iter()
            .map(|(_, scope, _)| scope.as_str())
            .collect::<Vec<_>>(),
        ["moved", "one", "three"]
    );
    assert_ne!(
        original.iter().find(|t| t.1 == "one").unwrap().2,
        revised[1].2
    );
    assert_eq!(receive_http(&base, "two", "after").await, 404);
    assert_eq!(receive_http(&base, "three", "after").await, 202);
    eventual(async || mllp("after").await).await;
    // Every positive native ACK above corresponds to a retained record.
    let inspect = sdk.inspect().await.unwrap();
    for (scope, revision) in [
        (
            "sample",
            &original.iter().find(|t| t.1 == "sample").unwrap().2,
        ),
        ("moved", &revised[0].2),
    ] {
        let count = inspect
            .jobs
            .iter()
            .filter(|j| {
                j.kind.as_deref() == Some("record") && j.revision.as_ref() == Some(revision)
            })
            .count();
        assert_eq!(count, if scope == "sample" { 3 } else { 1 });
    }
    fs::remove_file(&manifest).unwrap();
    host.graceful().await;
    let (_host, restarted) = fixture.start(cmd()).await;
    assert_eq!(sdk.inspect().await.unwrap().active, revised);
    assert_eq!(receive_http(&restarted, "three", "restart").await, 202);
    eventual(async || mllp("restart").await).await;
    write(&first);
    eventual(async || (sdk.inspect().await.unwrap().active == original).then_some(())).await;
    assert_eq!(receive_http(&restarted, "two", "rollback").await, 202);
    assert_eq!(receive_http(&restarted, "three", "rollback").await, 404);
    eventual(async || mllp("rollback").await).await;
}

async fn admit_mllp(addr: SocketAddr, control: &str) -> bool {
    let Ok(mut socket) = TcpStream::connect(addr).await else {
        return false;
    };
    if socket
        .write_all(&frame(&MESSAGE.replace("original", control)))
        .await
        .is_err()
    {
        return false;
    }
    read_frame(&mut socket)
        .await
        .is_some_and(|ack| ack.contains(&format!("MSA|AA|{control}")))
}

#[tokio::test]
async fn dedicated_receiver_retries_occupied_port_after_startup_fallback() {
    let fixture = Fixture::new();
    let a = free();
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = occupied.local_addr().unwrap();
    let dest = target("sink", "tcp", "mllp", free());
    let declaration = |addr| {
        receiver(
            "tcp",
            "mllp",
            addr,
            ", peer_ip: 127.0.0.1, peer_id: fixture-peer",
        )
    };
    fixture.write(&declaration(a), &dest);
    let (host, _) = fixture.start(fixture.run()).await;
    eventual(async || admit_mllp(a, "before").await.then_some(())).await;
    let sdk = fixture.ledger();
    let old = sdk.inspect().await.unwrap().active[0].2.clone();
    drop(host);
    fixture.write(&declaration(b), &dest);
    let (_host, _) = fixture.start(fixture.run()).await;
    assert_eq!(sdk.inspect().await.unwrap().active[0].2, old);
    assert!(admit_mllp(a, "fallback").await);
    drop(occupied);
    eventual(async || admit_mllp(b, "replacement").await.then_some(())).await;
    assert_ne!(sdk.inspect().await.unwrap().active[0].2, old);
    assert!(!admit_mllp(a, "stale").await);
}

#[tokio::test]
async fn committed_receiver_accepts_during_schedule_failure_and_recovers_without_edit() {
    let fixture = Fixture::new();
    let a = free();
    let b = free();
    let dest = target("sink", "tcp", "mllp", free());
    let declaration = |addr| {
        receiver(
            "tcp",
            "mllp",
            addr,
            ", peer_ip: 127.0.0.1, peer_id: fixture-peer",
        )
    };
    fixture.write(&declaration(a), &dest);
    let (_host, _) = fixture.start(fixture.run()).await;
    assert!(admit_mllp(a, "before").await);
    let sdk = fixture.ledger();
    let old = sdk.inspect().await.unwrap().active[0].2.clone();
    let db = rusqlite::Connection::open(fixture.dir.path().join("db")).unwrap();
    db.busy_timeout(Duration::from_secs(2)).unwrap();
    // Only Stasis schedule projection reads this table; registry and durable
    // receiver admission still commit normally.
    db.execute_batch("ALTER TABLE runtime_recurring RENAME TO unavailable_recurring")
        .unwrap();
    fixture.write(&declaration(b), &dest);
    eventual(async || admit_mllp(b, "after-cutover").await.then_some(())).await;
    assert_ne!(sdk.inspect().await.unwrap().active[0].2, old);
    assert!(!admit_mllp(a, "stale").await);
    let log = fixture.dir.path().join("host.log");
    eventual(async || {
        fs::read_to_string(&log)
            .unwrap()
            .contains("schedule reconciliation failed")
            .then_some(())
    })
    .await;
    db.execute_batch("ALTER TABLE unavailable_recurring RENAME TO runtime_recurring")
        .unwrap();
    eventual(async || {
        fs::read_to_string(&log)
            .unwrap()
            .contains("schedule reconciliation recovered")
            .then_some(())
    })
    .await;
    assert!(admit_mllp(b, "after-recovery").await);
}

#[tokio::test]
async fn dedicated_poller_retries_missing_bundle_after_startup_fallback() {
    let fixture = Fixture::new();
    let p = fixture.dir.path();
    // Publish a second valid bundle with the same contract but different WASM
    // bytes, so hiding its manifest does not affect the retained declaration.
    let mut wasm = fs::read(p.join("fixture.wasm")).unwrap();
    wasm.extend_from_slice(&[0, 2, 1, b'x']); // valid custom section named "x"
    fs::write(p.join("candidate.wasm"), wasm).unwrap();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../dispositor-grapheme/fixtures/normalize-a.gr");
    let published = fixture
        .cli()
        .arg("bundle-publish")
        .arg(p.join("bundles"))
        .arg(source)
        .args(["Normalize", "core", "echo"])
        .arg(p.join("candidate.wasm"))
        .output()
        .unwrap();
    assert!(
        published.status.success(),
        "{}",
        String::from_utf8_lossy(&published.stderr)
    );
    let reference: Value = serde_json::from_slice(&published.stdout).unwrap();
    let mut grants: Value =
        serde_json::from_slice(&fs::read(p.join("policy.json")).unwrap()).unwrap();
    grants[reference["module_digest"].as_str().unwrap()] = json!(["core.echo"]);
    fs::write(p.join("policy.json"), grants.to_string()).unwrap();
    let package = p.join("poller.json");
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();
    let yaml = format!(
        "name: sample\nversion: 1.0.0\ntype: poller\nplugin_location: inert.dll\nscheduler:\n  cron_expression: '0 0 1 1 *'\n  server: {{name: fixture, address: 'http://{addr}/source'}}\nforwarding:\n  destinations:\n    - {{name: sink, type: http, url: 'http://{addr}/sink'}}\n"
    );
    let write = |binding: &Value| {
        fs::write(
            &package,
            json!({"docket_yaml":yaml,"binding":binding}).to_string(),
        )
        .unwrap()
    };
    let run = || {
        let mut cmd = fixture.cli();
        cmd.arg("run-keryx-poller")
            .arg(&package)
            .arg(p.join("db"))
            .args(["127.0.0.1:0", "1"]);
        cmd
    };
    write(&fixture.binding);
    let (host, _) = fixture.start(run()).await;
    let ledger = fixture.ledger();
    let old = ledger.inspect().await.unwrap().active[0].2.clone();
    drop(host);
    let mut binding = fixture.binding.clone();
    let digest = reference["artifact_digest"].as_str().unwrap();
    assert_ne!(binding["bundle_digest"], digest);
    binding["bundle_digest"] = json!(digest);
    let manifest = p
        .join("bundles/blobs")
        .join(digest.strip_prefix("sha256:").unwrap());
    let missing = p.join("unavailable-manifest");
    fs::rename(&manifest, &missing).unwrap();
    write(&binding);
    let (_host, _) = fixture.start(run()).await;
    assert_eq!(ledger.inspect().await.unwrap().active[0].2, old);
    let log = p.join("host.log");
    eventual(async || {
        fs::read_to_string(&log)
            .unwrap()
            .contains("poller candidate rejected:")
            .then_some(())
    })
    .await;
    fs::rename(&missing, &manifest).unwrap();
    eventual(async || (ledger.inspect().await.ok()?.active.first()?.2 != old).then_some(())).await;
}

async fn scheduled_docket_rollback(command: &str) {
    let fixture = Fixture::new();
    let p = fixture.dir.path();
    let declaration = p.join("declaration");
    let (a, b, pair_count) = match command {
        "run-keryx-poller" => {
            let yaml = include_str!("../../../examples/keryx/p05-poller.yaml");
            let package = |cron| {
                json!({"docket_yaml":yaml.replace("* * * * *", cron),"binding":fixture.binding})
                    .to_string()
            };
            (package("0 0 1 1 *"), package("0 1 1 1 *"), 1)
        }
        "run-keryx-matrix" => {
            let yaml = include_str!("../../../examples/keryx/p07-matrix.yaml")
                .lines()
                .filter(|line| !line.trim_start().starts_with("authentication:"))
                .collect::<Vec<_>>()
                .join("\n");
            let bindings: Vec<_> = [("a-b", "c"), ("a-b", "b-c"), ("a", "b-c")]
                .into_iter()
                .map(|(tenant, endpoint)| {
                    let mut binding = fixture.binding.clone();
                    binding["tenant"] = json!(tenant);
                    json!({"tenant_id":tenant,"endpoint_id":endpoint,"binding":binding})
                })
                .collect();
            let package = |date| {
                json!({"docket_yaml":yaml.replace("29 2", date),"matrix_bindings":bindings})
                    .to_string()
            };
            (package("1 1"), package("2 1"), 3)
        }
        "run-native-fixture" => {
            let yaml = include_str!("../../../examples/native-http.yaml");
            let docket = |cron| yaml.replace("0 * * * * * *", cron);
            (docket("0 0 0 1 1 * *"), docket("0 1 0 1 1 * *"), 1)
        }
        _ => unreachable!(),
    };
    let write = |text: &str| {
        fs::write(p.join("next"), text).unwrap();
        fs::rename(p.join("next"), &declaration).unwrap();
    };
    let run = || {
        let mut cmd = fixture.cli();
        cmd.arg(command)
            .arg(&declaration)
            .arg(p.join("db"))
            .args(["127.0.0.1:0", "1"]);
        cmd
    };
    write(&a);
    let (mut host, _) = fixture.start(run()).await;
    let db = rusqlite::Connection::open(p.join("db")).unwrap();
    db.busy_timeout(Duration::from_secs(2)).unwrap();
    let active = || {
        db.prepare("SELECT revision FROM dispositor_active ORDER BY revision")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let schedules = || {
        db.prepare(
            "SELECT recurring_id FROM runtime_recurring WHERE enabled=1 ORDER BY recurring_id",
        )
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    };
    let original = active();
    assert_eq!(original.len(), pair_count);
    let expected = original
        .iter()
        .map(|rev| format!("dispositor:{rev}"))
        .collect::<Vec<_>>();
    eventual(async || (schedules() == expected).then_some(())).await;

    // Remove the projected rows and prevent their recreation in one SQLite
    // transaction. The registry stays writable, and recovery is observable
    // even when the final declaration is exactly the original bytes.
    let fault_projection = || {
        db.execute_batch(
            "BEGIN IMMEDIATE;
             DELETE FROM runtime_recurring;
             CREATE TRIGGER fail_projection BEFORE INSERT ON runtime_recurring
             BEGIN SELECT RAISE(ABORT, 'synthetic projection failure'); END;
             COMMIT;",
        )
        .unwrap();
    };
    let repair_projection = || db.execute_batch("DROP TRIGGER fail_projection").unwrap();
    fault_projection();
    let log = p.join("host.log");
    let logged = |message: &str| fs::read_to_string(&log).unwrap().contains(message);
    eventual(async || logged("schedule reconciliation failed").then_some(())).await;
    write(&b);
    let replacement = eventual(async || {
        let revisions = active();
        (revisions.len() == pair_count && revisions.iter().all(|r| !original.contains(r)))
            .then_some(revisions)
    })
    .await;
    assert!(schedules().is_empty());
    write(&a);
    timeout(Duration::from_secs(4), async {
        while active() != original {
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("restored A never committed during projection failure; active: {:?}; replacement: {replacement:?}; log: {}", active(), fs::read_to_string(&log).unwrap()));
    assert!(schedules().is_empty());

    // Repair on the same daemon, without another declaration edit or restart.
    repair_projection();
    eventual(async || (schedules() == expected).then_some(())).await;
    assert_eq!(active(), original);

    // Force a real precommit write failure: replacing the active set must
    // roll back to A, and startup can still verify it while projection is down.
    host.graceful().await;
    fault_projection();
    db.execute_batch(
        "CREATE TRIGGER fail_registry BEFORE INSERT ON dispositor_active
         BEGIN SELECT RAISE(ABORT, 'synthetic registry failure'); END;",
    )
    .unwrap();
    write(&b);
    let (mut host, _) = fixture.start(run()).await;
    assert_eq!(active(), original);
    assert!(logged("resumed verified active revision"));
    eventual(async || logged("schedule reconciliation failed").then_some(())).await;
    host.graceful().await;
    db.execute_batch("DROP TRIGGER fail_registry").unwrap();

    // The same valid B now commits during startup, despite projection still failing.
    let (mut host, _) = fixture.start(run()).await;
    assert_eq!(active(), replacement);
    assert!(!logged("resumed verified active revision"));
    eventual(async || logged("schedule reconciliation failed").then_some(())).await;
    write(&a);
    eventual(async || (active() == original).then_some(())).await;
    repair_projection();
    eventual(async || (schedules() == expected).then_some(())).await;
    assert_eq!(active(), original);

    // Explicit removal still clears the registry and drains work. A fault
    // disabling old schedules does not turn removal into rejection, even
    // when starting with the file still absent. Repair needs no file edit.
    db.execute_batch(
        "CREATE TRIGGER fail_disable BEFORE UPDATE ON runtime_recurring
         WHEN NEW.enabled=0
         BEGIN SELECT RAISE(ABORT, 'synthetic disable failure'); END;",
    )
    .unwrap();
    fs::remove_file(&declaration).unwrap();
    eventual(async || logged("docket removed; existing work drains").then_some(())).await;
    assert!(active().is_empty());
    assert_eq!(schedules(), expected);
    host.graceful().await;
    let (_host, _) = fixture.start(run()).await;
    assert!(active().is_empty());
    eventual(async || logged("schedule reconciliation failed").then_some(())).await;
    db.execute_batch("DROP TRIGGER fail_disable").unwrap();
    eventual(async || schedules().is_empty().then_some(())).await;
    assert!(active().is_empty());
}

#[tokio::test]
async fn poller_watcher_rolls_back_during_schedule_projection_fault() {
    scheduled_docket_rollback("run-keryx-poller").await;
}

#[tokio::test]
async fn matrix_watcher_rolls_back_during_schedule_projection_fault() {
    scheduled_docket_rollback("run-keryx-matrix").await;
}

#[tokio::test]
async fn plain_watcher_rolls_back_during_schedule_projection_fault() {
    scheduled_docket_rollback("run-native-fixture").await;
}

#[tokio::test]
async fn live_operator_resume_keeps_other_integration_running() {
    use axum::{
        Router,
        body::Bytes,
        extract::{Path as RoutePath, State},
        http::{HeaderMap, StatusCode},
        routing::post,
    };
    use sha2::{Digest, Sha256};
    use std::sync::{Arc, Mutex};
    type Calls = Arc<Mutex<Vec<(String, String, Vec<u8>)>>>;
    async fn sink(
        State(calls): State<Calls>,
        RoutePath(route): RoutePath<String>,
        headers: HeaderMap,
        body: Bytes,
    ) -> StatusCode {
        let mut calls = calls.lock().unwrap();
        let first = !calls.iter().any(|(r, _, _)| r == &route);
        calls.push((
            route.clone(),
            headers["Idempotency-Key"].to_str().unwrap().into(),
            body.to_vec(),
        ));
        if route == "one" && first {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::NO_CONTENT
        }
    }
    let calls: Calls = Default::default();
    let receiver = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = receiver.local_addr().unwrap();
    let sink_task = tokio::spawn({
        let calls = calls.clone();
        async move {
            axum::serve(
                receiver,
                Router::new()
                    .route("/{route}", post(sink))
                    .with_state(calls),
            )
            .await
            .unwrap();
        }
    });
    let fixture = Fixture::new();
    let manifest = fixture.dir.path().join("desired.json");
    let grants = fixture.dir.path().join("operators.json");
    let token = "a".repeat(64);
    let reader = "b".repeat(64);
    let other = "c".repeat(64);
    let grant = |actor: &str, integration: &str, token: &str, resume: bool| json!({"actor":actor,"tenant":"fixture","integration":integration,"token_sha256":format!("{:x}",Sha256::digest(token.as_bytes())),"resume":resume});
    fs::write(
        &grants,
        json!([
            grant("alice", "one", &token, true),
            grant("reader", "one", &reader, false),
            grant("bob", "two", &other, true)
        ])
        .to_string(),
    )
    .unwrap();
    let entry = |name: &str| {
        let docket = format!(
            "{}receiver: {{type: http, endpoint: '/webhooks/fixture/{name}'}}\nforwarding:\n  destinations:\n    - {{name: sink, type: http, url: 'http://{address}/{name}'}}\n",
            DOCKET.replace("name: sample", &format!("name: {name}"))
        );
        json!({"kind":"receiver","package":{"docket_yaml":docket,"binding":fixture.binding}})
    };
    fs::write(
        &manifest,
        json!({"version":1,"retirement":"drain","dockets":[entry("one"),entry("two")]}).to_string(),
    )
    .unwrap();
    let cmd = || {
        let mut c = fixture.cli();
        c.arg("run-desired")
            .arg(&manifest)
            .arg(fixture.dir.path().join("db"))
            .args(["127.0.0.1:0", "2"])
            .env("DISPOSITOR_OPERATOR_GRANTS", &grants);
        c
    };
    let (mut host, base) = fixture.start(cmd()).await;
    let client = reqwest::Client::new();
    let admit = async |base: &str, route: &str, event: &str| {
        let reply = client
            .post(format!("{base}/webhooks/fixture/{route}"))
            .header("Idempotency-Key", event)
            .json(&json!({"id":"DO-NOT-ECHO","payload":{"secret":"DO-NOT-ECHO"}}))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status().as_u16(), 202);
        reply.json::<Value>().await.unwrap()["job_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let run = admit(&base, "one", "event-one").await;
    let view = async |base: &str, run: &str, scope: &str, token: &str| {
        let response = client
            .get(format!("{base}/management/v1/fixture/{scope}/runs/{run}"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        let text = response.text().await.unwrap();
        assert!(
            !text.contains("DO-NOT-ECHO")
                && !text.contains(&address.to_string())
                && !text.contains(token)
        );
        serde_json::from_str::<Value>(&text).unwrap()
    };
    let failed = eventual(async || {
        let v = view(&base, &run, "one", &token).await;
        v["jobs"]
            .as_array()?
            .iter()
            .find(|row| row["state"] == "DeadLetter" && row["kind"] == "delivery")
            .cloned()
    })
    .await;
    assert_eq!(
        failed["attempt_history"][0]["delivery_evidence"],
        "failed_send"
    );
    let empty = view(&base, &run, "two", &other).await;
    assert!(empty["jobs"].as_array().unwrap().is_empty());
    assert_eq!(
        client
            .get(format!("{base}/inspect"))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        403
    );
    let mut action = json!({"request_id":"first","job_id":failed["id"],"revision":failed["revision"],"incarnation":failed["incarnation"],"terminal_cycle":failed["terminal_cycle"],"reason":"recipient_recovered","ack_duplicates":true});
    let resume = async |base: &str, route: &str, auth: &str, action: &Value| {
        let r = client
            .post(format!("{base}/management/v1/fixture/{route}/resume"))
            .bearer_auth(auth)
            .json(action)
            .send()
            .await
            .unwrap();
        let status = r.status().as_u16();
        let body = r.json::<Value>().await.unwrap();
        (status, body)
    };
    for (scope, auth, status) in [
        ("one", "invalid", 403),
        ("one", reader.as_str(), 403),
        ("one", other.as_str(), 403),
        ("two", other.as_str(), 404),
    ] {
        assert_eq!(resume(&base, scope, auth, &action).await.0, status);
    }
    action["ack_duplicates"] = json!(false);
    assert_eq!(resume(&base, "one", &token, &action).await.0, 400);
    action["ack_duplicates"] = json!(true);
    let mut competing = action.clone();
    competing["request_id"] = json!("competing");
    let (a, b, peer_run) = tokio::join!(
        resume(&base, "one", &token, &action),
        resume(&base, "one", &token, &competing),
        admit(&base, "two", "peer-one")
    );
    assert!(
        (a.0 == 200 && b.0 == 409) || (a.0 == 409 && b.0 == 200),
        "{a:?} {b:?}"
    );
    let (winner, receipt) = if a.0 == 200 {
        (&action, a.1)
    } else {
        (&competing, b.1)
    };
    let final_view = eventual(async || {
        let v = view(&base, &run, "one", &token).await;
        v["jobs"]
            .as_array()?
            .iter()
            .find(|row| row["id"] == failed["id"] && row["state"] == "Succeeded")
            .cloned()
    })
    .await;
    assert_eq!(
        final_view["attempt_history"][1]["delivery_evidence"],
        "acknowledged"
    );
    assert_eq!(
        final_view["terminal_cycle"].as_u64().unwrap(),
        failed["terminal_cycle"].as_u64().unwrap() + 1
    );
    eventual(async || {
        let v = view(&base, &peer_run, "two", &other).await;
        v["jobs"]
            .as_array()?
            .iter()
            .any(|row| row["kind"] == "delivery" && row["state"] == "Succeeded")
            .then_some(())
    })
    .await;
    // Treat the original response as lost; kill the daemon and repeat the same request.
    host.0.kill().unwrap();
    host.0.wait().unwrap();
    let (mut host2, base2) = fixture.start(cmd()).await;
    assert_eq!(resume(&base2, "one", &token, winner).await, (200, receipt));
    let mut changed = winner.clone();
    changed["reason"] = json!("retry_requested");
    assert_eq!(resume(&base2, "one", &token, &changed).await.0, 400);
    let peer2 = admit(&base2, "two", "peer-two").await;
    eventual(async || {
        let v = view(&base2, &peer2, "two", &other).await;
        v["jobs"]
            .as_array()?
            .iter()
            .any(|row| row["kind"] == "delivery" && row["state"] == "Succeeded")
            .then_some(())
    })
    .await;
    host2.graceful().await;
    let calls = calls.lock().unwrap();
    let one: Vec<_> = calls.iter().filter(|(r, _, _)| r == "one").collect();
    assert_eq!(one.len(), 2);
    assert_eq!(one[0], one[1]);
    assert_eq!(calls.iter().filter(|(r, _, _)| r == "two").count(), 2);
    let db = rusqlite::Connection::open(fixture.dir.path().join("db")).unwrap();
    let audit: (i64,i64) = db.query_row("SELECT count(*), sum(result='resumed' AND actor='alice' AND tenant='fixture' AND integration='one' AND reason='recipient_recovered' AND completed_at IS NOT NULL) FROM dispositor_live_resume",[],|r| Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(audit, (2, 1));
    sink_task.abort();
}
