use dispositor::{
    IntegrationPlan, NativeEcho, Options, ReceiverAdmissionError, Sdk,
    contracts::{DeliveryOutcome, ResolvedTransform},
};
use dispositor_rabbitmq::{
    Broker, Consumer, ConsumerBinding, IngressError, IngressReceipt, Poison, PublishResult,
    Publisher, Settlement,
};
use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties,
    options::*,
    types::{AMQPValue, FieldTable},
};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(5);
const PAYLOAD: &[u8] = br#"{"synthetic":true}"#;
const PLAN: &str = include_str!("../../../examples/transports/rabbitmq/native-webhook.yaml");
const ID: &str = "synthetic-event-001";

fn fixture_port() -> u16 {
    std::env::var("P10_RABBITMQ_PORT")
        .expect("run examples/transports/rabbitmq/run.sh")
        .parse()
        .expect("fixture port must be numeric")
}

fn uri(port: u16) -> String {
    format!("amqp://p10fixture:p10synthetic@127.0.0.1:{port}/%2f?heartbeat=5")
}

fn broker(port: u16, settle: Duration) -> Broker {
    Broker::new(uri(port), LIMIT, settle).unwrap()
}

async fn control(port: u16) -> (Connection, Channel) {
    let conn = Connection::connect(&uri(port), ConnectionProperties::default())
        .await
        .unwrap();
    let ch = conn.create_channel().await.unwrap();
    (conn, ch)
}

async fn queue(ch: &Channel, name: &str, args: FieldTable) {
    ch.queue_declare(name.into(), QueueDeclareOptions::default(), args)
        .await
        .unwrap();
}

fn sdk(path: &Path, max_pending: usize, max_body_bytes: usize) -> Arc<Sdk> {
    let sdk = Arc::new(
        Sdk::open(
            path.to_str().unwrap(),
            Options {
                max_pending,
                max_body_bytes,
                ..Options::default()
            },
        )
        .unwrap(),
    );
    for artifact in ["fixture-a", "fixture-b", "fixture-c"] {
        sdk.register_transform(
            ResolvedTransform {
                entrypoint: "echo".into(),
                artifact_digest: artifact.into(),
            },
            Arc::new(NativeEcho),
        )
        .unwrap();
    }
    sdk
}

fn binding(name: &str, plan: IntegrationPlan) -> ConsumerBinding {
    ConsumerBinding::new(name.into(), "p10-fixture".into(), plan, 1, LIMIT).unwrap()
}

fn publisher(broker: &Broker, queue: &str) -> Publisher {
    Publisher::new(broker.clone(), "".into(), queue.into()).unwrap()
}

async fn next(consumer: &mut Consumer) -> Result<IngressReceipt, IngressError> {
    timeout(LIMIT, consumer.next())
        .await
        .expect("broker must deliver promptly")
}

async fn assert_empty(ch: &Channel, queue: &str) {
    assert!(
        ch.basic_get(queue.into(), BasicGetOptions::default())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
#[ignore = "requires the disposable RabbitMQ fixture"]
async fn ingress_redelivery_revision_fence_and_sqlite_dedup() {
    timeout(Duration::from_secs(45), async {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("ledger.sqlite");
        let port = fixture_port();
        let broker = broker(port, LIMIT);
        let (_conn, ch) = control(port).await;
        let name = "p10.ingress";
        queue(&ch, name, FieldTable::default()).await;
        let p = publisher(&broker, name);
        let full = sdk(&path, 1, 64);
        let a = full.activate_yaml(PLAN).await.unwrap();
        let mut stale = Consumer::connect(&broker, binding(name, a), full.clone())
            .await
            .unwrap();
        let b = full
            .activate_yaml(&PLAN.replace("fixture-a", "fixture-b"))
            .await
            .unwrap();
        assert_eq!(p.publish(ID, PAYLOAD).await.settlement, Settlement::Ack);
        assert_eq!(
            next(&mut stale).await,
            Err(IngressError::Admission(ReceiverAdmissionError::Inactive))
        );
        assert_eq!(next(&mut stale).await, Err(IngressError::Closed));
        assert!(full.inspect().await.unwrap().jobs.is_empty());
        let sentinel = full
            .submit(
                "fixture",
                "rabbitmq-ingress",
                "capacity-sentinel",
                "sentinel",
                serde_json::json!(null),
            )
            .await
            .unwrap();

        let mut blocked = Consumer::connect(&broker, binding(name, b.clone()), full.clone())
            .await
            .unwrap();
        assert_eq!(
            next(&mut blocked).await,
            Err(IngressError::Admission(ReceiverAdmissionError::Capacity))
        );
        assert_eq!(next(&mut blocked).await, Err(IngressError::Closed));
        assert_eq!(
            full.inspect()
                .await
                .unwrap()
                .jobs
                .iter()
                .map(|job| &job.id)
                .collect::<Vec<_>>(),
            vec![&sentinel]
        );
        drop((stale, blocked, full));

        let live = sdk(&path, 10, 64);
        // Make SQLite itself reject the insert (no substituted SDK or store).
        let sql = rusqlite::Connection::open(&path).unwrap();
        sql.execute_batch(
            "CREATE TRIGGER fixture_write_failure BEFORE INSERT ON runtime_job
            BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END;",
        )
        .unwrap();
        let mut failed = Consumer::connect(&broker, binding(name, b.clone()), live.clone())
            .await
            .unwrap();
        assert_eq!(
            next(&mut failed).await,
            Err(IngressError::Admission(ReceiverAdmissionError::Uncertain))
        );
        assert_eq!(next(&mut failed).await, Err(IngressError::Closed));
        assert_eq!(
            live.inspect()
                .await
                .unwrap()
                .jobs
                .iter()
                .map(|job| &job.id)
                .collect::<Vec<_>>(),
            vec![&sentinel]
        );
        sql.execute_batch("DROP TRIGGER fixture_write_failure")
            .unwrap();
        drop((failed, sql));
        let mut consumer = Consumer::connect(&broker, binding(name, b.clone()), live.clone())
            .await
            .unwrap();
        let IngressReceipt::Admitted {
            event_key,
            job_id,
            redelivered: true,
        } = next(&mut consumer).await.unwrap()
        else {
            panic!("the original, unacked message must be redelivered")
        };
        consumer.close().await;
        drop(live);
        assert_empty(&ch, name).await;

        // A new SDK instance observes durable admission and dedups across revisions.
        let reopened = sdk(&path, 10, 64);
        let inspection = reopened.inspect().await.unwrap();
        assert_eq!(inspection.jobs.len(), 2);
        let admitted = inspection.jobs.iter().find(|job| job.id == job_id).unwrap();
        assert_eq!(admitted.causation, b.revision().0);
        let c = reopened
            .activate_yaml(&PLAN.replace("fixture-a", "fixture-c"))
            .await
            .unwrap();
        assert_eq!(p.publish(ID, PAYLOAD).await.settlement, Settlement::Ack);
        // Simulate losing the consumer before ACK of a message whose job is
        // already committed. No second publish after this deliberate loss.
        let (lost, channel) = control(port).await;
        let unacked = channel
            .basic_get(name.into(), BasicGetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert!(!unacked.delivery.redelivered);
        lost.close(200, "OK".into()).await.unwrap();
        let mut consumer = Consumer::connect(&broker, binding(name, c), reopened.clone())
            .await
            .unwrap();
        assert_eq!(
            next(&mut consumer).await.unwrap(),
            IngressReceipt::Admitted {
                event_key,
                job_id,
                redelivered: true
            }
        );
        assert_eq!(reopened.inspect().await.unwrap().jobs.len(), 2);
        consumer.close().await;
        assert_empty(&ch, name).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires the disposable RabbitMQ fixture"]
async fn poison_rejection_does_not_requeue() {
    timeout(Duration::from_secs(30), async {
        let port = fixture_port();
        let broker = broker(port, LIMIT);
        let (_conn, ch) = control(port).await;
        let name = "p10.poison";
        queue(&ch, name, FieldTable::default()).await;
        let tmp = tempfile::tempdir().unwrap();
        let sdk = sdk(&tmp.path().join("ledger.sqlite"), 10, 64);
        let plan = sdk.activate_yaml(PLAN).await.unwrap();
        let mut consumer = Consumer::connect(&broker, binding(name, plan), sdk.clone())
            .await
            .unwrap();
        ch.basic_publish(
            "".into(),
            name.into(),
            BasicPublishOptions::default(),
            PAYLOAD,
            BasicProperties::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            next(&mut consumer).await.unwrap(),
            IngressReceipt::Rejected(Poison::MessageId)
        );
        let p = publisher(&broker, name);
        assert_eq!(
            p.publish("bad-json", b"not-json").await.settlement,
            Settlement::Ack
        );
        assert_eq!(
            next(&mut consumer).await.unwrap(),
            IngressReceipt::Rejected(Poison::Json)
        );
        assert_eq!(
            p.publish("sdk-limit", &serde_json::to_vec(&"a".repeat(65)).unwrap())
                .await
                .settlement,
            Settlement::Ack
        );
        assert_eq!(
            next(&mut consumer).await.unwrap(),
            IngressReceipt::Rejected(Poison::SdkValidation)
        );
        assert!(sdk.inspect().await.unwrap().jobs.is_empty());
        consumer.close().await;
        assert_empty(&ch, name).await;
    })
    .await
    .unwrap();
}

async fn get_one(ch: &Channel, queue: &str, id: &str) {
    let message = ch
        .basic_get(queue.into(), BasicGetOptions::default())
        .await
        .unwrap()
        .expect("payload present");
    assert_eq!(
        message
            .delivery
            .properties
            .message_id()
            .as_ref()
            .unwrap()
            .as_str(),
        id
    );
    assert_eq!(message.delivery.properties.delivery_mode(), &Some(2));
    assert_eq!(message.delivery.data, PAYLOAD);
    assert!(
        message
            .delivery
            .ack(BasicAckOptions::default())
            .await
            .unwrap()
    );
    assert_empty(ch, queue).await;
}

#[tokio::test]
#[ignore = "requires the disposable RabbitMQ fixture"]
async fn confirmed_returned_and_nacked_are_distinct() {
    timeout(Duration::from_secs(30), async {
        use DeliveryOutcome::*;
        use Settlement::*;
        let port = fixture_port();
        let broker = broker(port, LIMIT);
        let (_conn, ch) = control(port).await;
        let name = "p10.one";
        let mut args = FieldTable::default();
        args.insert("x-max-length".into(), AMQPValue::LongInt(1));
        args.insert(
            "x-overflow".into(),
            AMQPValue::LongString("reject-publish".into()),
        );
        queue(&ch, name, args).await;
        let p = publisher(&broker, name);
        assert_eq!(
            p.publish(ID, PAYLOAD).await,
            PublishResult {
                outcome: Confirmed,
                settlement: Ack
            }
        );
        assert_eq!(
            p.publish("not-enqueued", PAYLOAD).await,
            PublishResult {
                outcome: RetryableRejection,
                settlement: Nack
            }
        );
        get_one(&ch, name, ID).await;
        // External retry uses the same wire identity, not a generated UUID.
        assert_eq!(p.publish(ID, PAYLOAD).await.settlement, Ack);
        get_one(&ch, name, ID).await;
        assert_eq!(
            publisher(&broker, "p10.absent").publish(ID, PAYLOAD).await,
            PublishResult {
                outcome: PermanentRejection,
                settlement: Unroutable
            }
        );
    })
    .await
    .unwrap();
}

/// One-shot loopback relay, used with the real broker. It forwards all client
/// bytes and every server frame except Basic.Ack, which is swallowed or used to
/// cut the TCP link. No AMQP response is fabricated. Returns a count of ACKs
/// actually seen, guarding against a timeout caused by an unrelated fixture bug.
async fn lose_confirm(listener: TcpListener, broker_port: u16, disconnect: bool) -> usize {
    let (client, _) = listener.accept().await.unwrap();
    let server = TcpStream::connect(("127.0.0.1", broker_port))
        .await
        .unwrap();
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();
    let down = async {
        let mut withheld = 0;
        loop {
            let mut header = [0_u8; 7];
            match server_read.read_exact(&mut header).await {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return withheld,
                Err(e) => panic!("relay server read: {e}"),
            }
            let len = u32::from_be_bytes(header[3..].try_into().unwrap()) as usize;
            assert!(len < 1024 * 1024, "bounded fixture frame");
            let mut framed_payload = vec![0; len + 1];
            server_read.read_exact(&mut framed_payload).await.unwrap();
            assert_eq!(framed_payload[len], 0xce);
            // AMQP method frame, Basic (60), Ack (80).
            if header[0] == 1 && framed_payload.starts_with(&[0, 60, 0, 80]) {
                withheld += 1;
                if disconnect {
                    return withheld;
                }
                continue;
            }
            client_write.write_all(&header).await.unwrap();
            client_write.write_all(&framed_payload).await.unwrap();
        }
    };
    let up = async {
        tokio::io::copy(&mut client_read, &mut server_write)
            .await
            .unwrap();
        server_write.shutdown().await.unwrap();
    };
    tokio::pin!(down);
    tokio::select! {
        count = &mut down => count,
        () = up => down.await,
    }
}

#[tokio::test]
#[ignore = "requires the disposable RabbitMQ fixture"]
async fn lost_confirm_and_tcp_disconnect_are_unknown_without_retry() {
    timeout(Duration::from_secs(30), async {
        let port = fixture_port();
        let (_conn, ch) = control(port).await;
        for (disconnect, name, expected) in [
            (false, "p10.lost-confirm", Settlement::ConfirmTimeout),
            (
                true,
                "p10.disconnected",
                Settlement::DisconnectedAfterDispatch,
            ),
        ] {
            queue(&ch, name, FieldTable::default()).await;
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let relay = broker(
                listener.local_addr().unwrap().port(),
                Duration::from_secs(2),
            );
            let p = publisher(&relay, name);
            let (result, withheld) = tokio::join!(
                p.publish(ID, PAYLOAD),
                lose_confirm(listener, port, disconnect)
            );
            assert_eq!(withheld, 1);
            assert_eq!(
                result,
                PublishResult {
                    outcome: DeliveryOutcome::Unknown,
                    settlement: expected
                }
            );
            get_one(&ch, name, ID).await;
        }
    })
    .await
    .unwrap();
}
