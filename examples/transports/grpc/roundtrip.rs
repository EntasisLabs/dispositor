//! Synthetic fixture: direct loopback gRPC, temporary SQLite, no job worker.
use dispositor::{NativeEcho, Options, Sdk, contracts::ResolvedTransform};
use dispositor_grpc::{AttemptClient, DeliveryOutcome, Receiver};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::oneshot, time::Instant};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("ledger.db");
    let sdk = Sdk::open(
        db.to_str().ok_or("non-UTF-8 fixture path")?,
        Options::default(),
    )?;
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: "fixture-a".into(),
        },
        Arc::new(NativeEcho),
    )?;
    let plan = sdk.activate_yaml(include_str!("receiver.yaml")).await?;
    let receiver = Receiver::new(sdk.clone(), plan)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = AttemptClient::new(listener.local_addr()?)?;
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(receiver.serve(listener, async {
        let _ = stopped.await;
    }));
    let outcome = client
        .send(
            "example-delivery-1",
            "synthetic-record",
            &json!({"example": 42}),
            Instant::now() + Duration::from_secs(2),
        )
        .await;
    let _ = stop.send(());
    server.await??;
    assert_eq!(outcome, DeliveryOutcome::Confirmed);
    let view = sdk.inspect().await?;
    assert_eq!(view.jobs.len(), 1);
    println!("Durably admitted {} (not executed)", view.jobs[0].id);
    Ok(())
}
