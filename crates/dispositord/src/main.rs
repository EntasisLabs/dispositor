//! Thin, loopback-only milestone fixture host. Embedders use the same SDK.
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use dispositor::{NativeEcho, Options, Sdk, compile_yaml, contracts::ResolvedTransform};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Webhook {
    id: String,
    payload: Value,
}
async fn webhook(
    State(sdk): State<Sdk>,
    Path((tenant, integration)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<Webhook>,
) -> (StatusCode, Json<Value>) {
    let Some(key) = headers.get("Idempotency-Key").and_then(|h| h.to_str().ok()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"Idempotency-Key required"})),
        );
    };
    match sdk
        .submit(&tenant, &integration, key, &body.id, body.payload)
        .await
    {
        Ok(id) => (StatusCode::ACCEPTED, Json(json!({"job_id":id}))),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"durable admission rejected"})),
        ),
    }
}
async fn inspect(State(sdk): State<Sdk>) -> (StatusCode, Json<Value>) {
    match sdk.inspect().await {
        Ok(status) => (StatusCode::OK, Json(json!(status))),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"inspection unavailable"})),
        ),
    }
}
fn open(db: &str, concurrency: usize) -> Result<Sdk, Box<dyn std::error::Error>> {
    let sdk = Sdk::open(
        db,
        Options {
            concurrency,
            ..Default::default()
        },
    )?;
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: "native-fixture".into(),
        },
        Arc::new(NativeEcho),
    )?;
    Ok(sdk)
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let usage = "usage: dispositord validate|plan DOCKET; inspect DB; run DOCKET DB [127.0.0.1:8080] [workers=4]. Native fixture only: echo/native-fixture";
    match args.get(1).map(String::as_str) {
        Some("validate" | "plan") => {
            let yaml = std::fs::read_to_string(args.get(2).ok_or(usage)?)?;
            let plan = compile_yaml(&yaml).map_err(std::io::Error::other)?;
            if args[1] == "plan" {
                println!(
                    "{}",
                    json!({"revision":plan.revision().0,"docket":plan.docket()})
                );
            } else {
                println!("valid {}", plan.revision().0);
            }
        }
        Some("inspect") => println!(
            "{}",
            serde_json::to_string_pretty(&open(args.get(2).ok_or(usage)?, 1)?.inspect().await?)?
        ),
        Some("run") => {
            let file = args.get(2).ok_or(usage)?.clone();
            let db = args.get(3).ok_or(usage)?;
            let address: std::net::SocketAddr = args
                .get(4)
                .map(String::as_str)
                .unwrap_or("127.0.0.1:8080")
                .parse()?;
            if !address.ip().is_loopback() {
                return Err(
                    "milestone host must bind loopback; no authentication configured".into(),
                );
            }
            let concurrency = args.get(5).map(|s| s.parse()).transpose()?.unwrap_or(4);
            let sdk = open(db, concurrency)?;
            let yaml = std::fs::read_to_string(&file)?;
            let plan = sdk.activate_yaml(&yaml).await?;
            let initial = (
                plan.docket().tenant.clone(),
                plan.docket().integration.clone(),
            );
            let watch_sdk = sdk.clone();
            let watcher = tokio::spawn(async move {
                let mut previous = Some(yaml);
                let mut identity = initial;
                loop {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    match std::fs::read_to_string(&file) {
                        Ok(text) if previous.as_ref() != Some(&text) => {
                            match watch_sdk.activate_yaml(&text).await {
                                Ok(p) => {
                                    let new_identity =
                                        (p.docket().tenant.clone(), p.docket().integration.clone());
                                    if identity != new_identity
                                        && watch_sdk.remove(&identity.0, &identity.1).await.is_err()
                                    {
                                        eprintln!("previous integration removal failed");
                                    }
                                    identity = new_identity;
                                    eprintln!("activated {}", p.revision().0);
                                }
                                Err(_) => eprintln!(
                                    "reload rejected or schedule reconciliation failed; inspect active revision"
                                ),
                            }
                            previous = Some(text);
                        }
                        Err(e)
                            if e.kind() == std::io::ErrorKind::NotFound
                                && previous.is_some()
                                && watch_sdk.remove(&identity.0, &identity.1).await.is_ok() =>
                        {
                            previous = None;
                            eprintln!("docket removed; existing work drains");
                        }
                        _ => {}
                    }
                }
            });
            let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            let mut workers = Vec::new();
            for index in 0..concurrency {
                let worker_sdk = sdk.clone();
                let stop = stop_rx.clone();
                workers.push(tokio::spawn(async move {
                    while !*stop.borrow() {
                        match worker_sdk
                            .process_once(&format!("dispositord-{index}"))
                            .await
                        {
                            Ok(Some(_)) => {}
                            Ok(None) => tokio::time::sleep(Duration::from_millis(25)).await,
                            Err(_) => {
                                eprintln!(
                                    "worker operation failed; retained Stasis state will recover"
                                );
                                tokio::time::sleep(Duration::from_millis(200)).await;
                            }
                        }
                    }
                }));
            }
            let scheduler_sdk = sdk.clone();
            let scheduler = tokio::spawn(async move {
                loop {
                    if scheduler_sdk.tick().await.is_err() {
                        eprintln!("schedule reconciliation failed");
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
            let app = Router::new()
                .route("/webhooks/{tenant}/{integration}", post(webhook))
                .route("/inspect", get(inspect))
                .layer(DefaultBodyLimit::max(1024 * 1024))
                .with_state(sdk);
            let listener = tokio::net::TcpListener::bind(address).await?;
            eprintln!(
                "dispositord fixture listening on {}",
                listener.local_addr()?
            );
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = tokio::signal::ctrl_c().await;
                })
                .await?;
            watcher.abort();
            scheduler.abort();
            // Do not cancel active jobs at shutdown. Let bounded HTTP/native fixture
            // calls finish; forcibly terminating the process relies on Stasis leases.
            let _ = stop_tx.send(true);
            for worker in workers {
                let _ = worker.await;
            }
        }
        _ => return Err(usage.into()),
    }
    Ok(())
}
