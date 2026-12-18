//! Thin, loopback-only milestone fixture host. Embedders use the same SDK.
mod demo;
mod live_ops;
mod ops;
mod p01;
mod p03;
mod p10;
mod p11;
mod signed;

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path as RoutePath, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use dispositor::contracts::keryx;
use dispositor::{NativeEcho, Options, Sdk, compile_yaml, contracts::ResolvedTransform};
use dispositor_grapheme::{BundleStore, ExecutionLimits, GraphemeTransform, ModuleBytes};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read},
    path::Path,
    sync::Arc,
    time::Duration,
};
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Webhook {
    id: String,
    payload: Value,
}
async fn webhook(
    State(sdk): State<Sdk>,
    RoutePath((tenant, integration)): RoutePath<(String, String)>,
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
    if live_ops::enabled() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"use scoped management"})),
        );
    }
    match sdk.inspect().await {
        Ok(status) => (StatusCode::OK, Json(json!(status))),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"inspection unavailable"})),
        ),
    }
}
// Avoid unbounded operator-file reads before the bridge's own byte limits.
fn read_bounded(path: impl AsRef<Path>, limit: usize) -> io::Result<Vec<u8>> {
    let file = fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("expected regular file"));
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::other("operator file exceeds byte limit"));
    }
    Ok(bytes)
}
fn read_docket(path: &str) -> io::Result<String> {
    String::from_utf8(read_bounded(path, 64 * 1024)?)
        .map_err(|_| io::Error::other("docket must be UTF-8"))
}
fn bridge_error(error: dispositor::contracts::TransformFailure) -> io::Error {
    io::Error::other(error.message)
}
fn open(
    db: &str,
    concurrency: usize,
    native_fixture: bool,
) -> Result<Sdk, Box<dyn std::error::Error>> {
    let options = Options {
        concurrency,
        ..Default::default()
    };
    if !native_fixture {
        return Ok(Sdk::open_with_transform(
            db,
            options,
            Arc::new(grapheme_backend(false)?),
        )?);
    }
    let sdk = Sdk::open(db, options)?;
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: "native-fixture".into(),
        },
        Arc::new(NativeEcho),
    )?;
    Ok(sdk)
}
fn grapheme_backend(existing_only: bool) -> Result<GraphemeTransform, Box<dyn std::error::Error>> {
    let dir = std::env::var_os("DISPOSITOR_BUNDLE_DIR").ok_or("DISPOSITOR_BUNDLE_DIR required")?;
    let policy =
        std::env::var_os("DISPOSITOR_MODULE_POLICY").ok_or("DISPOSITOR_MODULE_POLICY required")?;
    let approved = serde_json::from_slice(&read_bounded(Path::new(&policy), 64 * 1024)?)
        .map_err(|_| io::Error::other("invalid module policy JSON"))?;
    let store = if existing_only {
        BundleStore::open_existing(Path::new(&dir))
    } else {
        BundleStore::open(Path::new(&dir))
    }
    .map_err(bridge_error)?;
    Ok(
        GraphemeTransform::with_trusted_modules(store, approved, ExecutionLimits::default())
            .map_err(bridge_error)?,
    )
}

fn management_router(sdk: Sdk) -> Router {
    Router::new()
        .route("/inspect", get(inspect))
        .with_state(sdk)
}

fn router(sdk: Sdk) -> Router {
    Router::new()
        .route("/webhooks/{tenant}/{integration}", post(webhook))
        .route("/inspect", get(inspect))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(sdk)
}

async fn commit_docket(sdk: &Sdk, yaml: &str) -> Result<String, Box<dyn std::error::Error>> {
    if keryx::is_keryx_document(yaml) {
        return Err(keryx::UNSUPPORTED_M1.into());
    }
    let plan = compile_yaml(yaml).map_err(io::Error::other)?;
    sdk.commit_single(&plan).await?;
    Ok(plan.revision().0.clone())
}
fn docket_cli(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    const USAGE: &str = "usage: dispositord docket schema | inspect FILE | validate FILE | compile FILE | preview FILE [RFC3339]";
    let value = match args {
        [command] if command == "schema" => serde_json::to_value(keryx::schema())?,
        [command, path] if command == "inspect" => {
            serde_json::to_value(keryx::read_yaml(&read_keryx(path)?)?)?
        }
        [command, path] if command == "validate" => {
            keryx::validate(&keryx::read_yaml(&read_keryx(path)?)?)?;
            json!({"valid": true})
        }
        [command, path] if command == "compile" => {
            // Serialize Plan directly: byte order for the versioned hash is defined
            // by the compiler, not JSON map order in the CLI.
            println!(
                "{}",
                serde_json::to_string_pretty(&keryx::compile_yaml(&read_keryx(path)?)?)?
            );
            return Ok(());
        }
        [command, path, rest @ ..] if command == "preview" && rest.len() <= 1 => {
            let at = rest
                .first()
                .map(|at| keryx::parse_preview_time(at))
                .transpose()?;
            let plan = keryx::compile_yaml(&read_keryx(path)?)?;
            let mut budget: usize = 16 * 1024 * 1024;
            let mut previews = Vec::new();
            for job in plan.jobs() {
                let value = serde_json::to_value(job.preview(at)?)?;
                budget = budget
                    .checked_sub(serde_json::to_vec(&value)?.len())
                    .ok_or("docket preview exceeds output byte limit")?;
                previews.push(value);
            }
            json!({"revision": plan.revision(), "jobs": previews})
        }
        _ => return Err(USAGE.into()),
    };
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}

fn read_keryx(path: &str) -> io::Result<String> {
    String::from_utf8(read_bounded(Path::new(path), keryx::MAX_YAML_BYTES)?)
        .map_err(|_| io::Error::other("docket must be UTF-8"))
}

async fn wait_shutdown() {
    #[cfg(unix)]
    if let Ok(mut terminate) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let usage = "usage: dispositord demo orders [--json] [--retain-ledger]; validate|plan DOCKET; docket inspect|validate|compile|preview FILE or docket schema; inspect DB; ops ...; receiver-capabilities PACKAGE; bundle-publish STORE SOURCE ENTRYPOINT MODULE OP WASM; run|run-native-fixture DOCKET DB or run-desired MANIFEST DB or run-keryx|run-keryx-poller|run-keryx-matrix PACKAGE DB [127.0.0.1:8080] [workers=4]. run, run-desired, run-keryx, run-keryx-poller, run-keryx-matrix and receiver-capabilities require DISPOSITOR_BUNDLE_DIR and DISPOSITOR_MODULE_POLICY";
    match args.get(1).map(String::as_str) {
        Some("demo") => return demo::cli(&args[2..]).await,
        Some("docket") => return docket_cli(&args[2..]),
        Some("validate" | "plan") => {
            let yaml = read_docket(args.get(2).ok_or(usage)?)?;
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
        Some("inspect") => return ops::legacy_inspect(&args[2..]).await,
        Some("ops") => return ops::cli(&args[2..]).await,
        Some("bundle-publish") if args.len() == 8 => {
            let store = BundleStore::open(&args[2]).map_err(bridge_error)?;
            let source = String::from_utf8(read_bounded(&args[3], 16 * 1024 * 1024)?)
                .map_err(|_| io::Error::other("Grapheme source must be UTF-8"))?;
            let wasm = read_bounded(&args[7], 16 * 1024 * 1024)?;
            let module_digest = dispositor_grapheme::sha256(&wasm);
            let modules = BTreeMap::from([(
                args[5].clone(),
                ModuleBytes {
                    wasm,
                    operations: [args[6].clone()].into(),
                },
            )]);
            let reference = store
                .compile_and_publish(&source, &args[4], modules)
                .map_err(bridge_error)?;
            println!(
                "{}",
                json!({"entrypoint":reference.entrypoint,"artifact_digest":reference.artifact_digest,"module_digest":module_digest})
            );
        }
        Some("receiver-capabilities") if args.len() == 3 => {
            let candidate = p01::candidate(&p01::read(&args[2])?)?;
            let backend = grapheme_backend(true)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&candidate.capabilities(&backend)?)?
            );
        }
        Some(
            "run" | "run-native-fixture" | "run-keryx" | "run-keryx-poller" | "run-keryx-matrix"
            | "run-desired",
        ) => {
            let file = args.get(2).ok_or(usage)?.clone();
            let db = args.get(3).ok_or(usage)?;
            let address: std::net::SocketAddr = args
                .get(4)
                .map(String::as_str)
                .unwrap_or("127.0.0.1:8080")
                .parse()?;
            if !address.ip().is_loopback() {
                return Err("milestone host must bind loopback".into());
            }
            let concurrency = args.get(5).map(|s| s.parse()).transpose()?.unwrap_or(4);
            let keryx_mode = args[1] == "run-keryx";
            let matrix_mode = args[1] == "run-keryx-matrix";
            let poller_mode = matrix_mode || args[1] == "run-keryx-poller";
            let desired_mode = args[1] == "run-desired";
            let read_candidate = if desired_mode {
                p11::read
            } else if keryx_mode || poller_mode {
                p01::read
            } else {
                read_docket
            };
            let operator_grants = live_ops::load()?;
            let input = read_candidate(&file);
            // Bind the management/HTTP socket before activation starts listeners.
            let listener = tokio::net::TcpListener::bind(address).await?;
            let management = listener.local_addr()?;
            let signed_listener = if let Some(value) = std::env::var_os("DISPOSITOR_SIGNED_LISTEN")
            {
                if !matches!(args[1].as_str(), "run" | "run-native-fixture" | "run-keryx") {
                    return Err("signed ingress unsupported in this run mode".into());
                }
                let addr: std::net::SocketAddr = value
                    .to_str()
                    .ok_or("invalid signed listener")?
                    .parse()
                    .map_err(|_| "invalid signed listener")?;
                if !addr.ip().is_loopback() {
                    return Err("signed ingress must bind loopback".into());
                }
                Some(tokio::net::TcpListener::bind(addr).await?)
            } else {
                None
            };
            let mut desired = None;
            let (sdk, previous, mut ingress) = if desired_mode {
                let sdk = open(db, concurrency, false)?;
                sdk.install_native_egress(Arc::new(p10::Egress::default()))?;
                let mut host = p11::Host::default();
                let proposed = match input.as_ref() {
                    Ok(text) => host.apply(&sdk, text, management).await,
                    Err(_) => Err(io::Error::other("could not read desired set")),
                };
                let previous = if let Err(rejected) = proposed {
                    host.resume(&sdk, management).await.map_err(|resume| io::Error::other(format!("desired startup rejected: {rejected}; retained startup failed: {resume}")))?;
                    eprintln!("desired startup rejected; resumed verified committed set");
                    None
                } else {
                    input.ok()
                };
                desired = Some(host);
                (sdk, previous, None)
            } else if poller_mode {
                let backend = Arc::new(grapheme_backend(true)?);
                let (sdk, accepted) = p01::start_poller(
                    db,
                    Options {
                        concurrency,
                        ..Default::default()
                    },
                    &input,
                    backend,
                    matrix_mode,
                )
                .await?;
                (sdk, input.ok().filter(|_| accepted), None)
            } else if keryx_mode {
                let mut options = Options {
                    concurrency,
                    ..Default::default()
                };
                if let Some(cap) = std::env::var_os("DISPOSITOR_RECEIVER_MAX_PENDING") {
                    options.max_pending = cap
                        .to_str()
                        .and_then(|s| s.parse().ok())
                        .filter(|n| (1..=10_000).contains(n))
                        .ok_or("DISPOSITOR_RECEIVER_MAX_PENDING must be in 1..=10000")?;
                }
                let backend = Arc::new(grapheme_backend(true)?);
                let (sdk, ingress, accepted) = p01::start(db, options, &input, backend).await?;
                (sdk, input.ok().filter(|_| accepted), ingress)
            } else {
                if input
                    .as_ref()
                    .is_ok_and(|yaml| keryx::is_keryx_document(yaml))
                {
                    return Err(keryx::UNSUPPORTED_M1.into());
                }
                let sdk = open(db, concurrency, args[1] == "run-native-fixture")?;
                let previous = match &input {
                    Ok(yaml) => {
                        if let Err(rejected) = commit_docket(&sdk, yaml).await {
                            if sdk.verify_retained_single().await.is_err() {
                                return Err(rejected);
                            }
                            eprintln!("startup docket rejected; resumed verified active revision");
                            None
                        } else {
                            Some(yaml.clone())
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        sdk.commit_clear_active().await?;
                        None
                    }
                    Err(e) => return Err(io::Error::new(e.kind(), e.to_string()).into()),
                };
                (sdk, previous, None)
            };
            let watch_sdk = sdk.clone();
            let (watch_stop, mut shutdown) = tokio::sync::watch::channel(());
            let watcher = tokio::spawn(async move {
                let mut reload = p01::Reload::new(previous);
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.changed() => break,
                        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                    }
                    if let Some(host) = desired.as_mut() {
                        host.reconcile_ingress(&watch_sdk).await;
                    }
                    if ingress.as_ref().is_some_and(p10::Ingress::finished) {
                        ingress = ingress
                            .take()
                            .expect("finished ingress")
                            .recover(&watch_sdk)
                            .await;
                    }
                    let input = read_candidate(&file);
                    if !reload.due(input.as_ref().ok().map(String::as_str)) {
                        continue;
                    }
                    let text = match input {
                        Ok(text) => text,
                        Err(e)
                            if !desired_mode
                                && !keryx_mode
                                && reload.has_applied()
                                && e.kind() == io::ErrorKind::NotFound =>
                        {
                            if watch_sdk.commit_clear_active().await.is_ok() {
                                if let Some(old) = ingress.take() {
                                    old.stop().await;
                                }
                                reload.applied(None);
                                eprintln!("docket removed; existing work drains");
                            } else {
                                reload.rejected("could not remove active docket".into());
                            }
                            continue;
                        }
                        Err(_) => {
                            reload.rejected(
                                "candidate unavailable; retaining committed state".into(),
                            );
                            continue;
                        }
                    };
                    let applied = if let Some(host) = desired.as_mut() {
                        host.apply(&watch_sdk, &text, management)
                            .await
                            .map(|()| "activated desired docket set".to_owned())
                            .map_err(|e| format!("desired candidate rejected: {e}"))
                    } else if keryx_mode {
                        p01::replace_receiver(&watch_sdk, &text, &mut ingress)
                            .await
                            .map(|revision| format!("activated {revision}"))
                            .map_err(|e| format!("receiver candidate rejected: {e}"))
                    } else if poller_mode {
                        async { p01::poller(&text, matrix_mode)?.commit(&watch_sdk).await }
                            .await
                            .map(|()| "activated compiled poller candidate".to_owned())
                            .map_err(|e| format!("poller candidate rejected: {e}"))
                    } else {
                        commit_docket(&watch_sdk, &text)
                            .await
                            .map(|revision| format!("activated {revision}"))
                            .map_err(|_| "reload rejected; retaining committed docket".into())
                    };
                    match applied {
                        Ok(message) => {
                            eprintln!("{message}");
                            reload.applied(Some(text));
                        }
                        Err(message) => reload.rejected(message),
                    }
                }
                if let Some(host) = desired {
                    host.stop().await;
                }
                if let Some(ingress) = ingress {
                    ingress.stop().await;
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
                let interval = Duration::from_millis(if keryx_mode { 500 } else { 100 });
                let mut delay = interval;
                let mut degraded = false;
                loop {
                    let result = if keryx_mode {
                        scheduler_sdk.reconcile_schedules().await
                    } else {
                        scheduler_sdk.tick().await.map(|_| ())
                    };
                    if result.is_err() {
                        if !degraded {
                            eprintln!("schedule reconciliation failed; retrying");
                        }
                        degraded = true;
                        delay = (delay * 2).min(Duration::from_secs(8));
                    } else {
                        if degraded {
                            eprintln!("schedule reconciliation recovered");
                        }
                        degraded = false;
                        delay = interval;
                    }
                    tokio::time::sleep(delay).await;
                }
            });
            let signed_task = signed_listener.map(|listener| {
                let mut stop = watch_stop.subscribe();
                let signed_app = p03::ingress_router(sdk.clone(), true);
                eprintln!(
                    "signed webhook listener on {}",
                    listener.local_addr().expect("bound listener")
                );
                tokio::spawn(async move {
                    axum::serve(listener, signed_app)
                        .with_graceful_shutdown(async move {
                            let _ = stop.changed().await;
                        })
                        .await
                })
            });
            let live_app = live_ops::router(sdk.clone(), operator_grants);
            let app = if signed_task.is_some() {
                management_router(sdk)
            } else if keryx_mode || desired_mode {
                p03::router(sdk)
            } else {
                router(sdk)
            }
            .merge(live_app);
            eprintln!(
                "dispositord fixture listening on {}",
                listener.local_addr()?
            );
            let mut serve_stop = watch_stop.subscribe();
            let signal = tokio::spawn(async move {
                wait_shutdown().await;
                let _ = watch_stop.send(());
            });
            let served = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = serve_stop.changed().await;
                })
                .await;
            if let Some(task) = signed_task {
                task.await??;
            }
            signal.abort();
            let _ = signal.await;
            let _ = watcher.await;
            scheduler.abort();
            // Do not cancel active jobs at shutdown. Let bounded HTTP/native fixture
            // calls finish; forcibly terminating the process relies on Stasis leases.
            let _ = stop_tx.send(true);
            for worker in workers {
                let _ = worker.await;
            }
            served?;
        }
        _ => return Err(usage.into()),
    }
    Ok(())
}
