//! Real CLI children, SQLite, exact WASM bytes and authenticated loopback I/O.
use super::*;
use axum::{
    extract::State,
    http::{HeaderMap, Uri},
    routing::get,
};
use dispositor::contracts::keryx::{MatrixBinding, compile_yaml, lower_matrix};
use dispositor::ops::InspectionLedger;
use sha2::{Digest, Sha256};
use stasis::{
    application::runtime::sqlite_runtime::SqliteRuntime,
    ports::outbound::runtime::job_store::JobStore,
};
use std::{collections::HashSet, os::unix::fs::PermissionsExt};
use tokio::sync::Semaphore;

const YAML: &str = include_str!("../../../../examples/keryx/p07-matrix.yaml");
const PAIRS: [(&str, &str); 3] = [("a-b", "c"), ("a-b", "b-c"), ("a", "b-c")];
const SOURCES: [&str; 3] = [
    "/source/a-b/c/pair",
    "/source/a-b/b-c/endpoint",
    "/source/a/b-c/endpoint",
];
const SINKS: [&str; 3] = ["/override/a-b/c", "/sink/a-b/b-c", "/sink/a/b-c"];

fn synthetic(kind: &str, i: usize) -> String {
    format!("P07-synthetic-{kind}-{i}")
}
struct Wire {
    gates: [Semaphore; 2],
    gets: Mutex<Vec<String>>,
    posts: Mutex<Vec<(String, String, String)>>,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
}
impl Default for Wire {
    fn default() -> Self {
        Self {
            gates: [Semaphore::new(0), Semaphore::new(0)],
            gets: Default::default(),
            posts: Default::default(),
            in_flight: 0.into(),
            peak: 0.into(),
        }
    }
}
async fn page(State(w): State<Arc<Wire>>, uri: Uri, headers: HeaderMap) -> impl IntoResponse {
    let i = SOURCES.iter().position(|&p| p == uri.path()).unwrap();
    assert!(
        headers
            .get("x-api-key")
            .is_some_and(|h| h.as_bytes() == synthetic("source", i).as_bytes()),
        "wrong pair source grant"
    );
    assert!(!headers.contains_key("authorization"));
    let path = uri.to_string();
    let active = w.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    w.peak.fetch_max(active, Ordering::SeqCst);
    let first = {
        let mut gets = w.gets.lock().unwrap();
        let first = !gets.contains(&path);
        gets.push(path);
        first
    };
    if let Some(gate) = w.gates.get(i)
        && first
        && uri.query().unwrap().starts_with("offset=0")
    {
        gate.acquire().await.unwrap().forget();
    }
    w.in_flight.fetch_sub(1, Ordering::SeqCst);
    if i == 0 {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let query = uri.query().unwrap();
    let (offset, ids): (u32, &[&str]) = match query {
        "offset=0&limit=3" => (0, &["shared", "second", "third"]),
        "offset=3&limit=3" => (3, &["fourth"]),
        _ => panic!("unexpected bounded page query: {query}"),
    };
    Json(json!({"offset":offset,"size":3,"total":4,"records":ids.iter().map(|id| json!({"id":id,"payload":{"from":i}})).collect::<Vec<_>>()})).into_response()
}
async fn sink(
    State(w): State<Arc<Wire>>,
    uri: Uri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    let i = SINKS.iter().position(|&p| p == uri.path()).unwrap();
    assert!(
        headers
            .get("x-api-key")
            .is_some_and(|h| h.as_bytes() == synthetic("dest", i).as_bytes()),
        "wrong pair egress grant"
    );
    assert!(!headers.contains_key("authorization"));
    assert_eq!(body["script_revision"], "A");
    assert_eq!(body["executed_by"], "portable-wasm");
    w.posts.lock().unwrap().push((
        uri.path().into(),
        body["record_id"].as_str().unwrap().into(),
        headers["idempotency-key"].to_str().unwrap().into(),
    ));
    StatusCode::NO_CONTENT
}
async fn until(window: Duration, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + window;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "matrix wire condition exceeded fixture time bound"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn authenticated_matrix_restarts_with_bounded_overlap_and_healthy_progress() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let reference = publish(dir, "a", DIGEST_A);
    fs::write(
        dir.join("policy.json"),
        json!({DIGEST_A:["core.echo"]}).to_string(),
    )
    .unwrap();
    let wire = Arc::new(Wire::default());
    let mut router = Router::new();
    for path in SOURCES {
        router = router.route(path, get(page));
    }
    for path in SINKS {
        router = router.route(path, post(sink));
    }
    let router = router.with_state(wire.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let yaml = YAML
        .replace("http://127.0.0.1:8090", &origin)
        .replace("timeout_seconds: 5", "timeout_seconds: 15");
    let bindings: Vec<_> = PAIRS.iter().map(|(tenant, endpoint)| json!({"tenant_id":tenant,"endpoint_id":endpoint,"binding":{"version":1,"tenant":tenant,"entrypoint":reference["entrypoint"],"bundle_digest":reference["artifact_digest"]}})).collect();
    let candidate = lower_matrix(
        &compile_yaml(&yaml).unwrap(),
        &serde_json::from_value::<Vec<MatrixBinding>>(json!(bindings)).unwrap(),
    )
    .unwrap();
    let package = dir.join("matrix.json");
    replace(
        &package,
        &json!({"docket_yaml":yaml,"matrix_bindings":bindings}),
    );
    let db = dir.join("matrix.db");
    let log = dir.join("matrix.log");
    let mut grants = Vec::new();
    for (i, plan) in candidate.plans().iter().enumerate() {
        let d = plan.docket();
        let dest = &d.destinations[0];
        let source = &d.poll.as_ref().unwrap().url;
        let source_scope = [
            &*d.tenant,
            &*d.integration,
            source,
            "api_key",
            "fixture_source",
        ];
        let dest_scope = [
            &*d.tenant,
            &*d.integration,
            &*dest.id,
            &*dest.url,
            "api_key",
            "fixture_sink",
        ];
        for (kind, grant) in [
            (
                "source",
                format!(
                    "DISPOSITOR_SOURCE_FILE_{:X}",
                    Sha256::digest(serde_json::to_vec(&source_scope).unwrap())
                ),
            ),
            (
                "dest",
                format!(
                    "DISPOSITOR_EGRESS_FILE_{:X}",
                    Sha256::digest(serde_json::to_vec(&dest_scope).unwrap())
                ),
            ),
        ] {
            let file = dir.join(format!("{kind}-{i}.private"));
            fs::write(&file, synthetic(kind, i)).unwrap();
            fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
            grants.push((grant, file));
        }
    }
    let command = || {
        let mut cmd = cli(dir);
        cmd.arg("run-keryx-matrix")
            .arg(&package)
            .arg(&db)
            .args(["127.0.0.1:0", "4"])
            .envs(grants.iter().map(|(k, v)| (k, v)))
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("ALL_PROXY", "http://127.0.0.1:1")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy");
        cmd
    };
    for missing in [0, 5] {
        let refused = stderr(command().env_remove(&grants[missing].0).output().unwrap());
        assert!(refused.contains("credential"));
        assert!(!refused.contains("P07-synthetic"));
        assert!(!db.exists());
    }
    let start = || {
        Host(
            command()
                .stdout(Stdio::null())
                .stderr(fs::File::create(&log).unwrap())
                .spawn()
                .unwrap(),
        )
    };
    let first = start();
    wait_log(&log, "dispositord fixture listening on").await;
    drop(first);
    let view = dispositor::Sdk::open(db.to_str().unwrap(), Default::default()).unwrap();
    assert_eq!(view.inspect().await.unwrap().active.len(), 3);
    let mut roots = HashSet::new();
    for plan in &candidate.plans()[..2] {
        let d = plan.docket();
        assert!(
            roots.insert(
                view.poll(&d.tenant, &d.integration, "same-run-key")
                    .await
                    .unwrap()
            )
        );
    }
    let third = candidate.plans()[2].docket();
    let third_root = view
        .poll(&third.tenant, &third.integration, "same-run-key")
        .await
        .unwrap();
    assert!(roots.insert(third_root.clone()));
    drop(view);
    // Keep the third pair out of the first wave, then release it while the
    // first two occupy the lanes. The fixture uses native Stasis scheduling,
    // not a second SDK owner or a product administration endpoint.
    let runtime = SqliteRuntime::open_path(db.to_str().unwrap()).unwrap();
    let change_due = async |at| {
        let mut job = runtime.job_store.get(&third_root).await.unwrap().unwrap();
        job.scheduled_at = at;
        runtime.job_store.save(job).await.unwrap();
    };
    change_due(runtime.clock().now() + std::time::Duration::from_secs(60)).await;
    let view = InspectionLedger::open(db.to_str().unwrap()).unwrap();
    // A bad startup package must resume the entire previously reviewed set.
    replace(
        &package,
        &json!({"docket_yaml":yaml.replace("fail_fast: false", "fail_fast: true"),"matrix_bindings":bindings}),
    );
    let host = start();
    wait_log(&log, "dispositord fixture listening on").await;
    until(Duration::from_secs(5), || {
        wire.gets.lock().unwrap().len() >= 2
    })
    .await;
    // Add the third runnable pair only after the first two have entered;
    // the test is about capacity, not the order in which workers wake up.
    change_due(runtime.clock().now()).await;
    sleep(Duration::from_millis(450)).await;
    {
        let gets = wire.gets.lock().unwrap();
        assert_eq!(gets.len(), 2);
        assert!(
            gets.iter()
                .any(|url| url == &format!("{}?offset=0&limit=2", SOURCES[0]))
        );
        assert!(
            gets.iter()
                .any(|url| url == &format!("{}?offset=0&limit=3", SOURCES[1]))
        );
    }
    assert_eq!(wire.peak.load(Ordering::SeqCst), 2);
    wire.gates[1].add_permits(1);
    until(Duration::from_secs(8), || {
        wire.posts.lock().unwrap().len() >= 8
    })
    .await;
    {
        let posts = wire.posts.lock().unwrap();
        assert_eq!(posts.len(), 8);
        assert_eq!(
            posts
                .iter()
                .map(|(_, _, key)| key)
                .collect::<HashSet<_>>()
                .len(),
            8
        );
        for path in &SINKS[1..] {
            assert_eq!(
                posts
                    .iter()
                    .filter(|(p, _, _)| p == path)
                    .map(|(_, id, _)| id.as_str())
                    .collect::<HashSet<_>>(),
                HashSet::from(["shared", "second", "third", "fourth"])
            );
        }
    }
    {
        let gets = wire.gets.lock().unwrap();
        assert_eq!(gets.len(), 5);
        for path in &SOURCES[1..] {
            assert_eq!(
                gets.iter()
                    .filter(|u| u.starts_with(path))
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                [
                    format!("{path}?offset=0&limit=3"),
                    format!("{path}?offset=3&limit=3")
                ]
            );
        }
    }
    assert_eq!(wire.in_flight.load(Ordering::SeqCst), 1); // The failing pair is still blocked.
    wire.gates[0].add_permits(1);
    until(Duration::from_secs(9), || {
        wire.gets.lock().unwrap().len() >= 6
    })
    .await;
    let inspection = serde_json::to_string(&view.inspect().await.unwrap()).unwrap();
    for content in [fs::read_to_string(&log).unwrap(), inspection] {
        assert!(!content.contains("P07-synthetic"));
    }
    assert_eq!(wire.peak.load(Ordering::SeqCst), 2);
    assert_eq!(wire.posts.lock().unwrap().len(), 8); // 503 did not publish a record.
    eprintln!(
        "P07 wire: 3 active pairs (1 disabled), 3 distinct roots from same run key, 6 scoped grants (redacted), 2/2 peak in-flight; healthy GET offsets [0,3] per pair, 8 WASM deliveries / 8 distinct keys before failing pair returned; failing pair retried 503; rejected restart retained 3 pairs"
    );
    drop(host);
    server.abort();
}
