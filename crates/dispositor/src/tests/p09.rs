use super::*;
use axum::extract::Path as Route;
use chrono::{DateTime, TimeDelta, Utc};
use contracts::keryx::{ReceiverBinding, SpecError, compile_yaml, lower_poller};
use std::sync::atomic::AtomicI64;

const SCRIPT: &str = include_str!("../../../dispositor-grapheme/fixtures/normalize-a.gr");
const GUEST_A: &[u8] = include_bytes!("../../../dispositor-grapheme/fixtures/p09/enrich-a.wasm");
const GUEST_B: &[u8] = include_bytes!("../../../dispositor-grapheme/fixtures/p09/enrich-b.wasm");
const LOOKUP: &str = "x&next=http://127.0.0.1:9/#é";

struct Manual(AtomicI64);
impl Clock for Manual {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp_secs(self.0.load(Ordering::SeqCst)).unwrap()
    }
}

type Delivery = (String, String, String, Value, StatusCode);
#[derive(Default)]
struct Wire {
    sources: Mutex<Vec<String>>,
    children: Mutex<Vec<(String, HashMap<String, String>)>>,
    deliveries: Mutex<Vec<Delivery>>,
}
async fn source(State(wire): State<Arc<Wire>>, Route(rev): Route<String>) -> Json<Value> {
    wire.sources.lock().unwrap().push(rev.clone());
    let row = |id: &str, mode: &str, lookup: &str| json!({"id":id,"payload":{"mode":mode,"lookup":lookup}});
    Json(json!({"records": match rev.as_str() {
        "old" => vec![row("direct", "forward", ""),row("enriched", "fetch", LOOKUP)],
        "new" => vec![row("enriched", "fetch", LOOKUP)],
        "bad" => vec![row("url", "guest_url", ""), row("id", "fetch", ""),
            row("response", "fetch", "malformed"), row("redirect", "fetch", "redirect"),
            row("large", "fetch", "oversized"), row("deep", "fetch", "deep")],
        _ => panic!("unexpected source path"),
    }}))
}
async fn child(
    State(wire): State<Arc<Wire>>,
    Route(rev): Route<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> impl axum::response::IntoResponse {
    assert!(!headers.contains_key("authorization"));
    assert_eq!(query.len(), 1);
    let id = query["id"].clone();
    let mut children = wire.children.lock().unwrap();
    let first_old = rev == "old" && children.is_empty();
    children.push((rev.clone(), query));
    if first_old {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            HeaderMap::new(),
            Json(json!(null)),
        );
    }
    let mut headers = HeaderMap::new();
    let (status, value) = match id.as_str() {
        "malformed" => (
            StatusCode::OK,
            json!({"data": {"ok":true}, "next":"not permitted"}),
        ),
        "oversized" => (StatusCode::OK, json!({"data":{"text":"x".repeat(65_536)}})),
        "deep" => (
            StatusCode::OK,
            json!({"data":{"nested":(0..17).fold(json!(0), |v, _| json!([v]))}}),
        ),
        "redirect" => {
            headers.insert("location", "/child/escaped?id=x".parse().unwrap());
            (StatusCode::FOUND, json!(null))
        }
        LOOKUP => (StatusCode::OK, json!({"data":{"from":rev,"id":id}})),
        _ => panic!("unexpected child id"),
    };
    (status, headers, Json(value))
}
async fn sink(
    State(wire): State<Arc<Wire>>,
    Route((rev, which)): Route<(String, String)>,
    headers: HeaderMap,
    Json(value): Json<Value>,
) -> StatusCode {
    let key = headers["idempotency-key"].to_str().unwrap().to_owned();
    let mut deliveries = wire.deliveries.lock().unwrap();
    let status = if rev == "old"
        && which == "second"
        && value["mode"] == "direct"
        && !deliveries.iter().any(|(_, _, seen, _, _)| seen == &key)
    {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::NO_CONTENT
    };
    deliveries.push((rev, which, key, value, status));
    status
}

async fn ready(sdk: &Sdk) {
    for _ in 0..32 {
        if sdk.process_once("p09").await.unwrap().is_none() {
            return;
        }
    }
    panic!("P09 ready work did not settle");
}

#[tokio::test]
async fn p09_child_failure_reopens_on_pinned_wasm_and_independent_deliveries() {
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let root = dir.path().join("bundles");
    let a = publish(&root, (SCRIPT, GUEST_A));
    let b = publish(&root, (SCRIPT, GUEST_B));
    assert_ne!(a.artifact_digest, b.artifact_digest);
    let clock = Arc::new(Manual(AtomicI64::new(1_800_000_000)));
    let open = |approved: &[&[u8]]| {
        let base = SqliteRuntime::open_path(&path).unwrap();
        let runtime = SqliteRuntime::with_dependencies(
            base.job_store.session(),
            clock.clone(),
            base.id_generator(),
        );
        let grants = approved
            .iter()
            .map(|bytes| (sha256(bytes), ["core.echo".into()].into()))
            .collect();
        let backend = GraphemeTransform::with_trusted_modules(
            store(&root),
            grants,
            ExecutionLimits::default(),
        )
        .unwrap();
        Sdk::from_runtime_inner(runtime, Options::default(), Some(Arc::new(backend))).unwrap()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let wire = Arc::new(Wire::default());
    let app = Router::new()
        .route("/source/{rev}", get(source))
        .route("/child/{rev}", get(child))
        .route("/sink/{rev}/{which}", post(sink))
        .with_state(wire.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let yaml = |rev: &str| {
        include_str!("../../../../examples/keryx/p09-enrichment.yaml")
            .replace(":8090", &format!(":{port}"))
            .replace("/source", &format!("/source/{rev}"))
            .replace("/child", &format!("/child/{rev}"))
            .replace("/first", &format!("/sink/{rev}/first"))
            .replace("/second", &format!("/sink/{rev}/second"))
    };
    let lower = |yaml: &str, reference: &ResolvedTransform| -> Result<_, SpecError> {
        lower_poller(
            &compile_yaml(yaml)?,
            Some(&ReceiverBinding {
                version: 1,
                tenant: "fixture".into(),
                entrypoint: reference.entrypoint.clone(),
                bundle_digest: reference.artifact_digest.clone(),
            }),
        )
    };
    let old = lower(&yaml("old"), &a).unwrap();
    let new = lower(&yaml("new"), &b).unwrap();
    let sdk = open(&[GUEST_A]);
    sdk.activate_keryx_poller(&old, true).await.unwrap();
    assert!(
        sdk.activate_keryx_poller(&new, true).await.is_err(),
        "untrusted digest activated"
    );
    assert_eq!(sdk.inspect().await.unwrap().active[0].2, old.revision().0);
    for (candidate, field) in [
        (
            yaml("old").replace("/child/old", "/child/old?injected=yes"),
            "scheduler.enrichment.url",
        ),
        (
            yaml("old").replace("127.0.0.1", "127.1"),
            "scheduler.server.address",
        ),
        (
            yaml("old").replace("timeout_seconds: 10", "timeout_seconds: 26"),
            "scheduler.enrichment.timeout_seconds",
        ),
        (
            yaml("old").replace("timeout_seconds: 10", "method: POST"),
            "scheduler.enrichment",
        ),
        (
            yaml("old").replace(
                "  enrichment:",
                "  date_window: {lookback_seconds: 60}\n  enrichment:",
            ),
            "scheduler.enrichment",
        ),
    ] {
        let error = lower(&candidate, &a).unwrap_err().to_string();
        assert!(error.contains(field), "expected {field}: {error}");
    }
    let auth = lower(&yaml("old").replace("timeout_seconds: 10", "timeout_seconds: 10\n    authentication: {scheme: bearer, credential_ref: p09-missing-grant}"), &a).unwrap();
    assert!(
        sdk.activate_keryx_poller(&auth, true)
            .await
            .unwrap_err()
            .to_string()
            .contains("scheduler.enrichment.authentication")
    );
    assert!(wire.sources.lock().unwrap().is_empty());

    // Materialize the real scheduled occurrence and commit all ready work at T.
    clock.0.fetch_add(60, Ordering::SeqCst);
    assert_eq!(sdk.tick().await.unwrap(), 1);
    ready(&sdk).await;
    let before = sdk.inspect().await.unwrap();
    let succeeded: Vec<_> = before
        .jobs
        .iter()
        .filter(|j| j.state == "Succeeded")
        .collect();
    assert_eq!(succeeded.len(), 4, "{before:?}"); // page, two decisions, first sink
    assert_eq!(*wire.sources.lock().unwrap(), ["old"]);
    assert_eq!(wire.children.lock().unwrap().len(), 1);
    assert_eq!(wire.deliveries.lock().unwrap().len(), 2);
    let pending: Vec<_> = before
        .jobs
        .iter()
        .filter(|j| j.state != "Succeeded")
        .collect();
    assert_eq!(pending.len(), 2, "{before:?}");
    assert!(
        pending
            .iter()
            .all(|j| j.failures == 1 && j.completed_attempts == 1)
    );
    let fetch = pending
        .iter()
        .find(|j| j.kind.as_deref() == Some("enrichment_fetch"))
        .unwrap();
    let delivery = pending
        .iter()
        .find(|j| j.destination.as_deref() == Some("second"))
        .unwrap();
    drop(sdk);

    let sdk = open(&[GUEST_A, GUEST_B]);
    sdk.resume_single_keryx_poller().await.unwrap();
    sdk.activate_keryx_poller(&new, true).await.unwrap();
    assert_eq!(sdk.inspect().await.unwrap().active[0].2, new.revision().0);
    clock
        .0
        .fetch_add(TimeDelta::minutes(1).num_seconds(), Ordering::SeqCst);
    ready(&sdk).await;
    let after = sdk.inspect().await.unwrap();
    for prior in succeeded {
        let job = after.jobs.iter().find(|j| j.id == prior.id).unwrap();
        assert_eq!(
            (
                job.state.as_str(),
                job.execution_epoch,
                job.completed_attempts
            ),
            ("Succeeded", prior.execution_epoch, prior.completed_attempts)
        );
    }
    for prior in [fetch, delivery] {
        let job = after.jobs.iter().find(|j| j.id == prior.id).unwrap();
        assert_eq!(
            (job.state.as_str(), job.completed_attempts),
            ("Succeeded", 2)
        );
    }
    assert!(
        after
            .jobs
            .iter()
            .any(|j| j.kind.as_deref() == Some("enrichment_map")
                && j.causation == fetch.id
                && j.revision.as_deref() == Some(old.revision().0.as_str()))
    );
    assert_eq!(*wire.sources.lock().unwrap(), ["old"]);
    sdk.poll("fixture", "sample", "new").await.unwrap();
    ready(&sdk).await;
    assert_eq!(*wire.sources.lock().unwrap(), ["old", "new"]);
    assert_eq!(
        *wire.children.lock().unwrap(),
        ["old", "old", "new"]
            .map(|v| (v.to_owned(), HashMap::from([("id".into(), LOOKUP.into())])))
    );
    {
        let deliveries = wire.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 7);
        let accepted: Vec<_> = deliveries.iter().filter(|d| d.4.is_success()).collect();
        assert_eq!(
            accepted.iter().map(|d| &d.2).collect::<HashSet<_>>().len(),
            6
        );
        let rejected = deliveries.iter().find(|d| !d.4.is_success()).unwrap();
        let retried = accepted.iter().find(|d| d.2 == rejected.2).unwrap();
        assert_eq!(
            (&retried.0, &retried.1, &retried.3),
            (&rejected.0, &rejected.1, &rejected.3)
        );
        for (revision, tag, plan) in [("old", "A", &old), ("new", "B", &new)] {
            let enriched: Vec<_> = accepted
                .iter()
                .filter(|d| d.0 == revision && d.3.get("child").is_some())
                .collect();
            assert_eq!(enriched.len(), 2);
            for d in enriched {
                assert_eq!(
                    d.3,
                    json!({"mapping_artifact":tag,"decision":{"decision_artifact":tag},"child":{"from":revision,"id":LOOKUP},"revision":plan.revision().0})
                );
            }
        }
    }

    let bad = lower(&yaml("bad"), &b).unwrap();
    sdk.activate_keryx_poller(&bad, true).await.unwrap();
    let bad_run = sdk.poll("fixture", "sample", "bad").await.unwrap();
    ready(&sdk).await;
    let inspection = sdk.inspect().await.unwrap();
    let bad_jobs: Vec<_> = inspection
        .jobs
        .iter()
        .filter(|j| j.correlation == bad_run)
        .collect();
    let dead: Vec<_> = bad_jobs
        .iter()
        .filter(|j| j.state == "DeadLetter")
        .collect();
    assert_eq!(dead.len(), 6, "{bad_jobs:?}");
    assert!(dead.iter().all(|j| j.completed_attempts == 1));
    for expected in [
        "invalid enrichment decision",
        "invalid enrichment lookup id",
        "invalid enrichment response",
        "enrichment permanent rejection",
        "HTTP body exceeds configured limit",
        "enrichment expects a bounded JSON object",
    ] {
        assert!(
            dead.iter().any(|j| j.error.as_deref() == Some(expected)),
            "missing {expected}: {dead:?}"
        );
    }
    assert_eq!(wire.children.lock().unwrap().len(), 7); // no guest-specified URL, empty ID or followed redirect
    assert_eq!(wire.deliveries.lock().unwrap().len(), 7);
    server.abort();
}
