use super::*;
use crate::execution::Work;
use axum::http::Uri;
use chrono::{DateTime, TimeDelta, Utc};
use contracts::keryx::{ReceiverBinding, compile_yaml, lower_poller};
use stasis::application::runtime::{
    job_context::{JobConsumeError, JobContext, JobResult},
    typed_job::JobConsumer,
};
use std::sync::atomic::{AtomicBool, AtomicI64};

fn time(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

struct Manual(AtomicI64);
impl Manual {
    fn set(&self, text: &str) {
        self.0.store(time(text).timestamp(), Ordering::SeqCst);
    }
}
impl Clock for Manual {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp_secs(self.0.load(Ordering::SeqCst)).unwrap()
    }
}
fn runtime(path: &str, clock: Arc<Manual>) -> SqliteRuntime {
    let base = SqliteRuntime::open_path(path).unwrap();
    SqliteRuntime::with_dependencies(base.job_store.session(), clock, base.id_generator())
}

// Only intercepts the first attempt to exercise the real Stasis defer commit on
// a materialized row. All subsequent attempts use the production SDK consumer.
struct DeferOnce;
#[async_trait::async_trait]

impl JobConsumer<Work> for DeferOnce {
    async fn consume(&self, _: Work, ctx: JobContext) -> JobResult<Value> {
        Err(JobConsumeError::Deferred {
            scheduled_at: ctx.now() + TimeDelta::minutes(1),
            message: "fixture: first bind deferred".into(),
        })
    }
}

#[derive(Default)]
struct Wire {
    pages: Mutex<Vec<String>>,
    deliveries: Mutex<Vec<(String, Value)>>,
    fail: AtomicBool,
}
async fn page(State(wire): State<Arc<Wire>>, uri: Uri) -> (StatusCode, Json<Value>) {
    wire.pages.lock().unwrap().push(uri.to_string());
    let offset = uri.path().rsplit('/').nth(1).unwrap();
    if offset == "1" && wire.fail.swap(false, Ordering::SeqCst) {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!(null)));
    }
    (
        StatusCode::OK,
        Json(
            json!({"offset":offset.parse::<u32>().unwrap(),"size":1,"total":2,
        "records":[{"id":offset,"payload":{"fixture":"private-p08-payload"}}]}),
        ),
    )
}
async fn sink(
    State(wire): State<Arc<Wire>>,
    headers: HeaderMap,
    Json(value): Json<Value>,
) -> StatusCode {
    wire.deliveries
        .lock()
        .unwrap()
        .push((headers["idempotency-key"].to_str().unwrap().into(), value));
    StatusCode::NO_CONTENT
}

#[tokio::test]
async fn p08_live_and_historical_windows_are_bound_and_resumable() {
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let root = dir.path().join("bundles");
    let a = publish(&root, A);
    let b = publish(&root, B);
    let clock = Arc::new(Manual(AtomicI64::new(0)));
    let open = || {
        Sdk::from_runtime_inner(
            runtime(&path, clock.clone()),
            Options::default(),
            Some(backend(&root, true, true)),
        )
        .unwrap()
    };
    clock.set("2026-03-08T23:58:00Z");
    let sdk = open();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let wire = Arc::new(Wire::default());
    let router = Router::new()
        .route("/{version}/{offset}/{limit}", get(page))
        .route("/sink", post(sink))
        .with_state(wire.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let yaml = include_str!("../../../../examples/keryx/p08-date-window.yaml")
        .replace(":8090", &format!(":{port}"));
    let lower = |yaml: &str, reference: &ResolvedTransform| {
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
    let old = lower(&yaml, &a).unwrap();
    sdk.activate_keryx_poller(&old, true).await.unwrap();
    for (candidate, path_fragment) in [
        (
            yaml.replace("86400", "0"),
            "scheduler.date_window.lookback_seconds",
        ),
        (
            yaml.replace("America/New_York", "Never/A_Zone"),
            "scheduler.date_window.timezone",
        ),
        (yaml.replace("rfc3339", "custom"), "scheduler.date_window"),
        (
            yaml.replace("/old/{offset}/{limit}", "/old?from={date}"),
            "scheduler.server.address",
        ),
        (
            yaml.replace("strategy: offset-limit", "strategy: link-header")
                .replace("    options: {use_path_parameters: 'true'}\n", "")
                .replace("/old/{offset}/{limit}", "/old"),
            "scheduler.pagination.strategy",
        ),
    ] {
        assert!(
            lower(&candidate, &b)
                .unwrap_err()
                .to_string()
                .contains(path_fragment)
        );
    }
    assert_eq!(sdk.inspect().await.unwrap().active[0].2, old.revision().0);
    clock.set("2026-03-08T23:59:30Z");
    let session = sdk.engine.rt.job_store.session();
    session
        .execute(
            "CREATE TRIGGER fail_date_cadence BEFORE UPDATE OF next_run_at ON runtime_recurring
         BEGIN SELECT RAISE(ABORT, 'injected date cadence write failure'); END",
            [],
        )
        .unwrap();
    assert!(sdk.tick().await.is_err());
    assert!(sdk.inspect().await.unwrap().jobs.is_empty());
    assert_eq!(
        session
            .query_opt("SELECT count(*) FROM dispositor_date_anchor", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap(),
        Some(0)
    );
    session
        .execute("DROP TRIGGER fail_date_cadence", [])
        .unwrap();
    assert_eq!(sdk.tick().await.unwrap(), 1);
    let before = sdk.inspect().await.unwrap();
    let live = &before.jobs[0].id;
    let original = sdk.engine.rt.job_store.get(live).await.unwrap().unwrap();
    assert_eq!(original.scheduled_at, clock.now());
    assert_eq!(before.jobs[0].kind.as_deref(), Some("date_start"));
    drop(sdk);

    let rt = runtime(&path, clock.clone());
    rt.register_consumer(DeferOnce).unwrap();
    assert_eq!(
        rt.process_once_now("default", "defer")
            .await
            .unwrap()
            .as_ref(),
        Some(live)
    );
    let deferred = rt.job_store.get(live).await.unwrap().unwrap();
    assert_eq!(deferred.scheduled_at, time("2026-03-09T00:00:30Z"));
    assert_eq!(deferred.idempotency_key, original.idempotency_key);
    assert_eq!(deferred.attempts, 0);
    drop(rt);
    clock.set("2026-03-09T00:00:30Z");
    let sdk = open();
    sdk.resume_single_keryx_poller().await.unwrap();
    assert_eq!(
        sdk.process_once("bind-after-midnight")
            .await
            .unwrap()
            .as_ref(),
        Some(live)
    );
    assert!(wire.pages.lock().unwrap().is_empty());
    sdk.process_once("live-page-zero").await.unwrap().unwrap();
    // Inject failure at the continuation, after durable page zero. Run any
    // eligible non-page stages without advancing the retry clock.
    wire.fail.store(true, Ordering::SeqCst);
    for _ in 0..12 {
        sdk.process_once("first-continuation-attempt")
            .await
            .unwrap();
        if wire.pages.lock().unwrap().len() == 2 {
            break;
        }
    }
    assert_eq!(wire.pages.lock().unwrap().len(), 2);
    // Finish any eligible live record/delivery before comparing live progress.
    // The rejected continuation remains enqueued in the future at this clock.
    for _ in 0..4 {
        if sdk
            .process_once("settle-eligible-live-record")
            .await
            .unwrap()
            .is_none()
        {
            break;
        }
    }
    assert_eq!(wire.deliveries.lock().unwrap().len(), 1);
    let recurring_snapshot = |sdk: &Sdk| {
        let rt = sdk.engine.clone();
        async move { serde_json::to_value(rt.rt.recurring_store.list().await.unwrap()).unwrap() }
    };
    let schedule_before = recurring_snapshot(&sdk).await;
    let start = time("2026-03-06T23:59:30Z");
    let edge = time("2026-03-07T23:59:30Z");
    let end = time("2026-03-08T23:59:30Z");
    for (from, until) in [
        (edge, edge),
        (edge, start),
        (start - TimeDelta::days(30), edge),
        (start + TimeDelta::milliseconds(1), edge),
        (edge, clock.now() + TimeDelta::seconds(1)),
    ] {
        assert!(
            sdk.backfill("fixture", "sample", "invalid", from, until)
                .await
                .is_err()
        );
    }
    assert_eq!(sdk.inspect().await.unwrap().jobs.len(), 5);
    let hist = sdk
        .backfill("fixture", "sample", "adjacent", start, edge)
        .await
        .unwrap();
    assert_eq!(
        sdk.backfill("fixture", "sample", "adjacent", start, edge)
            .await
            .unwrap(),
        hist
    );
    assert_ne!(hist, *live);
    assert_eq!(recurring_snapshot(&sdk).await, schedule_before);
    let live_jobs = sdk
        .inspect()
        .await
        .unwrap()
        .jobs
        .into_iter()
        .filter(|j| j.correlation == *live)
        .map(|j| (j.id, j.state, j.completed_attempts))
        .collect::<Vec<_>>();
    assert!(!live_jobs.is_empty());
    // Process historical page zero and persist its own continuation before replacement.
    for _ in 0..15 {
        sdk.process_once("historical-checkpoint").await.unwrap();
        if wire.pages.lock().unwrap().len() == 3 {
            break;
        }
    }
    assert_eq!(wire.pages.lock().unwrap().len(), 3);
    assert_eq!(
        sdk.inspect()
            .await
            .unwrap()
            .jobs
            .into_iter()
            .filter(|j| j.correlation == *live)
            .map(|j| (j.id, j.state, j.completed_attempts))
            .collect::<Vec<_>>(),
        live_jobs
    );
    assert_eq!(
        wire.pages.lock().unwrap()[2],
        "/old/0/1?from=2026-03-06T18%3A59%3A30-05%3A00&until=2026-03-07T18%3A59%3A30-05%3A00"
    );
    let overlap = sdk
        .backfill("fixture", "sample", "adjacent", edge, end)
        .await
        .unwrap();
    assert_ne!(hist, overlap);
    assert_eq!(recurring_snapshot(&sdk).await, schedule_before);
    drop(sdk);
    let sdk = open();
    let new_yaml = yaml
        .replace("/old/", "/new/")
        .replace("America/New_York", "UTC");
    let new = lower(&new_yaml, &b).unwrap();
    sdk.replace_desired(std::slice::from_ref(&new), Retirement::Drain)
        .await
        .unwrap();
    drop(sdk);
    let sdk = open();
    assert_eq!(
        sdk.resume_desired().await.unwrap()[0].revision(),
        new.revision()
    );
    clock.set("2026-03-09T00:01:00Z");
    drain(&sdk).await;
    let pages = wire.pages.lock().unwrap().clone();
    let spring = "from=2026-03-07T18%3A59%3A30-05%3A00&until=2026-03-08T19%3A59%3A30-04%3A00";
    let previous = "from=2026-03-06T18%3A59%3A30-05%3A00&until=2026-03-07T18%3A59%3A30-05%3A00";
    assert_eq!(pages[0], format!("/old/0/1?{spring}"));
    assert_eq!(pages[1], format!("/old/1/1?{spring}"));
    assert_eq!(
        pages
            .iter()
            .filter(|p| *p == &format!("/old/1/1?{spring}"))
            .count(),
        3
    ); // original rejection + retry + independent historical run
    assert_eq!(
        pages
            .iter()
            .filter(|p| *p == &format!("/old/0/1?{spring}"))
            .count(),
        2
    );
    assert_eq!(pages.iter().filter(|p| p.ends_with(previous)).count(), 2);
    assert_eq!(pages.len(), 7);
    assert_eq!(sdk.tick().await.unwrap(), 1);
    drain(&sdk).await;
    assert_eq!(
        &wire.pages.lock().unwrap()[7..],
        &[
            "/new/0/1?from=2026-03-08T00%3A01%3A00Z&until=2026-03-09T00%3A01%3A00Z",
            "/new/1/1?from=2026-03-08T00%3A01%3A00Z&until=2026-03-09T00%3A01%3A00Z",
        ]
    );
    let deliveries = wire.deliveries.lock().unwrap().clone();
    assert_eq!(deliveries.len(), 8);
    assert_eq!(
        deliveries
            .iter()
            .map(|(key, _)| key)
            .collect::<HashSet<_>>()
            .len(),
        8
    );
    assert_eq!(
        deliveries
            .iter()
            .filter(|(_, v)| v["plan_revision"] == old.revision().0)
            .count(),
        6
    );
    for (_, v) in &deliveries {
        if v["plan_revision"] == old.revision().0 {
            assert_wasm(v, "A", &old);
        } else {
            assert_wasm(v, "B", &new);
        }
    }
    assert!(
        !serde_json::to_string(&sdk.inspect().await.unwrap())
            .unwrap()
            .contains("private-p08-payload")
    );
    // Wrong key and wrong retained definition/revision must both stop before HTTP.
    use stasis::application::runtime::typed_job::encode_typed_payload;
    use stasis::domain::runtime::job::NewJob;
    let definition = crate::sdk::schedule_id(&new.revision().0);
    let old_definition = crate::sdk::schedule_id(&old.revision().0);
    for (id, key, definition) in [
        (
            "bad-key",
            format!("recurring:{definition}:not-epoch"),
            definition,
        ),
        (
            "bad-revision",
            format!("recurring:{old_definition}:1773014460"),
            old_definition,
        ),
    ] {
        sdk.engine
            .rt
            .enqueue(NewJob {
                id: crate::sdk::key(&[id]),
                queue: "default".into(),
                job_type: "dispositor.work".into(),
                payload_ref: encode_typed_payload(&Work::root(&new)).unwrap(),
                priority: 100,
                max_attempts: 3,
                idempotency_key: key,
                correlation_id: definition.clone(),
                causation_id: definition,
                trace_id: id.into(),
                input_provenance: None,
                placement: Default::default(),
                scheduled_at: clock.now(),
                backoff_policy: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(
            sdk.process_once("bad-occurrence").await.unwrap().as_deref(),
            Some(crate::sdk::key(&[id]).as_str())
        );
        let inspection = sdk.inspect().await.unwrap();
        let failed = inspection
            .jobs
            .iter()
            .find(|j| j.id == crate::sdk::key(&[id]))
            .unwrap();
        assert_eq!(
            failed.error.as_deref(),
            Some("unrecognized date-window occurrence identity")
        );
        assert_eq!(wire.pages.lock().unwrap().len(), 9);
    }
    server.abort();
}
