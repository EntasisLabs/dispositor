use super::*;
mod mappings;
mod p11;
use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use contracts::{ResolvedTransform, Transform, TransformFailure, TransformInvocation};
use serde_json::{Value, json};
use stasis::{
    application::runtime::sqlite_runtime::SqliteRuntime,
    domain::runtime::job::JobState,
    ports::outbound::runtime::{
        clock::Clock, job_store::JobStore, recurring_store::RecurringStore,
    },
};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
#[derive(Default)]
struct Remote {
    requests: Mutex<Vec<(String, String, Value)>>,
    wire: Mutex<Vec<(String, Vec<u8>)>>,
    polls: AtomicUsize,
    fail_b: AtomicUsize,
}
struct Fixture {
    base: String,
    remote: Arc<Remote>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn poll(
    State(r): State<Arc<Remote>>,
    Query(q): Query<HashMap<String, String>>,
) -> Json<Value> {
    r.polls.fetch_add(1, Ordering::SeqCst);
    let second = q.get("cursor").map(String::as_str) == Some("page-2");
    let limit = if q.get("small").is_some() { 10 } else { 50 };
    let start = if second { limit } else { 0 };
    Json(
        json!({"records":(start..start+limit).map(|i|json!({"id":i.to_string(),"payload":{"id":i,"private":"never-in-inspection"}})).collect::<Vec<_>>(),"next_cursor":if second {None} else {Some("page-2")}}),
    )
}
#[allow(deprecated)] // Keep fixture compatible with Rust versions predating try_update.
async fn deliver(
    State(r): State<Arc<Remote>>,
    axum::extract::Path(dest): axum::extract::Path<String>,
    h: HeaderMap,
    bytes: axum::body::Bytes,
) -> StatusCode {
    let key = h
        .get("Idempotency-Key")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let v = serde_json::from_slice(&bytes).unwrap();
    r.wire.lock().unwrap().push((key.clone(), bytes.to_vec()));
    r.requests.lock().unwrap().push((dest.clone(), key, v));
    if dest == "b"
        && r.fail_b
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
    {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::NO_CONTENT
    }
}
async fn fixture() -> Fixture {
    let remote = Arc::new(Remote::default());
    let app = Router::new()
        .route("/poll", get(poll))
        .route("/{dest}", post(deliver))
        .with_state(remote.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Fixture { base, remote, task }
}
fn yaml(base: &str, version: &str, with_poll: bool) -> String {
    let mut d = json!({"version":1,"tenant":"fixture","integration":"sample","webhook":true,"transform":{"entrypoint":"echo","artifact_digest":version},"destinations":[{"id":"a","url":format!("{base}/a")},{"id":"b","url":format!("{base}/b")}]});
    if with_poll {
        d["poll"] = json!({"url":format!("{base}/poll"),"schedule":"0 * * * * * *","max_pages":2,"max_records_per_page":50});
    }
    // JSON is valid YAML and exercises the exact same strict compiler.
    d.to_string()
}
fn echo(sdk: &Sdk, digest: &str) {
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: digest.into(),
        },
        Arc::new(NativeEcho),
    )
    .unwrap();
}
fn db(dir: &tempfile::TempDir) -> String {
    dir.path().join("fixture.db").to_str().unwrap().into()
}
async fn drain(sdk: &Sdk) {
    drain_with_timeout(sdk, Duration::from_secs(20)).await;
}
async fn drain_with_timeout(sdk: &Sdk, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        for _ in 0..8 {
            sdk.process_once("test-worker").await.unwrap();
        }
        let inspection = sdk.inspect().await.unwrap();
        assert!(
            !inspection.jobs.iter().any(|j| j.state == "DeadLetter"),
            "{inspection:?}"
        );
        if inspection.jobs.iter().all(|j| j.state == "Succeeded") {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "did not drain: {inspection:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
#[derive(Default)]
struct Count {
    calls: AtomicUsize,
    active: AtomicUsize,
    max: AtomicUsize,
}
struct VersionTransform {
    version: &'static str,
    count: Arc<Count>,
}
impl Transform for VersionTransform {
    fn invoke(&self, i: TransformInvocation) -> Result<Value, TransformFailure> {
        self.count.calls.fetch_add(1, Ordering::SeqCst);
        let n = self.count.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.count.max.fetch_max(n, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(10));
        self.count.active.fetch_sub(1, Ordering::SeqCst);
        Ok(json!({"version":self.version,"input":i.payload}))
    }
}
fn version(sdk: &Sdk, name: &'static str, count: &Arc<Count>) {
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: name.into(),
        },
        Arc::new(VersionTransform {
            version: name,
            count: count.clone(),
        }),
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_two_pages_100_records_bounded_concurrency() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let sdk = Sdk::open(
        &db(&dir),
        Options {
            concurrency: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let count = Arc::new(Count::default());
    version(&sdk, "A", &count);
    sdk.activate_yaml(&yaml(&f.base, "A", true)).await.unwrap();
    // Make the registered schedule due without sleeping for a cron minute.
    let mut s = sdk
        .engine
        .rt
        .recurring_store
        .list()
        .await
        .unwrap()
        .pop()
        .unwrap();
    s.next_run_at = chrono::Utc::now() - chrono::Duration::seconds(1);
    sdk.engine.rt.recurring_store.save(s).await.unwrap();
    assert_eq!(sdk.tick().await.unwrap(), 1);
    assert_eq!(sdk.tick().await.unwrap(), 0);
    let mut workers = tokio::task::JoinSet::new();
    for n in 0..8 {
        let sdk = sdk.clone();
        workers.spawn(async move {
            for _ in 0..90 {
                sdk.process_once(&format!("w-{n}")).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
    }
    while let Some(result) = workers.join_next().await {
        result.unwrap();
    }
    drain(&sdk).await;
    let i = sdk.inspect().await.unwrap();
    assert_eq!(f.remote.polls.load(Ordering::SeqCst), 2);
    assert_eq!(
        i.jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("page"))
            .count(),
        2
    );
    assert_eq!(
        i.jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("record"))
            .count(),
        100
    );
    assert_eq!(
        i.jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("delivery"))
            .count(),
        200
    );
    assert_eq!(count.calls.load(Ordering::SeqCst), 100);
    assert_eq!(count.max.load(Ordering::SeqCst), 2);
    let requests = f.remote.requests.lock().unwrap();
    assert_eq!(requests.len(), 200);
    assert_eq!(
        requests.iter().map(|r| &r.1).collect::<HashSet<_>>().len(),
        200
    );
    assert!(
        !serde_json::to_string(&i)
            .unwrap()
            .contains("never-in-inspection")
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_b_retries_without_resending_a_or_rerunning_transform() {
    let f = fixture().await;
    f.remote.fail_b.store(1, Ordering::SeqCst);
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let sdk = Sdk::open(&path, Options::default()).unwrap();
    let count = Arc::new(Count::default());
    version(&sdk, "A", &count);
    sdk.activate_yaml(&yaml(&f.base, "A", false)).await.unwrap();
    let id = sdk
        .submit(
            "fixture",
            "sample",
            "event-1",
            "record-1",
            json!({"secret":"never-in-inspection"}),
        )
        .await
        .unwrap();
    assert_eq!(
        sdk.submit(
            "fixture",
            "sample",
            "event-1",
            "record-1",
            json!({"ignored":true})
        )
        .await
        .unwrap(),
        id
    );
    sdk.process_once("record").await.unwrap();
    sdk.process_once("first-delivery").await.unwrap();
    sdk.process_once("second-delivery").await.unwrap();
    assert_eq!(count.calls.load(Ordering::SeqCst), 1);
    drop(sdk);
    let sdk = Sdk::open(&path, Options::default()).unwrap();
    // No transform registered at restart: delivery must use already-durable output.
    drain(&sdk).await;
    assert_eq!(count.calls.load(Ordering::SeqCst), 1);
    let requests = f.remote.requests.lock().unwrap().clone();
    let a: Vec<_> = requests.iter().filter(|r| r.0 == "a").collect();
    let b: Vec<_> = requests.iter().filter(|r| r.0 == "b").collect();
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 2);
    assert_eq!(b[0].1, b[1].1);
    assert_eq!(b[0].2, b[1].2);
    let i = sdk.inspect().await.unwrap();
    assert_eq!(
        i.jobs
            .iter()
            .find(|j| j.destination.as_deref() == Some("b"))
            .unwrap()
            .failures,
        1
    );
}
#[tokio::test]
async fn revision_retention_invalid_reload_removal_and_missing_revision() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let count = Arc::new(Count::default());
    let sdk = Sdk::open(&path, Options::default()).unwrap();
    version(&sdk, "A", &count);
    version(&sdk, "B", &count);
    let a = sdk.activate_yaml(&yaml(&f.base, "A", true)).await.unwrap();
    let old = sdk
        .submit("fixture", "sample", "old", "r-old", json!(1))
        .await
        .unwrap();
    let b = sdk.activate_yaml(&yaml(&f.base, "B", true)).await.unwrap();
    assert_ne!(a.revision(), b.revision());
    assert!(sdk.activate_yaml("version: wrong").await.is_err());
    assert_eq!(
        sdk.active("fixture", "sample").unwrap().revision(),
        b.revision()
    );
    let new = sdk
        .submit("fixture", "sample", "new", "r-new", json!(2))
        .await
        .unwrap();
    drop(sdk);
    let sdk = Sdk::open(&path, Options::default()).unwrap();
    version(&sdk, "A", &count);
    version(&sdk, "B", &count);
    sdk.remove("fixture", "sample").await.unwrap();
    assert!(
        sdk.submit("fixture", "sample", "removed", "r", json!(3))
            .await
            .is_err()
    );
    assert!(
        sdk.engine
            .rt
            .recurring_store
            .list()
            .await
            .unwrap()
            .iter()
            .all(|s| !s.enabled)
    );
    drain(&sdk).await;
    let requests = f.remote.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests.iter().filter(|r| r.2["version"] == "A").count(), 2);
    assert_eq!(requests.iter().filter(|r| r.2["version"] == "B").count(), 2);
    let i = sdk.inspect().await.unwrap();
    assert_eq!(
        i.jobs
            .iter()
            .find(|j| j.id == old)
            .unwrap()
            .revision
            .as_deref(),
        Some(a.revision().0.as_str())
    );
    assert_eq!(
        i.jobs
            .iter()
            .find(|j| j.id == new)
            .unwrap()
            .revision
            .as_deref(),
        Some(b.revision().0.as_str())
    );
    sdk.activate(&b).await.unwrap();
    let missing = sdk
        .submit("fixture", "sample", "missing", "r", json!(4))
        .await
        .unwrap();
    sdk.engine
        .rt
        .job_store
        .session()
        .execute(
            "DELETE FROM dispositor_plan WHERE revision=?1",
            [&b.revision().0],
        )
        .unwrap();
    sdk.process_once("missing").await.unwrap();
    let j = sdk
        .engine
        .rt
        .job_store
        .get(&missing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(j.state, JobState::DeadLetter);
    assert_eq!(
        j.last_error.as_deref(),
        Some("missing or corrupt plan revision")
    );
}

// A hard process exit intentionally bypasses destructor/connection cleanup. The
// parent supplies the DB and a SQLite trigger at the exact publication boundary.
#[test]
fn subprocess_worker() {
    let Ok(path) = std::env::var("DISPOSITOR_CRASH_DB") else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        #[cfg(feature = "grapheme")]
        let sdk = if let Some(root) = std::env::var_os("DISPOSITOR_CRASH_BUNDLES") {
            combined::open(&path, std::path::Path::new(&root))
        } else {
            native_crash_sdk(&path)
        };
        #[cfg(not(feature = "grapheme"))]
        let sdk = native_crash_sdk(&path);
        let result = sdk.process_once("crash-worker").await;
        if std::env::var("DISPOSITOR_EXPECT_ABORT").is_ok() {
            assert!(result.is_err(), "{result:?}");
        } else {
            assert!(result.unwrap().is_some());
        }
        std::process::exit(86);
    });
}
fn native_crash_sdk(path: &str) -> Sdk {
    let sdk = Sdk::open(path, Options::default()).unwrap();
    echo(&sdk, "native-fixture");
    sdk
}
async fn crash_worker(path: &str, abort: bool) {
    crash_worker_with_bundles(path, abort, None).await;
}
async fn crash_worker_with_bundles(path: &str, abort: bool, root: Option<&std::path::Path>) {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "tests::subprocess_worker", "--nocapture"])
        .env("DISPOSITOR_CRASH_DB", path)
        .env_remove("DISPOSITOR_CRASH_BUNDLES")
        .env_remove("DISPOSITOR_EXPECT_ABORT");
    if let Some(root) = root {
        command.env("DISPOSITOR_CRASH_BUNDLES", root);
    }
    if abort {
        command.env("DISPOSITOR_EXPECT_ABORT", "1");
    }
    let status = tokio::task::spawn_blocking(move || command.status().unwrap())
        .await
        .unwrap();
    assert_eq!(status.code(), Some(86));
}
struct FutureClock;
impl Clock for FutureClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now() + chrono::Duration::seconds(60)
    }
}
fn recovered_runtime(path: &str) -> SqliteRuntime {
    let base = SqliteRuntime::open_path(path).unwrap();
    SqliteRuntime::with_dependencies(
        base.job_store.session(),
        Arc::new(FutureClock),
        base.id_generator(),
    )
}
fn recovered_sdk(path: &str) -> Sdk {
    Sdk::from_runtime(recovered_runtime(path), Options::default()).unwrap()
}
fn abort_completion(sdk: &Sdk, id: &str) {
    // SDK hashes and Stasis recurring IDs use only this restricted alphabet.
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-:".contains(&b))
    );
    sdk.engine.rt.job_store.session().execute(&format!("CREATE TRIGGER fail_completion BEFORE UPDATE ON runtime_job WHEN NEW.job_id='{id}' AND NEW.state='Succeeded' BEGIN SELECT RAISE(ABORT,'injected completion loss'); END"),[]).unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hard_restart_at_page_and_record_handoffs_no_lost_or_duplicate_logical_work() {
    let f = fixture().await;
    for stage in ["page", "record"] {
        for abort in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = db(&dir);
            let sdk = Sdk::open(&path, Options::default()).unwrap();
            echo(&sdk, "native-fixture");
            sdk.activate_yaml(&yaml(&f.base, "native-fixture", stage == "page"))
                .await
                .unwrap();
            let id = if stage == "page" {
                sdk.poll("fixture", "sample", "run").await.unwrap()
            } else {
                sdk.submit("fixture", "sample", "event", "record", json!({"id":1}))
                    .await
                    .unwrap()
            };
            if abort {
                abort_completion(&sdk, &id);
            }
            drop(sdk);
            crash_worker(&path, abort).await;
            let sdk = recovered_sdk(&path);
            echo(&sdk, "native-fixture");
            let before = sdk.inspect().await.unwrap();
            if abort {
                assert_eq!(before.jobs.len(), 1);
                assert_eq!(before.jobs[0].state, "Running");
                sdk.engine
                    .rt
                    .job_store
                    .session()
                    .execute("DROP TRIGGER fail_completion", [])
                    .unwrap();
            } else {
                assert_eq!(
                    before.jobs.iter().find(|j| j.id == id).unwrap().state,
                    "Succeeded"
                );
                assert_eq!(before.jobs.len(), if stage == "page" { 52 } else { 3 });
            }
            // Clock injection advances lease expiry without changing store rows or
            // waiting 30s. Recovery itself is exclusively the Stasis public API.
            sdk.engine.rt.recover_stale_now().await.unwrap();
            drain(&sdk).await;
            let after = sdk.inspect().await.unwrap();
            assert_eq!(after.jobs.len(), if stage == "page" { 302 } else { 3 });
            assert_eq!(
                after
                    .jobs
                    .iter()
                    .map(|j| &j.id)
                    .collect::<HashSet<_>>()
                    .len(),
                after.jobs.len()
            );
            assert_eq!(
                after
                    .jobs
                    .iter()
                    .filter(|j| j.kind.as_deref() == Some("record"))
                    .count(),
                if stage == "page" { 100 } else { 1 }
            );
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_accepted_local_commit_lost_reuses_key_but_is_at_least_once() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let sdk = Sdk::open(&path, Options::default()).unwrap();
    echo(&sdk, "native-fixture");
    sdk.activate_yaml(&yaml(&f.base, "native-fixture", false))
        .await
        .unwrap();
    sdk.submit("fixture", "sample", "event", "record", json!({"id":1}))
        .await
        .unwrap();
    sdk.process_once("transform").await.unwrap();
    // Queue order is deterministic by scheduled_at then id. Make only one
    // destination due by completing the first before faulting the remaining one.
    sdk.process_once("one-destination").await.unwrap();
    let i = sdk.inspect().await.unwrap();
    let pending = i
        .jobs
        .iter()
        .find(|j| j.kind.as_deref() == Some("delivery") && j.state == "Enqueued")
        .unwrap();
    let destination = pending.destination.clone().unwrap();
    abort_completion(&sdk, &pending.id);
    drop(sdk);
    crash_worker(&path, true).await;
    let accepted_before = f.remote.requests.lock().unwrap().len();
    assert_eq!(accepted_before, 2);
    let sdk = recovered_sdk(&path);
    sdk.engine
        .rt
        .job_store
        .session()
        .execute("DROP TRIGGER fail_completion", [])
        .unwrap();
    sdk.engine.rt.recover_stale_now().await.unwrap();
    drain(&sdk).await;
    let requests = f.remote.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    let repeated: Vec<_> = requests.iter().filter(|r| r.0 == destination).collect();
    assert_eq!(repeated.len(), 2);
    assert_eq!(repeated[0].1, repeated[1].1);
    assert_eq!(repeated[0].2, repeated[1].2);
    // Fixture logs raw accepted effects without deduplication: two actual effects.
    // A remote deduplicator can reduce that to one using the stable key.
    assert_eq!(
        repeated.iter().map(|r| &r.1).collect::<HashSet<_>>().len(),
        1
    );
}

#[tokio::test]
async fn bounded_intake_and_rejected_activation_leave_prior_live() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let sdk = Sdk::open(
        &db(&dir),
        Options {
            concurrency: 1,
            max_pending: 1,
            ..Default::default()
        },
    )
    .unwrap();
    echo(&sdk, "native-fixture");
    let a = sdk
        .activate_yaml(&yaml(&f.base, "native-fixture", false))
        .await
        .unwrap();
    let mut past: Value = serde_json::from_str(&yaml(&f.base, "native-fixture", true)).unwrap();
    past["poll"]["schedule"] = json!("0 0 0 1 1 * 2000");
    assert!(sdk.activate_yaml(&past.to_string()).await.is_err());
    assert_eq!(
        sdk.active("fixture", "sample").unwrap().revision(),
        a.revision()
    );

    assert!(
        sdk.activate_yaml(&yaml(&f.base, "unregistered-revision", false))
            .await
            .is_err()
    );
    assert_eq!(
        sdk.active("fixture", "sample").unwrap().revision(),
        a.revision()
    );
    sdk.submit("fixture", "sample", "event-1", "r", json!({}))
        .await
        .unwrap();
    assert!(
        sdk.submit("fixture", "sample", "event-2", "r", json!({}))
            .await
            .is_err()
    );
    assert_eq!(sdk.inspect().await.unwrap().jobs.len(), 1);
    // First-write-wins admission keys remain valid even at the high-watermark.
    assert!(
        sdk.submit("fixture", "sample", "event-1", "r", json!({}))
            .await
            .is_ok()
    );
    drain(&sdk).await;
}
#[tokio::test]
async fn transport_permanent_rejection_deadletters_presend_failure_retries_boundedly() {
    for (unreachable, expected_calls, error) in [
        (false, 1, "delivery permanent rejection"),
        (true, 0, "delivery pre-send connection failed"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let remote = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/reject", listener.local_addr().unwrap());
        let calls = remote.clone();
        let task = if unreachable {
            drop(listener);
            None
        } else {
            Some(tokio::spawn(async move {
                axum::serve(
                    listener,
                    Router::new().route(
                        "/reject",
                        post(move || {
                            let calls = calls.clone();
                            async move {
                                calls.fetch_add(1, Ordering::SeqCst);
                                StatusCode::FORBIDDEN
                            }
                        }),
                    ),
                )
                .await
                .unwrap()
            }))
        };
        let sdk = Sdk::open(&db(&dir), Options::default()).unwrap();
        echo(&sdk, "native-fixture");
        let mut docket: Value =
            serde_json::from_str(&yaml("http://unused.invalid", "native-fixture", false)).unwrap();
        docket["destinations"] = json!([{"id":"rejected","url":url}]);
        sdk.activate_yaml(&docket.to_string()).await.unwrap();
        sdk.submit(
            "fixture",
            "sample",
            "event",
            "r",
            json!({"sensitive":"not-logged"}),
        )
        .await
        .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            sdk.process_once("rejection").await.unwrap();
            let i = sdk.inspect().await.unwrap();
            if let Some(delivery) = i
                .jobs
                .iter()
                .find(|j| j.kind.as_deref() == Some("delivery") && j.state == "DeadLetter")
            {
                assert_eq!(delivery.error.as_deref(), Some(error));
                assert_eq!(delivery.completed_attempts, if unreachable { 3 } else { 1 });
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(remote.load(Ordering::SeqCst), expected_calls);
        if let Some(task) = task {
            task.abort();
        }
    }
}
#[test]
fn consumer_registration_does_not_keep_database_engine_alive() {
    let dir = tempfile::tempdir().unwrap();
    let sdk = Sdk::open(&db(&dir), Options::default()).unwrap();
    let weak = Arc::downgrade(&sdk.engine);
    drop(sdk);
    assert!(weak.upgrade().is_none());
}

#[cfg(feature = "grapheme")]
mod combined;
mod p05;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn minimum_capacity_drains_both_roots_and_continuations_after_reopen() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let open = || {
        let sdk = Sdk::open(
            &path,
            Options {
                max_pending: 12,
                ..Default::default()
            },
        )
        .unwrap();
        echo(&sdk, "A");
        sdk
    };
    let mut docket: Value = serde_json::from_str(&yaml(&f.base, "A", true)).unwrap();
    docket["poll"]["max_records_per_page"] = json!(10);
    docket["poll"]["url"] = json!(format!("{}/poll?small=1", f.base));
    let sdk = open();
    sdk.activate_yaml(&docket.to_string()).await.unwrap();
    let a = sdk.poll("fixture", "sample", "first-run").await.unwrap();
    let b = sdk.poll("fixture", "sample", "second-run").await.unwrap();
    assert_ne!(a, b);
    sdk.process_once("initial").await.unwrap();
    assert_eq!(f.remote.polls.load(Ordering::SeqCst), 1);
    drop(sdk);
    let sdk = open();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (left, right) = tokio::join!(sdk.process_once("left"), sdk.process_once("right"));
            if left.unwrap().is_none() && right.unwrap().is_none() {
                if sdk.engine.pending_intake().unwrap() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    })
    .await
    .expect("both admitted runs must drain");
    let jobs = sdk.inspect().await.unwrap().jobs;
    for run in [&a, &b] {
        let lineage: Vec<_> = jobs.iter().filter(|j| &j.correlation == run).collect();
        assert_eq!(lineage.len(), 62);
        assert!(lineage.iter().all(|j| j.state == "Succeeded"));
    }
    assert_eq!(f.remote.polls.load(Ordering::SeqCst), 4);
    assert_eq!(f.remote.requests.lock().unwrap().len(), 80);
}
