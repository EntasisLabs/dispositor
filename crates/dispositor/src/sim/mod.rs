//! Dev-only reliability lab. No production dependencies or alternate worker.
use super::*;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use stasis::{
    application::runtime::sqlite_runtime::SqliteRuntime,
    infrastructure::runtime::atomic_id_generator::AtomicIdGenerator,
    ports::outbound::runtime::clock::Clock,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Scenario {
    version: u8,
    seed: u64,
    run: String,
    pages: Vec<Vec<Record>>,
    fault: Fault,
    expected: Vec<Delivery>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    id: String,
    amount: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fault {
    kind: FaultKind,
    destination: String,
    record: String,
    active_at_ms: i64,
    recover_at_ms: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FaultKind {
    #[serde(rename = "applied_then_503")]
    AppliedThen503,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
struct Delivery {
    destination: String,
    id: String,
    cents: i64,
}
impl Scenario {
    fn load() -> Self {
        let text = std::env::var_os("DISPOSITOR_SIM_SCENARIO")
            .map(|p| std::fs::read_to_string(p).unwrap())
            .unwrap_or_else(|| include_str!("scenario.json").into());
        let s: Self = serde_json::from_str(&text).unwrap();
        s.validate();
        s
    }
    fn validate(&self) {
        let s = self;
        assert_eq!(s.version, 1);
        assert_eq!(s.pages.len(), 2);
        assert!(s.pages.iter().all(|p| !p.is_empty() && p.len() <= 2));
        assert_eq!(s.fault.active_at_ms, 0);
        assert!((1000..=5000).contains(&s.fault.recover_at_ms));
        assert_eq!(
            s.fault.recover_at_ms % 1000,
            0,
            "Stasis simulation clock uses whole seconds"
        );
        assert_eq!(
            s.expected.iter().collect::<BTreeSet<_>>().len(),
            s.expected.len()
        );
        let records = s.pages.iter().flatten().collect::<Vec<_>>();
        assert_eq!(records.len(), 3);
        assert_eq!(
            records.iter().map(|r| &r.id).collect::<BTreeSet<_>>().len(),
            records.len()
        );
        assert!(
            records
                .iter()
                .all(|r| !r.id.is_empty() && r.amount.checked_mul(100).is_some())
        );
        assert!(records.iter().any(|r| r.id == s.fault.record));
        assert!(matches!(s.fault.destination.as_str(), "a" | "b"));
        assert_eq!(s.expected.len(), 6);
    }
    fn plan(&self, base: &str) -> String {
        json!({"version":1,"tenant":"lab","integration":"fanout","webhook":true,"transform":{"entrypoint":"cents","artifact_digest":"lab-v1"},"poll":{"url":format!("{base}/poll"),"schedule":"0 * * * * * *","max_pages":2,"max_records_per_page":2},"destinations":[{"id":"a","url":format!("{base}/a")},{"id":"b","url":format!("{base}/b")}]}).to_string()
    }
}
struct Cents;
impl contracts::Transform for Cents {
    fn invoke(
        &self,
        i: contracts::TransformInvocation,
    ) -> Result<Value, contracts::TransformFailure> {
        Ok(json!({"id": i.record_id, "cents":i.payload["amount"].as_i64().unwrap()*100}))
    }
}
fn register(sdk: &Sdk) {
    sdk.register_transform(
        contracts::ResolvedTransform {
            entrypoint: "cents".into(),
            artifact_digest: "lab-v1".into(),
        },
        Arc::new(Cents),
    )
    .unwrap();
}
fn options() -> Options {
    Options {
        concurrency: 1,
        ..Default::default()
    }
}
const EPOCH_MS: i64 = 1_893_456_000_000;
trait LabClock: Clock + 'static {
    fn advance_ms(&self, ms: i64);
    fn elapsed_ms(&self) -> i64 {
        self.now().timestamp_millis() - EPOCH_MS
    }
}
#[derive(Default)]
struct VirtualClock(AtomicI64);
impl Clock for VirtualClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(EPOCH_MS + self.0.load(Ordering::SeqCst)).unwrap()
    }
}
impl LabClock for VirtualClock {
    fn advance_ms(&self, ms: i64) {
        assert!(ms > 0);
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}
#[derive(Clone, Debug, Serialize)]
struct Attempt {
    delivery: Delivery,
    key: String,
    status: u16,
    duplicate: bool,
    logical_ms: i64,
}
#[derive(Default)]
struct Observed {
    pages: Vec<String>,
    attempts: Vec<Attempt>,
    effects: BTreeMap<String, Delivery>,
    timeline: Vec<Value>,
}
struct Fixture {
    scenario: Scenario,
    logical_ms: AtomicI64,
    observed: Mutex<Observed>,
    start: Instant,
}
async fn page(
    State(f): State<Arc<Fixture>>,
    Query(q): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    Json(page_value(&f, q.get("cursor").map(String::as_str)))
}
fn page_value(f: &Fixture, cursor: Option<&str>) -> Value {
    let (index, label) = match cursor {
        None => (0, "first"),
        Some("second") => (1, "second"),
        other => panic!("unexpected cursor {other:?}"),
    };
    f.observed.lock().unwrap().pages.push(label.into());
    json!({"records":f.scenario.pages[index].iter().map(|r|json!({"id":r.id,"payload":{"amount":r.amount}})).collect::<Vec<_>>(),"next_cursor":if index==0{Some("second")}else{None}})
}
async fn sink(
    State(f): State<Arc<Fixture>>,
    Path(destination): Path<String>,
    h: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    sink_value(&f, destination, &h, body)
}
fn sink_value(f: &Fixture, destination: String, h: &HeaderMap, body: Value) -> StatusCode {
    let key = h["Idempotency-Key"].to_str().unwrap().to_string();
    let delivery = Delivery {
        destination,
        id: body["id"].as_str().unwrap().into(),
        cents: body["cents"].as_i64().unwrap(),
    };
    assert_eq!(body, json!({"id":delivery.id,"cents":delivery.cents}));
    let ms = f.logical_ms.load(Ordering::SeqCst);
    let mut o = f.observed.lock().unwrap();
    let duplicate = if let Some(previous) = o.effects.get(&key) {
        assert_eq!(previous, &delivery);
        true
    } else {
        o.effects.insert(key.clone(), delivery.clone());
        false
    };
    // Deliberately non-transactional response: effect committed even though a
    // retryable HTTP rejection is returned. Sink deduplicates by wire key.
    let fault = &f.scenario.fault;
    let status = if delivery.destination == fault.destination
        && delivery.id == fault.record
        && ms >= fault.active_at_ms
        && ms < fault.recover_at_ms
    {
        503
    } else {
        204
    };
    o.attempts.push(Attempt {
        delivery,
        key,
        status,
        duplicate,
        logical_ms: ms,
    });
    o.timeline
        .push(json!({"event":"sink","elapsed_ms":f.start.elapsed().as_millis(),"status":status}));
    StatusCode::from_u16(status).unwrap()
}
fn new_fixture(s: Scenario) -> Arc<Fixture> {
    Arc::new(Fixture {
        scenario: s,
        logical_ms: AtomicI64::new(0),
        observed: Mutex::default(),
        start: Instant::now(),
    })
}
async fn fixture(s: Scenario) -> (Arc<Fixture>, String, tokio::task::JoinHandle<()>) {
    let f = new_fixture(s);
    let app = Router::new()
        .route("/poll", get(page))
        .route("/{destination}", post(sink))
        .with_state(f.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (f, base, task)
}
async fn admit(sdk: &Sdk, s: &Scenario, base: &str) {
    register(sdk);
    sdk.activate_yaml(&s.plan(base)).await.unwrap();
    let a = sdk.poll("lab", "fanout", &s.run).await.unwrap();
    assert_eq!(a, sdk.poll("lab", "fanout", &s.run).await.unwrap());
}
fn reconcile(s: &Scenario, o: &Observed, i: &Inspection) -> Value {
    let mut expected = s.expected.clone();
    expected.sort();
    let mut effects = o.effects.values().cloned().collect::<Vec<_>>();
    effects.sort();
    assert_eq!(
        effects, expected,
        "sink effects: loss, unexpected output or duplicate logical effect"
    );
    assert_eq!(o.pages, ["first", "second"]);
    assert!(i.next_after.is_none());
    assert!(i.jobs.iter().all(|j| j.state == "Succeeded"), "{i:?}");
    let delivery_jobs = i
        .jobs
        .iter()
        .filter(|j| j.kind.as_deref() == Some("delivery"))
        .collect::<Vec<_>>();
    assert_eq!(delivery_jobs.len(), expected.len());
    assert_eq!(
        i.jobs.len(),
        expected.len() + s.pages.iter().map(Vec::len).sum::<usize>() + s.pages.len()
    );
    assert_eq!(
        i.jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("page"))
            .count(),
        s.pages.len()
    );
    // The public projection redacts source IDs. Join the actual sink wire
    // idempotency key to the durable delivery job, not a reimplementation of
    // Dispositor's key derivation.
    let mut records = BTreeMap::new();
    for j in delivery_jobs {
        let effect = o
            .effects
            .get(&j.id)
            .expect("delivery job without observed effect");
        assert_eq!(j.destination.as_deref(), Some(effect.destination.as_str()));
        let record = j.record.as_ref().unwrap();
        if let Some(prior) = records.insert(record.clone(), effect.id.clone()) {
            assert_eq!(prior, effect.id);
        }
        assert_eq!(
            j.failures,
            u32::from(effect.destination == s.fault.destination && effect.id == s.fault.record)
        );
        assert_eq!(j.completed_attempts, 1 + j.failures as usize);
    }
    assert_eq!(records.len(), s.pages.iter().map(Vec::len).sum::<usize>());
    assert_eq!(
        records.values().collect::<BTreeSet<_>>().len(),
        records.len()
    );
    for j in i
        .jobs
        .iter()
        .filter(|j| j.kind.as_deref() == Some("record"))
    {
        assert!(records.contains_key(&j.id));
    }
    let mut counts = BTreeMap::new();
    for a in &o.attempts {
        assert!(expected.contains(&a.delivery));
        *counts.entry(a.delivery.clone()).or_insert(0) += 1;
    }
    for d in &expected {
        assert_eq!(
            counts.get(d),
            Some(
                &if d.destination == s.fault.destination && d.id == s.fault.record {
                    2
                } else {
                    1
                }
            )
        );
    }
    let failed = o
        .attempts
        .iter()
        .filter(|a| a.status == 503)
        .collect::<Vec<_>>();
    assert_eq!(failed.len(), 1);
    let retries = o
        .attempts
        .iter()
        .filter(|a| a.duplicate)
        .collect::<Vec<_>>();
    assert_eq!(retries.len(), 1);
    assert_eq!(failed[0].key, retries[0].key);
    assert_eq!(retries[0].status, 204);
    assert!(retries[0].logical_ms >= s.fault.recover_at_ms);
    let mut jobs = i
        .jobs
        .iter()
        .map(|j| {
            json!([
                j.kind,
                j.record.as_ref().map(|r| &records[r]),
                j.destination,
                j.state,
                j.failures,
                j.outcomes
            ])
        })
        .collect::<Vec<_>>();
    jobs.sort_by_key(Value::to_string);
    // Exclude URL-dependent revision and job hashes; preserve logical identities,
    // retry evidence and order of observed wire attempts.
    json!({"seed":s.seed,"pages":o.pages,"attempts":o.attempts.iter().map(|a|json!([a.delivery,a.status,a.duplicate,a.logical_ms])).collect::<Vec<_>>(),"jobs":jobs})
}
fn artifact(name: &str, value: &Value) {
    if let Some(dir) = std::env::var_os("DISPOSITOR_SIM_ARTIFACTS") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), serde_json::to_vec_pretty(value).unwrap()).unwrap();
    }
}
async fn virtual_run(
    s: Scenario,
    f: &Arc<Fixture>,
    base: &str,
    name: &str,
    clock: Arc<impl LabClock>,
) -> Value {
    *f.observed.lock().unwrap() = Observed::default();
    f.logical_ms.store(0, Ordering::SeqCst);
    assert_eq!(clock.elapsed_ms(), 0);
    let rt = SqliteRuntime::with_dependencies(
        SqliteRuntime::open_memory().unwrap().job_store.session(),
        clock.clone(),
        Arc::new(AtomicIdGenerator::new(s.seed)),
    );
    let sdk = Sdk::from_runtime(rt, options()).unwrap();
    admit(&sdk, &s, base).await;
    let mut steps = Vec::new();
    for _ in 0..100 {
        let processed = sdk.process_once("lab-worker").await.unwrap();
        let i = sdk.inspect().await.unwrap();
        steps.push(json!([clock.elapsed_ms(), i.states_on_page]));
        if i.jobs.iter().all(|j| j.state == "Succeeded") {
            break;
        }
        if processed.is_none() {
            clock.advance_ms(s.fault.recover_at_ms);
            f.logical_ms.store(clock.elapsed_ms(), Ordering::SeqCst);
        }
    }
    let i = sdk.inspect().await.unwrap();
    let o = f.observed.lock().unwrap();
    artifact(
        name,
        &json!({"scenario":s,"inspection":i,"attempts":o.attempts,"timeline":o.timeline,"steps":steps}),
    );
    json!({"trace":reconcile(&s,&o,&i),"steps":steps})
}
#[tokio::test]
async fn serial_http_virtual_clock_smoke() {
    replay(|| Arc::new(VirtualClock::default())).await;
}
async fn replay<C: LabClock>(new_clock: impl Fn() -> Arc<C>) -> Value {
    let s = Scenario::load();
    let (f, base, task) = fixture(s.clone()).await;
    let a = virtual_run(s.clone(), &f, &base, "virtual-a.json", new_clock()).await;
    let b = virtual_run(s, &f, &base, "virtual-b.json", new_clock()).await;
    task.abort();
    artifact("normalized.json", &a);
    assert_eq!(a, b);
    a
}

// Same test executable, no production process or executable configuration.
#[cfg(target_os = "linux")]
#[test]
fn worker_process() {
    let Ok(path) = std::env::var("DISPOSITOR_LAB_CHILD_DB") else {
        return;
    };
    let crash = std::env::var("DISPOSITOR_LAB_CHILD_PHASE").unwrap() == "crash";
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let sdk = Sdk::open(&path, options()).unwrap();
            register(&sdk);
            let ready = std::path::PathBuf::from(format!("{path}.ready"));
            let go = std::path::PathBuf::from(format!("{path}.go"));
            std::fs::write(&ready, std::process::id().to_string()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(20);
            while !go.exists() {
                assert!(Instant::now() < deadline, "parent release deadline");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            loop {
                sdk.process_once("lab-process").await.unwrap();
                let i = sdk.inspect().await.unwrap();
                if crash
                    && i.jobs
                        .iter()
                        .any(|j| j.kind.as_deref() == Some("delivery") && j.failures > 0)
                {
                    // No SDK/SQLite destructor cleanup; parent checks exact exit.
                    std::process::exit(86);
                }
                assert!(!i.jobs.iter().any(|j| j.state == "DeadLetter"), "{i:?}");
                if !crash && i.jobs.iter().all(|j| j.state == "Succeeded") {
                    return;
                }
                assert!(Instant::now() < deadline, "worker deadline: {i:?}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
}
#[cfg(target_os = "linux")]
async fn child(path: &str, phase: &str, event: impl Fn(&str)) -> std::process::ExitStatus {
    // Guard ensures cancellation/panic never leaves our disposable child running.
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let ready = std::path::PathBuf::from(format!("{path}.ready"));
    let go = std::path::PathBuf::from(format!("{path}.go"));
    for p in [&ready, &go] {
        if p.exists() {
            std::fs::remove_file(p).unwrap();
        }
    }
    let mut child = Child(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "sim::worker_process", "--nocapture"])
            .env("DISPOSITOR_LAB_CHILD_DB", path)
            .env("DISPOSITOR_LAB_CHILD_PHASE", phase)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut released = false;
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(released, "child exited before readiness: {status}");
            return status;
        }
        if !released && ready.exists() {
            let pid = std::fs::read_to_string(&ready).unwrap();
            // A file may be visible before its write completes.
            if pid == child.0.id().to_string() {
                event(&format!("{phase}-ready-pid-{pid}"));
                std::fs::write(&go, "go").unwrap();
                released = true;
            }
        }
        assert!(Instant::now() < deadline, "child {phase} timed out");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
#[cfg(target_os = "linux")]
#[tokio::test]
async fn real_process_restart() {
    process_run(Scenario::load(), "real-process.json").await;
}
#[cfg(target_os = "linux")]
async fn process_run(s: Scenario, name: &str) -> Value {
    s.validate();
    let (f, base, task) = fixture(s.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("lab.sqlite");
    let path = db.to_str().unwrap();
    let sdk = Sdk::open(path, options()).unwrap();
    admit(&sdk, &s, &base).await;
    drop(sdk);
    let event = |label: &str| {
        f.observed
            .lock()
            .unwrap()
            .timeline
            .push(json!({"event":label,"elapsed_ms":f.start.elapsed().as_millis()}))
    };
    event("start-worker");
    assert_eq!(child(path, "crash", &event).await.code(), Some(86));
    event("crashed-after-retryable-settlement");
    let sdk = Sdk::open(path, options()).unwrap();
    let before = sdk.inspect().await.unwrap();
    assert!(
        before
            .jobs
            .iter()
            .any(|j| j.failures == 1 && j.state == "Enqueued")
    );
    drop(sdk);
    // Translate virtual recovery boundary to an elapsed-time barrier. The
    // worker may take longer on a loaded machine, but it cannot heal early.
    let recover_at = Duration::from_millis(s.fault.recover_at_ms as u64);
    tokio::time::sleep(recover_at.saturating_sub(f.start.elapsed())).await;
    f.logical_ms.store(s.fault.recover_at_ms, Ordering::SeqCst);
    event("heal-and-restart");
    assert!(child(path, "recover", &event).await.success());
    event("worker-drained");
    let sdk = Sdk::open(path, options()).unwrap();
    let i = sdk.inspect().await.unwrap();
    let o = f.observed.lock().unwrap();
    artifact(
        name,
        &json!({"scenario":s,"inspection":i,"before_crash":before,"attempts":o.attempts,"timeline":o.timeline}),
    );
    let projection = reconcile(&s, &o, &i);
    task.abort();
    artifact(&format!("{name}.projection.json"), &projection);
    projection
}

#[test]
fn unsupported_scenario_fields_and_faults_rejected() {
    let mut s: Value = serde_json::from_str(include_str!("scenario.json")).unwrap();
    s["fault"]["kind"] = json!("lost_ack_sql");
    assert!(serde_json::from_value::<Scenario>(s.clone()).is_err());
    s["fault"]["kind"] = json!("applied_then_503");
    s["fault"]["ignored"] = json!(true);
    assert!(serde_json::from_value::<Scenario>(s).is_err());
}
