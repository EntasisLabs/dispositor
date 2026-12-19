//! Dev-only reliability lab. No production dependencies or alternate worker.
use super::*;
use stasis::ports::outbound::runtime::job_store::JobStore;
use std::io::Write;
mod generation;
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
    #[serde(default = "default_destinations")]
    destinations: Vec<String>,
    fault: Fault,
    expected: Vec<Delivery>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    id: String,
    amount: i64,
    #[serde(default)]
    company: String,
    #[serde(default)]
    contact: String,
    #[serde(default)]
    city: String,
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
    AppliedThenCrash,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
struct Delivery {
    destination: String,
    id: String,
    cents: i64,
    #[serde(default)]
    company: String,
    #[serde(default)]
    contact: String,
    #[serde(default)]
    city: String,
}
fn default_destinations() -> Vec<String> {
    vec!["a".into(), "b".into()]
}
impl Scenario {
    fn crash_gap(&self) -> bool {
        matches!(self.fault.kind, FaultKind::AppliedThenCrash)
    }
    fn require_virtual_supported(&self) {
        assert!(
            !self.crash_gap(),
            "applied_then_crash requires a real OS process"
        );
    }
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
        assert!((1..=100).contains(&s.pages.len()));
        assert!((1..=8).contains(&s.destinations.len()));
        assert_eq!(
            s.destinations.iter().collect::<BTreeSet<_>>().len(),
            s.destinations.len()
        );
        assert!(
            s.destinations
                .iter()
                .all(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_alphanumeric()))
        );
        assert!(s.pages.iter().all(|p| !p.is_empty() && p.len() <= 100));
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
        assert!(s.destinations.contains(&s.fault.destination));
        assert_eq!(s.expected, generation::ledger(self));
    }
    fn plan(&self, base: &str) -> String {
        json!({"version":1,"tenant":"lab","integration":"fanout","webhook":true,"transform":{"entrypoint":"cents","artifact_digest":"lab-v1"},"poll":{"url":format!("{base}/poll"),"schedule":"0 * * * * * *","max_pages":self.pages.len(),"max_records_per_page":self.pages.iter().map(Vec::len).max().unwrap()},"destinations":self.destinations.iter().map(|d|json!({"id":d,"url":format!("{base}/{d}")})).collect::<Vec<_>>()}).to_string()
    }
}
struct Cents;
impl contracts::Transform for Cents {
    fn invoke(
        &self,
        i: contracts::TransformInvocation,
    ) -> Result<Value, contracts::TransformFailure> {
        Ok(
            json!({"id": i.record_id, "cents":i.payload["amount"].as_i64().unwrap()*100,"company":i.payload["company"],"contact":i.payload["contact"],"city":i.payload["city"]}),
        )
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
        max_pending: 100_000,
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
#[derive(Default, Clone)]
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
    journal: Mutex<tempfile::NamedTempFile>,
}
async fn page(
    State(f): State<Arc<Fixture>>,
    Query(q): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    Json(page_value(&f, q.get("cursor").map(String::as_str)))
}
fn page_value(f: &Fixture, cursor: Option<&str>) -> Value {
    let index = cursor.map(|c| c.parse::<usize>().unwrap()).unwrap_or(0);
    f.observed.lock().unwrap().pages.push(index.to_string());
    json!({"records":f.scenario.pages[index].iter().map(|r|json!({"id":r.id,"payload":{"amount":r.amount,"company":r.company,"contact":r.contact,"city":r.city}})).collect::<Vec<_>>(),"next_cursor":(index+1<f.scenario.pages.len()).then(||(index+1).to_string())})
}
async fn sink(
    State(f): State<Arc<Fixture>>,
    Path(destination): Path<String>,
    h: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    let status = sink_value(&f, destination, &h, body);
    if status == StatusCode::ACCEPTED && f.scenario.crash_gap() {
        // The recipient journal is synced; do not send a response before the parent kills the child.
        std::future::pending::<()>().await;
    }
    status
}
fn sink_value(f: &Fixture, destination: String, h: &HeaderMap, body: Value) -> StatusCode {
    let key = h["Idempotency-Key"].to_str().unwrap().to_string();
    let delivery = Delivery {
        destination,
        id: body["id"].as_str().unwrap().into(),
        cents: body["cents"].as_i64().unwrap(),
        company: body["company"].as_str().unwrap().into(),
        contact: body["contact"].as_str().unwrap().into(),
        city: body["city"].as_str().unwrap().into(),
    };
    assert_eq!(
        body,
        json!({"id":delivery.id,"cents":delivery.cents,"company":delivery.company,"contact":delivery.contact,"city":delivery.city})
    );
    let ms = f.logical_ms.load(Ordering::SeqCst);
    let mut o = f.observed.lock().unwrap();
    let duplicate = if let Some(previous) = o.effects.get(&key) {
        assert_eq!(previous, &delivery);
        true
    } else {
        let mut journal = f.journal.lock().unwrap();
        writeln!(journal, "{}", json!([key, delivery])).unwrap();
        journal.as_file().sync_data().unwrap();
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
        if f.scenario.crash_gap() { 202 } else { 503 }
    } else {
        204
    };
    o.attempts.push(Attempt {
        delivery,
        key,
        status: if status == 202 { 0 } else { status },
        duplicate,
        logical_ms: ms,
    });
    o.timeline
        .push(json!({"event":"sink","elapsed_ms":f.start.elapsed().as_millis(),"status":if status == 202 {0} else {status}}));
    StatusCode::from_u16(status).unwrap()
}
fn read_journal(f: &Fixture) -> BTreeMap<String, Delivery> {
    let journal = std::fs::read_to_string(f.journal.lock().unwrap().path()).unwrap();
    let persisted: BTreeMap<String, Delivery> = journal
        .lines()
        .map(|l| serde_json::from_str::<(String, Delivery)>(l).unwrap())
        .collect();
    assert_eq!(journal.lines().count(), persisted.len());
    persisted
}
fn new_fixture(s: Scenario) -> Arc<Fixture> {
    Arc::new(Fixture {
        scenario: s,
        logical_ms: AtomicI64::new(0),
        observed: Mutex::default(),
        start: Instant::now(),
        journal: Mutex::new(tempfile::NamedTempFile::new().unwrap()),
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
    assert_eq!(
        o.pages,
        (0..s.pages.len())
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
    );
    assert!(i.next_after.is_none());
    assert!(
        i.jobs.iter().all(|j| j.state == "Succeeded"),
        "nonterminal durable jobs: {:?}",
        i.states_on_page
    );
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
        assert!(expected.binary_search(&a.delivery).is_ok());
        assert_eq!(o.effects.get(&a.key), Some(&a.delivery));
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
        .filter(|a| a.status == if s.crash_gap() { 0 } else { 503 })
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
async fn inspect_all(sdk: &Sdk) -> Inspection {
    let mut all = sdk.inspect().await.unwrap();
    while let Some(after) = all.next_after.take() {
        let next = sdk
            .inspect_ops(ops::InspectionQuery {
                after: Some(&after),
                ..Default::default()
            })
            .await
            .unwrap();
        all.jobs.extend(next.jobs);
        all.next_after = next.next_after;
        for (state, count) in next.states_on_page {
            *all.states_on_page.entry(state).or_default() += count;
        }
    }
    all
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
    s.require_virtual_supported();
    *f.observed.lock().unwrap() = Observed::default();
    *f.journal.lock().unwrap() = tempfile::NamedTempFile::new().unwrap();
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
    for _ in
        0..(s.expected.len() + s.pages.iter().map(Vec::len).sum::<usize>() + s.pages.len() + 100)
    {
        let processed = sdk.process_once("lab-worker").await.unwrap();
        steps.push(json!([clock.elapsed_ms(), processed]));
        if processed.is_none() && sdk.engine.pending_intake().unwrap() == 0 {
            break;
        }
        if processed.is_none() {
            clock.advance_ms(s.fault.recover_at_ms);
            f.logical_ms.store(clock.elapsed_ms(), Ordering::SeqCst);
        }
    }
    let i = inspect_all(&sdk).await;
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
    let phase = std::env::var("DISPOSITOR_LAB_CHILD_PHASE").unwrap();
    let crash = phase == "crash" || phase == "gap";
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let sdk = Sdk::open(
                &path,
                Options {
                    concurrency: if crash { 1 } else { 2 },
                    ..options()
                },
            )
            .unwrap();
            register(&sdk);
            let ready = std::path::PathBuf::from(format!(
                "{path}.{}.ready",
                std::env::var("DISPOSITOR_LAB_CHILD_PHASE").unwrap()
            ));
            let go = ready.with_extension("go");
            std::fs::write(&ready, std::process::id().to_string()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(240);
            while !go.exists() {
                assert!(Instant::now() < deadline, "parent release deadline");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let lane = |index| {
                let sdk = sdk.clone();
                async move {
                    let worker = format!("lab-process-{}-{index}", std::process::id());
                    loop {
                        let processed = sdk.process_once(&worker).await.unwrap();
                        if let Some(id) = processed {
                            let job = sdk.engine.rt.job_store.get(&id).await.unwrap().unwrap();
                            if crash
                                && job.attempts > 0
                                && job.state == stasis::domain::runtime::job::JobState::Enqueued
                            {
                                std::process::exit(86);
                            }
                            assert_ne!(
                                job.state,
                                stasis::domain::runtime::job::JobState::DeadLetter
                            );
                        } else {
                            if !crash && sdk.engine.pending_intake().unwrap() == 0 {
                                return;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        assert!(Instant::now() < deadline, "worker deadline");
                    }
                }
            };
            if crash {
                lane(0).await;
            } else {
                tokio::join!(lane(0), lane(1));
            }
        });
}
#[cfg(target_os = "linux")]
async fn child(
    path: &str,
    phase: &str,
    event: impl Fn(&str),
    fixture: &Fixture,
) -> std::process::ExitStatus {
    // Guard ensures cancellation/panic never leaves our disposable child running.
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let ready = std::path::PathBuf::from(format!("{path}.{phase}.ready"));
    let go = std::path::PathBuf::from(format!("{path}.{phase}.go"));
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
    let deadline = Instant::now() + Duration::from_secs(250);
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
        if released
            && phase == "gap"
            && fixture
                .observed
                .lock()
                .unwrap()
                .attempts
                .iter()
                .any(|a| a.status == 0)
        {
            event("recipient-accepted-response-withheld");
            child.0.kill().unwrap();
            return child.0.wait().unwrap();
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
    artifact(&format!("{name}.scenario.json"), &json!(s));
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
    if s.crash_gap() {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(child(path, "gap", &event, &f).await.signal(), Some(9));
        event("killed-before-response");
    } else {
        assert_eq!(child(path, "crash", &event, &f).await.code(), Some(86));
        event("crashed-after-retryable-settlement");
    }
    let sdk = Sdk::open(path, options()).unwrap();
    let before = inspect_all(&sdk).await;
    if s.crash_gap() {
        let key = f
            .observed
            .lock()
            .unwrap()
            .attempts
            .iter()
            .find(|a| a.status == 0)
            .unwrap()
            .key
            .clone();
        let job = before.jobs.iter().find(|j| j.id == key).unwrap();
        assert_eq!(job.state, "Running");
        assert_eq!(job.completed_attempts, 0);
        assert_eq!(job.failures, 0);
    } else {
        assert!(
            before
                .jobs
                .iter()
                .any(|j| j.failures == 1 && j.state == "Enqueued")
        );
    }
    artifact(&format!("{name}.crash-checkpoint.json"), &json!(before));
    drop(sdk);
    // Translate virtual recovery boundary to an elapsed-time barrier. The
    // worker may take longer on a loaded machine, but it cannot heal early.
    let recover_at = Duration::from_millis(s.fault.recover_at_ms as u64);
    tokio::time::sleep(recover_at.saturating_sub(f.start.elapsed())).await;
    f.logical_ms.store(s.fault.recover_at_ms, Ordering::SeqCst);
    event("heal-and-restart");
    // Rebuild recipient idempotency index from the durable journal before recovery.
    let persisted = read_journal(&f);
    {
        let mut observed = f.observed.lock().unwrap();
        assert_eq!(observed.effects, persisted);
        observed.effects = persisted;
    }
    assert!(child(path, "recover", &event, &f).await.success());
    event("worker-drained");
    let sdk = Sdk::open(path, options()).unwrap();
    let i = inspect_all(&sdk).await;
    let o = f.observed.lock().unwrap();
    artifact(
        name,
        &json!({"scenario":s,"inspection":i,"before_crash":before,"attempts":o.attempts,"timeline":o.timeline,"elapsed_ms":f.start.elapsed().as_millis(),"db_bytes":std::fs::metadata(&db).unwrap().len()}),
    );
    let persisted = read_journal(&f);
    assert_eq!(persisted, o.effects);
    artifact(&format!("{name}.recipient.json"), &json!(persisted));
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

#[tokio::test]
async fn oracle_rejects_corruption() {
    let s: Scenario = serde_json::from_str(include_str!("scenario.json")).unwrap();
    let (f, base, task) = fixture(s.clone()).await;
    let clock = Arc::new(VirtualClock::default());
    let sdk = Sdk::from_runtime(
        SqliteRuntime::with_dependencies(
            SqliteRuntime::open_memory().unwrap().job_store.session(),
            clock.clone(),
            Arc::new(AtomicIdGenerator::new(s.seed)),
        ),
        options(),
    )
    .unwrap();
    admit(&sdk, &s, &base).await;
    for _ in 0..100 {
        if sdk.process_once("oracle").await.unwrap().is_none() {
            if sdk.engine.pending_intake().unwrap() == 0 {
                break;
            }
            clock.advance_ms(s.fault.recover_at_ms);
            f.logical_ms.store(clock.elapsed_ms(), Ordering::SeqCst);
        }
    }
    let mut i = inspect_all(&sdk).await;
    let o = f.observed.lock().unwrap().clone();
    reconcile(&s, &o, &i);
    for corruption in 0..4 {
        let mut bad = o.clone();
        let key = bad.effects.keys().next().unwrap().clone();
        match corruption {
            0 => {
                bad.effects.remove(&key);
            }
            1 => {
                bad.effects.get_mut(&key).unwrap().cents += 1;
            }
            2 => {
                bad.effects
                    .insert("unexpected".into(), bad.effects[&key].clone());
            }
            _ => {
                bad.attempts.push(bad.attempts[0].clone());
            }
        }
        assert!(std::panic::catch_unwind(|| reconcile(&s, &bad, &i)).is_err());
    }
    i.jobs[0].state = "Enqueued".into();
    assert!(std::panic::catch_unwind(|| reconcile(&s, &o, &i)).is_err());
    task.abort();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn real_process_acceptance_gap() {
    let mut s: Scenario = serde_json::from_str(include_str!("scenario.json")).unwrap();
    s.fault.kind = FaultKind::AppliedThenCrash;
    assert!(std::panic::catch_unwind(|| s.require_virtual_supported()).is_err());
    process_run(s, "acceptance-gap.json").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn concurrent_isolated_process_campaigns() {
    let a = generation::generate(80, 13, 5, 2);
    let b = generation::generate(81, 13, 5, 2);
    tokio::join!(
        process_run(a, "concurrent-a.json"),
        process_run(b, "concurrent-b.json")
    );
}
