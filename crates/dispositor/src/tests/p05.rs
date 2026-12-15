use super::*;
use chrono::{DateTime, TimeZone, Utc};
use contracts::keryx::{ReceiverBinding, compile_yaml, lower_poller};
use std::sync::atomic::AtomicI64;
use tokio::sync::{Notify, Semaphore};

struct ManualClock(AtomicI64);
impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        Utc.timestamp_opt(self.0.load(Ordering::SeqCst), 0).unwrap()
    }
}
impl ManualClock {
    fn set(&self, offset: i64) {
        self.0.store(EPOCH + offset, Ordering::SeqCst);
    }
}
const EPOCH: i64 = 1_893_456_000; // 2030-01-01 00:00:00 UTC.

struct PinnedEcho;
impl Transform for PinnedEcho {
    fn invoke(&self, call: TransformInvocation) -> Result<Value, TransformFailure> {
        NativeEcho.invoke(call)
    }
}
impl DurableTransform for PinnedEcho {
    fn verify(&self, _: &ResolvedTransform) -> Result<(), TransformFailure> {
        Ok(())
    }
    fn verify_pinned_wasm(
        &self,
        _: &ResolvedTransform,
    ) -> Result<Vec<WasmCapability>, TransformFailure> {
        Ok(vec![WasmCapability {
            module: "test-backend".into(),
            wasm_digest: format!("sha256:{}", "b".repeat(64)),
            operations: ["echo".into()].into(),
        }])
    }
}
fn open(path: &str, clock: Arc<ManualClock>) -> Sdk {
    let base = SqliteRuntime::open_path(path).unwrap();
    let rt = SqliteRuntime::with_dependencies(base.job_store.session(), clock, base.id_generator());
    Sdk::from_runtime_inner(rt, Options::default(), Some(Arc::new(PinnedEcho))).unwrap()
}

fn plan(base: &str, timeout: u32) -> IntegrationPlan {
    let declaration = compile_yaml(&format!(
        "name: sample\nversion: 1.0.0\ntype: poller\nplugin_location: inert.dll\n\
        scheduler:\n  cron_expression: '* * * * *'\n  timezone: UTC\n  server:\n    name: fixture\n    address: {base}/poll\n    timeout_seconds: {timeout}\n\
        forwarding:\n  destinations:\n    - {{name: sink, type: http, url: '{base}/sink', method: POST}}\n"
    )).unwrap();
    lower_poller(
        &declaration,
        Some(&ReceiverBinding {
            version: 1,
            tenant: "fixture".into(),
            entrypoint: "echo".into(),
            bundle_digest: format!("sha256:{}", "a".repeat(64)),
        }),
    )
    .unwrap()
}

#[tokio::test]
async fn sdk_poller_activation_and_resume_still_report_inline_projection_errors() {
    let dir = tempfile::tempdir().unwrap();
    let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
    let candidate = plan("http://127.0.0.1:1", 1);
    let session = sdk.engine.rt.job_store.session();
    session
        .execute(
            "CREATE TRIGGER fail_projection BEFORE INSERT ON runtime_recurring
             BEGIN SELECT RAISE(ABORT, 'synthetic projection failure'); END;",
            [],
        )
        .unwrap();
    assert!(sdk.activate_keryx_poller(&candidate, true).await.is_err());
    assert_eq!(
        sdk.active_revisions().unwrap(),
        [candidate.revision().0.clone()]
    );
    assert!(sdk.resume_single_keryx_poller().await.is_err());
    sdk.verify_retained_keryx_poller().await.unwrap();
    session.execute("DROP TRIGGER fail_projection", []).unwrap();
    sdk.resume_single_keryx_poller().await.unwrap();
}

struct Source {
    calls: AtomicUsize,
    arrival: Notify,
    gate: Semaphore,
    sink: AtomicUsize,
}
async fn source(State(s): State<Arc<Source>>) -> Json<Value> {
    s.calls.fetch_add(1, Ordering::SeqCst);
    s.arrival.notify_one();
    s.gate.acquire().await.unwrap().forget();
    Json(json!({"records": [{"id":"one","payload":{"n":1}},{"id":"two","payload":{"n":2}}]}))
}
async fn sink(State(s): State<Arc<Source>>) -> StatusCode {
    s.sink.fetch_add(1, Ordering::SeqCst);
    StatusCode::NO_CONTENT
}
async fn fixture(permits: usize) -> (Arc<Source>, String, tokio::task::JoinHandle<()>) {
    let s = Arc::new(Source {
        calls: 0.into(),
        arrival: Notify::new(),
        gate: Semaphore::new(permits),
        sink: 0.into(),
    });
    let router = Router::new()
        .route("/poll", get(source))
        .route("/sink", post(sink))
        .with_state(s.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    (
        s,
        base,
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        }),
    )
}

#[tokio::test]
async fn compiled_poller_utc_misfire_restart_and_overlap() {
    let (source, base, server) = fixture(0).await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let clock = Arc::new(ManualClock(EPOCH.into()));
    let candidate = plan(&base, 10);
    let sdk = open(&path, clock.clone());
    sdk.activate_keryx_poller(&candidate, true).await.unwrap();
    clock.set(59);
    assert_eq!(sdk.tick().await.unwrap(), 0);
    clock.set(190); // 3 missed minute boundaries coalesce to one run.
    assert_eq!(sdk.tick().await.unwrap(), 1);
    drop(sdk);
    let sdk = open(&path, clock.clone());
    sdk.resume_single_keryx_poller().await.unwrap();
    assert_eq!(sdk.tick().await.unwrap(), 0);
    let [schedule]: [_; 1] = sdk
        .engine
        .rt
        .recurring_store
        .list()
        .await
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(schedule.timezone, "UTC");
    assert_eq!(schedule.next_run_at.timestamp(), EPOCH + 240);
    // Materialize the next tick, then run both workers against the same clock.
    clock.set(240);
    assert_eq!(sdk.tick().await.unwrap(), 1);
    let worker = sdk.clone();
    let first = tokio::spawn(async move { worker.process_once("first").await.unwrap() });
    tokio::time::timeout(Duration::from_secs(3), source.arrival.notified())
        .await
        .unwrap();
    let second = sdk.process_once("second").await.unwrap().unwrap();
    let deferred = sdk.engine.rt.job_store.get(&second).await.unwrap().unwrap();
    assert_eq!(deferred.state, JobState::Enqueued);
    assert_eq!(deferred.attempts, 0);
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    source.gate.add_permits(2);
    first.await.unwrap().unwrap();
    clock.set(241);
    drain(&sdk).await;
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    assert_eq!(source.sink.load(Ordering::SeqCst), 4);
    server.abort();
}

#[test]
fn compiled_poller_crash_worker() {
    let Ok(path) = std::env::var("DISPOSITOR_P05_CRASH_DB") else {
        return;
    };
    let abort = std::env::var_os("DISPOSITOR_P05_ABORT").is_some();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let sdk = open(&path, Arc::new(ManualClock((EPOCH + 60).into())));
            let result = sdk.process_once("crash-worker").await;
            if abort {
                assert!(result.is_err(), "{result:?}");
            } else {
                assert!(result.unwrap().is_some());
            }
            std::process::exit(87);
        });
}

#[tokio::test]
async fn compiled_poller_fenced_page_handoff_survives_process_exit_and_replay() {
    let (source, base, server) = fixture(8).await;
    for abort in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = db(&dir);
        let clock = Arc::new(ManualClock(EPOCH.into()));
        let sdk = open(&path, clock.clone());
        let candidate = plan(&base, 5);
        sdk.activate_keryx_poller(&candidate, true).await.unwrap();
        clock.set(60);
        assert_eq!(sdk.tick().await.unwrap(), 1);
        let id = sdk.inspect().await.unwrap().jobs[0].id.clone();
        if abort {
            abort_completion(&sdk, &id);
        }
        drop(sdk);
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args(["--exact", "tests::p05::compiled_poller_crash_worker"])
            .env("DISPOSITOR_P05_CRASH_DB", &path)
            .env_remove("DISPOSITOR_P05_ABORT");
        if abort {
            child.env("DISPOSITOR_P05_ABORT", "1");
        }
        let result = tokio::task::spawn_blocking(move || child.status().unwrap())
            .await
            .unwrap();
        assert_eq!(result.code(), Some(87));
        let sdk = open(&path, clock.clone());
        let before = sdk.inspect().await.unwrap();
        let parent_state = before
            .jobs
            .iter()
            .find(|job| job.id == id)
            .unwrap()
            .state
            .as_str();
        assert_eq!(parent_state, if abort { "Running" } else { "Succeeded" });
        assert_eq!(before.jobs.len(), if abort { 1 } else { 3 });
        if abort {
            sdk.engine
                .rt
                .job_store
                .session()
                .execute("DROP TRIGGER fail_completion", [])
                .unwrap();
        }
        clock.set(100); // Recover only the job lease, before the next cron boundary.
        sdk.resume_single_keryx_poller().await.unwrap();
        assert_eq!(sdk.tick().await.unwrap(), 0);
        sdk.engine.rt.recover_stale_now().await.unwrap();
        clock.set(110);
        drain(&sdk).await;
        let jobs = sdk.inspect().await.unwrap().jobs;
        assert_eq!(jobs.len(), 5);
        for record in ["one", "two"] {
            let child = crate::sdk::key(&["record", &candidate.revision().0, &id, record]);
            assert_eq!(jobs.iter().filter(|job| job.id == child).count(), 1);
        }
    }
    assert_eq!(source.calls.load(Ordering::SeqCst), 3); // one replayed GET, not one extra run
    assert_eq!(source.sink.load(Ordering::SeqCst), 4);
    server.abort();
}

#[tokio::test]
async fn compiled_poller_request_deadline_retries_without_publishing_records() {
    let (source, base, server) = fixture(0).await;
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock(EPOCH.into()));
    let sdk = open(&db(&dir), clock.clone());
    sdk.activate_keryx_poller(&plan(&base, 1), true)
        .await
        .unwrap();
    clock.set(60);
    assert_eq!(sdk.tick().await.unwrap(), 1);
    let id = tokio::time::timeout(Duration::from_secs(5), sdk.process_once("slow-source"))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, id);
    assert_eq!(jobs[0].state, "Enqueued");
    assert_eq!(jobs[0].failures, 1);
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    // Give any abandoned server-side request a permit as well.
    source.gate.add_permits(2);
    clock.set(61);
    drain(&sdk).await;
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    assert_eq!(source.sink.load(Ordering::SeqCst), 2);
    server.abort();
}

#[tokio::test]
async fn compiled_poller_renews_lease_while_source_is_in_flight() {
    let (source, base, server) = fixture(0).await;
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock(EPOCH.into()));
    let sdk = open(&db(&dir), clock.clone());
    sdk.activate_keryx_poller(&plan(&base, 60), true)
        .await
        .unwrap();
    clock.set(60);
    assert_eq!(sdk.tick().await.unwrap(), 1);
    let id = sdk.inspect().await.unwrap().jobs[0].id.clone();
    let worker = sdk.clone();
    let attempt = tokio::spawn(async move { worker.process_once("long-source").await.unwrap() });
    tokio::time::timeout(Duration::from_secs(3), source.arrival.notified())
        .await
        .unwrap();
    clock.set(80);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let job = sdk.engine.rt.job_store.get(&id).await.unwrap().unwrap();
            if job
                .lease_expires_at
                .is_some_and(|t| t.timestamp() == EPOCH + 110)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("in-flight worker did not extend its Stasis lease");
    clock.set(95); // Beyond the original lease, before the renewed one.
    sdk.engine.rt.recover_stale_now().await.unwrap();
    assert_eq!(
        sdk.engine
            .rt
            .job_store
            .get(&id)
            .await
            .unwrap()
            .unwrap()
            .state,
        JobState::Running
    );
    source.gate.add_permits(1);
    assert_eq!(attempt.await.unwrap().as_deref(), Some(id.as_str()));
    drain(&sdk).await;
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    assert_eq!(source.sink.load(Ordering::SeqCst), 2);
    server.abort();
}

#[path = "p06.rs"]
mod p06;

#[path = "p07.rs"]
mod p07;

struct LeaseRace {
    calls: AtomicUsize,
    received: Notify,
    release: Notify,
    attempts: Mutex<Vec<(String, String, Value)>>,
}

#[async_trait::async_trait]
impl crate::NativeEgress for LeaseRace {
    fn authorized(
        &self,
        _: &IntegrationPlan,
        _: &str,
        _: &contracts::docket::native::Delivery,
    ) -> bool {
        true
    }
    async fn send_once(&self, attempt: crate::NativeAttempt<'_>) -> contracts::DeliveryOutcome {
        self.attempts.lock().unwrap().push((
            attempt.id.to_owned(),
            attempt.plan.revision().0.clone(),
            attempt.output.clone(),
        ));
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.received.notify_one();
            self.release.notified().await;
            contracts::DeliveryOutcome::Confirmed // stale success must not settle
        } else {
            contracts::DeliveryOutcome::PermanentRejection
        }
    }
}

#[tokio::test]
async fn native_dispatch_lost_lease_cannot_overwrite_new_outcome() {
    let tmp = tempfile::tempdir().unwrap();
    let path = db(&tmp);
    let clock = Arc::new(ManualClock(EPOCH.into()));
    let transport = Arc::new(LeaseRace {
        calls: 0.into(),
        received: Notify::new(),
        release: Notify::new(),
        attempts: Mutex::new(Vec::new()),
    });
    let sdk = open(&path, clock.clone());
    let candidate = ReceiverCandidate::lower(&compile_yaml("name: sample\nversion: 1.0.0\ntype: receiver\nplugin_location: inert.dll\nreceiver: {type: grpc, native: {profile: grpc, listen: '127.0.0.1:7891'}}\nforwarding:\n  destinations:\n    - {name: sink, type: grpc, native: {profile: grpc, address: '127.0.0.1:7892'}}\n").unwrap(), Some(&ReceiverBinding { version: 1, tenant: "fixture".into(), entrypoint: "echo".into(), bundle_digest: format!("sha256:{}", "a".repeat(64)) })).unwrap();
    sdk.install_native_egress(transport.clone()).unwrap();
    sdk.activate_single_keryx_receiver(&candidate)
        .await
        .unwrap();
    sdk.submit_authorized_receiver(
        candidate.plan(),
        "input",
        "input",
        json!({"record":1}),
        tokio::time::Instant::now() + Duration::from_secs(3),
    )
    .await
    .unwrap();
    sdk.process_once("transform").await.unwrap().unwrap();
    let worker = sdk.clone();
    let old = tokio::spawn(async move { worker.process_once("old-owner").await });
    tokio::time::timeout(Duration::from_secs(3), transport.received.notified())
        .await
        .unwrap();
    let takeover = open(&path, clock.clone());
    takeover.install_native_egress(transport.clone()).unwrap();
    clock.set(60);
    takeover.engine.rt.recover_stale_now().await.unwrap();
    clock.set(120);
    let id = takeover.process_once("new-owner").await.unwrap().unwrap();
    let inspect = || async {
        takeover
            .inspect()
            .await
            .unwrap()
            .jobs
            .into_iter()
            .find(|job| job.id == id)
            .unwrap()
    };
    let settled = inspect().await;
    assert_eq!(settled.state, "DeadLetter");
    assert_eq!(
        settled.error.as_deref(),
        Some("delivery permanent rejection")
    );
    transport.release.notify_one();
    let _ = tokio::time::timeout(Duration::from_secs(3), old)
        .await
        .unwrap()
        .unwrap();
    let final_state = inspect().await;
    assert_eq!(final_state.state, settled.state);
    assert_eq!(final_state.error, settled.error);
    assert_eq!(final_state.outcomes, settled.outcomes);
    assert_eq!(final_state.execution_epoch, settled.execution_epoch);
    let attempts = transport.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);
    assert_eq!(attempts[1].0, id);
}
