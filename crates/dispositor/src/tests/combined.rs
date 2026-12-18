//! Combined proof uses the checked-in WASI binaries and the real Stasis SQLite
//! job protocol. No mock transform runtime or in-memory queue.
use super::*;
use dispositor_grapheme::{BundleStore, ExecutionLimits, GraphemeTransform, ModuleBytes, sha256};
use std::{collections::BTreeMap, path::Path};

const A: (&str, &[u8]) = (
    include_str!("../../../dispositor-grapheme/fixtures/normalize-a.gr"),
    include_bytes!("../../../dispositor-grapheme/fixtures/normalize-a.wasm"),
);
const B: (&str, &[u8]) = (
    include_str!("../../../dispositor-grapheme/fixtures/normalize-b.gr"),
    include_bytes!("../../../dispositor-grapheme/fixtures/normalize-b.wasm"),
);
fn store(root: &Path) -> BundleStore {
    BundleStore::open(root).unwrap()
}
fn publish(root: &Path, (source, wasm): (&str, &[u8])) -> ResolvedTransform {
    store(root)
        .compile_and_publish(
            source,
            "Normalize",
            BTreeMap::from([(
                "core".into(),
                ModuleBytes {
                    wasm: wasm.into(),
                    operations: ["echo".into()].into(),
                },
            )]),
        )
        .unwrap()
}
fn backend(root: &Path, a_granted: bool, b_trusted: bool) -> Arc<GraphemeTransform> {
    let mut approved = BTreeMap::from([(
        sha256(A.1),
        if a_granted {
            ["core.echo".into()].into()
        } else {
            Default::default()
        },
    )]);
    if b_trusted {
        approved.insert(sha256(B.1), ["core.echo".into()].into());
    }
    Arc::new(
        GraphemeTransform::with_trusted_modules(store(root), approved, ExecutionLimits::default())
            .unwrap(),
    )
}
pub(super) fn open(path: &str, root: &Path) -> Sdk {
    Sdk::open_with_transform(path, Options::default(), backend(root, true, true)).unwrap()
}
fn recovery(path: &str, root: &Path) -> Sdk {
    Sdk::from_runtime_inner(
        recovered_runtime(path),
        Options::default(),
        Some(backend(root, true, true)),
    )
    .unwrap()
}
fn docket(base: &str, reference: &ResolvedTransform, poll: bool) -> String {
    let mut d: Value = serde_json::from_str(&yaml(base, &reference.artifact_digest, poll)).unwrap();
    d["transform"]["entrypoint"] = json!(reference.entrypoint);
    d.to_string()
}
async fn submit(sdk: &Sdk, record: &str, payload: Value) -> String {
    sdk.submit("fixture", "sample", record, record, payload)
        .await
        .unwrap()
}
fn delete_manifest(root: &Path, reference: &ResolvedTransform) {
    let leaf = reference.artifact_digest.strip_prefix("sha256:").unwrap();
    std::fs::remove_file(root.join("blobs").join(leaf)).unwrap();
}
fn drop_fault(sdk: &Sdk) {
    sdk.engine
        .rt
        .job_store
        .session()
        .execute("DROP TRIGGER fail_completion", [])
        .unwrap();
}
fn assert_wasm(value: &Value, version: &str, plan: &IntegrationPlan) {
    assert_eq!(value["executed_by"], "portable-wasm");
    assert_eq!(value["script_revision"], version);
    assert_eq!(value["module_revision"], version);
    assert_eq!(value["plan_revision"], plan.revision().0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_page_completion_loss_restart_and_100_portable_transforms() {
    let fixture = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let root = dir.path().join("bundles");
    let a = publish(&root, A);
    let sdk = open(&path, &root);
    let plan = sdk
        .activate_yaml(&docket(&fixture.base, &a, true))
        .await
        .unwrap();
    let mut recurring = sdk
        .engine
        .rt
        .recurring_store
        .list()
        .await
        .unwrap()
        .pop()
        .unwrap();
    recurring.next_run_at = chrono::Utc::now() - chrono::Duration::seconds(1);
    sdk.engine.rt.recurring_store.save(recurring).await.unwrap();
    assert_eq!(sdk.tick().await.unwrap(), 1);
    assert_eq!(sdk.tick().await.unwrap(), 0);
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(jobs.len(), 1);
    abort_completion(&sdk, &jobs[0].id);
    drop(sdk);
    crash_worker_with_bundles(&path, true, Some(&root)).await;

    let sdk = recovery(&path, &root);
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(
        jobs.len(),
        1,
        "aborted completion must not publish records or cursor"
    );
    assert_eq!(jobs[0].state, "Running");
    drop_fault(&sdk);
    // Disable future occurrences, leaving admitted page/record/delivery work alone.
    sdk.clear_active().await.unwrap();
    assert_eq!(sdk.tick().await.unwrap(), 0);
    drain_with_timeout(&sdk, Duration::from_secs(120)).await;
    let after = sdk.inspect().await.unwrap();
    assert!(after.active.is_empty());
    assert_eq!(after.jobs.len(), 302);
    assert_eq!(
        after
            .jobs
            .iter()
            .map(|j| &j.id)
            .collect::<HashSet<_>>()
            .len(),
        302
    );
    assert_eq!(
        after
            .jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("record"))
            .count(),
        100
    );
    assert_eq!(
        fixture.remote.polls.load(Ordering::SeqCst),
        3,
        "two pages plus retried first fetch"
    );
    let requests = fixture.remote.requests.lock().unwrap();
    assert_eq!(requests.len(), 200);
    assert_eq!(
        requests.iter().map(|r| &r.1).collect::<HashSet<_>>().len(),
        200
    );
    let mut observed = HashSet::new();
    for (dest, _, value) in requests.iter() {
        assert_wasm(value, "A", &plan);
        assert!(observed.insert((dest.as_str(), value["record_id"].as_str().unwrap())));
    }
    for id in 0..100 {
        let id = id.to_string();
        assert!(observed.contains(&("a", id.as_str())) && observed.contains(&("b", id.as_str())));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_wasm_a_b_then_independent_retry_and_lost_ack() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let root = dir.path().join("bundles");
    let a = publish(&root, A);
    let b = publish(&root, B);
    let sdk = open(&path, &root);
    let pa = sdk
        .activate_yaml(&docket(&f.base, &a, false))
        .await
        .unwrap();
    let a_job = submit(
        &sdk,
        "old",
        json!({"name":"  Ada  ", "private":"never-in-inspection"}),
    )
    .await;
    let pb = sdk
        .activate_yaml(&docket(&f.base, &b, false))
        .await
        .unwrap();
    let mut missing = a.clone();
    missing.artifact_digest = format!("sha256:{}", "0".repeat(64));
    assert!(
        sdk.activate_yaml(&docket(&f.base, &missing, false))
            .await
            .is_err()
    );
    assert_eq!(
        sdk.active("fixture", "sample").unwrap().revision(),
        pb.revision()
    );
    drop(sdk);

    let sdk = open(&path, &root);
    f.remote.fail_b.store(1, Ordering::SeqCst);
    for _ in 0..3 {
        sdk.process_once("original").await.unwrap().unwrap();
    }
    let i = sdk.inspect().await.unwrap();
    assert!(
        !serde_json::to_string(&i)
            .unwrap()
            .contains("never-in-inspection")
    );
    assert_eq!(i.jobs.iter().filter(|j| j.state == "Succeeded").count(), 2);
    let retry = i.jobs.iter().find(|j| j.failures == 1).unwrap();
    assert_eq!(retry.destination.as_deref(), Some("b"));
    assert_eq!(retry.completed_attempts, 1);
    let failed = retry.id.clone();
    let due = sdk
        .engine
        .rt
        .job_store
        .get(&failed)
        .await
        .unwrap()
        .unwrap()
        .scheduled_at;
    // Disable A execution entirely. The delivery must use its durable output.
    delete_manifest(&root, &a);
    abort_completion(&sdk, &failed);
    drop(sdk);
    if let Ok(wait) = (due - chrono::Utc::now()).to_std() {
        tokio::time::sleep(wait + Duration::from_millis(10)).await;
    }
    crash_worker_with_bundles(&path, true, Some(&root)).await;
    assert_eq!(f.remote.requests.lock().unwrap().len(), 3);
    let sdk = recovery(&path, &root);
    drop_fault(&sdk);
    let b_job = submit(&sdk, "new", json!({"name":"  Bea  "})).await;
    sdk.clear_active().await.unwrap();
    assert!(
        sdk.submit("fixture", "sample", "removed", "removed", json!({}))
            .await
            .is_err()
    );
    drain(&sdk).await;
    let i = sdk.inspect().await.unwrap();
    for id in [a_job, b_job] {
        let record = i.jobs.iter().find(|j| j.id == id).unwrap();
        assert_eq!(record.completed_attempts, 1);
    }
    let requests = f.remote.requests.lock().unwrap();
    assert_eq!(
        requests.len(),
        6,
        "four first sends, one retry, one replay of accepted send"
    );
    assert_eq!(requests.iter().filter(|r| r.0 == "a").count(), 2);
    for (_, _, value) in requests.iter() {
        match value["record_id"].as_str() {
            Some("old") => {
                assert_wasm(value, "A", &pa);
                assert_eq!(value["name"], "ADA");
            }
            Some("new") => {
                assert_wasm(value, "B", &pb);
                assert_eq!(value["name"], "BEA");
            }
            _ => panic!("unexpected record"),
        }
    }
    // The delivery id is its wire idempotency key. This server does not dedup:
    // it rejected the first request, then accepted both identical retries.
    let repeated: Vec<_> = requests.iter().filter(|r| r.1 == failed).collect();
    assert_eq!(repeated.len(), 3);
    assert!(repeated.iter().all(|r| *r == repeated[0]));
    let wire = f.remote.wire.lock().unwrap();
    let attempts: Vec<_> = wire.iter().filter(|r| r.0 == failed).collect();
    assert_eq!(attempts.len(), 3);
    assert!(attempts.iter().all(|r| r.1 == attempts[0].1));
}

#[tokio::test]
async fn missing_denied_and_fatal_portable_failures_are_classified_and_redacted() {
    let remote = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("bundles");
    let a = publish(&root, A);
    let b = publish(&root, B);
    let path = db(&dir);
    let sdk =
        Sdk::open_with_transform(&path, Options::default(), backend(&root, false, false)).unwrap();
    let pa = sdk
        .activate_yaml(&docket(&remote.base, &a, false))
        .await
        .unwrap();
    assert!(
        sdk.activate_yaml(&docket(&remote.base, &b, false))
            .await
            .unwrap_err()
            .to_string()
            .contains("capability denied")
    );
    assert_eq!(
        sdk.active("fixture", "sample").unwrap().revision(),
        pa.revision()
    );
    let denied = submit(&sdk, "denied", json!({})).await;
    assert_eq!(
        sdk.process_once("deny").await.unwrap(),
        Some(denied.clone())
    );
    drop(sdk);
    let sdk = open(&path, &root);
    let fatal = submit(&sdk, "module-error", json!({"fail":true})).await;
    assert_eq!(
        sdk.process_once("fatal").await.unwrap(),
        Some(fatal.clone())
    );
    let missing = submit(&sdk, "missing", json!({})).await;
    delete_manifest(&root, &a);
    drop(sdk);
    let sdk = open(&path, &root);
    assert_eq!(
        sdk.process_once("missing").await.unwrap(),
        Some(missing.clone())
    );
    let i = sdk.inspect().await.unwrap();
    assert_eq!(i.jobs.len(), 3);
    for (id, expected) in [
        (denied, "transform capability denied"),
        (fatal, "transform permanent failure"),
        (missing, "missing exact transform revision"),
    ] {
        let j = i.jobs.iter().find(|j| j.id == id).unwrap();
        assert_eq!(j.state, "DeadLetter");
        assert_eq!(j.completed_attempts, 1);
        assert!(j.error.as_deref().is_some_and(|e| e.contains(expected)));
    }
    assert!(!serde_json::to_string(&i).unwrap().contains("DO-NOT-LOG"));
    assert!(remote.remote.requests.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn embedded_compiled_receiver_uses_the_same_pinned_activation_gate() {
    use crate::contracts::keryx;

    let fixture = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let db_path = db(&dir);
    let root = dir.path().join("bundles");
    let a = publish(&root, A);
    let b = publish(&root, B);
    let compiled = keryx::compile_yaml(
        &include_str!("../../../../examples/keryx/p01-receiver.yaml")
            .replace("http://127.0.0.1:8091/a", &format!("{}/a", fixture.base)),
    )
    .unwrap();
    let bind = |reference: &ResolvedTransform| {
        crate::ReceiverCandidate::lower(
            &compiled,
            Some(&keryx::ReceiverBinding {
                version: 1,
                tenant: "fixture".into(),
                entrypoint: reference.entrypoint.clone(),
                bundle_digest: reference.artifact_digest.clone(),
            }),
        )
        .unwrap()
    };
    // This embedder approves A's exact WASM digest but does not approve B.
    let sdk = Sdk::open_with_transform(&db_path, Options::default(), backend(&root, true, false))
        .unwrap();
    let active = sdk.activate_keryx_receiver(&bind(&a)).await.unwrap();
    assert_eq!(active.bundle_digest, a.artifact_digest);
    assert!(
        sdk.activate_keryx_receiver(&bind(&b))
            .await
            .unwrap_err()
            .to_string()
            .contains("binding.bundle_digest")
    );
    assert_eq!(
        sdk.inspect().await.unwrap().active,
        vec![(
            "fixture".into(),
            "sample".into(),
            active.plan_revision.clone()
        )]
    );
    submit(&sdk, "embedded", json!({"name":" embedded "})).await;
    drain_with_timeout(&sdk, Duration::from_secs(10)).await;
    let deliveries = fixture.remote.requests.lock().unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].2["module_revision"], "A");
    assert_eq!(deliveries[0].2["plan_revision"], active.plan_revision);
}

#[path = "p08.rs"]
mod p08;

#[path = "p09.rs"]
mod p09;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn destination_mapping_handoff_crash_and_saved_delivery_after_bundle_removal() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let root = dir.path().join("bundles");
    let a = publish(&root, A);
    let b = publish(&root, B);
    let mut config: Value = serde_json::from_str(&docket(&f.base, &a, false)).unwrap();
    config["destinations"][1]["transform"] =
        json!({"entrypoint": b.entrypoint, "artifact_digest": b.artifact_digest});
    let yaml = config.to_string();
    // Both activation paths must reject an untrusted override, without retiring the active plan.
    let sdk =
        Sdk::open_with_transform(&path, Options::default(), backend(&root, true, false)).unwrap();
    let good = sdk
        .activate_yaml(&docket(&f.base, &a, false))
        .await
        .unwrap();
    assert!(sdk.activate_yaml(&yaml).await.is_err());
    assert_eq!(
        sdk.active("fixture", "sample").unwrap().revision(),
        good.revision()
    );
    drop(sdk);
    let sdk = open(&path, &root);
    let plan = sdk.activate_yaml(&yaml).await.unwrap();
    let run = submit(
        &sdk,
        "original",
        json!({"name":"  Ada  ", "private":"never-in-inspection"}),
    )
    .await;
    assert_eq!(sdk.process_once("record").await.unwrap(), Some(run.clone()));
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(jobs.len(), 3);
    let first = jobs
        .iter()
        .find(|j| j.kind.as_deref() == Some("mapping"))
        .unwrap();
    // Fence the selected mapping ID.
    abort_completion(&sdk, &first.id);
    // Stasis ordering for equally scheduled children is not part of the contract;
    // force the sibling to be scheduled later so the fault is deterministic.
    let other = jobs
        .iter()
        .find(|j| j.kind.as_deref() == Some("mapping") && j.id != first.id)
        .unwrap();
    let mut sibling = sdk
        .engine
        .rt
        .job_store
        .get(&other.id)
        .await
        .unwrap()
        .unwrap();
    sibling.scheduled_at = chrono::Utc::now() + chrono::Duration::seconds(5);
    sdk.engine.rt.job_store.save(sibling).await.unwrap();
    drop(sdk);
    crash_worker_with_bundles(&path, true, Some(&root)).await;
    let sdk = recovery(&path, &root);
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(
        jobs.len(),
        3,
        "mapping completion lost: no visible delivery output"
    );
    assert_eq!(
        jobs.iter()
            .filter(|j| j.kind.as_deref() == Some("mapping"))
            .count(),
        2
    );
    assert!(f.remote.requests.lock().unwrap().is_empty());
    drop_fault(&sdk);
    f.remote.fail_b.store(1, Ordering::SeqCst);
    // Stop once both mappings committed, billing succeeded and warehouse failed once.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut pending_warehouse = None;
    let (warehouse, due) = loop {
        sdk.process_once("resume").await.unwrap();
        let jobs = sdk.inspect().await.unwrap().jobs;
        // The recovered mapping can be scheduled after the sibling's delivery retry.
        // Capture and defer the first B failure before driving any more manual work,
        // rather than requiring A to finish within B's 200 ms retry interval.
        if pending_warehouse.is_none() {
            if let Some(j) = jobs.iter().find(|j| {
                j.kind.as_deref() == Some("delivery")
                    && j.destination.as_deref() == Some("b")
                    && j.failures == 1
                    && j.state != "Succeeded"
            }) {
                let mut delivery = sdk.engine.rt.job_store.get(&j.id).await.unwrap().unwrap();
                pending_warehouse = Some((j.id.clone(), delivery.scheduled_at));
                delivery.scheduled_at += chrono::Duration::minutes(5);
                sdk.engine.rt.job_store.save(delivery).await.unwrap();
            }
        }
        if jobs.iter().any(|j| {
            j.kind.as_deref() == Some("delivery")
                && j.destination.as_deref() == Some("a")
                && j.state == "Succeeded"
        }) {
            if let Some(pending) = pending_warehouse.take() {
                break pending;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "{jobs:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // Remove the pinned override only after successful mapping publication; the new
    // active docket needs only A, so a daemon restart can validate and reopen intake.
    sdk.activate_yaml(&docket(&f.base, &a, false))
        .await
        .unwrap();
    delete_manifest(&root, &b);
    // Recovery clock is 60 seconds ahead; restore the original retry deadline
    // in actual wall time before the next crash worker opens the ledger.
    let mut delivery = sdk
        .engine
        .rt
        .job_store
        .get(&warehouse)
        .await
        .unwrap()
        .unwrap();
    delivery.scheduled_at = due - chrono::Duration::seconds(60);
    let due = delivery.scheduled_at;
    sdk.engine.rt.job_store.save(delivery).await.unwrap();
    if let Ok(wait) = (due - chrono::Utc::now()).to_std() {
        tokio::time::sleep(wait + Duration::from_millis(10)).await;
    }
    abort_completion(&sdk, &warehouse);
    drop(sdk);
    crash_worker_with_bundles(&path, true, Some(&root)).await;
    assert_eq!(f.remote.requests.lock().unwrap().len(), 3); // 503, billing, accepted warehouse.
    let sdk = recovery(&path, &root);
    drop_fault(&sdk);
    sdk.resume_single().await.unwrap();
    drain(&sdk).await;
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(jobs.len(), 5);
    assert!(jobs.iter().all(|j| j.run.as_deref() == Some(run.as_str())
        && j.revision.as_deref() == Some(plan.revision().0.as_str())));
    let requests = f.remote.requests.lock().unwrap();
    assert_eq!(requests.iter().filter(|r| r.0 == "a").count(), 1);
    let repeated: Vec<_> = requests.iter().filter(|r| r.0 == "b").collect();
    assert_eq!(
        repeated.len(),
        3,
        "503 then two accepted effects after local completion loss"
    );
    assert!(repeated.iter().all(|r| *r == repeated[0]));
    assert_wasm(&repeated[0].2, "B", &plan);
    let wire = f.remote.wire.lock().unwrap();
    let attempts: Vec<_> = wire.iter().filter(|r| r.0 == warehouse).collect();
    assert_eq!(attempts.len(), 3);
    assert!(attempts.iter().all(|r| *r == attempts[0]));
}
