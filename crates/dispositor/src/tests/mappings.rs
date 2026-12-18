use super::*;
use crate::{
    Retirement,
    ops::{DuplicateRisk, ResumeTicket},
};
use contracts::TransformFailureKind;

pub(super) fn mapped(base: &str, default: &str, override_digest: &str, poll: bool) -> String {
    let mut docket: Value = serde_json::from_str(&yaml(base, default, poll)).unwrap();
    docket["destinations"][1]["transform"] =
        json!({"entrypoint":"echo","artifact_digest":override_digest});
    docket.to_string()
}

struct FailMapping {
    calls: Arc<AtomicUsize>,
    failure: Option<TransformFailureKind>,
}
impl Transform for FailMapping {
    fn invoke(&self, invocation: TransformInvocation) -> Result<Value, TransformFailure> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(kind) = self.failure {
            if kind == TransformFailureKind::Permanent || call == 0 {
                return Err(TransformFailure {
                    kind,
                    message: "DO-NOT-LOG-credential".into(),
                });
            }
        }
        Ok(json!({"warehouse":invocation.payload["shipping"]}))
    }
}
fn warehouse(sdk: &Sdk, calls: &Arc<AtomicUsize>, failure: Option<TransformFailureKind>) {
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: "warehouse".into(),
        },
        Arc::new(FailMapping {
            calls: calls.clone(),
            failure,
        }),
    )
    .unwrap();
}

#[tokio::test]
async fn destination_mapping_failure_isolated_retry_and_offline_resume() {
    for failure in [
        TransformFailureKind::Retryable,
        TransformFailureKind::Permanent,
    ] {
        let f = fixture().await;
        let dir = tempfile::tempdir().unwrap();
        let path = db(&dir);
        let calls = Arc::new(AtomicUsize::new(0));
        let billing = Arc::new(Count::default());
        let sdk = Sdk::open(&path, Options::default()).unwrap();
        version(&sdk, "billing", &billing);
        warehouse(&sdk, &calls, Some(failure));
        let plan = sdk
            .activate_yaml(&mapped(&f.base, "billing", "warehouse", false))
            .await
            .unwrap();
        let root = sdk
            .submit(
                "fixture",
                "sample",
                "order",
                "order",
                json!({"shipping":"never-in-inspection"}),
            )
            .await
            .unwrap();
        // Permanent failure is terminal but the sibling continues to completion.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let failed = loop {
            sdk.process_once("worker").await.unwrap();
            let inspection = sdk.inspect().await.unwrap();
            assert!(
                !serde_json::to_string(&inspection)
                    .unwrap()
                    .contains("DO-NOT-LOG")
            );
            assert!(
                !serde_json::to_string(&inspection)
                    .unwrap()
                    .contains("never-in-inspection")
            );
            if inspection.jobs.iter().any(|job| {
                job.kind.as_deref() == Some("delivery")
                    && job.destination.as_deref() == Some("a")
                    && job.state == "Succeeded"
            }) {
                if let Some(job) = inspection.jobs.iter().find(|job| {
                    job.destination.as_deref() == Some("b")
                        && job.kind.as_deref() == Some("mapping")
                        && job.completed_attempts >= 1
                }) {
                    break (
                        job.id.clone(),
                        job.state.clone(),
                        job.run.clone(),
                        job.incarnation,
                        job.terminal_cycle,
                    );
                }
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(failed.2.as_deref(), Some(root.as_str()));
        if failure == TransformFailureKind::Permanent {
            assert_eq!(failed.1, "DeadLetter");
            assert_eq!(f.remote.requests.lock().unwrap().len(), 1);
            drop(sdk);
            let sdk = Sdk::open(&path, Options::default()).unwrap();
            version(&sdk, "billing", &billing);
            warehouse(&sdk, &calls, None);
            let ticket = ResumeTicket {
                job_id: &failed.0,
                revision: &plan.revision().0,
                incarnation: failed.3,
                terminal_cycle: failed.4,
            };
            sdk.resume_dead_letter(ticket, DuplicateRisk::Acknowledge)
                .await
                .unwrap();
            assert!(
                sdk.resume_dead_letter(ticket, DuplicateRisk::Acknowledge)
                    .await
                    .is_err()
            );
            drain(&sdk).await;
        } else {
            drain(&sdk).await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(billing.calls.load(Ordering::SeqCst), 1);
        let requests = f.remote.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests.iter().find(|r| r.0 == "b").unwrap().2,
            json!({"warehouse":"never-in-inspection"})
        );
    }
}

#[tokio::test]
async fn destination_mapping_desired_cutover_cancel_and_poll() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let count = Arc::new(Count::default());
    let register = |sdk: &Sdk| {
        for v in ["A", "B", "C"] {
            version(sdk, v, &count);
        }
    };
    let sdk = Sdk::open(&path, Options::default()).unwrap();
    register(&sdk);
    let r1 = compile_yaml(&mapped(&f.base, "A", "B", false)).unwrap();
    let r2 = compile_yaml(&mapped(&f.base, "A", "C", false)).unwrap();
    let missing = compile_yaml(&mapped(&f.base, "A", "missing", false)).unwrap();
    assert_ne!(r1.revision(), r2.revision());
    sdk.replace_desired(&[r1.clone()], Retirement::Drain)
        .await
        .unwrap();
    let old = sdk
        .submit("fixture", "sample", "old", "old", json!("old"))
        .await
        .unwrap();
    assert!(
        sdk.replace_desired(&[missing], Retirement::Cancel)
            .await
            .is_err()
    );
    assert_eq!(sdk.desired_plans().unwrap()[0].revision(), r1.revision());
    sdk.replace_desired(&[r2.clone()], Retirement::Drain)
        .await
        .unwrap();
    drop(sdk);
    let sdk = Sdk::open(&path, Options::default()).unwrap();
    register(&sdk);
    sdk.resume_desired().await.unwrap();
    drain(&sdk).await;
    let new = sdk
        .submit("fixture", "sample", "new", "new", json!("new"))
        .await
        .unwrap();
    drain(&sdk).await;
    for (run, plan, expected) in [(old, &r1, "B"), (new, &r2, "C")] {
        let jobs = sdk.inspect().await.unwrap().jobs;
        let related: Vec<_> = jobs
            .iter()
            .filter(|j| j.run.as_deref() == Some(run.as_str()))
            .collect();
        assert_eq!(related.len(), 5);
        assert!(
            related
                .iter()
                .all(|j| j.revision.as_deref() == Some(plan.revision().0.as_str()))
        );
        let requests = f.remote.requests.lock().unwrap();
        assert!(
            requests
                .iter()
                .any(|r| r.0 == "b" && r.2["version"] == expected)
        );
    }
    let canceled = sdk
        .submit("fixture", "sample", "cancel", "cancel", json!("cancel"))
        .await
        .unwrap();
    assert_eq!(
        sdk.process_once("stage").await.unwrap(),
        Some(canceled.clone())
    );
    let polled =
        compile_yaml(&mapped(&f.base, "A", "B", true).replace("/poll\"", "/poll?small=1\""))
            .unwrap();
    sdk.replace_desired(&[polled], Retirement::Cancel)
        .await
        .unwrap();
    sdk.resume_desired().await.unwrap();
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(
        jobs.iter()
            .filter(|j| j.run.as_deref() == Some(canceled.as_str())
                && j.state == "Canceled"
                && j.kind.as_deref() == Some("mapping"))
            .count(),
        2
    );
    let poll = sdk.poll("fixture", "sample", "orders-poll").await.unwrap();
    assert_eq!(
        sdk.poll("fixture", "sample", "orders-poll").await.unwrap(),
        poll
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        for _ in 0..8 {
            sdk.process_once("poll").await.unwrap();
        }
        if sdk
            .inspect()
            .await
            .unwrap()
            .jobs
            .iter()
            .all(|j| matches!(j.state.as_str(), "Succeeded" | "Canceled"))
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
    }
    let requests = f.remote.requests.lock().unwrap();
    assert_eq!(requests.len(), 44);
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.0 == "b" && r.2["version"] == "B")
            .count(),
        21
    );
    assert!(!requests.iter().any(|r| r.2["input"] == "cancel"));
}
