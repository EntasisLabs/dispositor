use super::*;
use crate::{NativeEcho, Options, Sdk, contracts::ResolvedTransform, sdk::key};
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use serde_json::json;
use stasis::{
    domain::runtime::execution::{CommitResult, JobExecutionOutcome},
    ports::outbound::runtime::job_store::JobStore,
};
use std::sync::{Arc, Mutex};

const PRIVATE: &str = "fixture-DO-NOT-PRINT";

fn open(db: &str) -> Sdk {
    let sdk = Sdk::open(db, Options::default()).unwrap();
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: "native-fixture".into(),
        },
        Arc::new(NativeEcho),
    )
    .unwrap();
    sdk
}

fn fixture_plan(sink: &str, integration: &str) -> crate::IntegrationPlan {
    crate::compile_yaml(
        &json!({
            "version":1, "tenant":"fixture", "integration":integration, "webhook":true,
            "transform":{"entrypoint":"echo", "artifact_digest":"native-fixture"},
            "destinations":[{"id":"sink", "url":sink}]
        })
        .to_string(),
    )
    .unwrap()
}

async fn submit(sdk: &Sdk, event: &str) -> String {
    sdk.submit(
        "fixture",
        "sample",
        event,
        "sensitive-record-label",
        json!({"data":PRIVATE}),
    )
    .await
    .unwrap()
}

fn ticket(row: &JobInspection) -> ResumeTicket<'_> {
    ResumeTicket {
        job_id: &row.id,
        revision: row.revision.as_deref().unwrap(),
        incarnation: row.incarnation,
        terminal_cycle: row.terminal_cycle,
    }
}

#[tokio::test]
async fn persisted_groundwork_distinguishes_resume_and_replay() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    async fn sink(State(calls): State<Arc<Mutex<Vec<String>>>>, headers: HeaderMap) -> StatusCode {
        let mut calls = calls.lock().unwrap();
        calls.push(headers["Idempotency-Key"].to_str().unwrap().into());
        if calls.len() <= 2 {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::NO_CONTENT
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/{}", listener.local_addr().unwrap(), PRIVATE);
    let app = Router::new()
        .route("/{label}", post(sink))
        .with_state(calls.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ops.db");
    let path = path.to_str().unwrap();
    let plan = fixture_plan(&url, "sample");
    let revision = plan.revision().0.as_str();
    let sdk = open(path);
    sdk.activate_single(&plan).await.unwrap();
    let root = submit(&sdk, "input").await;
    assert_eq!(
        sdk.process_once("transform").await.unwrap().as_deref(),
        Some(root.as_str())
    );
    let delivery = sdk.process_once("delivery").await.unwrap().unwrap();
    drop(sdk);

    let sdk = open(path);
    let query = InspectionQuery {
        run: Some(&root),
        dead_letters_only: true,
        ..Default::default()
    };
    let dead = sdk.inspect_ops(query.clone()).await.unwrap();
    let [row] = dead.jobs.as_slice() else {
        panic!("expected one dead letter")
    };
    assert_eq!(row.id, delivery);
    assert_eq!(row.run.as_deref(), Some(root.as_str()));
    assert_eq!(row.revision.as_deref(), Some(revision));
    assert_eq!(row.docket, Some(("fixture".into(), "sample".into())));
    assert_eq!(row.destination.as_deref(), Some("sink"));
    assert_eq!(row.error.as_deref(), Some("delivery permanent rejection"));
    assert_eq!(row.causation, root);
    let serialized = serde_json::to_string(&dead).unwrap();
    for secret in [PRIVATE, &url, "sensitive-record-label"] {
        assert!(!serialized.contains(secret));
    }
    assert_eq!(
        sdk.resume_dead_letter(ticket(row), DuplicateRisk::Reject)
            .await,
        Err(ControlError::DuplicateRiskNotAcknowledged)
    );
    sdk.resume_dead_letter(ticket(row), DuplicateRisk::Acknowledge)
        .await
        .unwrap();
    assert_eq!(
        sdk.process_once("delivery-resume")
            .await
            .unwrap()
            .as_deref(),
        Some(delivery.as_str())
    );
    let second = sdk.inspect_ops(query.clone()).await.unwrap();
    let next = &second.jobs[0];
    assert_eq!(row.incarnation, next.incarnation);
    assert_eq!(next.terminal_cycle, row.terminal_cycle + 1);
    assert_eq!(next.execution_epoch, row.execution_epoch + 1);
    assert_eq!(next.completed_attempts, 2);
    assert_eq!(row.record, next.record);
    assert_eq!(
        sdk.resume_dead_letter(ticket(row), DuplicateRisk::Acknowledge)
            .await,
        Err(ControlError::StaleTarget)
    );
    sdk.resume_dead_letter(ticket(next), DuplicateRisk::Acknowledge)
        .await
        .unwrap();
    assert_eq!(
        sdk.process_once("delivery-resume-again")
            .await
            .unwrap()
            .as_deref(),
        Some(delivery.as_str())
    );
    assert!(sdk.inspect_ops(query).await.unwrap().jobs.is_empty());

    assert_eq!(
        sdk.replay_webhook_root(&root, revision, "req", DuplicateRisk::Reject)
            .await,
        Err(ControlError::DuplicateRiskNotAcknowledged)
    );
    assert_eq!(
        sdk.replay_webhook_root(&delivery, revision, "req", DuplicateRisk::Acknowledge)
            .await,
        Err(ControlError::Unsupported)
    );
    let replay = sdk
        .replay_webhook_root(&root, revision, "req", DuplicateRisk::Acknowledge)
        .await
        .unwrap();
    assert_ne!(replay, root);
    drop(sdk);
    let sdk = open(path);
    assert_eq!(
        sdk.replay_webhook_root(&root, revision, "req", DuplicateRisk::Acknowledge)
            .await
            .unwrap(),
        replay
    );
    assert_eq!(
        sdk.process_once("transform-replay")
            .await
            .unwrap()
            .as_deref(),
        Some(replay.as_str())
    );
    let replay_sink = sdk.process_once("delivery-replay").await.unwrap().unwrap();
    assert_ne!(delivery, replay_sink);
    assert_eq!(
        *calls.lock().unwrap(),
        [delivery.clone(), delivery.clone(), delivery, replay_sink]
    );

    let view = sdk
        .inspect_ops(InspectionQuery {
            run: Some(&replay),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(view.jobs.len(), 1);
    let remainder = sdk
        .inspect_ops(InspectionQuery {
            run: Some(&replay),
            limit: 1,
            after: view.next_after.as_deref(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(remainder.jobs.len(), 1);
    assert!(remainder.next_after.is_none());
    let replay_root = view
        .jobs
        .iter()
        .chain(&remainder.jobs)
        .find(|j| j.id == replay)
        .unwrap();
    assert_eq!(replay_root.causation, root);
    assert_eq!(replay_root.revision.as_deref(), Some(revision));

    // Queue removal ahead of replay while both wait for the owning SDK's
    // intake mutex. The operator selected the old revision before removal.
    let intake = sdk.intake.lock().await;
    let remove = sdk.remove("fixture", "sample");
    let replay_after_remove =
        sdk.replay_webhook_root(&root, revision, "blocked", DuplicateRisk::Acknowledge);
    tokio::pin!(remove, replay_after_remove);
    std::future::poll_fn(|cx| {
        use std::future::Future;
        assert!(remove.as_mut().poll(cx).is_pending());
        assert!(replay_after_remove.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(intake);
    let (removed, replay_result) = tokio::join!(remove, replay_after_remove);
    removed.unwrap();
    assert_eq!(replay_result, Err(ControlError::RevisionNotActive));
    let archived = sdk
        .inspect_ops(InspectionQuery {
            run: Some(&root),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(archived.active.is_empty());
    assert_eq!(archived.jobs.len(), 2);
    assert!(
        archived
            .jobs
            .iter()
            .all(|j| j.record == row.record && j.docket == row.docket)
    );
    server.abort();
}

#[tokio::test]
async fn cancel_fences_stale_commit_and_unknown_metadata_is_never_echoed() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ops.db");
    let sdk = open(path.to_str().unwrap());
    let plan = fixture_plan("http://127.0.0.1:1/inert", "sample");
    sdk.activate_single(&plan).await.unwrap();
    let id = submit(&sdk, "cancel").await;
    let store = &sdk.engine.rt.job_store;
    // Bind the capabilities for the entire future's lifetime.
    let caps = Default::default();
    let lease = || store.lease_due("default", "fixture", sdk.engine.rt.clock().now(), 60, &caps);
    let grant = lease().await.unwrap().unwrap();
    assert_eq!(grant.id, id);
    assert!(sdk.cancel_job(&id).await.unwrap());
    assert!(!sdk.cancel_job(&id).await.unwrap());
    let snapshot = store.get(&id).await.unwrap().unwrap();
    assert_eq!(
        snapshot.state,
        stasis::domain::runtime::job::JobState::Canceled
    );
    let raw = JobExecutionOutcome::FatalFailure {
        message: format!("https://user:{PRIVATE}@example.invalid/"),
        execution_id: Some(PRIVATE.into()),
        diagnostics: Some(json!({"detail":PRIVATE}).to_string()),
    };
    assert_ne!(
        store.commit_execution(&grant, raw.clone()).await.unwrap(),
        CommitResult::Committed
    );
    let dead_id = submit(&sdk, "raw-diagnostic").await;
    let current = lease().await.unwrap().unwrap();
    assert_eq!(current.id, dead_id);
    assert_eq!(
        store.commit_execution(&current, raw).await.unwrap(),
        CommitResult::Committed
    );
    let dead = sdk
        .inspect_ops(InspectionQuery {
            dead_letters_only: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(dead.jobs[0].error.as_deref(), Some("unclassified failure"));
    assert!(!serde_json::to_string(&dead).unwrap().contains(PRIVATE));
    assert_eq!(
        sdk.cancel_job("https://bad.invalid/").await,
        Err(ControlError::InvalidRequest)
    );
    assert_eq!(
        sdk.cancel_job(&key(&["missing"])).await,
        Err(ControlError::NotFound)
    );

    let replacement = fixture_plan("http://127.0.0.1:1/new", "sample");
    sdk.activate_single(&replacement).await.unwrap();
    assert_eq!(
        sdk.resume_dead_letter(ticket(&dead.jobs[0]), DuplicateRisk::Acknowledge)
            .await,
        Err(ControlError::RevisionNotActive)
    );
    assert_eq!(
        sdk.replay_webhook_root(
            &id,
            &replacement.revision().0,
            "req",
            DuplicateRisk::Acknowledge
        )
        .await,
        Err(ControlError::StaleTarget)
    );
    sdk.activate(&fixture_plan("http://127.0.0.1:1/other", "other"))
        .await
        .unwrap();
    assert_eq!(sdk.cancel_job(&id).await, Err(ControlError::Unsupported));
}

mod combined;
