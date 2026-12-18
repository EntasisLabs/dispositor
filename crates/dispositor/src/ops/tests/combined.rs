use super::*;
use crate::Retirement;
use std::{
    future::{Future, poll_fn},
    task::Poll,
};

async fn trace(sdk: &Sdk, run: &str) -> Inspection {
    sdk.inspect_ops(InspectionQuery {
        run: Some(run),
        ..Default::default()
    })
    .await
    .unwrap()
}

fn row<'a>(view: &'a Inspection, id: &str) -> &'a JobInspection {
    view.jobs.iter().find(|row| row.id == id).unwrap()
}

// Poll both operations in order while intake is held. Tokio's FIFO lock then
// decides the order when released, with no timing or scheduler assumptions.
async fn queue(first: std::pin::Pin<&mut impl Future>, second: std::pin::Pin<&mut impl Future>) {
    let (mut first, mut second) = (first, second);
    poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(second.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn drain_preserves_resume_and_trace_while_exact_replacement_wins_replay_race() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    async fn sink(
        State(calls): State<Arc<Mutex<Vec<(String, String)>>>>,
        uri: axum::http::Uri,
        headers: HeaderMap,
    ) -> StatusCode {
        let mut calls = calls.lock().unwrap();
        calls.push((
            uri.path().to_owned(),
            headers["Idempotency-Key"].to_str().unwrap().into(),
        ));
        if calls.len() == 1 {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::NO_CONTENT
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/{}", listener.local_addr().unwrap(), PRIVATE);
    let app = Router::new()
        .route("/{label}/{revision}", post(sink))
        .with_state(calls.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("combined.db");
    let path = path.to_str().unwrap();
    let a = fixture_plan(&format!("{url}/a"), "sample");
    let b = fixture_plan(&format!("{url}/b"), "sample");
    let peer = fixture_plan(&format!("{url}/peer"), "other");
    let revision = a.revision().0.as_str();
    let replacement = [b.clone(), peer.clone()];
    let sdk = open(path);
    sdk.replace_desired(&[a.clone(), peer.clone()], Retirement::Drain)
        .await
        .unwrap();
    let source = submit(&sdk, "source").await;
    assert_eq!(
        sdk.process_once("root").await.unwrap().as_deref(),
        Some(source.as_str())
    );
    let delivery = sdk.process_once("dead").await.unwrap().unwrap();
    let initial = trace(&sdk, &source).await;
    let old = row(&initial, &delivery);
    assert_eq!(old.state, "DeadLetter");
    assert_eq!(old.revision_lifecycle, Some(RevisionLifecycle::Active));
    // An admitted root that has not even expanded must still use A after cutover.
    let pending = submit(&sdk, "unexpanded").await;

    let replay_key = "must-not-be-admitted";
    let blocked_run = key(&["operator-replay", &source, revision, replay_key]);
    {
        let intake = sdk.intake.lock().await;
        let replace = sdk.replace_desired(&replacement, Retirement::Drain);
        let replay =
            sdk.replay_webhook_root(&source, revision, replay_key, DuplicateRisk::Acknowledge);
        tokio::pin!(replace, replay);
        queue(replace.as_mut(), replay.as_mut()).await;
        drop(intake);
        let (replaced, result) = tokio::join!(replace, replay);
        replaced.unwrap();
        assert_eq!(result, Err(ControlError::RevisionNotActive));
    }
    for wrong in [&b, &peer] {
        assert_eq!(
            sdk.replay_webhook_root(
                &source,
                &wrong.revision().0,
                replay_key,
                DuplicateRisk::Acknowledge
            )
            .await,
            Err(ControlError::StaleTarget)
        );
    }
    assert_eq!(sdk.inspect().await.unwrap().jobs.len(), 3); // No replacement-revision replay either.
    assert!(
        sdk.engine
            .rt
            .job_store
            .get(&blocked_run)
            .await
            .unwrap()
            .is_none()
    );
    drop(sdk);

    let sdk = open(path);
    sdk.resume_desired().await.unwrap();
    assert!(trace(&sdk, &blocked_run).await.jobs.is_empty());
    let reopened = trace(&sdk, &source).await;
    let dead = row(&reopened, &delivery);
    assert_eq!(dead.revision_lifecycle, Some(RevisionLifecycle::Draining));
    assert!(!dead.resume_blocked_by_cancel);
    assert_eq!(dead.revision.as_deref(), Some(revision));
    assert_eq!(dead.docket, Some(("fixture".into(), "sample".into())));
    assert_eq!(dead.record, old.record);
    assert_eq!(
        (dead.incarnation, dead.terminal_cycle),
        (old.incarnation, old.terminal_cycle)
    );
    sdk.resume_dead_letter(ticket(old), DuplicateRisk::Acknowledge)
        .await
        .unwrap();
    assert_eq!(
        sdk.resume_dead_letter(ticket(old), DuplicateRisk::Acknowledge)
            .await,
        Err(ControlError::StaleTarget)
    );
    let other = sdk
        .submit(
            "fixture",
            "other",
            "other",
            "sensitive-record-label",
            json!(PRIVATE),
        )
        .await
        .unwrap();
    let fresh = submit(&sdk, "new").await;
    for _ in 0..7 {
        assert!(sdk.process_once("drain").await.unwrap().is_some());
    }
    assert!(sdk.process_once("no-more-jobs").await.unwrap().is_none());
    let other_trace = trace(&sdk, &other).await;
    assert!(other_trace.jobs.iter().all(|row| row.revision.as_deref()
        == Some(peer.revision().0.as_str())
        && row.docket.as_ref().is_some_and(|(_, name)| name == "other")));
    let a2 = trace(&sdk, &pending).await;
    let b1 = trace(&sdk, &fresh).await;
    for (view, docket, endpoint) in [
        (&a2, &a, "a"),
        (&b1, &b, "b"),
        (&other_trace, &peer, "peer"),
    ] {
        assert_eq!(view.jobs.len(), 2);
        let delivery = view
            .jobs
            .iter()
            .find(|row| row.destination.as_deref() == Some("sink"))
            .unwrap();
        assert_eq!(delivery.state, "Succeeded");
        assert_eq!(
            delivery.revision.as_deref(),
            Some(docket.revision().0.as_str())
        );
        assert!(
            calls
                .lock()
                .unwrap()
                .contains(&(format!("/{PRIVATE}/{endpoint}"), delivery.id.clone()))
        );
    }
    let live_replay = sdk
        .replay_webhook_root(
            &fresh,
            &b.revision().0,
            "accepted",
            DuplicateRisk::Acknowledge,
        )
        .await
        .unwrap();
    assert_ne!(live_replay, fresh);
    for _ in 0..2 {
        sdk.process_once("replay").await.unwrap().unwrap();
    }
    assert_ne!(
        trace(&sdk, &live_replay)
            .await
            .jobs
            .iter()
            .find(|row| row.destination.is_some())
            .unwrap()
            .id,
        b1.jobs
            .iter()
            .find(|row| row.destination.is_some())
            .unwrap()
            .id
    );
    drop(sdk);

    let sdk = open(path);
    let final_view = trace(&sdk, &source).await;
    let resumed = row(&final_view, &delivery);
    assert_eq!(resumed.state, "Succeeded");
    assert_eq!(resumed.completed_attempts, 2);
    assert_eq!(resumed.destination.as_deref(), Some("sink"));
    assert_eq!(resumed.causation, source);
    assert_eq!(resumed.record, row(&final_view, &source).record);
    assert_eq!(resumed.record, old.record);
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(path, id)| path == &format!("/{PRIVATE}/a") && id == &delivery)
            .count(),
        2
    );
    let json = serde_json::to_string(&final_view).unwrap();
    for secret in [&url, PRIVATE, "sensitive-record-label", replay_key] {
        assert!(!json.contains(secret));
    }
    server.abort();
}

#[tokio::test]
async fn cancel_cutover_wins_resume_and_fences_worker_across_restart_and_rollback() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("combined.db");
    let path = path.to_str().unwrap();
    let a = fixture_plan("http://127.0.0.1:1/a", "sample");
    let peer = fixture_plan("http://127.0.0.1:1/peer", "other");
    let sdk = open(path);
    sdk.replace_desired(&[a.clone(), peer.clone()], Retirement::Drain)
        .await
        .unwrap();
    let dead = submit(&sdk, "terminal").await;
    let raw = || JobExecutionOutcome::FatalFailure {
        message: PRIVATE.into(),
        execution_id: None,
        diagnostics: None,
    };
    let caps = Default::default();
    let store = &sdk.engine.rt.job_store;
    let lease = || store.lease_due("default", "fixture", sdk.engine.rt.clock().now(), 60, &caps);
    let grant = lease().await.unwrap().unwrap();
    assert_eq!(grant.id, dead);
    assert_eq!(
        store.commit_execution(&grant, raw()).await.unwrap(),
        CommitResult::Committed
    );
    let selected = trace(&sdk, &dead).await;
    let ticket = ticket(row(&selected, &dead));
    let stale = submit(&sdk, "leased").await;
    let grant = lease().await.unwrap().unwrap();
    assert_eq!(grant.id, stale);
    let untouched = sdk
        .submit(
            "fixture",
            "other",
            "other",
            "sensitive-record-label",
            json!(PRIVATE),
        )
        .await
        .unwrap();
    {
        let desired = [peer.clone()];
        let intake = sdk.intake.lock().await;
        let cancel = sdk.replace_desired(&desired, Retirement::Cancel);
        let resume = sdk.resume_dead_letter(ticket, DuplicateRisk::Acknowledge);
        tokio::pin!(cancel, resume);
        queue(cancel.as_mut(), resume.as_mut()).await;
        drop(intake);
        let (canceled, result) = tokio::join!(cancel, resume);
        canceled.unwrap();
        assert_eq!(result, Err(ControlError::RevisionCanceled));
    }
    assert_eq!(
        row(&trace(&sdk, &dead).await, &dead).revision_lifecycle,
        Some(RevisionLifecycle::Canceled)
    );
    drop(sdk); // Durable cancellation committed, but no cancellation sweep has run.

    let sdk = open(path);
    sdk.resume_desired().await.unwrap();
    assert_ne!(
        sdk.engine
            .rt
            .job_store
            .commit_execution(&grant, raw())
            .await
            .unwrap(),
        CommitResult::Committed
    );
    assert_eq!(row(&trace(&sdk, &stale).await, &stale).state, "Canceled");
    assert_eq!(
        row(&trace(&sdk, &untouched).await, &untouched).state,
        "Enqueued"
    );
    assert_eq!(
        sdk.resume_dead_letter(ticket, DuplicateRisk::Acknowledge)
            .await,
        Err(ControlError::RevisionCanceled)
    );
    let request = "cannot-admit";
    assert_eq!(
        sdk.replay_webhook_root(&stale, &a.revision().0, request, DuplicateRisk::Acknowledge)
            .await,
        Err(ControlError::RevisionCanceled)
    );
    assert!(
        trace(
            &sdk,
            &key(&["operator-replay", &stale, &a.revision().0, request])
        )
        .await
        .jobs
        .is_empty()
    );
    assert!(sdk.cancel_job(&untouched).await.unwrap()); // Managed controls still work on the other docket.
    sdk.replace_desired(&[a.clone(), peer], Retirement::Cancel)
        .await
        .unwrap();
    drop(sdk);

    let sdk = open(path);
    sdk.resume_desired().await.unwrap();
    let view = trace(&sdk, &dead).await;
    let old = row(&view, &dead);
    assert_eq!(old.revision_lifecycle, Some(RevisionLifecycle::Active));
    assert!(old.resume_blocked_by_cancel);
    assert_eq!(old.terminal_cycle, ticket.terminal_cycle);
    assert_eq!(
        sdk.resume_dead_letter(ticket, DuplicateRisk::Acknowledge)
            .await,
        Err(ControlError::RevisionCanceled)
    );
    let new = submit(&sdk, "new after rollback").await;
    let store = &sdk.engine.rt.job_store;
    let fresh = store
        .lease_due("default", "fresh", sdk.engine.rt.clock().now(), 60, &caps)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.id, new);
    assert_eq!(
        store.commit_execution(&fresh, raw()).await.unwrap(),
        CommitResult::Committed
    );
    let new_view = trace(&sdk, &new).await;
    sdk.resume_dead_letter(
        super::ticket(row(&new_view, &new)),
        DuplicateRisk::Acknowledge,
    )
    .await
    .unwrap();
    // Reapplying an unchanged revision under Cancel must not fence its letters.
    let fresh_id = submit(&sdk, "unchanged cancel").await;
    assert!(sdk.cancel_job(&new).await.unwrap());
    let fresh = store
        .lease_due("default", "fresh", sdk.engine.rt.clock().now(), 60, &caps)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.id, fresh_id);
    assert_eq!(
        store.commit_execution(&fresh, raw()).await.unwrap(),
        CommitResult::Committed
    );
    sdk.replace_desired(&sdk.desired_plans().unwrap(), Retirement::Cancel)
        .await
        .unwrap();
    let fresh_view = trace(&sdk, &fresh_id).await;
    sdk.resume_dead_letter(
        super::ticket(row(&fresh_view, &fresh_id)),
        DuplicateRisk::Acknowledge,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn live_delivery_resume_cutover_wins_and_receipt_remains_stable() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("live.db");
    let path = path.to_str().unwrap();
    let a = fixture_plan("http://127.0.0.1:1/a", "sample");
    let peer = fixture_plan("http://127.0.0.1:1/peer", "other");
    let sdk = open(path);
    sdk.replace_desired(&[a.clone(), peer.clone()], Retirement::Drain)
        .await
        .unwrap();
    let run = submit(&sdk, "failed-live").await;
    sdk.process_once("transform").await.unwrap();
    // Inject an actual uncertain delivery attempt without waiting for HTTP timeout.
    let grant = sdk
        .engine
        .rt
        .job_store
        .lease_due(
            "default",
            "fixture",
            sdk.engine.rt.clock().now(),
            60,
            &Default::default(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sdk.engine
            .rt
            .job_store
            .commit_execution(
                &grant,
                JobExecutionOutcome::FatalFailure {
                    message: "delivery unknown outcome; remote acceptance possible".into(),
                    execution_id: None,
                    diagnostics: Some(PRIVATE.into())
                }
            )
            .await
            .unwrap(),
        CommitResult::Committed
    );
    let view = trace(&sdk, &run).await;
    let failed = row(&view, &grant.id);
    assert_eq!(
        failed.attempt_history[0].delivery_evidence,
        Some("unknown_remote_outcome")
    );
    assert!(!serde_json::to_string(&view).unwrap().contains(PRIVATE));
    let action = |request_id| LiveResume {
        actor: "alice",
        tenant: "fixture",
        integration: "sample",
        request_id,
        reason: "operator_reconciled",
        ticket: ticket(failed),
        duplicate_risk: DuplicateRisk::Acknowledge,
    };
    {
        let desired = [peer.clone()];
        let lock = sdk.intake.lock().await;
        let cutover = sdk.replace_desired(&desired, Retirement::Cancel);
        let resume = sdk.live_resume(action("cutover"));
        tokio::pin!(cutover, resume);
        queue(cutover.as_mut(), resume.as_mut()).await;
        drop(lock);
        let (c, r) = tokio::join!(cutover, resume);
        c.unwrap();
        assert_eq!(r.unwrap().result, "revision_canceled");
    }
    drop(sdk);
    let sdk = open(path);
    sdk.resume_desired().await.unwrap();
    sdk.replace_desired(&[a, peer], Retirement::Drain)
        .await
        .unwrap();
    assert_eq!(
        sdk.live_resume(action("cutover")).await.unwrap().result,
        "revision_canceled"
    );
    assert_eq!(
        sdk.live_resume(action("after-rollback"))
            .await
            .unwrap()
            .result,
        "revision_canceled"
    );
    assert_eq!(
        row(&trace(&sdk, &run).await, &grant.id).terminal_cycle,
        failed.terminal_cycle
    );
}
