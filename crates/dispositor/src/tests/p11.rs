use super::*;

fn plan(base: &str, integration: &str, rev: &str) -> IntegrationPlan {
    let mut docket: Value = serde_json::from_str(&yaml(base, rev, true)).unwrap();
    docket["integration"] = json!(integration);
    compile_yaml(&docket.to_string()).unwrap()
}

#[tokio::test]
async fn desired_change_remove_rollback_rejects_whole_candidate_and_preserves_work() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(Count::default());
    let sdk = Sdk::open(&db(&dir), Options::default()).unwrap();
    version(&sdk, "A", &count);
    version(&sdk, "B", &count);
    let a = plan(&f.base, "one", "A");
    let removed = plan(&f.base, "two", "A");
    let b = plan(&f.base, "one", "B");
    let added = plan(&f.base, "three", "B");
    let initial = [a.clone(), removed.clone()];
    let changed = [b.clone(), added.clone()];
    sdk.replace_desired(&initial, Retirement::Drain)
        .await
        .unwrap();
    sdk.resume_desired().await.unwrap();
    let old = sdk
        .submit("fixture", "one", "old", "r", json!(1))
        .await
        .unwrap();
    let schedules_before = sdk.engine.rt.recurring_store.list().await.unwrap();
    let missing = plan(&f.base, "missing", "C");
    for invalid in [vec![b.clone(), a.clone()], vec![b.clone(), missing]] {
        assert!(
            sdk.replace_desired(&invalid, Retirement::Cancel)
                .await
                .is_err()
        );
        assert_eq!(sdk.inspect().await.unwrap().active.len(), 2);
        assert_eq!(
            sdk.active("fixture", "one").unwrap().revision(),
            a.revision()
        );
        assert!(!sdk.engine.retired(&a.revision().0).unwrap());
        assert_eq!(
            serde_json::to_value(sdk.engine.rt.recurring_store.list().await.unwrap()).unwrap(),
            serde_json::to_value(&schedules_before).unwrap()
        );
    }
    sdk.replace_desired(&changed, Retirement::Drain)
        .await
        .unwrap();
    assert!(sdk.active("fixture", "two").is_err());
    assert_eq!(
        sdk.active("fixture", "three").unwrap().revision(),
        added.revision()
    );
    let new = sdk
        .submit("fixture", "one", "new", "r", json!(2))
        .await
        .unwrap();
    // Crash-equivalent: reopen after registry commit but before schedule projection.
    drop(sdk);
    let sdk = Sdk::open(&db(&dir), Options::default()).unwrap();
    version(&sdk, "A", &count);
    version(&sdk, "B", &count);
    sdk.resume_desired().await.unwrap();
    let enabled = |s: Vec<stasis::domain::runtime::recurring::RecurringDefinition>| {
        s.into_iter()
            .filter(|d| d.enabled)
            .map(|d| d.id)
            .collect::<HashSet<_>>()
    };
    let ids = |p: &[IntegrationPlan]| {
        p.iter()
            .map(|p| crate::sdk::schedule_id(&p.revision().0))
            .collect::<HashSet<_>>()
    };
    let store = &sdk.engine.rt.recurring_store;
    assert_eq!(enabled(store.list().await.unwrap()), ids(&changed));
    sdk.replace_desired(&initial, Retirement::Drain)
        .await
        .unwrap();
    sdk.resume_desired().await.unwrap();
    assert_eq!(enabled(store.list().await.unwrap()), ids(&initial));
    assert_eq!(store.list().await.unwrap().len(), 4);
    sdk.resume_desired().await.unwrap();
    assert_eq!(store.list().await.unwrap().len(), 4);
    drain(&sdk).await;
    let inspected = sdk.inspect().await.unwrap();
    for (id, plan) in [(old, a), (new, b)] {
        let job = inspected.jobs.iter().find(|j| j.id == id).unwrap();
        assert_eq!(job.state, "Succeeded");
        assert_eq!(job.revision.as_deref(), Some(plan.revision().0.as_str()));
    }
    let requests = f.remote.requests.lock().unwrap();
    for v in ["A", "B"] {
        assert_eq!(requests.iter().filter(|r| r.2["version"] == v).count(), 2);
    }
}

#[tokio::test]
async fn desired_cancel_recovers_queued_children_and_does_not_cancel_unchanged_docket() {
    let f = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(Count::default());
    let sdk = Sdk::open(&db(&dir), Options::default()).unwrap();
    version(&sdk, "A", &count);
    let one = plan(&f.base, "one", "A");
    let two = plan(&f.base, "two", "A");
    sdk.replace_desired(&[one.clone(), two.clone()], Retirement::Drain)
        .await
        .unwrap();
    let parent = sdk
        .submit("fixture", "one", "first", "r", json!(1))
        .await
        .unwrap();
    assert_eq!(sdk.process_once("stage").await.unwrap().unwrap(), parent);
    let queued = sdk
        .submit("fixture", "one", "queued", "r", json!(2))
        .await
        .unwrap();
    let unchanged = sdk
        .submit("fixture", "two", "untouched", "r", json!(3))
        .await
        .unwrap();
    sdk.replace_desired(std::slice::from_ref(&two), Retirement::Cancel)
        .await
        .unwrap();
    drop(sdk);
    let sdk = Sdk::open(&db(&dir), Options::default()).unwrap();
    version(&sdk, "A", &count);
    sdk.resume_desired().await.unwrap();
    let inspect = sdk.inspect().await.unwrap();
    assert_eq!(
        inspect
            .jobs
            .iter()
            .filter(|j| j.state == "Canceled"
                && j.revision.as_deref() == Some(one.revision().0.as_str()))
            .count(),
        3
    );
    assert_eq!(
        inspect.jobs.iter().find(|j| j.id == queued).unwrap().state,
        "Canceled"
    );
    assert_eq!(
        inspect
            .jobs
            .iter()
            .find(|j| j.id == unchanged)
            .unwrap()
            .state,
        "Enqueued"
    );
    sdk.replace_desired(&[one.clone(), two], Retirement::Drain)
        .await
        .unwrap();
    assert_eq!(
        sdk.submit("fixture", "one", "queued", "r", json!(2))
            .await
            .unwrap(),
        queued
    );
    let fresh = sdk
        .submit("fixture", "one", "fresh", "r", json!(4))
        .await
        .unwrap();
    while sdk.process_once("post-rollback").await.unwrap().is_some() {}
    let inspect = sdk.inspect().await.unwrap();
    assert_eq!(
        inspect.jobs.iter().find(|j| j.id == queued).unwrap().state,
        "Canceled"
    );
    assert_eq!(
        inspect.jobs.iter().find(|j| j.id == fresh).unwrap().state,
        "Succeeded"
    );
    assert_eq!(f.remote.requests.lock().unwrap().len(), 4);
    sdk.replace_desired(&[], Retirement::Drain).await.unwrap();
    assert!(sdk.resume_desired().await.unwrap().is_empty());
}

#[tokio::test]
async fn desired_cancel_fences_running_delivery_while_drain_allows_completion() {
    use tokio::sync::Notify;
    for retirement in [Retirement::Drain, Retirement::Cancel] {
        let started = Arc::new(Notify::new());
        let finish = Arc::new(Notify::new());
        let route = {
            let (started, finish) = (started.clone(), finish.clone());
            move || async move {
                started.notify_one();
                finish.notified().await;
                StatusCode::NO_CONTENT
            }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/a", post(route)))
                .await
                .unwrap();
        });
        let dir = tempfile::tempdir().unwrap();
        let sdk = Sdk::open(&db(&dir), Options::default()).unwrap();
        echo(&sdk, "A");
        let mut docket: Value = serde_json::from_str(&yaml(&base, "A", false)).unwrap();
        docket["destinations"].as_array_mut().unwrap().truncate(1);
        let plan = compile_yaml(&docket.to_string()).unwrap();
        sdk.replace_desired(&[plan], Retirement::Drain)
            .await
            .unwrap();
        sdk.submit("fixture", "sample", "old", "r", json!(1))
            .await
            .unwrap();
        sdk.process_once("record").await.unwrap().unwrap();
        let worker = tokio::spawn({
            let sdk = sdk.clone();
            async move { sdk.process_once("delivery").await }
        });
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .unwrap();
        sdk.replace_desired(&[], retirement).await.unwrap();
        sdk.resume_desired().await.unwrap();
        if retirement == Retirement::Cancel {
            // Durable cancellation must be visible before a response arrives.
            let inspection = sdk.inspect().await.unwrap();
            assert!(
                inspection
                    .jobs
                    .iter()
                    .any(|j| j.kind.as_deref() == Some("delivery") && j.state == "Canceled")
            );
        }
        // The peer may already have accepted the request. Returning a success
        // must not overwrite the cancellation fence.
        finish.notify_one();
        tokio::time::timeout(Duration::from_secs(3), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let inspection = sdk.inspect().await.unwrap();
        let delivery = inspection
            .jobs
            .iter()
            .find(|j| j.kind.as_deref() == Some("delivery"))
            .unwrap();
        assert_eq!(
            delivery.state,
            if retirement == Retirement::Cancel {
                "Canceled"
            } else {
                "Succeeded"
            }
        );
        task.abort();
    }
}
