//! Public Stasis primitive probe: no Dispositor queue, no upstream patch.
use chrono::Utc;
use stasis::{
    application::runtime::sqlite_runtime::SqliteRuntime,
    domain::runtime::{
        execution::{CommitResult, ExecutionGrant, JobExecutionOutcome},
        job::{Job, JobState, NewJob},
    },
    ports::outbound::runtime::job_store::JobStore,
};
fn job(id: &str) -> Job {
    NewJob {
        id: id.into(),
        queue: "default".into(),
        job_type: "probe".into(),
        payload_ref: "{}".into(),
        priority: 0,
        max_attempts: 3,
        idempotency_key: id.into(),
        correlation_id: "run".into(),
        causation_id: "parent".into(),
        trace_id: "run".into(),
        input_provenance: None,
        placement: Default::default(),
        scheduled_at: Utc::now(),
        backoff_policy: Default::default(),
    }
    .into_job()
}
fn success() -> JobExecutionOutcome {
    JobExecutionOutcome::Success {
        output_provenance: None,
        execution_id: None,
        diagnostics: None,
    }
}
#[tokio::test]
async fn file_sqlite_page_and_record_handoffs_survive_abort_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("handoff.db").to_str().unwrap().to_owned();
    // Run both handoffs through exactly the same primitive, including rollback
    // after children are staged and a completion write is rejected by SQLite.
    for (parent, children) in [
        ("page", vec!["record-1", "record-2", "page-cursor-2"]),
        ("record-1", vec!["delivery-a", "delivery-b"]),
    ] {
        let rt = SqliteRuntime::open_path(&path).unwrap();
        if rt.job_store.get(parent).await.unwrap().is_none() {
            rt.job_store.insert(job(parent)).await.unwrap();
        }
        // Isolate this parent from the previously admitted page's other children.
        let snapshot = rt.job_store.get(parent).await.unwrap().unwrap();
        let queue = snapshot.queue.clone();
        let mut leased = None;
        for _ in 0..10 {
            let j = rt
                .job_store
                .lease_due(&queue, "probe", Utc::now(), 120, &Default::default())
                .await
                .unwrap()
                .unwrap();
            if j.id == parent {
                leased = Some(j);
                break;
            }
            rt.job_store.commit_execution(&j, success()).await.unwrap();
        }
        let leased = leased.unwrap();
        let grant = ExecutionGrant::from_job(&leased).unwrap();
        for child in &children {
            rt.job_store.stage_child(&grant, job(child)).await.unwrap();
        }
        rt.job_store.session().execute("CREATE TRIGGER fail_completion BEFORE UPDATE ON runtime_job BEGIN SELECT RAISE(ABORT,'injected completion failure'); END",[]).unwrap();
        assert!(
            rt.job_store
                .commit_execution(&leased, success())
                .await
                .is_err()
        );
        drop(rt);
        let rt = SqliteRuntime::open_path(&path).unwrap();
        assert_eq!(
            rt.job_store.get(parent).await.unwrap().unwrap().state,
            JobState::Leased
        );
        for child in &children {
            assert!(rt.job_store.get(child).await.unwrap().is_none());
        }
        rt.job_store
            .session()
            .execute("DROP TRIGGER fail_completion", [])
            .unwrap();
        assert_eq!(
            rt.job_store
                .commit_execution(&leased, success())
                .await
                .unwrap(),
            CommitResult::Committed
        );
        assert_eq!(
            rt.job_store
                .commit_execution(&leased, success())
                .await
                .unwrap(),
            CommitResult::AlreadyCommittedSameDigest
        );
        drop(rt);
        let rt = SqliteRuntime::open_path(&path).unwrap();
        assert_eq!(
            rt.job_store.get(parent).await.unwrap().unwrap().state,
            JobState::Succeeded
        );
        for child in children {
            assert!(rt.job_store.get(child).await.unwrap().is_some());
        }
    }
}
