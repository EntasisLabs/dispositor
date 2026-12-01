use super::*;
use axum::http::Uri;
use contracts::keryx::{MatrixBinding, lower_matrix};
use std::collections::HashSet;

#[derive(Default)]
struct Wire {
    pages: Mutex<Vec<String>>,
    deliveries: Mutex<Vec<String>>,
}

async fn page(State(wire): State<Arc<Wire>>, uri: Uri) -> Json<Value> {
    let query = uri.query().unwrap();
    let (offset, size) = match query {
        "offset=0&limit=2" => (0, 2),
        "offset=2&limit=2" => (2, 2),
        "offset=0&limit=3" => (0, 3),
        "offset=3&limit=3" => (3, 3),
        _ => panic!("unexpected page"),
    };
    wire.pages.lock().unwrap().push(uri.to_string());
    Json(
        json!({"offset":offset,"size":size,"total":4,"records":(offset .. (offset + size).min(4)).map(|n| json!({"id":format!("r{n}"), "payload":n})).collect::<Vec<_>>()}),
    )
}

async fn sink(State(wire): State<Arc<Wire>>, headers: HeaderMap) -> StatusCode {
    wire.deliveries
        .lock()
        .unwrap()
        .push(headers["idempotency-key"].to_str().unwrap().into());
    StatusCode::NO_CONTENT
}

#[tokio::test]
async fn matrix_recurring_delays_and_revision_pinned_checkpoint_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let clock = Arc::new(ManualClock(EPOCH.into()));
    let sdk = open(&path, clock.clone());
    let wire = Arc::new(Wire::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let router = Router::new()
        .route("/source/{tenant}/{endpoint}/{route}", get(page))
        .route("/sink/{tenant}/{endpoint}", post(sink))
        .route("/override/{tenant}/{endpoint}", post(sink))
        .with_state(wire.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let yaml = include_str!("../../../../examples/keryx/p07-matrix.yaml")
        .replace(":8090", &format!(":{port}"))
        .replace("0 0 29 2 *", "* * * * *")
        .replace("0 1 29 2 *", "*/2 * * * *")
        .replace("0 2 29 2 *", "*/3 * * * *")
        .lines()
        .filter(|line| !line.trim_start().starts_with("authentication:"))
        .collect::<Vec<_>>()
        .join("\n");
    let bindings =
        [("a-b", "c"), ("a-b", "b-c"), ("a", "b-c")].map(|(tenant, endpoint)| MatrixBinding {
            tenant_id: tenant.into(),
            endpoint_id: endpoint.into(),
            binding: ReceiverBinding {
                version: 1,
                tenant: tenant.into(),
                entrypoint: "echo".into(),
                bundle_digest: format!("sha256:{}", "a".repeat(64)),
            },
        });
    let matrix = lower_matrix(&compile_yaml(&yaml).unwrap(), &bindings).unwrap();
    sdk.activate_keryx_matrix(&matrix).await.unwrap();
    clock.set(59);
    assert_eq!(sdk.tick().await.unwrap(), 0);
    clock.set(60);
    assert_eq!(sdk.tick().await.unwrap(), 1); // Global cron only.
    sdk.process_once("start").await.unwrap().unwrap();
    assert!(sdk.process_once("not-yet-due").await.unwrap().is_none());
    assert!(wire.pages.lock().unwrap().is_empty());
    clock.set(61);
    sdk.process_once("first-page").await.unwrap().unwrap();
    let old = &matrix.plans()[2].revision().0;
    let before = sdk.inspect().await.unwrap();
    assert_eq!(
        before
            .jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("page")
                && j.state == "Succeeded"
                && j.revision.as_ref() == Some(old))
            .count(),
        1
    );
    assert_eq!(
        before
            .jobs
            .iter()
            .filter(|j| j.kind.as_deref() == Some("page")
                && j.state == "Enqueued"
                && j.revision.as_ref() == Some(old))
            .count(),
        1
    );
    drop(sdk);
    let sdk = open(&path, clock.clone());
    sdk.resume_keryx_matrix().await.unwrap();
    assert_eq!(sdk.tick().await.unwrap(), 0); // No restart replay of global cron.
    // Replace the active global pair's URL; its committed checkpoint must
    // still continue from the old revision after restart and reload.
    let new = lower_matrix(
        &compile_yaml(&yaml.replace("{endpoint_id}/{route}", "{endpoint_id}/new-{route}")).unwrap(),
        &bindings,
    )
    .unwrap();
    assert_ne!(new.plans()[2].revision(), matrix.plans()[2].revision());
    sdk.activate_keryx_matrix(&new).await.unwrap();
    drain(&sdk).await;
    assert_eq!(
        *wire.pages.lock().unwrap(),
        [
            "/source/a/b-c/endpoint?offset=0&limit=3",
            "/source/a/b-c/endpoint?offset=3&limit=3"
        ]
    );
    clock.set(120);
    assert_eq!(sdk.tick().await.unwrap(), 2); // Tenant and global, not pair override.
    for _ in 0..2 {
        sdk.process_once("schedule-delay").await.unwrap().unwrap();
    }
    assert!(sdk.process_once("not-yet-due").await.unwrap().is_none());
    assert_eq!(wire.pages.lock().unwrap().len(), 2); // Both starts delayed.
    clock.set(121);
    drain(&sdk).await;
    clock.set(180);
    assert_eq!(sdk.tick().await.unwrap(), 2); // Pair and global, not tenant.
    for _ in 0..12 {
        if sdk.process_once("due-only").await.unwrap().is_none() {
            break;
        }
    }
    assert_eq!(
        wire.pages.lock().unwrap().last().unwrap(),
        "/source/a-b/c/new-pair?offset=2&limit=2"
    );
    clock.set(181);
    drain(&sdk).await;
    let pages = wire.pages.lock().unwrap();
    assert_eq!(pages.len(), 10);
    let deliveries = wire.deliveries.lock().unwrap();
    assert_eq!(deliveries.len(), 20);
    assert_eq!(deliveries.iter().collect::<HashSet<_>>().len(), 20);
    eprintln!(
        "P07 clock: UTC tick counts at :59/:60/:61/:120/:180 = 0/1/0/2/2; delayed roots not runnable immediately; old [0,3] checkpoint across SQLite reopen + revision replacement; 10 GETs and 20 unique delivery keys across 5 recurring runs"
    );
    server.abort();
}
