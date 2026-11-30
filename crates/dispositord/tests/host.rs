use dispositor::{Options, Sdk};
use dispositor_grapheme::{BundleStore, ExecutionLimits, GraphemeTransform};
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};
struct Host(Child);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn publish(store: &Path, revision: &str) -> Value {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../dispositor-grapheme/fixtures");
    let output = Command::new(env!("CARGO_BIN_EXE_dispositord"))
        .arg("bundle-publish")
        .arg(store)
        .arg(fixtures.join(format!("normalize-{revision}.gr")))
        .args(["Normalize", "core", "echo"])
        .arg(fixtures.join(format!("normalize-{revision}.wasm")))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhook_acceptance_is_durable_reload_and_inspection_are_redacted() {
    let dir = tempfile::tempdir().unwrap();
    let docket = dir.path().join("docket.yaml");
    let db = dir.path().join("host.db");
    let log = dir.path().join("host.log");
    let bundles = dir.path().join("bundles");
    let policy = dir.path().join("module-policy.json");
    let a = publish(&bundles, "a");
    let b = publish(&bundles, "b");
    let approved = [
        a["module_digest"].as_str().unwrap(),
        b["module_digest"].as_str().unwrap(),
    ]
    .into_iter()
    .map(|digest| (digest.to_owned(), ["core.echo".to_owned()].into()))
    .collect::<std::collections::BTreeMap<_, std::collections::BTreeSet<_>>>();
    std::fs::write(&policy, serde_json::to_vec(&approved).unwrap()).unwrap();
    let normalized = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let seen = normalized.clone();
    let remote = axum::Router::new().route(
        "/accept",
        axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
            let seen = seen.clone();
            async move {
                seen.lock().unwrap().push(body);
                axum::http::StatusCode::NO_CONTENT
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/accept", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, remote).await.unwrap() });
    let yaml = |reference: &Value| {
        json!({"version":1,"tenant":"fixture","integration":"sample","webhook":true,"transform":{"entrypoint":reference["entrypoint"],"artifact_digest":reference["artifact_digest"]},"destinations":[{"id":"a","url":url}]}).to_string()
    };
    // Queue A in the exact same file-backed DB while A is active. The actual
    // host starts in a fresh process with only B as its desired docket.
    let backend = Arc::new(
        GraphemeTransform::with_trusted_modules(
            BundleStore::open(&bundles).unwrap(),
            approved,
            ExecutionLimits::default(),
        )
        .unwrap(),
    );
    let sdk = Sdk::open_with_transform(db.to_str().unwrap(), Options::default(), backend).unwrap();
    let pa = sdk.activate_yaml(&yaml(&a)).await.unwrap();
    let old_id = sdk
        .submit(
            "fixture",
            "sample",
            "old-event",
            "old",
            json!({"name":" old "}),
        )
        .await
        .unwrap();
    drop(sdk);
    std::fs::write(&docket, yaml(&b)).unwrap();
    let mut host = Host(
        Command::new(env!("CARGO_BIN_EXE_dispositord"))
            .arg("run")
            .env("DISPOSITOR_BUNDLE_DIR", &bundles)
            .env("DISPOSITOR_MODULE_POLICY", &policy)
            .arg(&docket)
            .arg(&db)
            .args(["127.0.0.1:0", "2"])
            .stderr(Stdio::from(std::fs::File::create(&log).unwrap()))
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let base = loop {
        let logs = std::fs::read_to_string(&log).unwrap();
        if let Some(line) = logs
            .lines()
            .find_map(|l| l.strip_prefix("dispositord fixture listening on "))
        {
            break format!("http://{line}");
        }
        assert!(host.0.try_wait().unwrap().is_none(), "host exited: {logs}");
        assert!(
            tokio::time::Instant::now() < deadline,
            "host startup timed out: {logs}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let client = reqwest::Client::new();
    let endpoint = format!("{base}/webhooks/fixture/sample");
    let body = json!({"id":"record","payload":{"name":" new ","secret":"must-not-appear"}});
    assert_eq!(
        client
            .post(&endpoint)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let response = client
        .post(&endpoint)
        .header("Idempotency-Key", "event-1")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let id = response.json::<Value>().await.unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut previous = String::new();
    for _ in 0..400 {
        let i = client
            .get(format!("{base}/inspect"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let active = i["active"][0][2].as_str().unwrap();
        previous = active.into();
        assert!(!i.to_string().contains("must-not-appear"));
        if i["jobs"].as_array().unwrap().len() == 4
            && i["jobs"]
                .as_array()
                .unwrap()
                .iter()
                .all(|j| j["state"] == "Succeeded")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!previous.is_empty());
    let completed = client
        .get(format!("{base}/inspect"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(completed["jobs"].as_array().unwrap().len(), 4);
    assert!(
        completed["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|j| j["state"] == "Succeeded")
    );
    let observed = normalized.lock().unwrap().clone();
    assert_eq!(observed.len(), 2);
    for (record, name, rev, plan) in [
        ("old", "OLD", "A", pa.revision().0.as_str()),
        ("record", "NEW", "B", previous.as_str()),
    ] {
        let body = observed.iter().find(|v| v["record_id"] == record).unwrap();
        assert_eq!(body["name"], name);
        assert_eq!(body["plan_revision"], plan);
        assert_eq!(body["script_revision"], rev);
        assert_eq!(body["module_revision"], rev);
        assert_eq!(body["executed_by"], "portable-wasm");
    }
    assert!(
        completed["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|j| j["id"] == old_id && j["correlation"] == old_id)
    );
    std::fs::write(&docket, "version: invalid\n").unwrap();
    tokio::time::sleep(Duration::from_millis(750)).await;
    let i = client
        .get(format!("{base}/inspect"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(i["active"][0][2], previous);
    assert!(i["jobs"].as_array().unwrap().iter().any(|j| j["id"] == id));
    std::fs::remove_file(&docket).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let i = client
            .get(format!("{base}/inspect"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        if i["active"].as_array().unwrap().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "removal did not stop intake"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        client
            .post(&endpoint)
            .header("Idempotency-Key", "after-removal")
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        503
    );
    host.0.kill().unwrap();
    host.0.wait().unwrap();
    // Reopen via the public embedded SDK after killing the host. The 202's job
    // exists independently of the HTTP connection and process lifetime.
    let sdk = dispositor::Sdk::open(db.to_str().unwrap(), dispositor::Options::default()).unwrap();
    assert!(sdk.inspect().await.unwrap().jobs.iter().any(|j| j.id == id));
    // inspect CLI shares the same SDK and returns machine-readable evidence.
    let output = Command::new(env!("CARGO_BIN_EXE_dispositord"))
        .arg("inspect")
        .arg(&db)
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(serde_json::from_slice::<Value>(&output.stdout).is_ok());
    server.abort();
}
