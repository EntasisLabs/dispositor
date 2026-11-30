use serde_json::{Value, json};
use std::{
    process::{Child, Command, Stdio},
    time::Duration,
};
struct Host(Child);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhook_acceptance_is_durable_reload_and_inspection_are_redacted() {
    let dir = tempfile::tempdir().unwrap();
    let docket = dir.path().join("docket.yaml");
    let db = dir.path().join("host.db");
    let log = dir.path().join("host.log");
    let remote = axum::Router::new().route(
        "/accept",
        axum::routing::post(|| async { axum::http::StatusCode::NO_CONTENT }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/accept", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, remote).await.unwrap() });
    let yaml=json!({"version":1,"tenant":"fixture","integration":"sample","webhook":true,"transform":{"entrypoint":"echo","artifact_digest":"native-fixture"},"destinations":[{"id":"a","url":url}]}).to_string();
    std::fs::write(&docket, &yaml).unwrap();
    let mut host = Host(
        Command::new(env!("CARGO_BIN_EXE_dispositord"))
            .arg("run")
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
    let body = json!({"id":"record","payload":{"secret":"must-not-appear"}});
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
    for _ in 0..100 {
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
        if i["jobs"].as_array().unwrap().len() == 2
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
    assert_eq!(completed["jobs"].as_array().unwrap().len(), 2);
    assert!(
        completed["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|j| j["state"] == "Succeeded")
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
