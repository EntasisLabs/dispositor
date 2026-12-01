//! Real host, source credential and pinned WASM end-to-end smoke test. The SDK
//! fixtures cover recurring materialization with a controlled clock separately.
use super::*;
use axum::{http::HeaderMap, routing::get};
use sha2::{Digest, Sha256};
use std::os::unix::fs::PermissionsExt;

#[tokio::test]
async fn compiled_poller_host_scopes_source_auth_and_runs_pinned_wasm() {
    const KEY: &str = "P05-SYNTHETIC-SOURCE-KEY";
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let reference = publish(dir, "a", DIGEST_A);
    fs::write(
        dir.join("policy.json"),
        json!({DIGEST_A:["core.echo"]}).to_string(),
    )
    .unwrap();
    let source_calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::new(Mutex::new(None));
    let poll = source_calls.clone();
    let sink = observed.clone();
    let router = Router::new()
        .route(
            "/poll",
            get(move |h: HeaderMap| async move {
                assert_eq!(h["x-api-key"], KEY);
                assert!(!h.contains_key("authorization"));
                poll.fetch_add(1, Ordering::SeqCst);
                Json(json!({"records":[{"id":"fixture-record","payload":{"id":123}}]}))
            }),
        )
        .route(
            "/sink",
            post(move |h: HeaderMap, Json(body): Json<Value>| async move {
                assert!(!h.contains_key("x-api-key"));
                assert!(!h.contains_key("authorization"));
                *sink.lock().unwrap() = Some(body);
                StatusCode::NO_CONTENT
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/poll", listener.local_addr().unwrap());
    let dest = source.replace("/poll", "/sink");
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let yaml = include_str!("../../../../examples/keryx/p05-poller.yaml")
        .replace("* * * * *", "0 0 29 2 *")
        .replace("http://127.0.0.1:8090/poll", &source)
        .replace("http://127.0.0.1:8091/sink", &dest)
        .replace(
            "    timeout_seconds: 10",
            "    authentication: {type: api_key, secret_env: approved}",
        );
    let package = dir.join("poller.json");
    replace(
        &package,
        &json!({"docket_yaml":yaml, "binding":{
            "version":1,"tenant":"fixture","entrypoint": reference["entrypoint"],"bundle_digest": reference["artifact_digest"]
        }}),
    );
    let db = dir.join("poller.db");
    let grant = |url: &str| {
        format!(
            "DISPOSITOR_SOURCE_FILE_{:X}",
            Sha256::digest(
                serde_json::to_vec(&["fixture", "sample", url, "api_key", "approved"]).unwrap()
            )
        )
    };
    let secret = dir.join("approved.private");
    fs::write(&secret, KEY).unwrap();
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o600)).unwrap();
    let command = || {
        let mut cmd = cli(dir);
        cmd.arg("run-keryx-poller")
            .arg(&package)
            .arg(&db)
            .args(["127.0.0.1:0", "1"]);
        cmd
    };
    let refused = stderr(
        command()
            .env_remove(grant(&source))
            .env(grant(&dest), &secret)
            .output()
            .unwrap(),
    );
    assert!(
        refused.contains("scheduler.server.authentication.secret_env"),
        "{refused}"
    );
    assert!(!refused.contains(KEY));
    assert!(!db.exists());
    let log = dir.join("poller.log");
    let start = || {
        Host(
            command()
                .env(grant(&source), &secret)
                .env("HTTP_PROXY", "http://127.0.0.1:1")
                .env("ALL_PROXY", "http://127.0.0.1:1")
                .env_remove("NO_PROXY")
                .env_remove("no_proxy")
                .stdout(Stdio::null())
                .stderr(fs::File::create(&log).unwrap())
                .spawn()
                .unwrap(),
        )
    };
    let first = start();
    wait_log(&log, "dispositord fixture listening on").await;
    drop(first);
    let sdk = dispositor::Sdk::open(db.to_str().unwrap(), Default::default()).unwrap();
    sdk.poll("fixture", "sample", "host-smoke").await.unwrap();
    drop(sdk);
    let host = start();
    wait_log(&log, "dispositord fixture listening on").await;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(body) = observed.lock().unwrap().take() {
            assert_eq!(body["record_id"], "fixture-record");
            assert_eq!(body["script_revision"], "A");
            assert_eq!(body["executed_by"], "portable-wasm");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{}",
            fs::read_to_string(&log).unwrap()
        );
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(source_calls.load(Ordering::SeqCst), 1);
    assert!(!fs::read_to_string(&log).unwrap().contains(KEY));
    drop(host);
    server.abort();
}
