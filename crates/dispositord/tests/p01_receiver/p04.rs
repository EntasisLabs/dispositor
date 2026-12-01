//! Real HTTP fixture for P04 using the common compiled receiver harness.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p04_loopback_forwarding_retains_independent_delivery_attempts() {
    use axum::http::Method;
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;

    const OLD: &str = "P04-SYNTHETIC-EXPIRED";
    const NEW: &str = "P04-SYNTHETIC-FRESH";
    const API: &str = "P04-SYNTHETIC-API";
    #[derive(Clone)]
    struct Call {
        dest: String,
        record: String,
        key: String,
        at: Instant,
    }
    let calls = Arc::new(Mutex::new(Vec::<Call>::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sink = calls.clone();
    let server = tokio::spawn(async move {
        let router = Router::new().route(
            "/{dest}",
            axum::routing::any(
                move |RoutePath(dest): RoutePath<String>,
                      method: Method,
                      headers: axum::http::HeaderMap,
                      Json(body): Json<Value>| {
                    let sink = sink.clone();
                    async move {
                        let record = body["record_id"].as_str().unwrap().to_owned();
                        let key = headers["idempotency-key"].to_str().unwrap().to_owned();
                        assert!(!headers["x-correlation-id"].is_empty());
                        assert_eq!(headers["content-type"], "application/json");
                        let ordinal = {
                            let mut calls = sink.lock().unwrap();
                            let ordinal = calls
                                .iter()
                                .filter(|c| c.dest == dest && c.record == record)
                                .count();
                            calls.push(Call {
                                dest: dest.clone(),
                                record: record.clone(),
                                key,
                                at: Instant::now(),
                            });
                            ordinal
                        };
                        match dest.as_str() {
                            "a" => {
                                assert_eq!(method, Method::PUT);
                                assert_eq!(headers["x-fixture-label"], "public-test");
                                assert_eq!(headers["x-api-key"], API);
                                assert!(!headers.contains_key("authorization"));
                                StatusCode::NO_CONTENT.into_response()
                            }
                            "b" => {
                                assert_eq!(method, Method::PATCH);
                                assert!(!headers.contains_key("x-api-key"));
                                if record == "rotate" && ordinal == 0 {
                                    assert_eq!(headers["authorization"], format!("Bearer {OLD}"));
                                    return (StatusCode::UNAUTHORIZED, OLD).into_response();
                                }
                                assert_eq!(headers["authorization"], format!("Bearer {NEW}"));
                                match record.as_str() {
                                    // Accept effect but never deliver an HTTP response.
                                    "ack" if ordinal == 0 => std::future::pending().await,
                                    "exhaust" => {
                                        (StatusCode::SERVICE_UNAVAILABLE, NEW).into_response()
                                    }
                                    "reject" => (StatusCode::FORBIDDEN, NEW).into_response(),
                                    "redirect" => (
                                        StatusCode::TEMPORARY_REDIRECT,
                                        [(header::LOCATION, "/redirected")],
                                    )
                                        .into_response(),
                                    _ => StatusCode::NO_CONTENT.into_response(),
                                }
                            }
                            _ => panic!("unexpected destination"),
                        }
                    }
                },
            ),
        );
        axum::serve(listener, router).await.unwrap();
    });

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let reference = publish(dir, "a", DIGEST_A);
    fs::write(
        dir.join("policy.json"),
        json!({DIGEST_A:["core.echo"]}).to_string(),
    )
    .unwrap();
    let write_secret = |path: &Path, value: &str| {
        let temp = path.with_extension("next");
        fs::write(&temp, value).unwrap();
        fs::set_permissions(&temp, fs::Permissions::from_mode(0o600)).unwrap();
        fs::rename(temp, path).unwrap();
    };
    let path_a = dir.join("api.private");
    let path_b = dir.join("bearer.private");
    write_secret(&path_a, API);
    write_secret(&path_b, OLD);
    let url_a = format!("http://{addr}/a");
    let url_b = format!("http://{addr}/b");
    let grant = |id: &str, url: &str, scheme: &str| {
        let bytes =
            serde_json::to_vec(&["fixture", "sample", id, url, scheme, "approved"]).unwrap();
        format!("DISPOSITOR_EGRESS_FILE_{:X}", Sha256::digest(bytes))
    };
    let mut cmd = cli(dir);
    cmd.env(grant("a", &url_a, "api_key"), &path_a)
        .env(grant("b", &url_b, "bearer"), &path_b);
    let docket = DOCKET.split("forwarding:").next().unwrap();
    let yaml = format!(
        "{docket}forwarding:\n  destinations:\n    - name: a\n      type: http\n      url: {url_a}\n      method: PUT\n      headers: {{X-Fixture-Label: public-test}}\n      authentication: {{type: api_key, credential_ref: approved}}\n    - name: b\n      type: http\n      url: {url_b}\n      method: PATCH\n      timeout_seconds: 1\n      retry_policy: {{max_attempts: 3, initial_delay_seconds: 2, max_delay_seconds: 2}}\n      authentication: {{type: bearer, credential_ref: approved}}\n"
    );
    let package = |yaml: &str| {
        json!({"docket_yaml":yaml,
        "binding":{"version":1,"tenant":"fixture","entrypoint": reference["entrypoint"],"bundle_digest": reference["artifact_digest"]}})
    };
    let path = dir.join("receiver.json");
    replace(&path, &package(&yaml));
    assert!(
        stderr(
            cli(dir)
                .arg("run-keryx")
                .arg(&path)
                .arg(dir.join("ungranted.db"))
                .output()
                .unwrap()
        )
        .contains("forwarding.destinations[0].authentication.credential_ref")
    );
    assert!(!dir.join("ungranted.db").exists());
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", proxy_listener.local_addr().unwrap());
    let proxy_hits = Arc::new(AtomicUsize::new(0));
    let hits = proxy_hits.clone();
    let proxy_task = tokio::spawn(async move {
        while proxy_listener.accept().await.is_ok() {
            hits.fetch_add(1, Ordering::SeqCst);
        }
    });
    let log = dir.join("first.log");
    let (host, base) = start_with(&mut cmd, dir, &log, &proxy).await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let active = inspect(&http, &base).await["active"].clone();
    let rotate = submit(&http, &base, "rotate").await;
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let status = inspect(&http, &base).await;
        if p04_delivery(&status, &rotate, "a").is_some_and(|j| j["state"] == "Succeeded")
            && p04_delivery(&status, &rotate, "b")
                .is_some_and(|j| j["state"] == "Enqueued" && j["completed_attempts"] == 1)
        {
            assert_eq!(
                p04_delivery(&status, &rotate, "b").unwrap()["error"],
                "delivery retryable rejection"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no durable first attempts: {status}"
        );
        sleep(Duration::from_millis(15)).await;
    }
    drop(host);
    write_secret(&path_b, NEW);
    // A changed URL cannot reuse the credential grant even at the same address.
    replace(
        &path,
        &package(&yaml.replace(&url_b, &format!("{url_b}-unapproved"))),
    );
    let restarted_log = dir.join("restart.log");
    let (_host, base) = start_with(&mut cmd, dir, &restarted_log, &proxy).await;
    wait_log(&restarted_log, "resumed verified active revision").await;
    assert_eq!(inspect(&http, &base).await["active"], active);
    replace(
        &path,
        &package(&yaml.replace(
            "X-Fixture-Label: public-test",
            "Idempotency-Key: NEVER-LOG-INVALID",
        )),
    );
    wait_log(&restarted_log, "forwarding.destinations[0].headers").await;

    let mut expected = vec![(rotate, "rotate", "Succeeded", 2, None)];
    for (record, state, attempts, error) in [
        (
            "ack",
            "Succeeded",
            2,
            Some("delivery unknown outcome; remote acceptance possible"),
        ),
        (
            "exhaust",
            "DeadLetter",
            3,
            Some("delivery retryable rejection"),
        ),
        (
            "reject",
            "DeadLetter",
            1,
            Some("delivery permanent rejection"),
        ),
        (
            "redirect",
            "DeadLetter",
            1,
            Some("delivery permanent rejection"),
        ),
    ] {
        expected.push((
            submit(&http, &base, record).await,
            record,
            state,
            attempts,
            error,
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(18);
    let mut saw_unknown = false;
    let status = loop {
        let status = inspect(&http, &base).await;
        let ack = p04_delivery(&status, &expected[1].0, "b");
        saw_unknown |= ack.is_some_and(|j| j["error"] == expected[1].4.unwrap());
        if expected.iter().all(|(id, _, state, _, _)| {
            p04_delivery(&status, id, "a").is_some_and(|j| j["state"] == "Succeeded")
                && p04_delivery(&status, id, "b").is_some_and(|j| j["state"] == *state)
        }) {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "forwarding did not settle: {status}"
        );
        sleep(Duration::from_millis(20)).await;
    };
    assert!(saw_unknown);
    assert_eq!(status["active"], active);
    assert_eq!(proxy_hits.load(Ordering::SeqCst), 0);
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 14);
    let mut distinct = std::collections::HashSet::new();
    for (id, record, state, attempts, error) in expected {
        for (dest, count) in [("a", 1), ("b", attempts)] {
            let job = p04_delivery(&status, &id, dest).unwrap();
            assert_eq!(job["completed_attempts"], count);
            assert_eq!(job["revision"], active[0][2]);
            let seen: Vec<_> = calls
                .iter()
                .filter(|c| c.dest == dest && c.record == record)
                .collect();
            assert_eq!(seen.len(), count);
            assert!(distinct.insert(seen[0].key.clone()));
            for call in &seen {
                assert_eq!(job["id"], call.key);
            }
            for pair in seen.windows(2) {
                assert!(pair[1].at.duration_since(pair[0].at) >= Duration::from_millis(1900));
            }
            if dest == "b" && state == "DeadLetter" {
                assert_eq!(job["error"], error.unwrap());
            }
        }
    }
    for marker in [
        OLD,
        NEW,
        API,
        "NEVER-LOG-INVALID",
        "bearer.private",
        "api.private",
    ] {
        assert!(!status.to_string().contains(marker));
        for log in [&log, &restarted_log] {
            assert!(!fs::read_to_string(log).unwrap().contains(marker));
        }
        for name in ["receiver.db", "receiver.db-wal"] {
            if let Ok(bytes) = fs::read(dir.join(name)) {
                assert!(!bytes.windows(marker.len()).any(|w| w == marker.as_bytes()));
            }
        }
    }
    server.abort();
    proxy_task.abort();
}

fn p04_delivery<'a>(status: &'a Value, run: &Value, dest: &str) -> Option<&'a Value> {
    status["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|j| j["causation"] == *run && j["kind"] == "delivery" && j["destination"] == dest)
}
