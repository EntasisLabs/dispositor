//! Reproducible compiled-receiver loopback demos. Runs actual dispositord children and WASI bundles.
use axum::{
    Json, Router,
    extract::Path as RoutePath,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::post,
};
use dispositor_grapheme::sha256;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::time::{Instant, sleep};

const DOCKET: &str = include_str!("../../../examples/keryx/p01-receiver.yaml");
const DIGEST_A: &str = "sha256:ede33e56364d7f4e21865a93a98bb38de275429aa7e8c761ba509f4e68ee8513";
const DIGEST_B: &str = "sha256:daa7fad2c5c55fb60fe80c2e42d118539bf5c1d9b2eeb08fd6f3e8affe1de897";

fn cli(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_dispositord"));
    cmd.env("DISPOSITOR_BUNDLE_DIR", dir.join("bundles"))
        .env("DISPOSITOR_MODULE_POLICY", dir.join("policy.json"));
    cmd
}
fn success(out: std::process::Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}
fn stderr(out: std::process::Output) -> String {
    assert!(!out.status.success() && out.stdout.is_empty());
    String::from_utf8(out.stderr).unwrap()
}
fn publish(dir: &Path, revision: &str, digest: &str) -> Value {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../dispositor-grapheme/fixtures");
    let reference = success(
        cli(dir)
            .arg("bundle-publish")
            .arg(dir.join("bundles"))
            .arg(fixtures.join(format!("normalize-{revision}.gr")))
            .args(["Normalize", "core", "echo"])
            .arg(fixtures.join(format!("normalize-{revision}.wasm")))
            .output()
            .unwrap(),
    );
    assert_eq!(reference["module_digest"], digest);
    reference
}
// Insert bytes as a copied closure would, deliberately bypassing publication.
// The activation gate must inspect the actual binary, even for an approved digest.
fn incompatible_closure(dir: &Path) -> (Value, String) {
    let mut wasm = include_bytes!("../../dispositor-grapheme/fixtures/p02/typed.wasm").to_vec();
    let exports = wasm
        .windows(6)
        .enumerate()
        .filter_map(|(i, bytes)| (bytes == b"_start").then_some(i))
        .collect::<Vec<_>>();
    let [start] = exports.as_slice() else {
        panic!("expected one _start export")
    };
    wasm[*start..*start + 6].copy_from_slice(b"_other");
    let blobs = dir.join("bundles/blobs");
    let put = |bytes: &[u8]| {
        let digest = sha256(bytes);
        fs::write(blobs.join(digest.strip_prefix("sha256:").unwrap()), bytes).unwrap();
        digest
    };
    let module_hash = put(&wasm);
    let mut manifest: Value = serde_json::from_slice(include_bytes!(
        "../../dispositor-grapheme/fixtures/p02/c.manifest.json"
    ))
    .unwrap();
    manifest["modules"]["core"]["wasm_digest"] = json!(module_hash);
    let bundle = put(&serde_json::to_vec(&manifest).unwrap());
    (
        json!({"entrypoint":"Normalize", "artifact_digest":bundle}),
        module_hash,
    )
}
fn replace(path: &Path, value: &Value) {
    let tmp = path.with_extension("next");
    fs::write(&tmp, value.to_string()).unwrap();
    fs::rename(tmp, path).unwrap();
}
struct Host(Child);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
async fn start(dir: &Path, log: &Path, proxy: &str) -> (Host, String) {
    let mut cmd = cli(dir);
    start_with(&mut cmd, dir, log, proxy).await
}
async fn start_with(cmd: &mut Command, dir: &Path, log: &Path, proxy: &str) -> (Host, String) {
    let mut host = Host(
        cmd
            // Only these host children see the proxy fixture; no bypass list.
            .env("HTTP_PROXY", proxy)
            .env("http_proxy", proxy)
            .env("ALL_PROXY", proxy)
            .env("all_proxy", proxy)
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .arg("run-keryx")
            .arg(dir.join("receiver.json"))
            .arg(dir.join("receiver.db"))
            .args(["127.0.0.1:0", "1"])
            .stdout(Stdio::null())
            .stderr(fs::File::create(log).unwrap())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let logs = fs::read_to_string(log).unwrap();
        if let Some(address) = logs
            .lines()
            .find_map(|line| line.strip_prefix("dispositord fixture listening on "))
        {
            return (host, format!("http://{address}"));
        }
        assert!(
            host.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
            "startup failed: {logs}"
        );
        sleep(Duration::from_millis(20)).await;
    }
}
async fn wait_log(log: &Path, message: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let logs = fs::read_to_string(log).unwrap();
        if logs.contains(message) {
            return;
        }
        assert!(Instant::now() < deadline, "missing {message}: {logs}");
        sleep(Duration::from_millis(20)).await;
    }
}
async fn inspect(http: &reqwest::Client, host: &str) -> Value {
    http.get(format!("{host}/inspect"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}
async fn webhook(http: &reqwest::Client, host: &str, route: &str, id: &str) -> reqwest::Response {
    http.post(format!("{host}/webhooks/fixture/{route}"))
        .header("Idempotency-Key", id)
        .json(&json!({"id":id,"payload":{"name":format!(" {id} "),"hidden":"PAYLOAD-SENTINEL"}}))
        .send()
        .await
        .unwrap()
}
async fn submit(http: &reqwest::Client, host: &str, id: &str) -> Value {
    let res = webhook(http, host, "sample", id).await;
    assert_eq!(res.status(), StatusCode::ACCEPTED);
    res.json::<Value>().await.unwrap()["job_id"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compiled_receiver_survives_activation_rejection_and_process_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let path = dir.join("receiver.json");
    let db = dir.join("receiver.db");
    let policy = dir.join("policy.json");
    let a = publish(dir, "a", DIGEST_A);
    let b = publish(dir, "b", DIGEST_B);
    let (bad, bad_digest) = incompatible_closure(dir);
    let bad_digest = bad_digest.as_str();
    fs::write(
        &policy,
        json!({DIGEST_A:["core.echo"],DIGEST_B:[],bad_digest:["core.echo"]}).to_string(),
    )
    .unwrap();

    let proxy_hits = Arc::new(AtomicUsize::new(0));
    let hits = proxy_hits.clone();
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", proxy_listener.local_addr().unwrap());
    let proxy_server = tokio::spawn(async move {
        let reject = Router::new().fallback(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::Relaxed);
                StatusCode::BAD_GATEWAY
            }
        });
        axum::serve(proxy_listener, reject).await.unwrap();
    });

    let observed = Arc::new(Mutex::new(Vec::<(String, String, Value)>::new()));
    let sink = observed.clone();
    let router = Router::new().route(
        "/{dest}",
        post(
            move |RoutePath(dest): RoutePath<String>,
                  headers: axum::http::HeaderMap,
                  Json(body): Json<Value>| {
                let sink = sink.clone();
                async move {
                    let key = headers["Idempotency-Key"].to_str().unwrap().to_owned();
                    let hold = body["record_id"] == "hold";
                    let redirect = body["record_id"] == "redirect" && dest == "b";
                    sink.lock().unwrap().push((dest, key, body));
                    // Stall only the warmup delivery, occupying the first host's sole
                    // worker so the actual A record cannot start before the restart.
                    if hold {
                        std::future::pending::<()>().await;
                    }
                    if redirect {
                        return (
                            StatusCode::TEMPORARY_REDIRECT,
                            [(header::LOCATION, "/redirected")],
                        )
                            .into_response();
                    }
                    StatusCode::NO_CONTENT.into_response()
                }
            },
        ),
    );
    let v4 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let v6 = tokio::net::TcpListener::bind("[::1]:0").await.unwrap();
    let address_a = v4.local_addr().unwrap().to_string();
    let address_b = v6.local_addr().unwrap().to_string();
    let router_v6 = router.clone();
    let server_a = tokio::spawn(async move { axum::serve(v4, router).await.unwrap() });
    let server_b = tokio::spawn(async move { axum::serve(v6, router_v6).await.unwrap() });
    let package = |reference: &Value, address: &str, destination: &str| {
        json!({
            "docket_yaml":DOCKET.replace("127.0.0.1:8091/a", &format!("{address}/{destination}")),
            "binding":{"version":1,"tenant":"fixture","entrypoint": reference["entrypoint"],"bundle_digest": reference["artifact_digest"]}
        })
    };
    let pa = package(&a, &address_a, "a");
    let pb = package(&b, &address_b, "b");
    let mut missing = pa.clone();
    missing.as_object_mut().unwrap().remove("binding");
    replace(&path, &missing);
    let run = || {
        cli(dir)
            .arg("run-keryx")
            .arg(&path)
            .arg(&db)
            .output()
            .unwrap()
    };
    assert!(stderr(run()).contains("binding: explicit"));
    replace(&path, &pb);
    assert!(
        stderr(run()).contains("transform capability denied"),
        "deny missing operation grant before DB creation"
    );
    assert!(!db.exists());
    // A missing transitive module (with intact manifest and artifact) is terminal
    // at preflight; approval of its digest does not supply the missing bytes.
    let blob_a = dir
        .join("bundles/blobs")
        .join(DIGEST_A.strip_prefix("sha256:").unwrap());
    let parked = dir.join("a.parked");
    fs::rename(&blob_a, &parked).unwrap();
    replace(&path, &pa);
    assert!(stderr(run()).contains("missing exact transform revision"));
    assert!(!db.exists());
    fs::rename(&parked, &blob_a).unwrap();
    let mut wrong = pb.clone();
    wrong["binding"]["entrypoint"] = json!("WrongEntry");
    replace(&path, &wrong);
    assert!(stderr(run()).contains("transform permanent failure"));
    assert!(!db.exists());
    let bad_package = package(&bad, &address_a, "a");
    replace(&path, &bad_package);
    assert!(stderr(run()).contains("transform permanent failure"));
    assert!(
        !db.exists(),
        "wrong command ABI must not open the Stasis ledger"
    );
    fs::write(
        &policy,
        json!({DIGEST_A:["core.echo"],DIGEST_B:["core.echo"],bad_digest:["core.echo"]}).to_string(),
    )
    .unwrap();

    let caps = |pkg: &Value, digest| {
        replace(&path, pkg);
        let view = success(
            cli(dir)
                .arg("receiver-capabilities")
                .arg(&path)
                .output()
                .unwrap(),
        );
        assert_eq!(view["acknowledgment"], "stasis_durable_admission");
        assert_eq!(
            view["modules"],
            json!([{"module":"core","operations":["echo"],"wasm_digest":digest}])
        );
        assert!(
            !view.to_string().contains("LegacyReceiver.dll")
                && !view.to_string().contains(&address_a)
                && !view.to_string().contains(&address_b)
        );
        assert!(!db.exists());
        view["plan_revision"].clone()
    };
    let rev_b = caps(&pb, DIGEST_B);
    let rev_a = caps(&pa, DIGEST_A);
    assert_ne!(rev_a, rev_b);
    let log = dir.join("first.log");
    let (host, first) = start(dir, &log, &proxy).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    submit(&http, &first, "hold").await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while observed.lock().unwrap().is_empty() {
        assert_eq!(
            proxy_hits.load(Ordering::Relaxed),
            0,
            "warmup reached proxy"
        );
        assert!(Instant::now() < deadline, "warmup never reached sink");
        sleep(Duration::from_millis(20)).await;
    }
    let old = submit(&http, &first, "old").await;
    replace(&path, &missing);
    wait_log(&log, "binding: explicit Grapheme binding required").await;
    let mut missing_blob = pb.clone();
    missing_blob["binding"]["bundle_digest"] = json!(format!("sha256:{}", "0".repeat(64)));
    replace(&path, &missing_blob);
    wait_log(&log, "missing exact transform revision").await;
    let mut bad_reload = bad_package.clone();
    bad_reload["docket_yaml"] = json!(
        bad_reload["docket_yaml"]
            .as_str()
            .unwrap()
            .replace("sample", "badabi")
    );
    replace(&path, &bad_reload);
    wait_log(&log, "transform permanent failure").await;
    assert_eq!(
        webhook(&http, &first, "badabi", "bad-abi").await.status(),
        StatusCode::NOT_FOUND
    );
    let after_bad_reload = inspect(&http, &first).await;
    assert_eq!(
        after_bad_reload["active"],
        json!([["fixture", "sample", rev_a]])
    );
    assert_eq!(after_bad_reload["jobs"].as_array().unwrap().len(), 3);
    assert!(!after_bad_reload["jobs"].to_string().contains("bad-abi"));
    replace(&path, &pb);
    wait_log(&log, &format!("activated {}", rev_b.as_str().unwrap())).await;
    let mut rejected = pb.clone();
    rejected["docket_yaml"] = json!(
        pb["docket_yaml"]
            .as_str()
            .unwrap()
            .replace("sample", "other")
            .replace(
                "  endpoint:",
                "  authentication: {type: bearer, token: SECRET-SENTINEL}\n  endpoint:"
            )
    );
    replace(&path, &rejected);
    wait_log(
        &log,
        "receiver.authentication.type: only none and api_key are supported",
    )
    .await;
    assert!(
        !fs::read_to_string(&log)
            .unwrap()
            .contains("SECRET-SENTINEL")
    );
    assert_eq!(
        webhook(&http, &first, "other", "wrong-route")
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let before = inspect(&http, &first).await;
    assert_eq!(before["active"], json!([["fixture", "sample", rev_b]]));
    let job = before["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|j| j["id"] == old)
        .unwrap();
    assert_eq!(job["revision"], rev_a);
    assert_eq!(
        job["state"], "Enqueued",
        "A must still be queued after B activates"
    );
    assert_eq!(before["jobs"].as_array().unwrap().len(), 3);
    drop(host); // hard process stop with A still queued; do not rewrite retained plans

    let log = dir.join("second.log");
    let (_host, second) = start(dir, &log, &proxy).await; // invalid candidate is still on disk
    wait_log(&log, "resumed verified active revision").await;
    assert_eq!(inspect(&http, &second).await["active"][0][2], rev_b);
    let new = submit(&http, &second, "new").await;
    let redirect = submit(&http, &second, "redirect").await;
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let status = inspect(&http, &second).await;
        assert!(!status.to_string().contains("PAYLOAD-SENTINEL"));
        let jobs = status["jobs"].as_array().unwrap();
        assert_eq!(
            proxy_hits.load(Ordering::Relaxed),
            0,
            "delivery reached proxy"
        );
        if [
            (&old, "Succeeded"),
            (&new, "Succeeded"),
            (&redirect, "DeadLetter"),
        ]
        .into_iter()
        .all(|(id, state)| {
            jobs.iter()
                .any(|j| j["causation"] == *id && j["kind"] == "delivery" && j["state"] == state)
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "retained work did not complete: {status}"
        );
        sleep(Duration::from_millis(20)).await;
    }
    let events = observed.lock().unwrap();
    let mut keys = std::collections::BTreeSet::new();
    for (id, route, revision, plan) in [("old", "a", "A", rev_a), ("new", "b", "B", rev_b)] {
        let deliveries: Vec<_> = events
            .iter()
            .filter(|(_, _, event)| event["record_id"] == id)
            .collect();
        let [(dest, key, event)] = deliveries.as_slice() else {
            panic!("expected one delivery for {id}");
        };
        assert_eq!(dest, route);
        assert!(keys.insert(key) && !key.is_empty());
        assert_eq!(event["executed_by"], "portable-wasm");
        assert_eq!(event["script_revision"], revision);
        assert_eq!(event["module_revision"], revision);
        assert_eq!(event["plan_revision"], plan);
        assert_eq!(event["name"], id.to_uppercase());
        println!(
            "{id}: {revision} script/module -> /{route}, plan {}",
            plan.as_str().unwrap()
        );
    }
    assert_eq!(
        events
            .iter()
            .filter(|(_, _, body)| body["record_id"] == "redirect")
            .map(|(dest, _, _)| dest.as_str())
            .collect::<Vec<_>>(),
        ["b"],
        "redirect must not send another request"
    );
    server_a.abort();
    server_b.abort();
    proxy_server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p03_live_http_policy_and_stasis_admission() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let path = dir.join("receiver.json");
    let db = dir.join("receiver.db");
    let a = publish(dir, "a", DIGEST_A);
    fs::write(
        dir.join("policy.json"),
        json!({DIGEST_A:["core.echo"]}).to_string(),
    )
    .unwrap();
    let cred_a = "fixture-key-only-in-child-A";
    let cred_b = "fixture-key-only-in-child-B";
    let scope_a = "DISPOSITOR_INGRESS_66697874757265_WEBHOOK_KEY"; // fixture
    let scope_b = "DISPOSITOR_INGRESS_6F74686572_WEBHOOK_KEY"; // other
    let sink = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap();
    let (seen, mut events) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let release_sink = release.clone();
    let sink_task = tokio::spawn(async move {
        let app = Router::new().route(
            "/a",
            post(
                move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
                    let seen = seen.clone();
                    let release = release_sink.clone();
                    async move {
                        assert!(!headers.contains_key("x-api-key"));
                        let hold = body["record_id"] == "hold";
                        seen.send(body).unwrap();
                        if hold {
                            release.notified().await;
                        }
                        StatusCode::NO_CONTENT
                    }
                },
            ),
        );
        axum::serve(sink, app).await.unwrap();
    });
    let pkg = |tenant: &str, extra: &str| {
        json!({
            "docket_yaml":DOCKET.replace("127.0.0.1:8091/a", &format!("{sink_addr}/a"))
                .replace("/fixture/", &format!("/{tenant}/"))
                .replace("  endpoint:", &format!("  authentication: {{type: api_key, secret_env: WEBHOOK_KEY}}\n{extra}  endpoint:")),
            "binding":{"version":1,"tenant":tenant,"entrypoint":"Normalize","bundle_digest":a["artifact_digest"]}
        })
    };
    let limits = "  processing: {mode: async, timeout_seconds: 1, max_concurrent: 1}\n";
    let pa = pkg("fixture", limits);
    replace(&path, &pa);
    let rejected = cli(dir)
        .env_remove(scope_a)
        .env("WEBHOOK_KEY", cred_a)
        .arg("run-keryx")
        .arg(&path)
        .arg(&db)
        .output()
        .unwrap();
    let message = stderr(rejected);
    assert!(message.contains("receiver.authentication.secret_env:"));
    assert!(!message.contains(cred_a) && !db.exists());
    let log = dir.join("policy.log");
    let mut cmd = cli(dir);
    cmd.env(scope_a, cred_a)
        .env(scope_b, cred_b)
        .env("DISPOSITOR_RECEIVER_MAX_PENDING", "2");
    let (host, url) = start_with(&mut cmd, dir, &log, &format!("http://{sink_addr}")).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(4))
        .build()
        .unwrap();
    let send = |tenant: &str, id: &str, credential: Option<&str>| {
        let mut request = http
            .post(format!("{url}/webhooks/{tenant}/sample"))
            .header("Idempotency-Key", id)
            .header("X-Tenant", "client-selected-ignored")
            .json(&json!({"id":id,"payload":{"name":id}}));
        if let Some(credential) = credential {
            request = request.header("X-Api-Key", credential);
        }
        request.send()
    };
    for credential in [None, Some(cred_b)] {
        let res = send("fixture", "not-authorized", credential).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(res.headers()[header::WWW_AUTHENTICATE], "ApiKey");
        let body = res.text().await.unwrap();
        assert!(!body.contains(cred_a) && !body.contains(cred_b));
    }
    assert_eq!(
        send("other", "unknown", Some(cred_b))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(inspect(&http, &url).await["jobs"], json!([]));

    let mut slow = tokio::net::TcpStream::connect(url.trim_start_matches("http://"))
        .await
        .unwrap();
    slow.write_all(format!("POST /webhooks/fixture/sample HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 70\r\nIdempotency-Key: unfinished\r\nX-Api-Key: {cred_a}\r\n\r\n{{").as_bytes()).await.unwrap();
    let probe_deadline = Instant::now() + Duration::from_millis(850);
    loop {
        let response = http
            .post(format!("{url}/webhooks/fixture/sample"))
            .header("Idempotency-Key", "probe")
            .header("X-Api-Key", cred_a)
            .header(header::CONTENT_TYPE, "application/json")
            .body("{")
            .send()
            .await
            .unwrap();
        if response.status() == StatusCode::SERVICE_UNAVAILABLE {
            assert_eq!(response.headers()[header::RETRY_AFTER], "1");
            assert!(response.text().await.unwrap().contains("intake capacity"));
            break;
        }
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(
            Instant::now() < probe_deadline,
            "slow request never held its slot"
        );
        sleep(Duration::from_millis(10)).await;
    }
    let mut timed_out = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), slow.read_to_end(&mut timed_out))
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&timed_out).starts_with("HTTP/1.1 408"));
    let invalid = http
        .post(format!("{url}/webhooks/fixture/sample"))
        .header("Idempotency-Key", "invalid-body")
        .header("X-Api-Key", cred_a)
        .header(header::CONTENT_TYPE, "application/json")
        .body("{")
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    assert_eq!(inspect(&http, &url).await["jobs"], json!([]));

    assert_eq!(
        send("fixture", "hold", Some(cred_a))
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    let hold = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hold["executed_by"], "portable-wasm");
    let admitted = send("fixture", "durable", Some(cred_a)).await.unwrap();
    assert_eq!(admitted.status(), StatusCode::ACCEPTED);
    let id = admitted.json::<Value>().await.unwrap()["job_id"].clone();
    // A separate process reads the ledger while forwarding is still blocked.
    let durable = success(cli(dir).arg("inspect").arg(&db).output().unwrap());
    assert!(
        durable["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|j| j["id"] == id && j["state"] == "Enqueued")
    );
    let rejected = send("fixture", "over-capacity", Some(cred_a))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        rejected
            .text()
            .await
            .unwrap()
            .contains("ledger admission capacity")
    );
    let duplicate = send("fixture", "durable", Some(cred_a)).await.unwrap();
    assert_eq!(duplicate.status(), StatusCode::ACCEPTED);
    assert_eq!(duplicate.json::<Value>().await.unwrap()["job_id"], id);
    assert_eq!(inspect(&http, &url).await["jobs"], durable["jobs"]);
    release.notify_one();
    let drained = Instant::now() + Duration::from_secs(5);
    loop {
        let jobs = inspect(&http, &url).await["jobs"].clone();
        if jobs.as_array().unwrap().len() == 4
            && jobs
                .as_array()
                .unwrap()
                .iter()
                .all(|j| j["state"] == "Succeeded")
        {
            break;
        }
        assert!(Instant::now() < drained, "ledger did not drain: {jobs}");
        sleep(Duration::from_millis(20)).await;
    }

    let limited = "  rate_limiting: {enabled: true, requests_per_minute: 1, burst_size: 1}\n";
    let activate = |package: &Value| {
        replace(&path, package);
        let caps = success(
            cli(dir)
                .arg("receiver-capabilities")
                .arg(&path)
                .output()
                .unwrap(),
        );
        assert!(!caps.to_string().contains(cred_a) && !caps.to_string().contains(cred_b));
        format!("activated {}", caps["plan_revision"].as_str().unwrap())
    };
    let pa = pkg("fixture", limited);
    wait_log(&log, &activate(&pa)).await;
    assert_eq!(
        send("fixture", "burst-a", Some(cred_a))
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    let throttled = send("fixture", "throttled-a", Some(cred_a)).await.unwrap();
    assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(throttled.headers().contains_key(header::RETRY_AFTER));
    let pb = pkg("other", limited);
    wait_log(&log, &activate(&pb)).await;
    assert_eq!(
        send("other", "cross-tenant", Some(cred_a))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send("other", "burst-b", Some(cred_b))
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        send("other", "throttled-b", Some(cred_b))
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let before = inspect(&http, &url).await["active"].clone();
    replace(&path, &pkg("no-local-credential", limited));
    wait_log(&log, "missing or invalid tenant-local credential").await;
    let rejected = pkg("other", "  processing: {mode: sync}\n");
    replace(&path, &rejected);
    wait_log(&log, "receiver.processing.mode:").await;
    assert_eq!(inspect(&http, &url).await["active"], before);
    assert_eq!(
        send("other", "still-live", Some(cred_b))
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let inspection = inspect(&http, &url).await;
    assert_eq!(
        inspection["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|job| job["kind"] == "record")
            .count(),
        4
    );
    drop(host);

    let restart_log = dir.join("policy-restart.log");
    let (_host, reopened) = start_with(
        &mut cmd_for_restart(dir, scope_b, cred_b),
        dir,
        &restart_log,
        &format!("http://{sink_addr}"),
    )
    .await;
    wait_log(&restart_log, "resumed verified active revision").await;
    let denied = http
        .post(format!("{reopened}/webhooks/other/sample"))
        .header("Idempotency-Key", "after-restart")
        .header("X-Api-Key", cred_a)
        .json(&json!({"id":"after-restart","payload":{"name":"restart"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    for file in [log, restart_log, db, dir.join("receiver.db-wal")] {
        if let Ok(bytes) = fs::read(file) {
            for credential in [cred_a, cred_b] {
                assert!(
                    !bytes
                        .windows(credential.len())
                        .any(|chunk| chunk == credential.as_bytes())
                );
            }
        }
    }
    sink_task.abort();
}

fn cmd_for_restart(dir: &Path, scope: &str, value: &str) -> Command {
    let mut cmd = cli(dir);
    cmd.env(scope, value);
    cmd
}

#[path = "p01_receiver/p04.rs"]
mod p04;

#[path = "p01_receiver/p05.rs"]
mod p05;

#[path = "p01_receiver/p07.rs"]
mod p07;

#[cfg(target_os = "linux")]
#[path = "p01_receiver/remote_https.rs"]
mod remote_https;
