//! Reproducible P01 loopback demo. Runs actual dispositord children and WASI bundles.
use axum::{Json, Router, extract::Path as RoutePath, http::StatusCode, routing::post};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, sleep};

const DOCKET: &str = include_str!("../../../examples/keryx/p01-receiver.yaml");
const DIGEST_A: &str = "sha256:ede33e56364d7f4e21865a93a98bb38de275429aa7e8c761ba509f4e68ee8513";
const DIGEST_B: &str = "sha256:daa7fad2c5c55fb60fe80c2e42d118539bf5c1d9b2eeb08fd6f3e8affe1de897";

fn cli(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_dispositord"));
    cmd.env("DISPOSITOR_BUNDLE_DIR", dir.join("bundles"))
        .env("DISPOSITOR_MODULE_POLICY", dir.join("policy.json"))
        .env("NO_PROXY", "127.0.0.1");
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
async fn start(dir: &Path, log: &Path) -> (Host, String) {
    let mut host = Host(
        cli(dir)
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
    fs::write(
        &policy,
        json!({DIGEST_A:["core.echo"],DIGEST_B:[]}).to_string(),
    )
    .unwrap();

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
                    sink.lock().unwrap().push((dest, key, body));
                    // Stall only the warmup delivery, occupying the first host's sole
                    // worker so the actual A record cannot start before the restart.
                    if hold {
                        std::future::pending::<()>().await;
                    }
                    StatusCode::NO_CONTENT
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let package = |reference: &Value, destination: &str| {
        json!({
            "docket_yaml":DOCKET.replace("127.0.0.1:8091/a", &format!("{address}/{destination}")),
            "binding":{"version":1,"tenant":"fixture","entrypoint": reference["entrypoint"],"bundle_digest": reference["artifact_digest"]}
        })
    };
    let pa = package(&a, "a");
    let pb = package(&b, "b");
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
        stderr(run()).contains("binding.bundle_digest"),
        "deny missing operation grant before DB creation"
    );
    assert!(!db.exists());
    fs::write(
        &policy,
        json!({DIGEST_A:["core.echo"],DIGEST_B:["core.echo"]}).to_string(),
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
                && !view.to_string().contains(&address)
        );
        assert!(!db.exists());
        view["plan_revision"].clone()
    };
    let rev_b = caps(&pb, DIGEST_B);
    let rev_a = caps(&pa, DIGEST_A);
    assert_ne!(rev_a, rev_b);
    let log = dir.join("first.log");
    let (host, first) = start(dir, &log).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    submit(&http, &first, "hold").await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while observed.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "warmup never reached sink");
        sleep(Duration::from_millis(20)).await;
    }
    let old = submit(&http, &first, "old").await;
    replace(&path, &missing);
    wait_log(&log, "binding: explicit Grapheme binding required").await;
    let mut wrong = pb.clone();
    wrong["binding"]["entrypoint"] = json!("WrongEntry");
    replace(&path, &wrong);
    wait_log(&log, "binding.bundle_digest: cannot verify").await;
    let mut missing_blob = pb.clone();
    missing_blob["binding"]["bundle_digest"] = json!(format!("sha256:{}", "0".repeat(64)));
    replace(&path, &missing_blob);
    wait_log(&log, "missing exact transform revision").await;
    assert_eq!(inspect(&http, &first).await["active"][0][2], rev_a);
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
    wait_log(&log, "receiver.authentication: not supported").await;
    assert!(
        !fs::read_to_string(&log)
            .unwrap()
            .contains("SECRET-SENTINEL")
    );
    assert_eq!(
        webhook(&http, &first, "other", "wrong-route")
            .await
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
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
    let (_host, second) = start(dir, &log).await; // invalid candidate is still on disk
    wait_log(&log, "resumed verified active revision").await;
    assert_eq!(inspect(&http, &second).await["active"][0][2], rev_b);
    let new = submit(&http, &second, "new").await;
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let status = inspect(&http, &second).await;
        assert!(!status.to_string().contains("PAYLOAD-SENTINEL"));
        let jobs = status["jobs"].as_array().unwrap();
        if [&old, &new].iter().all(|id| {
            jobs.iter().any(|j| {
                j["causation"] == **id && j["kind"] == "delivery" && j["state"] == "Succeeded"
            })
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
    server.abort();
}
