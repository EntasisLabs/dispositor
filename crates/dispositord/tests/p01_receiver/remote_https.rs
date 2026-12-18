//! Real TLS fixture exercised through compiled host, Stasis and pinned WASM.
use super::*;
use sha2::{Digest, Sha256};
use std::os::unix::fs::PermissionsExt;

const API: &str = "REMOTE-SYNTHETIC-API";
const ROTATED: &str = "REMOTE-SYNTHETIC-SOURCE-ROTATED";
const OLD: &str = "REMOTE-SYNTHETIC-OLD";
const NEW: &str = "REMOTE-SYNTHETIC-NEW";

fn write_private(path: &Path, value: &str) {
    let next = path.with_extension("next");
    fs::write(&next, value).unwrap();
    fs::set_permissions(&next, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(next, path).unwrap();
}
fn grant(prefix: &str, scope: &[&str]) -> String {
    format!(
        "DISPOSITOR_{prefix}_FILE_{:X}",
        Sha256::digest(serde_json::to_vec(scope).unwrap())
    )
}
fn events(dir: &Path) -> Vec<Value> {
    fs::read_to_string(dir.join("events"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_remote_https_poll_and_delivery() {
    for (source_scheme, dest_scheme) in [("api_key", "bearer"), ("bearer", "api_key")] {
        exercise_profile(source_scheme, dest_scheme).await;
    }
}

async fn exercise_profile(source_scheme: &str, dest_scheme: &str) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let reference = publish(dir, "a", DIGEST_A);
    fs::write(
        dir.join("policy.json"),
        json!({DIGEST_A:["core.echo"]}).to_string(),
    )
    .unwrap();
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/p01_receiver/remote_https_fixture.py");
    let _tls = Host(
        Command::new("python3")
            .arg(fixture)
            .arg(dir)
            .arg(source_scheme)
            .arg(dest_scheme)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    let source = loop {
        if let Ok(url) = fs::read_to_string(dir.join("ready"))
            && !url.is_empty()
        {
            break url;
        }
        assert!(Instant::now() < deadline, "TLS fixture did not start");
        sleep(Duration::from_millis(20)).await;
    };
    let dest = source.replace("/poll", "/sink");
    let source_secret = dir.join("source.private");
    let dest_secret = dir.join("dest.private");
    write_private(&source_secret, API);
    write_private(&dest_secret, OLD);
    let source_grant = grant(
        "SOURCE",
        &["fixture", "sample", &source, source_scheme, "approved"],
    );
    let dest_grant = grant(
        "EGRESS",
        &["fixture", "sample", "sink", &dest, dest_scheme, "approved"],
    );
    let yaml = format!(
        r#"name: sample
version: 1.0.0
type: poller
plugin_location: /not-installed/LegacyPoller.dll
scheduler:
  cron_expression: '0 0 29 2 *'
  pagination: {{strategy: link-header, page_size: 1, max_pages: 3}}
  server:
    name: fixture
    type: https
    address: {source}
    authentication: {{type: {source_scheme}, secret_env: approved}}
forwarding:
  destinations:
    - name: sink
      type: https
      url: {dest}
      authentication: {{type: {dest_scheme}, credential_ref: approved}}
      retry_policy: {{max_attempts: 4, backoff_strategy: exponential, initial_delay_seconds: 5, max_delay_seconds: 5}}
"#
    );
    let package = dir.join("poller.json");
    replace(
        &package,
        &json!({"docket_yaml":yaml,"binding":{"version":1,"tenant":"fixture","entrypoint":reference["entrypoint"],"bundle_digest":reference["artifact_digest"]}}),
    );
    let command = |db: &Path, ca: bool, denied_scope: Option<&str>| {
        let mut cmd = cli(dir);
        cmd.arg("run-keryx-poller")
            .arg(&package)
            .arg(db)
            .args(["127.0.0.1:0", "1"])
            .env(format!("{dest_grant}_CA"), dir.join("ca.pem"))
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .env("https_proxy", "http://127.0.0.1:1")
            .env("ALL_PROXY", "http://127.0.0.1:1")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy");
        if denied_scope != Some("destination") {
            cmd.env(&dest_grant, &dest_secret);
        } else {
            cmd.env_remove(&dest_grant).env(
                grant(
                    "EGRESS",
                    &["fixture", "sample", "other", &dest, dest_scheme, "approved"],
                ),
                &dest_secret,
            );
        }
        if denied_scope != Some("source") {
            cmd.env(&source_grant, &source_secret);
        } else {
            cmd.env_remove(&source_grant).env(
                grant(
                    "SOURCE",
                    &["fixture", "sample", &dest, source_scheme, "approved"],
                ),
                &source_secret,
            );
        }
        if ca {
            cmd.env(format!("{source_grant}_CA"), dir.join("ca.pem"));
        } else {
            cmd.env_remove(format!("{source_grant}_CA"));
        }
        cmd
    };
    for (scope, diagnostic) in [
        ("source", "scheduler.server.authentication.secret_env"),
        (
            "destination",
            "forwarding.destinations[0].authentication.credential_ref",
        ),
    ] {
        let denied = dir.join(format!("denied-{scope}.db"));
        let error = stderr(command(&denied, true, Some(scope)).output().unwrap());
        assert!(
            error.contains(diagnostic) && error.contains("no usable approved local credential"),
            "{error}"
        );
        assert!(!error.contains(API) && !error.contains(OLD) && !denied.exists());
        assert!(events(dir).is_empty());
        eprintln!(
            "HTTPS fixture {source_scheme}/{dest_scheme}: denied {scope} grant before ledger creation"
        );
    }
    let log = dir.join("host.log");
    let start = |db: &Path, ca| {
        Host(
            command(db, ca, None)
                .stdout(Stdio::null())
                .stderr(fs::File::create(&log).unwrap())
                .spawn()
                .unwrap(),
        )
    };
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut modes = vec![
        ("good", true, "Succeeded"),
        ("cross-link", true, "DeadLetter"),
        ("path-link", true, "DeadLetter"),
        ("source-redirect", true, "DeadLetter"),
        ("dest-redirect", true, "DeadLetter"),
        ("invalid-cert", false, "DeadLetter"),
        ("wrong-name", true, "DeadLetter"),
        ("expired", true, "DeadLetter"),
    ];
    if dest_scheme == "api_key" {
        modes.insert(0, ("api-rejected", true, "DeadLetter"));
    }
    modes.insert(
        if dest_scheme == "api_key" { 2 } else { 1 },
        ("rotated-source", true, "Succeeded"),
    );
    for (mode, ca, expected) in modes {
        if mode == "rotated-source" {
            write_private(&source_secret, ROTATED);
        } else {
            write_private(&source_secret, API);
        }
        if dest_scheme == "api_key" && mode == "good" {
            write_private(&dest_secret, NEW);
        }
        fs::write(dir.join("mode"), mode).unwrap();
        fs::write(dir.join("events"), "").unwrap();
        let db = dir.join(format!("{mode}.db"));
        let host = start(&db, ca);
        wait_log(&log, "dispositord fixture listening on").await;
        drop(host);
        let sdk = dispositor::Sdk::open(db.to_str().unwrap(), Default::default()).unwrap();
        sdk.poll("fixture", "sample", mode).await.unwrap();
        drop(sdk);
        let mut host = start(&db, ca);
        wait_log(&log, "dispositord fixture listening on").await;
        let base = |log: &Path| {
            format!(
                "http://{}",
                fs::read_to_string(log)
                    .unwrap()
                    .lines()
                    .find_map(|l| l.strip_prefix("dispositord fixture listening on "))
                    .unwrap()
            )
        };
        if mode == "good" && dest_scheme == "bearer" {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !events(dir)
                .iter()
                .any(|e| e["event"] == "sink" && e["old"] == true)
            {
                assert!(Instant::now() < deadline, "no bearer rejection");
                sleep(Duration::from_millis(20)).await;
            }
            // Wait for recorded rejection before stopping and rotating.
            loop {
                let status = inspect(&http, &base(&log)).await;
                if status["jobs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|j| {
                        j["kind"] == "delivery"
                            && j["error"] == "delivery retryable rejection"
                            && j["state"] == "Enqueued"
                    })
                    .count()
                    == 2
                {
                    break;
                }
                assert!(Instant::now() < deadline, "rejection not durable");
                sleep(Duration::from_millis(20)).await;
            }
            drop(host);
            write_private(&dest_secret, NEW);
            host = start(&db, ca);
            wait_log(&log, "dispositord fixture listening on").await;
        }
        let deadline = Instant::now() + Duration::from_secs(45);
        let status = loop {
            let status = inspect(&http, &base(&log)).await;
            let jobs = status["jobs"].as_array().unwrap();
            let done = if matches!(
                mode,
                "good" | "rotated-source" | "api-rejected" | "dest-redirect"
            ) {
                jobs.iter()
                    .filter(|j| j["kind"] == "delivery" && j["state"] == expected)
                    .count()
                    == 2
            } else {
                jobs.iter().any(|j| j["state"] == expected)
            };
            if done {
                break status;
            }
            assert!(Instant::now() < deadline, "{mode} not settled: {status}");
            sleep(Duration::from_millis(30)).await;
        };
        let calls = events(dir);
        assert!(!calls.iter().any(|e| e["event"] == "denied-target"));
        let polls: Vec<_> = calls.iter().filter(|e| e["event"] == "poll").collect();
        let sinks: Vec<_> = calls.iter().filter(|e| e["event"] == "sink").collect();
        assert!(polls.iter().all(|e| e["auth_ok"] == true));
        assert!(sinks.iter().all(|e| e["other_auth_absent"] == true));
        match mode {
            "good" | "rotated-source" => {
                assert_eq!(polls.len(), 2);
                assert_eq!(sinks.iter().filter(|e| e["fresh"] == true).count(), 2);
                let expected_old = if mode == "good" && dest_scheme == "bearer" {
                    2
                } else {
                    0
                };
                assert_eq!(sinks.len(), 2 + expected_old);
                assert_eq!(
                    sinks.iter().filter(|e| e["old"] == true).count(),
                    expected_old
                );
                for old in sinks.iter().filter(|e| e["old"] == true) {
                    assert!(sinks.iter().any(|e| e["fresh"] == true
                        && e["key"] == old["key"]
                        && e["body"] == old["body"]));
                }
            }
            "dest-redirect" => {
                assert_eq!(polls.len(), 2);
                assert_eq!(sinks.len(), 2);
            }
            "api-rejected" => {
                assert_eq!(polls.len(), 2);
                assert_eq!(sinks.len(), 2);
                assert!(sinks.iter().all(|e| e["old"] == true));
                assert_eq!(
                    status["jobs"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|j| j["kind"] == "delivery"
                            && j["state"] == "DeadLetter"
                            && j["error"] == "delivery permanent rejection")
                        .count(),
                    2
                );
            }
            "invalid-cert" | "wrong-name" | "expired" => assert!(calls.is_empty()),
            _ => {
                assert_eq!(polls.len(), 1);
                assert!(sinks.is_empty());
            }
        }
        for marker in [API, ROTATED, OLD, NEW] {
            assert!(!status.to_string().contains(marker));
            for path in [&log, &db, &db.with_extension("db-wal")] {
                if let Ok(bytes) = fs::read(path) {
                    assert!(!bytes.windows(marker.len()).any(|w| w == marker.as_bytes()));
                }
            }
        }
        drop(host);
        eprintln!(
            "HTTPS fixture {source_scheme}/{dest_scheme}: {mode}: approved poll calls={}, delivery calls={}, no out-of-scope requests",
            polls.len(),
            sinks.len()
        );
    }
}
