//! Self-contained consumer proof. The parent only orchestrates and observes HTTP;
//! the ordinary `run` subprocess owns the ledger, mapping and delivery execution.
use axum::{
    Router,
    body::Bytes,
    extract::{Path as RoutePath, State},
    http::{HeaderMap, StatusCode},
    routing::post,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::IntoFuture,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const ORDER: &str = include_str!("../../../examples/grapheme-orders/order.json");
const BILLING: &str = include_str!("../../../examples/grapheme-orders/billing.expected.json");
const WAREHOUSE: &str = include_str!("../../../examples/grapheme-orders/warehouse.expected.json");
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(PartialEq, Eq)]
struct Attempt {
    key: String,
    run: String,
    body: Bytes,
    status: u16,
}
#[derive(Default)]
struct Seen {
    by_destination: BTreeMap<String, Vec<Attempt>>,
    invalid: bool,
}
type Capture = Arc<Mutex<Seen>>;

async fn sink(
    State(capture): State<Capture>,
    RoutePath(destination): RoutePath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let mut capture = capture.lock().unwrap();
    let header = |name| {
        headers
            .get(name)
            .and_then(|h| h.to_str().ok())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let (Some(key), Some(run)) = (header("idempotency-key"), header("x-correlation-id")) else {
        capture.invalid = true;
        return StatusCode::BAD_REQUEST;
    };
    if !matches!(destination.as_str(), "billing" | "warehouse") {
        capture.invalid = true;
        return StatusCode::BAD_REQUEST;
    }
    let attempts = capture
        .by_destination
        .entry(destination.clone())
        .or_default();
    let status = if destination == "warehouse" && attempts.is_empty() {
        503
    } else {
        200
    };
    attempts.push(Attempt {
        key,
        run,
        body,
        status,
    });
    StatusCode::from_u16(status).unwrap()
}

// On every exit, including cancellation of the wait future, reap the child
// before deleting or retaining its private ledger. No process-wide env changes.
#[derive(Default)]
struct Daemon(Option<Child>);
impl Daemon {
    fn stop(&mut self) -> std::io::Result<()> {
        if let Some(child) = &mut self.0 {
            if child.try_wait()?.is_none() {
                // Even if it exits between try_wait and kill, reap it.
                let killed = child.kill();
                child.wait()?;
                killed?;
            }
            self.0 = None;
        }
        Ok(())
    }
}
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn verify(run: &str, jobs: &[Value], capture: &Seen) -> Result<Value> {
    if capture.invalid
        || jobs.len() != 5
        || jobs
            .iter()
            .any(|j| j["run"] != run || j["state"] != "Succeeded")
        || jobs
            .iter()
            .filter_map(|j| j["id"].as_str())
            .collect::<BTreeSet<_>>()
            .len()
            != 5
        || !jobs.iter().any(|j| j["id"] == run)
    {
        return Err("unexpected run or job state".into());
    }
    let mut destinations = Vec::new();
    let mut keys = BTreeSet::new();
    for (name, expected, statuses) in [
        ("billing", BILLING, &[200u16][..]),
        ("warehouse", WAREHOUSE, &[503u16, 200][..]),
    ] {
        let attempts = capture
            .by_destination
            .get(name)
            .ok_or("missing destination requests")?;
        let expected: Value = serde_json::from_str(expected)?;
        let deliveries: Vec<_> = jobs
            .iter()
            .filter(|j| j["kind"] == "delivery" && j["destination"] == name)
            .collect();
        if attempts.len() != statuses.len() || deliveries.len() != 1 {
            return Err(format!("{name}: unexpected request or delivery count").into());
        }
        let first = &attempts[0];
        for (attempt, status) in attempts.iter().zip(statuses) {
            if attempt.status != *status
                || attempt.run != run
                || attempt.key != first.key
                || attempt.body != first.body
                || serde_json::from_slice::<Value>(&attempt.body)? != expected
            {
                return Err(format!("{name}: unexpected body, key, correlation or status").into());
            }
        }
        if deliveries[0]["id"] != first.key
            || deliveries[0]["completed_attempts"] != json!(statuses.len())
            || !keys.insert(&first.key)
        {
            return Err(format!("{name}: unexpected durable delivery identity or attempts").into());
        }
        destinations.push(json!({"run":run,"destination":name,"wire_count":attempts.len(),"unique_keys":1,"exact_body_match":true,"identical_retry_bytes":true,"statuses":statuses,"body":expected,"final_result":"Succeeded"}));
    }
    Ok(json!({"run":run,"final_result":"Succeeded","destinations":destinations}))
}

async fn execute(work: &Path, daemon: &mut Daemon) -> Result<Value> {
    let exe = std::env::current_exe()?;
    let assets = exe
        .parent()
        .ok_or("missing executable directory")?
        .join("orders-demo");
    let read_json = |name: &str| -> Result<Value> {
        Ok(serde_json::from_slice(&super::read_bounded(
            assets.join(name),
            64 * 1024,
        )?)?)
    };
    let billing = read_json("billing.json").map_err(|_| "missing or invalid packaged orders-demo assets; install the complete candidate archive")?;
    let warehouse = read_json("warehouse.json")?;
    let module = billing["module_digest"]
        .as_str()
        .ok_or("missing demo module digest")?;
    if warehouse["module_digest"] != module {
        return Err("demo module digests differ".into());
    }
    let policy = work.join("modules.json");
    fs::write(
        &policy,
        serde_json::to_vec(&BTreeMap::from([(module, ["projection.emit"])]))?,
    )?;
    let capture = Capture::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let app = Router::new()
        .route("/{destination}", post(sink))
        .with_state(capture.clone());
    // Keep the sink future scoped to this operation; dropping it closes the listener.
    let server = axum::serve(listener, app).into_future();
    let docket = work.join("orders.yaml");
    fs::write(
        &docket,
        serde_json::to_vec(&json!({
            "version":1,"tenant":"fixture","integration":"orders","webhook":true,
            "transform":{"entrypoint":"ToBilling","artifact_digest":billing["artifact_digest"]},
            "destinations":[{"id":"billing","url":format!("http://{address}/billing")}, {"id":"warehouse","url":format!("http://{address}/warehouse"),"transform":{"entrypoint":"ToWarehouse","artifact_digest":warehouse["artifact_digest"]}}]
        }))?,
    )?;
    let log_path = work.join("daemon.log");
    let log = fs::File::create(&log_path)?;
    daemon.0 = Some(
        Command::new(exe)
            .arg("run")
            .arg(docket)
            .arg(work.join("orders.db"))
            .arg("127.0.0.1:0")
            .arg("2")
            .env("DISPOSITOR_BUNDLE_DIR", assets.join("bundles"))
            .env("DISPOSITOR_MODULE_POLICY", policy)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()?,
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()?;
    let proof = async {
        let base = loop {
            if daemon.0.as_mut().unwrap().try_wait()?.is_some() {
                return Err("demo daemon exited before readiness".into());
            }
            let log = fs::read_to_string(&log_path)?;
            if let Some(addr) = log
                .lines()
                .find_map(|line| line.strip_prefix("dispositord fixture listening on "))
            {
                let addr: std::net::SocketAddr = addr.parse()?;
                if !addr.ip().is_loopback() {
                    return Err("non-loopback demo daemon".into());
                }
                break format!("http://{addr}");
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let response = client
            .post(format!("{base}/webhooks/fixture/orders"))
            .header("Idempotency-Key", "demo-order-1042")
            .header("Content-Type", "application/json")
            .body(ORDER)
            .send()
            .await?;
        if response.status() != StatusCode::ACCEPTED {
            return Err("demo admission was not accepted".into());
        }
        let admission: Value = response.json().await?;
        let run = admission["job_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("missing admitted job ID")?;
        loop {
            if daemon.0.as_mut().unwrap().try_wait()?.is_some() {
                return Err("demo daemon exited during delivery".into());
            }
            let inspected: Value = client
                .get(format!("{base}/inspect"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let jobs = inspected["jobs"].as_array().ok_or("invalid inspection")?;
            if jobs.len() > 5
                || jobs
                    .iter()
                    .any(|j| matches!(j["state"].as_str(), Some("DeadLetter" | "Canceled")))
            {
                return Err("unexpected or terminal demo jobs".into());
            }
            if jobs.len() == 5 && jobs.iter().all(|j| j["state"] == "Succeeded") {
                return verify(run, jobs, &capture.lock().unwrap());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    tokio::select! { result = proof => result, result = server => { result?; Err("demo sink stopped unexpectedly".into()) } }
}

pub(crate) async fn cli(args: &[String]) -> Result<()> {
    let usage = "usage: dispositord demo orders [--json] [--retain-ledger]";
    let mut json_output = false;
    let mut retain = false;
    if args.first().map(String::as_str) != Some("orders") {
        return Err(usage.into());
    }
    for arg in &args[1..] {
        match arg.as_str() {
            "--json" if !json_output => json_output = true,
            "--retain-ledger" if !retain => retain = true,
            _ => return Err(usage.into()),
        }
    }
    let work = tempfile::Builder::new()
        .prefix("dispositor-orders-")
        .tempdir()?;
    let mut daemon = Daemon::default();
    let result = tokio::select! {
        biased;
        _ = super::wait_shutdown() => Err("demo interrupted".into()),
        result = tokio::time::timeout(TIMEOUT, execute(work.path(), &mut daemon)) => match result { Ok(result) => result, Err(_) => Err("demo timed out".into()) },
    };
    daemon.stop()?;
    let retained = if retain {
        Some(work.keep())
    } else {
        work.close()?;
        None
    };
    if let Some(path) = &retained {
        eprintln!("Retained demo directory: {}", path.display());
    }
    let mut report = result?;
    report["retained_directory"] = json!(retained);
    if json_output {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "Orders demo — shared run {}",
            report["run"].as_str().unwrap()
        );
        for item in report["destinations"].as_array().unwrap() {
            println!(
                "{}: {} HTTP requests, {} unique key, statuses {}, exact body match, Succeeded\n  {}",
                item["destination"].as_str().unwrap(),
                item["wire_count"],
                item["unique_keys"],
                item["statuses"],
                item["body"]
            );
        }
        println!("Result: Succeeded (only warehouse retried)");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (Vec<Value>, Seen) {
        let jobs = vec![
            json!({"id":"root","run":"root","state":"Succeeded","kind":"record"}),
            json!({"id":"map-b","run":"root","state":"Succeeded","kind":"mapping"}),
            json!({"id":"map-w","run":"root","state":"Succeeded","kind":"mapping"}),
            json!({"id":"b","run":"root","state":"Succeeded","kind":"delivery","destination":"billing","completed_attempts":1}),
            json!({"id":"w","run":"root","state":"Succeeded","kind":"delivery","destination":"warehouse","completed_attempts":2}),
        ];
        let attempt = |key: &str, body: &'static str, status| Attempt {
            key: key.into(),
            run: "root".into(),
            body: Bytes::from_static(body.as_bytes()),
            status,
        };
        let seen = Seen {
            by_destination: BTreeMap::from([
                ("billing".into(), vec![attempt("b", BILLING, 200)]),
                (
                    "warehouse".into(),
                    vec![attempt("w", WAREHOUSE, 503), attempt("w", WAREHOUSE, 200)],
                ),
            ]),
            invalid: false,
        };
        (jobs, seen)
    }

    #[test]
    fn checks_wire_and_durable_evidence() {
        let (jobs, capture) = fixture();
        let report = verify("root", &jobs, &capture).unwrap();
        assert_eq!(report["destinations"][1]["wire_count"], 2);
        let mutations: [fn(&mut Seen); 7] = [
            |s: &mut Seen| {
                s.by_destination.get_mut("billing").unwrap().clear();
            },
            |s: &mut Seen| {
                s.by_destination.get_mut("warehouse").unwrap()[1].key = "changed".into();
            },
            |s: &mut Seen| {
                s.by_destination.get_mut("warehouse").unwrap()[1].body =
                    Bytes::from(format!("{WAREHOUSE} "));
            },
            |s: &mut Seen| {
                s.by_destination.get_mut("billing").unwrap()[0].body =
                    Bytes::from_static(b"{\"irrelevant\":true}");
            },
            |s: &mut Seen| {
                s.by_destination.get_mut("warehouse").unwrap()[0].status = 200;
            },
            |s: &mut Seen| {
                s.by_destination.get_mut("warehouse").unwrap()[0].run = "other".into();
            },
            |s: &mut Seen| {
                s.invalid = true;
            },
        ];
        for mutate in mutations {
            let (jobs, mut seen) = fixture();
            mutate(&mut seen);
            assert!(verify("root", &jobs, &seen).is_err());
        }
        let (mut jobs, seen) = fixture();
        jobs[4]["state"] = json!("DeadLetter");
        assert!(verify("root", &jobs, &seen).is_err());
    }
}
