//! Only compiled by the isolated lab overlay. All runtime work goes through SDK.
use super::*;
use stasis_sim::{Exec, Mode, SimClock, trace_hash};

impl Scenario {
    fn from_seed(seed: u64) -> Self {
        let param = |name: &str, default| {
            std::env::var(name)
                .map(|s| s.parse::<usize>().unwrap())
                .unwrap_or(default)
        };
        generation::generate(
            seed,
            param("DISPOSITOR_SIM_RECORDS", 3),
            param("DISPOSITOR_SIM_PAGE_SIZE", 2),
            param("DISPOSITOR_SIM_FANOUT", 2),
        )
    }
}

fn simulated_http(f: &Fixture, req: reqwest::Request) -> reqwest::Response {
    assert_eq!(req.url().host_str(), Some("127.0.0.1"));
    assert_eq!(req.url().port(), Some(1));
    let (status, body) = match (req.method().as_str(), req.url().path()) {
        ("GET", "/poll") => {
            let q: BTreeMap<_, _> = req.url().query_pairs().into_owned().collect();
            (
                200,
                page_value(f, q.get("cursor").map(String::as_str)).to_string(),
            )
        }
        ("POST", dest)
            if f.scenario
                .destinations
                .iter()
                .any(|d| dest.strip_prefix("/") == Some(d.as_str())) =>
        {
            assert!(req.url().query().is_none());
            assert!(
                req.headers()["X-Correlation-Id"]
                    .to_str()
                    .unwrap()
                    .starts_with("dsp-")
            );
            let body = serde_json::from_slice(req.body().unwrap().as_bytes().unwrap()).unwrap();
            (
                sink_value(f, dest[1..].into(), req.headers(), body).as_u16(),
                String::new(),
            )
        }
        other => panic!("unsupported simulated request {other:?}"),
    };
    axum::http::Response::builder()
        .status(status)
        .body(body)
        .unwrap()
        .into()
}

struct DeterministicRunner;
impl DeterministicRunner {
    fn run(s: &Scenario, tape: Option<Vec<u64>>) -> Value {
        Self::run_schedule(s, s.seed, Mode::Uniform, tape)
    }
    fn run_schedule(s: &Scenario, schedule_seed: u64, mode: Mode, tape: Option<Vec<u64>>) -> Value {
        s.validate();
        s.require_virtual_supported();
        let clock = SimClock::starting_at(DateTime::from_timestamp_millis(EPOCH_MS).unwrap());
        let budget = std::env::var("DISPOSITOR_SIM_POLL_BUDGET")
            .map(|s| {
                s.parse::<std::num::NonZeroU64>()
                    .expect("finite nonzero poll budget")
            })
            .unwrap_or(stasis_sim::DEFAULT_POLL_BUDGET);
        let exec = match tape.as_ref() {
            Some(t) => {
                Exec::replay_with_budget(schedule_seed, mode, clock.clone(), t.clone(), budget)
            }
            None => Exec::with_budget(schedule_seed, mode, clock.clone(), budget),
        };
        let f = new_fixture(s.clone());
        let started = Instant::now();
        let rt = SqliteRuntime::with_dependencies(
            SqliteRuntime::open_memory().unwrap().job_store.session(),
            clock.clone(),
            Arc::new(stasis_sim::AtomicIdGenerator::new(s.seed)),
        );
        let sdk = Sdk::from_runtime(rt, options()).unwrap();
        let fixture = f.clone();
        sdk.engine
            .sim_http
            .set(Arc::new(move |req| simulated_http(&fixture, req)))
            .ok()
            .unwrap();
        let scenario = s.clone();
        let worker = sdk.clone();
        exec.spawn("admit", async move {
            admit(&worker, &scenario, "http://127.0.0.1:1").await
        });
        exec.drive().unwrap();
        assert_eq!(exec.pending_tasks(), 0);
        let result = Arc::new(Mutex::new(None));
        let mut steps = Vec::new();
        for n in 0..(s.expected.len()
            + s.pages.iter().map(Vec::len).sum::<usize>()
            + s.pages.len()
            + 100)
        {
            let output = result.clone();
            let sdk = sdk.clone();
            exec.spawn(format!("worker-{n}"), async move {
                let processed = sdk.process_once("lab-worker").await.unwrap();
                let done = processed.is_none() && sdk.engine.pending_intake().unwrap() == 0;
                let i = if done {
                    Some(inspect_all(&sdk).await)
                } else {
                    None
                };
                *output.lock().unwrap() = Some((processed, i));
            });
            if let Err(e) = exec.drive() {
                artifact(
                    "failed-scheduler.json",
                    &json!({"step":n,"choices":exec.choices(),"trace":exec.trace()}),
                );
                panic!(
                    "scheduler failed at step {n}: {}",
                    e.lines().next().unwrap_or("unknown")
                );
            }
            if result.lock().unwrap().is_none() {
                artifact(
                    "failed-scheduler.json",
                    &json!({"step":n,"choices":exec.choices(),"trace":exec.trace()}),
                );
                panic!("worker parked at step {n}");
            }
            let (processed, i) = result
                .lock()
                .unwrap()
                .take()
                .expect("worker parked unexpectedly");
            let now = clock.now().timestamp_millis() - EPOCH_MS;
            steps.push(json!([now, processed]));
            exec.log(serde_json::to_string(steps.last().unwrap()).unwrap());
            if let Some(i) = i {
                // Stasis's detached lease renewers may still be sleeping after
                // settlement; bounded drain to let them see their stop signals.
                for _ in 0..100 {
                    if exec.pending_tasks() == 0 {
                        break;
                    }
                    exec.advance(60);
                    if let Err(e) = exec.drive() {
                        artifact(
                            "failed-scheduler.json",
                            &json!({"phase":"lease-drain","step":n,"choices":exec.choices(),"trace":exec.trace()}),
                        );
                        panic!(
                            "scheduler lease drain failed: {}",
                            e.lines().next().unwrap_or("unknown")
                        );
                    }
                }
                assert_eq!(exec.pending_tasks(), 0);
                let stats = exec.stats();
                assert_eq!(stats.timers, 0);
                println!("scheduler stats: {stats:?}; budget={budget}");
                let o = f.observed.lock().unwrap();
                artifact("deterministic-last-inspection.json", &json!(i));
                assert_eq!(read_journal(&f), o.effects);
                artifact("deterministic-last-attempts.json", &json!(o.attempts));
                let projection = reconcile(s, &o, &i);
                exec.log(serde_json::to_string(&projection).unwrap());
                let choices = exec.choices();
                if let Some(tape) = tape {
                    assert_eq!(choices, tape, "inexact replay tape");
                }
                let trace = exec.trace();
                return json!({"scenario":s,"schedule_seed":schedule_seed,"mode":format!("{mode:?}"),"choices":choices,"trace":trace,"sha256":trace_hash(&trace),"projection":projection,"steps":steps,"inspection":i,"attempts":o.attempts,"elapsed_ms":started.elapsed().as_millis()});
            }
            if processed.is_none() {
                exec.advance(s.fault.recover_at_ms / 1000);
                f.logical_ms
                    .store(clock.now().timestamp_millis() - EPOCH_MS, Ordering::SeqCst);
            }
        }
        panic!("deterministic healing bound exceeded")
    }
}

#[test]
fn shared_stasis_tape_replay() {
    let s = Scenario::load();
    artifact("resolved-scenario.json", &json!(s));
    let a = DeterministicRunner::run(&s, None);
    assert!(
        a["choices"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_u64().unwrap() > 0),
        "expected transport/lease interleaving"
    );
    let tape = std::env::var_os("DISPOSITOR_SIM_TAPE")
        .map(|p| serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap())
        .unwrap_or_else(|| serde_json::from_value(a["choices"].clone()).unwrap());
    let b = DeterministicRunner::run(&s, Some(tape));
    let c = DeterministicRunner::run(&s, None);
    assert_eq!(a["trace"], c["trace"]);
    assert_eq!(a["choices"], c["choices"]);
    artifact("deterministic-a.json", &a);
    artifact("deterministic-b.json", &b);
    artifact("tape.json", &a["choices"]);
    artifact("resolved-scenario.json", &json!(s));
    assert_eq!(a["trace"], b["trace"]);
    assert_eq!(a["choices"], b["choices"]);
    assert_eq!(a["projection"], b["projection"]);
    println!("Stasis trace hash: {}", a["sha256"]);
}

#[test]
fn generated_scenario_both_runners() {
    let seed = std::env::var("DISPOSITOR_SIM_GENERATE_SEED")
        .map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(43);
    let s = Scenario::from_seed(seed);
    assert_eq!(json!(s), json!(Scenario::from_seed(seed)));
    assert_ne!(
        json!(s.pages),
        json!(Scenario::from_seed(seed.wrapping_add(1)).pages)
    );
    artifact("resolved-scenario.json", &json!(s));
    let a = DeterministicRunner::run(&s, None);
    artifact("generated-deterministic.json", &a);
    artifact("generated-tape.json", &a["choices"]);
    let b = DeterministicRunner::run(
        &s,
        Some(serde_json::from_value(a["choices"].clone()).unwrap()),
    );
    assert_eq!(a["trace"], b["trace"]);
    artifact("generated-deterministic.json", &a);
    let p = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(process_run(s, "generated-process.json"));
    // Compare the common terminal projection, excluding order/time of wire
    // attempts (OS execution is not deterministic). Both runs already passed
    // the independent ledger and attempt oracle.
    assert_eq!(a["projection"]["jobs"], p["jobs"]);
    assert_eq!(a["projection"]["pages"], p["pages"]);
    artifact("generated-resolved-scenario.json", &a["scenario"]);
    artifact("generated-tape.json", &a["choices"]);
}

#[test]
fn bounded_cooperative_schedule_exploration() {
    let s = generation::generate(83, 7, 3, 2);
    let mut hashes = BTreeSet::new();
    let mut reference = None;
    for (index, mode) in [Mode::Uniform, Mode::Pct, Mode::Switch]
        .into_iter()
        .enumerate()
    {
        for seed in [81, 82, 83] {
            let a = DeterministicRunner::run_schedule(&s, seed, mode, None);
            let b = DeterministicRunner::run_schedule(
                &s,
                seed,
                mode,
                Some(serde_json::from_value(a["choices"].clone()).unwrap()),
            );
            assert_eq!(a["trace"], b["trace"]);
            assert_eq!(a["projection"], b["projection"]);
            let jobs = a["projection"]["jobs"].clone();
            assert_eq!(reference.get_or_insert(jobs.clone()), &jobs);
            hashes.insert(a["sha256"].as_str().unwrap().to_string());
            artifact(&format!("explore-{index}-{seed}.json"), &a);
        }
    }
    assert!(hashes.len() > 1);
}

// One exact serialized case per process; independent replay does not retain
// multiple scale-sized inspections in memory or generate a new scenario.
#[test]
fn exact_retained_campaign() {
    if std::env::var_os("DISPOSITOR_SIM_RETAINED_PROJECTION").is_none() {
        return;
    }
    assert!(std::env::var_os("DISPOSITOR_SIM_SCENARIO").is_some());
    let s = Scenario::load();
    let tape = std::env::var_os("DISPOSITOR_SIM_TAPE")
        .map(|p| serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap());
    let a = DeterministicRunner::run(&s, tape);
    let p: Value = serde_json::from_slice(
        &std::fs::read(std::env::var_os("DISPOSITOR_SIM_RETAINED_PROJECTION").unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(a["projection"]["jobs"], p["jobs"]);
    assert_eq!(a["projection"]["pages"], p["pages"]);
    artifact("exact-deterministic.json", &a);
    artifact("tape.json", &a["choices"]);
    println!("Stasis trace hash: {}", a["sha256"]);
}
