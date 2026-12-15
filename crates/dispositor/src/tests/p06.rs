use super::*;
use axum::http::Uri;
use std::collections::VecDeque;

struct Reply {
    body: String,
    links: Vec<String>,
}
impl From<Value> for Reply {
    fn from(value: Value) -> Self {
        Self {
            body: value.to_string(),
            links: Vec::new(),
        }
    }
}
#[derive(Default)]
struct Wire {
    replies: Mutex<VecDeque<Reply>>,
    gets: Mutex<Vec<(String, Option<String>)>>,
    posts: Mutex<Vec<(String, Option<String>)>>,
}
fn credential(headers: &HeaderMap) -> Option<String> {
    headers.get("x-api-key").map(|h| h.to_str().unwrap().into())
}
async fn get_page(
    State(w): State<Arc<Wire>>,
    uri: Uri,
    headers: HeaderMap,
) -> (StatusCode, HeaderMap, String) {
    w.gets
        .lock()
        .unwrap()
        .push((uri.to_string(), credential(&headers)));
    let Some(reply) = w.replies.lock().unwrap().pop_front() else {
        return (StatusCode::NOT_FOUND, HeaderMap::new(), String::new());
    };
    let mut response = HeaderMap::new();
    for link in reply.links {
        response.append("link", link.parse().unwrap());
    }
    (StatusCode::OK, response, reply.body)
}
async fn deliver(State(w): State<Arc<Wire>>, headers: HeaderMap) -> StatusCode {
    w.posts.lock().unwrap().push((
        headers["idempotency-key"].to_str().unwrap().into(),
        credential(&headers),
    ));
    StatusCode::NO_CONTENT
}
struct Loopback {
    base: String,
    wire: Arc<Wire>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Loopback {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Loopback {
    async fn bind() -> Self {
        let wire = Arc::new(Wire::default());
        let router = Router::new()
            .route("/sink", post(deliver))
            .fallback(get_page)
            .with_state(wire.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self {
            base: format!("http://{}", listener.local_addr().unwrap()),
            wire,
            task: tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            }),
        }
    }
    fn queue(&self, replies: impl IntoIterator<Item = Reply>) {
        self.wire.replies.lock().unwrap().extend(replies);
    }
    fn paths(&self) -> Vec<String> {
        self.wire
            .gets
            .lock()
            .unwrap()
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }
}

fn compile(base: &str, path: &str, paging: &str, auth: bool) -> Result<IntegrationPlan, String> {
    let source_auth = if auth {
        "\n    authentication: {type: api_key, secret_env: p06_source}"
    } else {
        ""
    };
    let dest_auth = if auth {
        ", authentication: {type: api_key, credential_ref: p06_sink}"
    } else {
        ""
    };
    let yaml = format!(
        "name: sample\nversion: 1.0.0\ntype: poller\nplugin_location: inert.dll\n\
         scheduler:\n  cron_expression: '* * * * *'\n  pagination: {paging}\n  server:\n    name: fixture\n    address: '{base}{path}'{source_auth}\n\
         forwarding:\n  destinations:\n    - {{name: sink, type: http, url: '{base}/sink', method: POST{dest_auth}}}\n"
    );
    let declaration = compile_yaml(&yaml).map_err(|e| e.to_string())?;
    lower_poller(
        &declaration,
        Some(&ReceiverBinding {
            version: 1,
            tenant: "fixture".into(),
            entrypoint: "echo".into(),
            bundle_digest: format!("sha256:{}", "a".repeat(64)),
        }),
    )
    .map_err(|e| e.to_string())
}
fn record(id: &str) -> Value {
    json!({"id":id,"payload":{"id":id}})
}
async fn start(sdk: &Sdk, plan: &IntegrationPlan) -> String {
    sdk.activate_keryx_poller(plan, true).await.unwrap();
    sdk.poll("fixture", "sample", "p06-fixture").await.unwrap()
}
const OFFSET: &str = "{strategy: offset-limit, page_size: 2, max_pages: 3}";

#[tokio::test]
async fn offset_query_and_numeric_path_requests_and_stops() {
    for (path, paging, responses, expected) in [
        (
            "/poll",
            OFFSET,
            [
                json!({"offset":0,"size":2,"total":3,"records":[record("a"),record("b")]}),
                json!({"offset":2,"size":2,"total":3,"records":[record("c")]}),
            ],
            ["/poll?offset=0&limit=2", "/poll?offset=2&limit=2"],
        ),
        (
            "/poll/{offset}/{limit}",
            "{strategy: offset-limit, page_size: 2, max_pages: 3, options: {use_path_parameters: true}}",
            [
                json!({"offset":0,"size":2,"total":3,"records":[record("a"),record("b")]}),
                json!({"offset":2,"size":2,"total":3,"records":[record("c")]}),
            ],
            ["/poll/0/2", "/poll/2/2"],
        ),
        (
            "/poll/{page}/{size}",
            "{strategy: offset-limit, page_size: 2, max_pages: 3, options: {mode: page, use_path_parameters: true}}",
            [
                json!({"page":1,"size":2,"total_pages":2,"records":[record("a"),record("b")]}),
                json!({"page":2,"size":2,"total_pages":2,"records":[record("c")]}),
            ],
            ["/poll/1/2", "/poll/2/2"],
        ),
        (
            "/poll",
            "{strategy: offset-limit, page_size: 2, max_pages: 3, options: {mode: page, zero_based_pages: true}}",
            [
                json!({"page":0,"size":2,"total_pages":2,"records":[record("a"),record("b")]}),
                json!({"page":1,"size":2,"total_pages":2,"records":[record("c")]}),
            ],
            ["/poll?page=0&size=2", "/poll?page=1&size=2"],
        ),
    ] {
        let http = Loopback::bind().await;
        http.queue(responses.map(Reply::from));
        let dir = tempfile::tempdir().unwrap();
        let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
        let plan = compile(&http.base, path, paging, false).unwrap();
        let retained = contracts::docket::decode_retained(&plan.canonical_json()).unwrap();
        assert_eq!(retained.revision(), plan.revision());
        start(&sdk, &plan).await;
        drain(&sdk).await;
        assert_eq!(http.paths(), expected);
        assert_eq!(http.wire.posts.lock().unwrap().len(), 3);
    }
}

async fn assert_rejected(sdk: &Sdk, id: &str, job_count: usize) {
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(jobs.len(), job_count, "{jobs:?}");
    let rejected = jobs.iter().find(|j| j.id == id).unwrap();
    assert_eq!(rejected.state, "DeadLetter", "{rejected:?}");
}

#[tokio::test]
async fn offset_bounds_and_malformed_metadata_fail_before_publication() {
    for paging in [
        "{strategy: offset-limit, max_pages: 0}",
        "{strategy: offset-limit, max_pages: 101}",
        "{strategy: offset-limit, max_pages: 2, page_size: 101}",
    ] {
        assert!(compile("http://127.0.0.1:12345", "/poll", paging, false).is_err());
    }
    for path in [
        "/poll/{offset}",
        "/poll/{offset}/{limit}/{offset}",
        "/poll/x{offset}/{limit}",
        "/poll/{offset}/{limit}/../x",
    ] {
        assert!(
            compile(
                "http://127.0.0.1:12345",
                path,
                "{strategy: offset-limit, max_pages: 2, options: {use_path_parameters: true}}",
                false
            )
            .is_err()
        );
    }
    for (max, reply) in [
        (
            1,
            json!({"offset":0,"size":2,"total":3,"records":[record("not-published")]}),
        ),
        (
            3,
            json!({"offset":2,"size":2,"total":3,"records":[record("not-published")]}),
        ),
        (
            3,
            json!({"offset":0,"size":2,"total":3,"records":[record("not-published")],"page":1}),
        ),
        (
            3,
            json!({"offset":0,"size":2,"total":3,"records":[record("a"),record("b"),record("c")]}),
        ),
    ] {
        let http = Loopback::bind().await;
        http.queue([reply.into()]);
        let dir = tempfile::tempdir().unwrap();
        let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
        let plan = compile(
            &http.base,
            "/poll",
            &format!("{{strategy: offset-limit, page_size: 2, max_pages: {max}}}"),
            false,
        )
        .unwrap();
        let id = start(&sdk, &plan).await;
        sdk.process_once("bad-offset").await.unwrap().unwrap();
        assert_rejected(&sdk, &id, 1).await;
        assert_eq!(http.paths(), ["/poll?offset=0&limit=2"]);
    }
}

const CURSOR: &str = "{strategy: cursor, page_size: 2, max_pages: 5}";

#[tokio::test]
async fn cursor_escapes_tokens_and_stops_on_missing_or_explicit_end() {
    for nested in [false, true] {
        let http = Loopback::bind().await;
        let (paging, first, last) = if nested {
            (
                "{strategy: cursor, page_size: 2, max_pages: 5, options: {paging_object_path: paging}}",
                json!({"records":[record("a")],"paging":{"next":"a/+ &?=é"}}),
                json!({"records":[record("b")]}),
            )
        } else {
            (
                CURSOR,
                json!({"records":[record("a")],"next":"a/+ &?=é","has_more":true}),
                json!({"records":[record("b")],"has_more":false,"next":null}),
            )
        };
        http.queue([first.into(), last.into()]);
        let dir = tempfile::tempdir().unwrap();
        let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
        let plan = compile(&http.base, "/poll", paging, false).unwrap();
        start(&sdk, &plan).await;
        drain(&sdk).await;
        assert_eq!(
            http.paths(),
            ["/poll?size=2", "/poll?cursor=a%2F%2B+%26%3F%3D%C3%A9"]
        );
        assert_eq!(http.wire.posts.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn cursor_rejects_repeats_cycles_and_ambiguous_responses() {
    for (tokens, expected, accepted) in [
        (vec!["a", "a"], vec!["/poll?size=2", "/poll?cursor=a"], 1),
        (
            vec!["a", "b", "a"],
            vec!["/poll?size=2", "/poll?cursor=a", "/poll?cursor=b"],
            2,
        ),
    ] {
        let http = Loopback::bind().await;
        http.queue(
            tokens
                .iter()
                .enumerate()
                .map(|(i, t)| json!({"records":[record(&i.to_string())],"next":t}).into()),
        );
        let dir = tempfile::tempdir().unwrap();
        let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
        let plan = compile(&http.base, "/poll", CURSOR, false).unwrap();
        start(&sdk, &plan).await;
        for _ in 0..(accepted * 3 + 2) {
            sdk.process_once("cursor").await.unwrap();
        }
        let jobs = sdk.inspect().await.unwrap().jobs;
        assert_eq!(jobs.len(), accepted * 3 + 1);
        assert_eq!(jobs.iter().filter(|j| j.state == "DeadLetter").count(), 1);
        assert_eq!(http.paths(), expected);
        assert_eq!(http.wire.posts.lock().unwrap().len(), accepted);
    }
    for reply in [
        json!({"records":[record("bad")],"has_more":true}).into(),
        json!({"records":[record("bad")],"has_more":false,"next":"a"}).into(),
        json!({"records":[record("bad")],"next":" "}).into(),
        json!({"records":[record("bad")],"next":"a".repeat(2049)}).into(),
        Reply {
            body: r#"{"records":[],"next":"a","next":"b"}"#.into(),
            links: vec![],
        },
    ] {
        let http = Loopback::bind().await;
        http.queue([reply]);
        let dir = tempfile::tempdir().unwrap();
        let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
        let plan = compile(&http.base, "/poll", CURSOR, false).unwrap();
        let id = start(&sdk, &plan).await;
        sdk.process_once("invalid-cursor").await.unwrap().unwrap();
        assert_rejected(&sdk, &id, 1).await;
        assert_eq!(http.paths(), ["/poll?size=2"]);
    }
}

const LINK: &str = "{strategy: link-header, page_size: 2, max_pages: 5}";
fn linked(id: &str, links: &[&str]) -> Reply {
    Reply {
        body: json!({"records":[record(id)]}).to_string(),
        links: links.iter().map(|s| (*s).into()).collect(),
    }
}

#[tokio::test]
async fn link_resolves_relative_references_and_stops_without_next() {
    let http = Loopback::bind().await;
    let absolute = format!("<{}/v/poll?p=4>; rel=next", http.base);
    http.queue([
        linked("a", &[r#"<?p=2&mark=a,b;c>; rel="next alternate"; title="page, two; ok", <?p=4>; rel=last"#]),
        linked("b", &["<poll?p=3>; rel=next", "<?p=1>; rel=first"]),
        linked("c", &[&absolute]),
        linked("d", &["<?p=3>; rel=prev"]),
    ]);
    let dir = tempfile::tempdir().unwrap();
    let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
    let plan = compile(&http.base, "/v/poll", LINK, false).unwrap();
    start(&sdk, &plan).await;
    drain(&sdk).await;
    assert_eq!(
        http.paths(),
        [
            "/v/poll?size=2",
            "/v/poll?p=2&mark=a,b;c",
            "/v/poll?p=3",
            "/v/poll?p=4"
        ]
    );
    assert_eq!(http.wire.posts.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn link_rejects_cycles_and_malformed_next_before_publication() {
    for links in [
        vec!["<?size=%32>; rel=next"],
        vec!["<?p=2&x=x>; rel=next", "<?x=%78&p=%32>; rel=next"],
        vec!["<?p=2>; rel=next", "<?p=3>; rel=next", "<?p=2>; rel=next"],
    ] {
        let http = Loopback::bind().await;
        http.queue(
            links
                .iter()
                .enumerate()
                .map(|(i, link)| linked(&i.to_string(), &[*link])),
        );
        let dir = tempfile::tempdir().unwrap();
        let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
        let plan = compile(&http.base, "/poll", LINK, false).unwrap();
        start(&sdk, &plan).await;
        for _ in 0..10 {
            sdk.process_once("link").await.unwrap();
        }
        let jobs = sdk.inspect().await.unwrap().jobs;
        assert_eq!(jobs.iter().filter(|j| j.state == "DeadLetter").count(), 1);
        assert_eq!(http.paths().len(), links.len());
        assert_eq!(http.wire.posts.lock().unwrap().len(), links.len() - 1);
    }
    for bad in [
        vec!["<?p=2>; rel=next", "<?p=3>; rel=next"],
        vec![r#"<?p=2>; rel="next"; anchor="/other""#],
        vec!["<?p=2>; rel=next; rel=prev"],
        vec![r#"<?p=2>; rel="next"; title="unterminated"#],
        vec!["<?p=%xx>; rel=next"],
        vec!["<?p=2&%70=3>; rel=next"],
    ] {
        let http = Loopback::bind().await;
        http.queue([linked("bad", &bad)]);
        let dir = tempfile::tempdir().unwrap();
        let sdk = open(&db(&dir), Arc::new(ManualClock(EPOCH.into())));
        let plan = compile(&http.base, "/poll", LINK, false).unwrap();
        let id = start(&sdk, &plan).await;
        sdk.process_once("invalid-link").await.unwrap().unwrap();
        assert_rejected(&sdk, &id, 1).await;
        assert_eq!(http.paths(), ["/poll?size=2"]);
    }
}

async fn worker(path: &str, step: &str, base: Option<&str>, vars: &[(String, std::path::PathBuf)]) {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", "tests::p05::p06::p06_worker"])
        .env("DISPOSITOR_P06_DB", path)
        .env("DISPOSITOR_P06_STEP", step)
        .env("HTTP_PROXY", "http://127.0.0.1:1")
        .env("ALL_PROXY", "http://127.0.0.1:1")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy");
    if let Some(base) = base {
        child.env("DISPOSITOR_P06_BASE", base);
    }
    child.envs(vars.iter().map(|(k, v)| (k, v)));
    let result = tokio::task::spawn_blocking(move || child.output().unwrap())
        .await
        .unwrap();
    assert_eq!(
        result.status.code(),
        Some(86),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn p06_worker() {
    let Ok(path) = std::env::var("DISPOSITOR_P06_DB") else {
        return;
    };
    let step = std::env::var("DISPOSITOR_P06_STEP").unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let clock = Arc::new(ManualClock(EPOCH.into()));
            let sdk = open(&path, clock.clone());
            if step == "auth" {
                let base = std::env::var("DISPOSITOR_P06_BASE").unwrap();
                let plan = compile(&base, "/poll", LINK, true).unwrap();
                start(&sdk, &plan).await;
                for _ in 0..8 {
                    sdk.process_once("auth").await.unwrap();
                }
            } else {
                clock.set(60);
                let result = sdk.process_once("crash").await;
                if step == "failed" {
                    assert!(result.is_err());
                } else {
                    assert!(result.unwrap().is_some());
                }
            }
            std::process::exit(86);
        });
}

#[cfg(unix)]
#[tokio::test]
async fn link_credentials_remain_on_exact_source_and_destination_scopes() {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;
    let other = Loopback::bind().await;
    for rejected in [
        Some(format!("<{}/poll?p=2>; rel=next", other.base)),
        Some("</other?p=2>; rel=next".into()),
        Some("</p%6fll?p=2>; rel=next".into()),
        None,
    ] {
        let http = Loopback::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let mut vars = Vec::new();
        let scope_source = format!("{}/poll", http.base);
        let scope_sink = format!("{}/sink", http.base);
        for (prefix, scope, name, value) in [
            (
                "SOURCE",
                vec!["fixture", "sample", &scope_source, "api_key", "p06_source"],
                "source",
                "synthetic-source",
            ),
            (
                "EGRESS",
                vec![
                    "fixture",
                    "sample",
                    "sink",
                    &scope_sink,
                    "api_key",
                    "p06_sink",
                ],
                "dest",
                "synthetic-dest",
            ),
        ] {
            let file = dir.path().join(name);
            std::fs::write(&file, value).unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
            let digest = Sha256::digest(serde_json::to_vec(&scope).unwrap());
            vars.push((format!("DISPOSITOR_{prefix}_FILE_{digest:X}"), file));
        }
        let first = rejected.as_deref().unwrap_or("<?p=2>; rel=next");
        http.queue([linked("a", &[first]), linked("b", &[])]);
        let path = db(&dir);
        worker(&path, "auth", Some(&http.base), &vars).await;
        let sdk = open(&path, Arc::new(ManualClock(EPOCH.into())));
        let jobs = sdk.inspect().await.unwrap().jobs;
        let gets = http.wire.gets.lock().unwrap();
        let posts = http.wire.posts.lock().unwrap();
        assert_eq!(gets[0].0, "/poll?size=2");
        assert!(
            gets.iter()
                .all(|(_, secret)| secret.as_deref() == Some("synthetic-source"))
        );
        if rejected.is_some() {
            assert_eq!(gets.len(), 1);
            assert!(posts.is_empty());
            assert_eq!(jobs.len(), 1);
            assert_eq!(jobs[0].state, "DeadLetter");
        } else {
            assert_eq!(gets.len(), 2);
            assert_eq!(gets[1].0, "/poll?p=2");
            assert_eq!(posts.len(), 2);
            assert!(
                posts
                    .iter()
                    .all(|(_, secret)| secret.as_deref() == Some("synthetic-dest"))
            );
        }
    }
    assert!(other.paths().is_empty());
}

#[tokio::test]
async fn sqlite_crash_resumes_first_unfinished_page_and_preserves_effects() {
    for (fail, corrupt) in [(false, false), (true, false), (false, true)] {
        let http = Loopback::bind().await;
        let dir = tempfile::tempdir().unwrap();
        let path = db(&dir);
        let clock = Arc::new(ManualClock(EPOCH.into()));
        let sdk = open(&path, clock.clone());
        let plan = compile(&http.base, "/poll", LINK, false).unwrap();
        http.queue([linked("a", &["<?p=2>; rel=next"])]);
        sdk.activate_keryx_poller(&plan, true).await.unwrap();
        clock.set(60);
        assert_eq!(sdk.tick().await.unwrap(), 1);
        let root = sdk.inspect().await.unwrap().jobs[0].id.clone();
        if fail {
            abort_completion(&sdk, &root);
        }
        drop(sdk);
        worker(&path, if fail { "failed" } else { "commit" }, None, &[]).await;
        assert_eq!(http.paths(), ["/poll?size=2"]);
        let sdk = open(&path, clock.clone());
        let before = sdk.inspect().await.unwrap().jobs;
        assert_eq!(before.len(), if fail { 1 } else { 3 });
        let session = sdk.engine.rt.job_store.session();
        if fail {
            session.execute("DROP TRIGGER fail_completion", []).unwrap();
            http.queue([linked("a", &["<?p=2>; rel=next"])]);
        }
        if corrupt {
            let checkpoint = before
                .iter()
                .find(|j| j.kind.as_deref() == Some("page") && j.id != root)
                .unwrap();
            // Keep the original Stasis identity and revision; corrupt only its
            // retained continuation to an otherwise reachable loopback route.
            session.execute("UPDATE runtime_job SET payload=replace(payload, '/poll?p=2', '/escape?p=2') WHERE job_id=?1", [&checkpoint.id]).unwrap();
            http.queue([linked("not-accepted", &[])]);
        } else {
            http.queue([linked("b", &[])]);
        }
        clock.set(100);
        sdk.resume_single_keryx_poller().await.unwrap();
        assert_eq!(sdk.tick().await.unwrap(), 0);
        sdk.engine.rt.recover_stale_now().await.unwrap();
        clock.set(110);
        if corrupt {
            for _ in 0..8 {
                sdk.process_once("corrupt").await.unwrap();
            }
            assert_eq!(http.paths(), ["/poll?size=2"]);
            assert_eq!(http.wire.posts.lock().unwrap().len(), 1);
            assert_eq!(
                sdk.inspect()
                    .await
                    .unwrap()
                    .jobs
                    .iter()
                    .filter(|j| j.state == "DeadLetter")
                    .count(),
                1
            );
            continue;
        }
        drain(&sdk).await;
        assert_eq!(
            http.paths(),
            if fail {
                vec!["/poll?size=2", "/poll?size=2", "/poll?p=2"]
            } else {
                vec!["/poll?size=2", "/poll?p=2"]
            }
        );
        let jobs = sdk.inspect().await.unwrap().jobs;
        assert_eq!(jobs.len(), 6);
        let posts = http.wire.posts.lock().unwrap();
        assert_eq!(posts.len(), 2);
        for record in ["a", "b"] {
            let child = crate::sdk::key(&["record", &plan.revision().0, &root, record]);
            let delivery = crate::sdk::key(&[
                "delivery",
                "fixture",
                "sample",
                &plan.revision().0,
                &root,
                record,
                "sink",
            ]);
            assert_eq!(jobs.iter().filter(|job| job.id == child).count(), 1);
            assert_eq!(posts.iter().filter(|(key, _)| key == &delivery).count(), 1);
        }
    }
}

#[tokio::test]
async fn stasis_recurring_cadence_failure_reopens_without_duplicate_lineage() {
    let http = Loopback::bind().await;
    http.queue([linked("same-record", &[]), linked("same-record", &[])]);
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let clock = Arc::new(ManualClock(EPOCH.into()));
    let sdk = open(&path, clock.clone());
    let plan = compile(&http.base, "/poll", LINK, false).unwrap();
    sdk.activate_keryx_poller(&plan, true).await.unwrap();
    let schedule = sdk
        .engine
        .rt
        .recurring_store
        .list()
        .await
        .unwrap()
        .pop()
        .unwrap();
    // Reject the cadence write after the occurrence insert in the same transaction.
    sdk.engine
        .rt
        .job_store
        .session()
        .execute(
            "CREATE TRIGGER fail_cadence BEFORE UPDATE ON runtime_recurring
         WHEN new.next_run_at != old.next_run_at
         BEGIN SELECT RAISE(ABORT, 'injected cadence write failure'); END",
            [],
        )
        .unwrap();
    clock.set(60);
    assert!(sdk.tick().await.is_err());
    assert!(sdk.inspect().await.unwrap().jobs.is_empty());
    assert_eq!(
        sdk.engine.rt.recurring_store.list().await.unwrap()[0].next_run_at,
        schedule.next_run_at
    );
    drop(sdk);

    let sdk = open(&path, clock.clone());
    assert!(sdk.inspect().await.unwrap().jobs.is_empty());
    sdk.engine
        .rt
        .job_store
        .session()
        .execute("DROP TRIGGER fail_cadence", [])
        .unwrap();
    clock.set(91); // Past the lease TTL, but still inside the original slot.
    assert_eq!(sdk.tick().await.unwrap(), 1);
    drain(&sdk).await;
    let (first_root, first_key) = assert_scheduled_lineages(&sdk, &http, &plan, 1).await;

    assert_eq!(sdk.tick().await.unwrap(), 0);
    drain(&sdk).await;
    assert_scheduled_lineages(&sdk, &http, &plan, 1).await;

    clock.set(120);
    assert_eq!(sdk.tick().await.unwrap(), 1);
    drain(&sdk).await;
    let (next_root, next_key) = assert_scheduled_lineages(&sdk, &http, &plan, 2).await;
    assert_ne!(first_root, next_root);
    assert_ne!(first_key, next_key);
}

// Match actual HTTP Idempotency-Key headers back to retained Dispositor jobs.
async fn assert_scheduled_lineages(
    sdk: &Sdk,
    http: &Loopback,
    plan: &IntegrationPlan,
    count: usize,
) -> (String, String) {
    let jobs = sdk.inspect().await.unwrap().jobs;
    assert_eq!(jobs.len(), count * 3); // One page, record, and delivery per slot.
    assert!(jobs.iter().all(|j| j.state == "Succeeded"));
    let roots: Vec<_> = jobs
        .iter()
        .filter(|j| j.kind.as_deref() == Some("page"))
        .collect();
    let posts = http.wire.posts.lock().unwrap();
    assert_eq!(roots.len(), count);
    assert_eq!(posts.len(), count);
    let identities: Vec<_> = roots
        .iter()
        .map(|root| {
            let revision = &plan.revision().0;
            let record = crate::sdk::key(&["record", revision, &root.id, "same-record"]);
            let delivery = crate::sdk::key(&[
                "delivery",
                "fixture",
                "sample",
                revision,
                &root.id,
                "same-record",
                "sink",
            ]);
            assert!(
                jobs.iter()
                    .any(|j| j.id == record && j.kind.as_deref() == Some("record"))
            );
            assert!(
                jobs.iter()
                    .any(|j| j.id == delivery && j.kind.as_deref() == Some("delivery"))
            );
            assert_eq!(posts.iter().filter(|(key, _)| key == &delivery).count(), 1);
            (root.id.clone(), delivery)
        })
        .collect();
    identities
        .into_iter()
        .find(|(_, key)| key == &posts.last().unwrap().0)
        .unwrap()
}

#[tokio::test]
async fn legacy_recurring_evidence_survives_projection_disable_and_reenable() {
    let http = Loopback::bind().await;
    http.queue([linked("same-record", &[])]);
    let dir = tempfile::tempdir().unwrap();
    let path = db(&dir);
    let clock = Arc::new(ManualClock(EPOCH.into()));
    let plan = compile(&http.base, "/poll", LINK, false).unwrap();
    let sdk = open(&path, clock.clone());
    sdk.replace_desired(std::slice::from_ref(&plan), Retirement::Drain)
        .await
        .unwrap();
    sdk.resume_desired().await.unwrap();
    clock.set(60);
    assert_eq!(sdk.tick().await.unwrap(), 1);
    drain(&sdk).await;
    let identity = assert_scheduled_lineages(&sdk, &http, &plan, 1).await;

    // Recreate the old split-write scheduler's persisted lease at the next due
    // slot. The previous successful occurrence has already set last_run_at.
    clock.set(120);
    let legacy = sdk
        .engine
        .rt
        .recurring_store
        .lease_due(sdk.engine.rt.clock().now(), "old-dispositor", 30)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(legacy.last_run_at.unwrap().timestamp(), EPOCH + 60);
    assert_eq!(legacy.next_run_at.timestamp(), EPOCH + 120);
    assert_eq!(legacy.lease_expires_at.unwrap().timestamp(), EPOCH + 150);
    drop(sdk);

    let sdk = open(&path, clock.clone());
    let check_projection = async |enabled| {
        let current = sdk
            .engine
            .rt
            .recurring_store
            .list()
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(current.id, legacy.id);
        assert_eq!(current.enabled, enabled);
        assert_eq!(current.last_run_at, legacy.last_run_at);
        assert_eq!(current.next_run_at, legacy.next_run_at);
        assert_eq!(current.lease_owner, legacy.lease_owner);
        assert_eq!(current.lease_expires_at, legacy.lease_expires_at);
    };
    sdk.resume_desired().await.unwrap();
    check_projection(true).await;
    assert_eq!(sdk.tick().await.unwrap(), 0); // Lease has not expired.
    sdk.replace_desired(&[], Retirement::Drain).await.unwrap();
    sdk.reconcile_schedules().await.unwrap();
    check_projection(false).await;
    clock.set(181); // A normal reactivation would skip the old due slot.
    assert_eq!(sdk.tick().await.unwrap(), 0); // Disabled, even after expiry.
    sdk.replace_desired(std::slice::from_ref(&plan), Retirement::Drain)
        .await
        .unwrap();
    sdk.resume_desired().await.unwrap();
    check_projection(true).await;
    let err = sdk.tick().await.unwrap_err();
    assert!(err.to_string().contains("unresolved legacy lease"), "{err}");
    check_projection(true).await;
    assert_eq!(
        assert_scheduled_lineages(&sdk, &http, &plan, 1).await,
        identity
    );
}
