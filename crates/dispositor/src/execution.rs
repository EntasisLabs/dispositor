mod enrichment;

use crate::{
    contracts::{
        DeliveryOutcome, ResolvedTransform, Transform, TransformFailureKind, TransformInvocation,
    },
    pagination,
    sdk::{DurableTransform, Options, key, schedule_id, transform_error},
};
use dispositor_core::docket::{
    http_forwarding::{Method, Retry, Scheme},
    http_source::BoundWindow,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use stasis::{
    application::runtime::{
        job_context::{JobConsumeError, JobContext, JobResult},
        sqlite_runtime::SqliteRuntime,
        typed_job::{JobConsumer, encode_typed_payload},
    },
    domain::runtime::{
        job::{BackoffPolicy, NewJob},
        typed_contract::StasisJob,
    },
    ports::outbound::runtime::job_store::JobStore,
};
use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::Semaphore;

pub(crate) struct Engine {
    pub rt: SqliteRuntime,
    #[cfg(test)]
    pub sim_http:
        std::sync::OnceLock<Arc<dyn Fn(reqwest::Request) -> reqwest::Response + Send + Sync>>,
    pub transforms: RwLock<HashMap<ResolvedTransform, Arc<dyn Transform>>>,
    pub backend: Option<Arc<dyn DurableTransform>>,
    pub native_egress: std::sync::OnceLock<Arc<dyn crate::NativeEgress>>,
    pub blocking: Arc<Semaphore>,
    pub client: reqwest::Client,
    pub direct_client: reqwest::Client,
    pub compiled_poll_lane: tokio::sync::Mutex<()>,
    pub matrix_lanes: crate::matrix::Lanes,
    pub options: Options,
    pub _owner: Option<std::fs::File>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Work {
    DateStart {
        revision: String,
        window: Option<BoundWindow>,
    },
    MatrixStart {
        revision: String,
    },
    Page {
        revision: String,
        run: Option<String>,
        cursor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<pagination::Checkpoint>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window: Option<BoundWindow>,
        page: u32,
    },
    Record {
        revision: String,
        run: String,
        record_id: String,
        payload: Value,
    },
    Mapping {
        revision: String,
        run: String,
        record_id: String,
        destination: String,
        payload: Value,
    },
    Enrichment {
        revision: String,
        item: enrichment::Item,
        step: enrichment::Step,
    },
    Delivery {
        revision: String,
        run: String,
        record_id: String,
        destination: String,
        output: Value,
        idempotency_key: String,
    },
}
impl Work {
    pub fn root(plan: &crate::IntegrationPlan) -> Self {
        let revision = plan.revision().0.clone();
        if plan.http_source().is_some_and(|s| s.date_window.is_some()) {
            Self::DateStart {
                revision,
                window: None,
            }
        } else if plan
            .matrix_pair()
            .is_some_and(|pair| pair.start_delay_ms != 0)
        {
            Self::MatrixStart { revision }
        } else {
            Self::Page {
                revision,
                run: None,
                cursor: None,
                checkpoint: None,
                window: None,
                page: 0,
            }
        }
    }
    pub fn revision(&self) -> &str {
        match self {
            Self::DateStart { revision, .. }
            | Self::MatrixStart { revision }
            | Self::Page { revision, .. }
            | Self::Record { revision, .. }
            | Self::Mapping { revision, .. }
            | Self::Enrichment { revision, .. }
            | Self::Delivery { revision, .. } => revision,
        }
    }
    pub fn kind(&self) -> &str {
        match self {
            Self::DateStart { .. } => "date_start",
            Self::MatrixStart { .. } => "matrix_start",
            Self::Page { .. } => "page",
            Self::Record { .. } => "record",
            Self::Mapping { .. } => "mapping",
            Self::Enrichment { step, .. } => step.kind(),
            Self::Delivery { .. } => "delivery",
        }
    }
}
impl StasisJob for Work {
    const NAME: &'static str = "dispositor.work";
    const VERSION: u32 = 1;
    type Output = Value;
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    records: Vec<Record>,
    next_cursor: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    id: String,
    payload: Value,
}
fn compiled_page_id(revision: &str, run: &str, page: u32) -> String {
    key(&["compiled-page", revision, run, &page.to_string()])
}
// Retained pre-0.18 jobs encode materialization time in their identity.
// For new jobs the key holds the nominal slot, so prefer the enqueue anchor.
fn creation_time(
    engine: &Engine,
    revision: &str,
    job: &stasis::domain::runtime::job::Job,
) -> JobResult<chrono::DateTime<chrono::Utc>> {
    let definition = schedule_id(revision);
    let invalid = || fatal("unrecognized date-window occurrence identity");
    if job.correlation_id != definition || job.causation_id != definition {
        return Err(invalid());
    }
    let suffix = job
        .idempotency_key
        .strip_prefix(&format!("recurring:{definition}:"))
        .ok_or_else(invalid)?;
    let seconds = suffix.parse::<i64>().map_err(|_| invalid())?;
    if suffix != seconds.to_string() {
        return Err(invalid());
    }
    let anchor_ns: Option<i64> = engine.rt.job_store.session().query_opt(
        "SELECT materialized_ns FROM dispositor_date_anchor WHERE job_id=?1",
        [&job.id],
        |row| row.get(0),
    )?;
    let seconds = anchor_ns.map_or(seconds, |ns| ns.div_euclid(1_000_000_000));
    chrono::DateTime::from_timestamp_secs(seconds).ok_or_else(invalid)
}
fn fatal(s: &str) -> JobConsumeError {
    JobConsumeError::Fatal(s.into())
}
fn retry(s: &str) -> JobConsumeError {
    JobConsumeError::retry_after(Duration::from_millis(200), s)
}

fn declared_retry(policy: &Retry, attempt: u32, message: &str) -> JobConsumeError {
    // Stasis 0.18 applies full jitter to implicit backoff. Preserve the
    // declared delivery delay with its durable, explicit retry-after mechanism.
    let delay = u64::from(policy.initial_delay_seconds)
        .saturating_mul(2_u64.saturating_pow(attempt.saturating_sub(1)))
        .min(u64::from(policy.max_delay_seconds));
    JobConsumeError::retry_after(Duration::from_secs(delay), message)
}

impl Engine {
    async fn body(&self, response: reqwest::Response) -> JobResult<Vec<u8>> {
        Self::bounded_body(response, self.options.max_body_bytes).await
    }
    async fn bounded_body(mut response: reqwest::Response, limit: usize) -> JobResult<Vec<u8>> {
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| retry("HTTP body read failed"))?
        {
            if chunk.len() > limit - bytes.len() {
                return Err(fatal("HTTP body exceeds configured limit"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
    /// Send only the target already validated by the page consumer.
    async fn fetch_page(
        &self,
        plan: &crate::IntegrationPlan,
        url: &str,
        cursor: Option<&str>,
    ) -> JobResult<reqwest::Response> {
        let mut request = if let Some(source) = plan.http_source() {
            // Retained compiled plans revalidate scoped endpoints on decode.
            // The consumer validates the compiled target before credential lookup.
            if cursor.is_some() {
                return Err(fatal("compiled source does not support continuations"));
            }
            let remote = plan
                .docket()
                .poll
                .as_ref()
                .is_some_and(|p| p.url.starts_with("https://"));
            let remote_client;
            let client = if remote {
                let base =
                    reqwest::Url::parse(&plan.docket().poll.as_ref().expect("compiled source").url)
                        .map_err(|_| fatal("invalid scoped poll endpoint"))?;
                let target =
                    reqwest::Url::parse(url).map_err(|_| fatal("invalid scoped poll target"))?;
                if target.origin() != base.origin()
                    || target.path() != base.path()
                    || !target.username().is_empty()
                    || target.password().is_some()
                    || target.fragment().is_some()
                {
                    return Err(fatal("poll target outside approved endpoint"));
                }
                let auth = source
                    .authentication
                    .as_ref()
                    .ok_or_else(|| fatal("missing scoped poll credential reference"))?;
                remote_client = crate::forwarding::remote_source_client(plan, auth)
                    .ok_or_else(|| retry("poll pre-send TLS configuration unavailable"))?;
                &remote_client
            } else {
                &self.direct_client
            };
            let mut request = client
                .get(url)
                .timeout(Duration::from_secs(source.timeout_seconds.into()));
            if let Some(auth) = &source.authentication {
                let (name, value) = crate::forwarding::source_header(plan, auth)
                    .ok_or_else(|| retry("poll pre-send credential unavailable"))?;
                request = request.header(name, value);
            }
            request
        } else {
            self.client.get(url)
        };
        if let Some(cursor) = cursor {
            request = request.query(&[("cursor", cursor)]);
        }
        #[cfg(test)]
        let response = if let Some(send) = self.sim_http.get() {
            stasis::application::runtime::task_seam::coop_yield().await;
            send(request.build().map_err(|_| retry("poll request failed"))?)
        } else {
            request
                .send()
                .await
                .map_err(|_| retry("poll request failed"))?
        };
        #[cfg(not(test))]
        let response = request
            .send()
            .await
            .map_err(|_| retry("poll request failed"))?;
        let status = response.status();
        if !status.is_success() {
            let transient = status.is_server_error()
                || status.as_u16() == 429
                || (plan.http_source().is_some() && status.as_u16() == 408)
                || (status.as_u16() == 401
                    && plan
                        .docket()
                        .poll
                        .as_ref()
                        .is_some_and(|p| p.url.starts_with("https://"))
                    && plan
                        .http_source()
                        .and_then(|p| p.authentication.as_ref())
                        .is_some_and(|a| a.scheme == Scheme::Bearer));
            return Err(if transient {
                retry("poll retryable rejection")
            } else {
                fatal("poll permanent rejection")
            });
        }
        Ok(response)
    }

    async fn stage(
        &self,
        ctx: &JobContext,
        id: String,
        work: Work,
        run: &str,
        retry: Option<&Retry>,
    ) -> JobResult<()> {
        self.stage_at(ctx, id, work, run, retry, ctx.now()).await
    }

    async fn stage_at(
        &self,
        ctx: &JobContext,
        id: String,
        work: Work,
        run: &str,
        retry: Option<&Retry>,
        scheduled_at: chrono::DateTime<chrono::Utc>,
    ) -> JobResult<()> {
        // Child identity represents logical work, independent of execution attempts.
        let grant = ctx
            .execution_grant
            .as_ref()
            .ok_or_else(|| fatal("missing execution grant"))?;
        self.rt
            .job_store
            .stage_child(
                grant,
                NewJob {
                    id: id.clone(),
                    queue: "default".into(),
                    job_type: Work::NAME.into(),
                    payload_ref: encode_typed_payload(&work)?,
                    priority: 100,
                    max_attempts: retry.map_or(3, |r| r.max_attempts),
                    idempotency_key: id,
                    correlation_id: run.into(),
                    causation_id: ctx.job_id.clone(),
                    trace_id: run.into(),
                    input_provenance: None,
                    placement: Default::default(),
                    scheduled_at,
                    backoff_policy: retry.map_or_else(BackoffPolicy::default, |r| BackoffPolicy {
                        base_delay_seconds: i64::from(r.initial_delay_seconds),
                        max_delay_seconds: i64::from(r.max_delay_seconds),
                    }),
                }
                .into_job(),
            )
            .await?;
        Ok(())
    }
}
impl Engine {
    async fn transform_record(
        &self,
        plan: &crate::IntegrationPlan,
        record_id: &str,
        payload: Value,
    ) -> JobResult<Value> {
        self.transform_with_reference(plan, record_id, payload, plan.docket().transform.resolved())
            .await
    }

    async fn transform_with_reference(
        &self,
        plan: &crate::IntegrationPlan,
        record_id: &str,
        payload: Value,
        reference: ResolvedTransform,
    ) -> JobResult<Value> {
        let engine = self;
        let d = plan.docket();
        let revision = plan.revision();
        let transform: Arc<dyn Transform> = if let Some(backend) = &engine.backend {
            backend.clone()
        } else {
            engine
                .transforms
                .read()
                .map_err(|_| fatal("transform registry unavailable"))?
                .get(&reference)
                .cloned()
                .ok_or_else(|| fatal("missing exact transform revision"))?
        };
        let invocation = TransformInvocation {
            tenant: d.tenant.clone(),
            integration: d.integration.clone(),
            revision: revision.clone(),
            record_id: record_id.to_owned(),
            transform: reference,
            payload,
        };
        let permit = engine
            .blocking
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| fatal("transform executor closed"))?;
        // Permit belongs to the blocking call even if its awaiting future is canceled.
        let invoke = move || {
            let _permit = permit;
            transform.invoke(invocation)
        };
        #[cfg(test)]
        let result = if engine.sim_http.get().is_some() {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(invoke))
                .map_err(|_| fatal("transform panicked"))?
        } else {
            tokio::task::spawn_blocking(invoke)
                .await
                .map_err(|_| fatal("transform panicked"))?
        };
        #[cfg(not(test))]
        let result = tokio::task::spawn_blocking(invoke)
            .await
            .map_err(|_| fatal("transform panicked"))?;
        let output = result.map_err(|failure| {
            let message = transform_error(failure.kind);
            match failure.kind {
                TransformFailureKind::Retryable => retry(message),
                _ => fatal(message),
            }
        })?;
        if serde_json::to_vec(&output)
            .map_err(|_| fatal("invalid transform output"))?
            .len()
            > engine.options.max_body_bytes
        {
            return Err(fatal("transform output exceeds limit"));
        }
        Ok(output)
    }

    async fn stage_deliveries(
        &self,
        ctx: &JobContext,
        plan: &crate::IntegrationPlan,
        run: &str,
        record_id: &str,
        output: &Value,
    ) -> JobResult<()> {
        let engine = self;
        let d = plan.docket();
        let http = d.destinations.iter().map(|target| {
            (
                target.id.as_str(),
                plan.http_forwarding(&target.id)
                    .and_then(|p| p.retry.as_ref()),
            )
        });
        let native = plan
            .native_destinations()
            .iter()
            .map(|(id, target)| (id.as_str(), target.retry.as_ref()));
        for (destination, retry) in http.chain(native) {
            engine
                .stage_delivery(ctx, plan, run, record_id, destination, output, retry)
                .await?;
        }
        Ok(())
    }

    async fn stage_delivery(
        &self,
        ctx: &JobContext,
        plan: &crate::IntegrationPlan,
        run: &str,
        record_id: &str,
        destination: &str,
        output: &Value,
        retry: Option<&Retry>,
    ) -> JobResult<()> {
        let d = plan.docket();
        let revision = plan.revision().0.as_str();
        let identity = key(&[
            "delivery",
            &d.tenant,
            &d.integration,
            revision,
            run,
            record_id,
            destination,
        ]);
        self.stage(
            ctx,
            identity.clone(),
            Work::Delivery {
                revision: revision.to_owned(),
                run: run.to_owned(),
                record_id: record_id.to_owned(),
                destination: destination.to_owned(),
                output: output.clone(),
                idempotency_key: identity,
            },
            run,
            retry,
        )
        .await
    }

    async fn execute(&self, work: Work, ctx: JobContext) -> JobResult<Value> {
        let engine = self;
        let plan = engine
            .plan(work.revision())
            .map_err(|_| fatal("missing or corrupt plan revision"))?;
        let d = plan.docket();
        let _matrix_lane = plan
            .matrix_pair()
            .map(|pair| {
                engine
                    .matrix_lanes
                    .try_enter(pair)?
                    .ok_or_else(|| JobConsumeError::Deferred {
                        scheduled_at: ctx.now() + chrono::Duration::milliseconds(200),
                        message: "matrix pair capacity deferred".into(),
                    })
            })
            .transpose()?;
        match work {
            Work::DateStart { revision, window } => {
                let policy = plan
                    .http_source()
                    .and_then(|s| s.date_window.as_ref())
                    .ok_or_else(|| fatal("missing reviewed date window"))?;
                let window = match window {
                    Some(window) if policy.accepts(&window) => window,
                    Some(_) => return Err(fatal("invalid explicit date window")),
                    None => {
                        let job = engine
                            .rt
                            .job_store
                            .get(&ctx.job_id)
                            .await?
                            .ok_or_else(|| fatal("missing date-window occurrence"))?;
                        policy
                            .lookback(creation_time(engine, &revision, &job)?)
                            .map_err(fatal)?
                    }
                };
                let id = compiled_page_id(&revision, &ctx.job_id, 0);
                let delay = plan
                    .matrix_pair()
                    .map_or(0, |p| i64::from(p.start_delay_ms));
                engine
                    .stage_at(
                        &ctx,
                        id,
                        Work::Page {
                            revision,
                            run: Some(ctx.job_id.clone()),
                            cursor: None,
                            checkpoint: None,
                            window: Some(window),
                            page: 0,
                        },
                        &ctx.job_id,
                        None,
                        ctx.now() + chrono::TimeDelta::milliseconds(delay),
                    )
                    .await?;
                Ok(json!({"stage":"date_start"}))
            }
            Work::MatrixStart { revision } => {
                let pair = plan
                    .matrix_pair()
                    .filter(|p| p.start_delay_ms != 0)
                    .ok_or_else(|| fatal("invalid matrix start revision"))?;
                let id = key(&["matrix-root", &revision, &ctx.job_id]);
                engine
                    .stage_at(
                        &ctx,
                        id.clone(),
                        Work::Page {
                            revision,
                            run: None,
                            cursor: None,
                            checkpoint: None,
                            window: None,
                            page: 0,
                        },
                        &id,
                        None,
                        ctx.now() + chrono::Duration::milliseconds(i64::from(pair.start_delay_ms)),
                    )
                    .await?;
                Ok(json!({"stage":"matrix_start"}))
            }
            Work::Page {
                revision,
                run,
                cursor,
                checkpoint,
                window,
                page,
            } => {
                let poll = d
                    .poll
                    .as_ref()
                    .ok_or_else(|| fatal("poll not configured in revision"))?;
                if page >= poll.max_pages {
                    return Err(fatal("page limit exceeded"));
                }
                let source = plan.http_source();
                let strategy = source.and_then(|source| source.pagination.as_ref());
                match (source.and_then(|s| s.date_window.as_ref()), &window) {
                    (None, None) => {}
                    (Some(policy), Some(bound)) if policy.accepts(bound) => {}
                    _ => return Err(fatal("invalid date-window checkpoint")),
                }
                let run = if source.is_some() {
                    match (page, run, &cursor, strategy, &checkpoint) {
                        (0, None, None, _, None) if window.is_none() => ctx.job_id.clone(),
                        (0, Some(run), None, _, None)
                            if window.is_some()
                                && ctx.job_id == compiled_page_id(&revision, &run, 0) =>
                        {
                            run
                        }
                        (1.., Some(run), None, Some(_), _)
                            if ctx.job_id == compiled_page_id(&revision, &run, page) =>
                        {
                            run
                        }
                        _ => return Err(fatal("invalid compiled page checkpoint")),
                    }
                } else {
                    if checkpoint.is_some() {
                        return Err(fatal("unexpected compiled page checkpoint"));
                    }
                    run.unwrap_or_else(|| ctx.job_id.clone())
                };
                // P06 owns the pagination URL and checks its continuation fingerprint.
                // Add the two fixed query pairs after its scope checks, not to the base
                // URL (offset path and fingerprint semantics must stay unchanged).
                let target = strategy
                    .map(|strategy| {
                        pagination::target(strategy, &poll.url, page, checkpoint.as_ref())
                    })
                    .transpose()
                    .map_err(fatal)?;
                // Poll control jobs cannot drain until a page is allowed to
                // expand. They count against intake, not against the downstream
                // budget. Records/enrichment/deliveries can drain on their own.
                if engine
                    .pending_downstream()?
                    .saturating_add(poll.max_records_per_page)
                    > engine.options.max_pending
                {
                    return Err(JobConsumeError::Deferred {
                        scheduled_at: ctx.now() + chrono::Duration::milliseconds(200),
                        message: "page admission backpressure".into(),
                    });
                }
                // P05 retains its own single compiled page lane.
                // Leave contention in Stasis as a deferral, not a failed attempt.
                let _poll_lane = if plan.http_source().is_some() {
                    let lane = if plan.matrix_pair().is_none() {
                        Some(engine.compiled_poll_lane.try_lock().map_err(|_| {
                            JobConsumeError::Deferred {
                                scheduled_at: ctx.now() + chrono::Duration::milliseconds(200),
                                message: "compiled poll overlap deferred".into(),
                            }
                        })?)
                    } else {
                        None
                    };
                    ctx.heartbeat()
                        .await
                        .map_err(|_| retry("execution authority renewal failed"))?;
                    lane
                } else {
                    None
                };
                let wire_target = window
                    .as_ref()
                    .map(|window| {
                        let mut url = match &target {
                            Some(url) => url.clone(),
                            None => reqwest::Url::parse(&poll.url)
                                .map_err(|_| fatal("invalid date-window source URL"))?,
                        };
                        window.append_query(&mut url);
                        if url.as_str().len() > 4096 {
                            return Err(fatal("date-window request target exceeds bounds"));
                        }
                        Ok(url)
                    })
                    .transpose()?;
                let response = engine
                    .fetch_page(
                        &plan,
                        wire_target
                            .as_ref()
                            .or(target.as_ref())
                            .map_or(&poll.url, reqwest::Url::as_str),
                        cursor.as_deref(),
                    )
                    .await?;
                let headers = strategy.map(|_| response.headers().clone());
                let bytes = engine.body(response).await?;
                let (records, next_cursor, advance) = if let Some((strategy, url)) =
                    strategy.zip(target.as_ref())
                {
                    let (records, advance) = pagination::decode(
                        strategy,
                        pagination::Current {
                            base: &poll.url,
                            page,
                            url,
                            checkpoint: checkpoint.as_ref(),
                            headers: headers.as_ref().expect("compiled paging response headers"),
                        },
                        &bytes,
                    )
                    .map_err(fatal)?;
                    (records, None, advance)
                } else {
                    let data: Page = serde_json::from_slice(&bytes)
                        .map_err(|_| fatal("invalid poll response"))?;
                    if data
                        .next_cursor
                        .as_ref()
                        .is_some_and(|s| s.len() > 2048 || Some(s) == cursor.as_ref())
                    {
                        return Err(fatal("invalid or non-advancing cursor"));
                    }
                    (data.records, data.next_cursor, pagination::Advance::Stop)
                };
                if records.len() > poll.max_records_per_page {
                    return Err(fatal("page record bound exceeded"));
                }
                let has_next =
                    !matches!(&advance, pagination::Advance::Stop) || next_cursor.is_some();
                if has_next && page + 1 >= poll.max_pages {
                    return Err(fatal("page bound reached before end"));
                }
                let mut seen = HashSet::new();
                for r in &records {
                    if r.id.is_empty() || r.id.len() > 256 || !seen.insert(&r.id) {
                        return Err(fatal("invalid or duplicate page record id"));
                    }
                }
                if strategy.is_some() && page != 0 {
                    for r in &records {
                        let id = key(&["record", &revision, &run, &r.id]);
                        if engine.rt.job_store.get(&id).await?.is_some() {
                            return Err(fatal("duplicate record across poll pages"));
                        }
                    }
                }
                let count = records.len();
                for r in records {
                    let id = key(&["record", &revision, &run, &r.id]);
                    let work = if source.is_some_and(|s| s.enrichment.is_some()) {
                        engine.check_enrichment_object(&r.payload)?;
                        Work::Enrichment {
                            revision: revision.clone(),
                            item: enrichment::Item {
                                run: run.clone(),
                                record_id: r.id,
                            },
                            step: enrichment::Step::Decide { record: r.payload },
                        }
                    } else {
                        Work::Record {
                            revision: revision.clone(),
                            run: run.clone(),
                            record_id: r.id,
                            payload: r.payload,
                        }
                    };
                    engine.stage(&ctx, id, work, &run, None).await?;
                }
                if has_next {
                    let id = match &next_cursor {
                        Some(cursor) => key(&["page", &revision, &run, cursor]),
                        None => compiled_page_id(&revision, &run, page + 1),
                    };
                    engine
                        .stage(
                            &ctx,
                            id,
                            Work::Page {
                                revision,
                                run: Some(run.clone()),
                                cursor: next_cursor,
                                checkpoint: match advance {
                                    pagination::Advance::Dynamic(next) => Some(next),
                                    _ => None,
                                },
                                window,
                                page: page + 1,
                            },
                            &run,
                            None,
                        )
                        .await?;
                }
                // Returning success commits *all* children, next checkpoint and parent atomically.
                Ok(json!({"stage":"page","records_admitted":count,"page":page}))
            }
            Work::Record {
                revision: _,
                run,
                record_id,
                payload,
            } => {
                if plan.has_destination_transforms() {
                    let revision = plan.revision().0.as_str();
                    for destination in &d.destinations {
                        let identity = key(&[
                            "mapping",
                            &d.tenant,
                            &d.integration,
                            revision,
                            &run,
                            &record_id,
                            &destination.id,
                        ]);
                        engine
                            .stage(
                                &ctx,
                                identity,
                                Work::Mapping {
                                    revision: revision.to_owned(),
                                    run: run.clone(),
                                    record_id: record_id.clone(),
                                    destination: destination.id.clone(),
                                    payload: payload.clone(),
                                },
                                &run,
                                None,
                            )
                            .await?;
                    }
                    return Ok(json!({"stage":"record","mappings_admitted":d.destinations.len()}));
                }
                let output = engine.transform_record(&plan, &record_id, payload).await?;
                engine
                    .stage_deliveries(&ctx, &plan, &run, &record_id, &output)
                    .await?;
                Ok(json!({"stage":"record","deliveries_admitted":plan.destination_count()}))
            }
            Work::Mapping {
                run,
                record_id,
                destination,
                payload,
                ..
            } => {
                if !plan.has_destination_transforms() {
                    return Err(fatal("mapping missing from pinned revision"));
                }
                let target = d
                    .destinations
                    .iter()
                    .find(|target| target.id == destination)
                    .ok_or_else(|| fatal("destination missing from pinned revision"))?;
                let reference = target.transform.as_ref().unwrap_or(&d.transform).resolved();
                let output = engine
                    .transform_with_reference(&plan, &record_id, payload, reference)
                    .await?;
                engine
                    .stage_delivery(
                        &ctx,
                        &plan,
                        &run,
                        &record_id,
                        &destination,
                        &output,
                        plan.http_forwarding(&destination)
                            .and_then(|policy| policy.retry.as_ref()),
                    )
                    .await?;
                Ok(json!({"stage":"mapping","destination":destination}))
            }
            Work::Enrichment { item, step, .. } => {
                engine.execute_enrichment(&ctx, &plan, item, step).await
            }
            Work::Delivery {
                run,
                destination,
                output,
                idempotency_key,
                ..
            } => {
                if let Some(delivery) = plan.native_destinations().get(&destination) {
                    let port = engine
                        .native_egress
                        .get()
                        .ok_or_else(|| fatal("native delivery transport unavailable"))?;
                    // Do not start a wire operation on a claim already lost. Stasis
                    // also fences final results, including loss during the send.
                    ctx.heartbeat()
                        .await
                        .map_err(|_| retry("delivery execution authority lost"))?;
                    let outcome = port
                        .send_once(crate::NativeAttempt {
                            plan: &plan,
                            destination: &destination,
                            delivery,
                            id: &idempotency_key,
                            output: &output,
                        })
                        .await;
                    return settle_delivery(outcome, &destination, |message| {
                        if let Some(policy) = delivery.retry.as_ref() {
                            declared_retry(policy, ctx.attempt, message)
                        } else {
                            JobConsumeError::retry(message)
                        }
                    });
                }
                let dest = d
                    .destinations
                    .iter()
                    .find(|x| x.id == destination)
                    .ok_or_else(|| fatal("destination missing from pinned revision"))?;
                let url = reqwest::Url::parse(&dest.url)
                    .map_err(|_| fatal("invalid destination URL in pinned revision"))?;
                // Select transport from the retained URL, not the active docket or
                // host mode. Proxy discovery must not intercept loopback delivery.
                let host = url.host_str().unwrap_or_default();
                let literal = host
                    .strip_prefix('[')
                    .and_then(|host| host.strip_suffix(']'))
                    .unwrap_or(host);
                let policy = plan.http_forwarding(&dest.id);
                let remote_client;
                let client = if url.scheme() == "https" && policy.is_some() {
                    let auth = policy
                        .and_then(|p| p.authentication.as_ref())
                        .ok_or_else(|| fatal("missing scoped delivery credential reference"))?;
                    remote_client = crate::forwarding::remote_destination_client(&plan, dest, auth)
                        .ok_or_else(|| retry("delivery pre-send TLS configuration unavailable"))?;
                    &remote_client
                } else if policy.is_some()
                    || literal.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
                {
                    &engine.direct_client
                } else {
                    &engine.client
                };
                let retry_delivery = |message: &str| {
                    if let Some(r) = policy.and_then(|p| p.retry.as_ref()) {
                        declared_retry(r, ctx.attempt, message)
                    } else {
                        retry(message)
                    }
                };
                let method = match policy.map_or(Method::Post, |p| p.method) {
                    Method::Post => reqwest::Method::POST,
                    Method::Put => reqwest::Method::PUT,
                    Method::Patch => reqwest::Method::PATCH,
                };
                let mut request = client
                    .request(method, url)
                    .header("Idempotency-Key", &idempotency_key)
                    .header("X-Correlation-Id", &run)
                    .json(&output);
                let auth = policy.and_then(|p| p.authentication.as_ref());
                if let Some(policy) = policy {
                    for (name, value) in &policy.headers {
                        request = request.header(name, value);
                    }
                    if let Some(seconds) = policy.timeout_seconds {
                        request = request.timeout(Duration::from_secs(seconds.into()));
                    }
                }
                if let Some(auth) = auth {
                    let (name, value) = crate::forwarding::credential_header(&plan, dest, auth)
                        .ok_or_else(|| {
                            retry_delivery("delivery pre-send credential unavailable")
                        })?;
                    request = request.header(name, value);
                }
                let request = request
                    .build()
                    .map_err(|_| fatal("delivery pre-send request invalid"))?;
                // No authentication challenge replay or follow-up send occurs
                // inside this attempt. A bearer 401 makes the next Stasis
                // attempt re-read the approved file, using the same delivery key.
                #[cfg(test)]
                let response = if let Some(send) = engine.sim_http.get() {
                    stasis::application::runtime::task_seam::coop_yield().await;
                    Ok(send(request))
                } else {
                    client.execute(request).await
                };
                #[cfg(not(test))]
                let response = client.execute(request).await;
                let outcome = match response {
                    Ok(response) if response.status().is_success() => DeliveryOutcome::Confirmed,
                    Ok(response)
                        if response.status().is_server_error()
                            || matches!(response.status().as_u16(), 408 | 429)
                            || (response.status().as_u16() == 401
                                && auth.is_some_and(|a| a.scheme == Scheme::Bearer)) =>
                    {
                        DeliveryOutcome::RetryableRejection
                    }
                    Ok(_) => DeliveryOutcome::PermanentRejection,
                    Err(e) if e.is_connect() => {
                        return Err(retry_delivery("delivery pre-send connection failed"));
                    }
                    Err(_) => DeliveryOutcome::Unknown,
                };
                settle_delivery(outcome, &destination, retry_delivery)
            }
        }
    }
}

fn settle_delivery(
    outcome: DeliveryOutcome,
    destination: &str,
    retry_delivery: impl FnOnce(&str) -> JobConsumeError,
) -> JobResult<Value> {
    match outcome {
        DeliveryOutcome::Confirmed => {
            Ok(json!({"stage":"delivery","outcome":"confirmed","destination":destination}))
        }
        DeliveryOutcome::RetryableRejection => Err(retry_delivery("delivery retryable rejection")),
        DeliveryOutcome::PermanentRejection => Err(fatal("delivery permanent rejection")),
        DeliveryOutcome::Unknown => Err(retry_delivery(
            "delivery unknown outcome; remote acceptance possible",
        )),
    }
}

// Stasis renews the grant during handlers and fences completion.
#[async_trait::async_trait]
impl JobConsumer<Work> for std::sync::Weak<Engine> {
    async fn consume(&self, work: Work, ctx: JobContext) -> JobResult<Value> {
        let engine = self.upgrade().ok_or_else(|| fatal("SDK closed"))?;
        if engine
            .retired(work.revision())
            .map_err(|_| retry("retirement check unavailable"))?
        {
            engine
                .rt
                .cancel(&ctx.job_id)
                .await
                .map_err(|_| retry("cancellation fence unavailable"))?;
            return Err(fatal("retired docket revision"));
        }
        let mut cancellation = ctx.cancellation.clone();
        tokio::select! {
            biased;
            _ = cancellation.wait_for(|canceled| *canceled) => Err(JobConsumeError::Cancelled),
            result = engine.execute(work, ctx) => result,
        }
    }
}
