//! Fixed typed sequence, not a graph: decide -> optional GET -> final map.
use super::{Engine, Work, fatal, retry};
use crate::{IntegrationPlan, forwarding::enrichment_header, sdk::key};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use stasis::application::runtime::job_context::{JobContext, JobResult};
use std::time::Duration;

const MAX_BYTES: usize = 64 * 1024;
const MAX_DEPTH: usize = 16;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Item {
    pub run: String,
    pub record_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Step {
    Decide { record: Value },
    Fetch { id: String, mapped: Value },
    Map { mapped: Value, child: Value },
}

impl Step {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Decide { .. } => "enrichment_decide",
            Self::Fetch { .. } => "enrichment_fetch",
            Self::Map { .. } => "enrichment_map",
        }
    }

    fn job_id(&self, revision: &str, item: &Item) -> String {
        let namespace = if matches!(self, Self::Decide { .. }) {
            "record"
        } else {
            self.kind()
        };
        key(&[namespace, revision, &item.run, &item.record_id])
    }
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Decision {
    Forward { output: Value },
    Fetch { id: String, mapped: Value },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildResponse {
    data: Value,
}

fn check_depth(value: &Value, left: usize) -> bool {
    left != 0
        && match value {
            Value::Array(values) => values.iter().all(|v| check_depth(v, left - 1)),
            Value::Object(values) => values.values().all(|v| check_depth(v, left - 1)),
            _ => true,
        }
}

fn valid_key(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
}

impl Engine {
    fn enrichment_limit(&self) -> usize {
        self.options.max_body_bytes.min(MAX_BYTES)
    }

    pub(super) fn check_enrichment_object(&self, value: &Value) -> JobResult<()> {
        if !value.is_object() || !check_depth(value, MAX_DEPTH) {
            return Err(fatal("enrichment expects a bounded JSON object"));
        }
        self.check_enrichment_size(value)
    }

    fn check_enrichment_size(&self, value: &Value) -> JobResult<()> {
        if serde_json::to_vec(value)
            .map_err(|_| fatal("invalid enrichment JSON"))?
            .len()
            > self.enrichment_limit()
        {
            return Err(fatal("enrichment JSON exceeds byte limit"));
        }
        Ok(())
    }

    async fn stage_enrichment(
        &self,
        ctx: &JobContext,
        plan: &IntegrationPlan,
        item: Item,
        step: Step,
    ) -> JobResult<Value> {
        let revision = &plan.revision().0;
        let kind = step.kind();
        let run = item.run.clone();
        self.stage(
            ctx,
            step.job_id(revision, &item),
            Work::Enrichment {
                revision: revision.clone(),
                item,
                step,
            },
            &run,
            None,
        )
        .await?;
        Ok(json!({"stage":kind,"admitted":1}))
    }

    pub(super) async fn execute_enrichment(
        &self,
        ctx: &JobContext,
        plan: &IntegrationPlan,
        item: Item,
        step: Step,
    ) -> JobResult<Value> {
        if self.backend.is_none() {
            return Err(fatal("enrichment requires the pinned Grapheme backend"));
        }
        let child = plan
            .http_source()
            .and_then(|source| source.enrichment.as_ref())
            .ok_or_else(|| fatal("missing reviewed enrichment policy"))?;
        if ctx.job_id != step.job_id(&plan.revision().0, &item) {
            return Err(fatal("invalid enrichment checkpoint identity"));
        }
        let output = match step {
            Step::Decide { record } => {
                self.check_enrichment_object(&record)?;
                let input = json!({"stage":"decide","record":record});
                self.check_enrichment_size(&input)?;
                let decision = self.transform_record(plan, &item.record_id, input).await?;
                self.check_enrichment_size(&decision)?;
                match serde_json::from_value(decision)
                    .map_err(|_| fatal("invalid enrichment decision"))?
                {
                    Decision::Forward { output } => output,
                    Decision::Fetch { id, mapped } => {
                        if !valid_key(&id) {
                            return Err(fatal("invalid enrichment lookup id"));
                        }
                        self.check_enrichment_object(&mapped)?;
                        return self
                            .stage_enrichment(ctx, plan, item, Step::Fetch { id, mapped })
                            .await;
                    }
                }
            }
            Step::Fetch { id, mapped } => {
                self.check_enrichment_object(&mapped)?;
                if !valid_key(&id) {
                    return Err(fatal("invalid enrichment lookup id"));
                }
                // Only this data pair is dynamic. The retained policy was validated
                // on decode, before lookup of any credentials for the literal URL.
                let mut target = reqwest::Url::parse(&child.url)
                    .map_err(|_| fatal("invalid enrichment target"))?;
                target.query_pairs_mut().append_pair("id", &id);
                if target.as_str().len() > 4096 {
                    return Err(fatal("enrichment target exceeds byte limit"));
                }
                let mut request = self
                    .direct_client
                    .get(target)
                    .timeout(Duration::from_secs(child.timeout_seconds.into()));
                if let Some(auth) = &child.authentication {
                    let (name, value) = enrichment_header(plan, auth)
                        .ok_or_else(|| retry("enrichment pre-send credential unavailable"))?;
                    request = request.header(name, value);
                }
                ctx.heartbeat()
                    .await
                    .map_err(|_| retry("execution authority renewal failed"))?;
                let response = request
                    .send()
                    .await
                    .map_err(|_| retry("enrichment request failed"))?;
                let status = response.status();
                if !status.is_success() {
                    return Err(
                        if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
                            retry("enrichment retryable rejection")
                        } else {
                            fatal("enrichment permanent rejection")
                        },
                    );
                }
                let bytes = Self::bounded_body(response, self.enrichment_limit()).await?;
                let ChildResponse { data } = serde_json::from_slice(&bytes)
                    .map_err(|_| fatal("invalid enrichment response"))?;
                self.check_enrichment_object(&data)?;
                let step = Step::Map {
                    mapped,
                    child: data,
                };
                return self.stage_enrichment(ctx, plan, item, step).await;
            }
            Step::Map { mapped, child } => {
                self.check_enrichment_object(&mapped)?;
                self.check_enrichment_object(&child)?;
                let input = json!({"stage":"map","mapped":mapped,"child":child});
                self.check_enrichment_size(&input)?;
                self.transform_record(plan, &item.record_id, input).await?
            }
        };
        self.check_enrichment_object(&output)?;
        self.stage_deliveries(ctx, plan, &item.run, &item.record_id, &output)
            .await?;
        Ok(
            json!({"stage":"enrichment_forward","deliveries_admitted":plan.docket().destinations.len()}),
        )
    }
}
