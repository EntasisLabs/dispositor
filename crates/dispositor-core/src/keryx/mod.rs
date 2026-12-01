//! KeryxFlux declaration reader and compiler, separate from the M1 runtime dialect.
mod forwarding;
mod matrix;
pub use matrix::{MatrixBinding, MatrixCandidate, MatrixPair, PairIdentity, lower_matrix};
mod model;
mod paging;
mod poller;
pub use poller::{lower_poller, validate_poller_plan};
mod receiver;

mod template;
mod validate;
mod zones;

pub use model::*;
pub use receiver::{ReceiverBinding, lower_receiver, validate_receiver_plan};

pub use template::{RenderedTemplate, resolve_date};

use chrono::{DateTime, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

pub const MAX_YAML_BYTES: usize = 256 * 1024;
const MAX_MATRIX_PAIRS: usize = 4096;
const MAX_PLAN_BYTES: usize = 16 * 1024 * 1024;
const FORMAT: &str = "dispositor.keryx.v1";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpecError(String);
impl fmt::Display for SpecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for SpecError {}

fn fold(value: &str) -> String {
    // Approximate OrdinalIgnoreCase with invariant, single-character uppercasing
    // (no multi-character ligature or sharp-s expansion). Output keys use lowercase.
    value
        .chars()
        .map(|c| {
            let mut upper = c.to_uppercase();
            let first = upper.next().unwrap_or(c);
            if upper.next().is_some() { c } else { first }
        })
        .flat_map(char::to_lowercase)
        .collect()
}

/// Read a single declaration. This step checks the YAML shape, not cross-field
/// invariants. It never resolves references, opens plugins, or reads the environment.
pub fn read_yaml(yaml: &str) -> Result<Docket, SpecError> {
    if yaml.len() > MAX_YAML_BYTES {
        return Err(SpecError("docket exceeds YAML byte limit".into()));
    }
    fn yaml_error(e: serde_yaml::Error) -> SpecError {
        // Parser messages can embed source scalar values (including secrets).
        let message = "invalid docket YAML, duplicate key, unknown field or wrong type";
        SpecError(e.location().map_or_else(
            || message.to_owned(),
            |loc| format!("{message} at line {}, column {}", loc.line(), loc.column()),
        ))
    }
    // Value mapping rejects duplicate keys even in free-form maps; read again
    // directly so YAML scalar spelling in String declarations is retained.
    let value = serde_yaml::from_str::<serde_yaml::Value>(yaml).map_err(yaml_error)?;
    if value.get("server_information").is_some() {
        return Err(SpecError("legacy poller dialect: migrate server_information to scheduler.server and endpoint name/path/cache/template_arguments to the current scheduler or tenant/endpoint model; no lossless automatic mapping".into()));
    }
    if let Some(date_window) = value.get("scheduler").and_then(|s| s.get("date_window"))
        && serde_yaml::from_value::<crate::docket::http_source::DateWindow>(date_window.clone())
            .is_err()
    {
        return Err(SpecError(
            "scheduler.date_window: expected a lookback policy with supported fields and format"
                .into(),
        ));
    }
    if let Some(enrichment) = value.get("scheduler").and_then(|s| s.get("enrichment"))
        && !enrichment.is_null()
        && serde_yaml::from_value::<crate::docket::http_source::Enrichment>(enrichment.clone())
            .is_err()
    {
        return Err(SpecError(
            "scheduler.enrichment: expected a child GET policy with supported fields".into(),
        ));
    }
    serde_yaml::from_str(yaml).map_err(yaml_error)
}

/// Identify the declaration dialect or a compiled plan before M1 opens a ledger.
pub fn is_keryx_document(yaml: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct Header {
        plugin_location: Option<String>,
        format: Option<String>,
    }
    serde_yaml::from_str::<Header>(yaml).is_ok_and(|header| {
        header.plugin_location.is_some() || header.format.as_deref() == Some(FORMAT)
    })
}

pub fn parse_preview_time(value: &str) -> Result<DateTime<Utc>, SpecError> {
    DateTime::parse_from_rfc3339(value)
        .map(|at| at.to_utc())
        .map_err(|_| SpecError("preview time must be RFC 3339 with an explicit offset".into()))
}

pub fn schema() -> schemars::schema::RootSchema {
    schemars::schema_for!(Docket)
}

/// Job tuple is the identity. The upstream convenience ID is retained for
/// migration, but could collide (e.g. a-b/c versus a/b-c).
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct JobId {
    pub tenant_id: String,
    pub endpoint_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PluginDeclaration {
    Clr {
        plugin_location: String,
        executable: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Ingress {
    Receiver {
        declaration: Box<Receiver>,
    },
    Poller {
        cron_expression: String,
        queue: String,
        server: Option<Box<Server>>,
        address_template: String,
        pagination: Option<Box<Pagination>>,
        pagination_options: Variables,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Job {
    pub id: Option<JobId>,
    pub upstream_job_id: String,
    pub configuration: Variables,
    pub date_variables: BTreeMap<String, DateVariable>,
    pub ingress: Ingress,
    pub forwarding: Forwarding,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct DestinationPreview {
    pub name: String,
    pub url: Option<RenderedTemplate>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct JobPreview {
    pub id: Option<JobId>,
    pub upstream_job_id: String,
    pub address: Option<RenderedTemplate>,
    pub destinations: Vec<DestinationPreview>,
}

impl Job {
    /// Preview a job at an explicit time, or pass None to keep dates symbolic.
    /// This does not validate a concrete transport URL or read credentials.
    pub fn preview(&self, at: Option<DateTime<Utc>>) -> Result<JobPreview, SpecError> {
        let dates = self.date_variables.keys().cloned().collect();
        let mut resolved = Variables::new();
        if let Some(at) = at {
            for (name, date) in &self.date_variables {
                resolved.insert(
                    name.clone(),
                    resolve_date(date, at).map_err(|e| SpecError(format!("date preview: {e}")))?,
                );
            }
        }
        let render = |text: &str, deferred: &BTreeSet<_>| {
            template::render(text, &self.configuration, &dates, &resolved, deferred)
                .map_err(|e| SpecError(e.into()))
        };
        let address = match &self.ingress {
            Ingress::Receiver { declaration } => declaration
                .endpoint
                .as_deref()
                .map(|s| render(s, &BTreeSet::new()))
                .transpose()?,
            Ingress::Poller {
                address_template,
                pagination,
                pagination_options,
                ..
            } => {
                let deferred = pagination
                    .as_deref()
                    .map(|p| paging::deferred(p, pagination_options))
                    .unwrap_or_default();
                Some(render(address_template, &deferred)?)
            }
        };
        let mut budget = MAX_PLAN_BYTES - address.as_ref().map_or(0, |a| a.text.len());
        let mut destinations = Vec::new();
        for destination in &self.forwarding.destinations {
            let url = destination
                .url
                .as_deref()
                .map(|s| render(s, &BTreeSet::new()))
                .transpose()?;
            if let Some(url) = &url {
                budget = budget
                    .checked_sub(url.text.len())
                    .ok_or_else(|| SpecError("template preview exceeds output budget".into()))?;
            }
            destinations.push(DestinationPreview {
                name: destination.name.clone(),
                url,
            });
        }
        Ok(JobPreview {
            id: self.id.clone(),
            upstream_job_id: self.upstream_job_id.clone(),
            address,
            destinations,
        })
    }
}

/// Compiled, revisioned declaration. Not an M1 IntegrationPlan and not executable.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Plan {
    revision: String,
    #[serde(flatten)]
    contract: Contract,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct Contract {
    format: &'static str,
    docket: Docket,
    plugin: PluginDeclaration,
    matrix_execution: Option<MultiTenant>,
    jobs: Vec<Job>,
}
impl Plan {
    pub fn revision(&self) -> &str {
        &self.revision
    }
    pub fn docket(&self) -> &Docket {
        &self.contract.docket
    }
    pub fn jobs(&self) -> &[Job] {
        &self.contract.jobs
    }
    pub fn plugin(&self) -> &PluginDeclaration {
        &self.contract.plugin
    }
    pub fn matrix_execution(&self) -> Option<&MultiTenant> {
        self.contract.matrix_execution.as_ref()
    }
}

/// Stable diagnostic for attempts to run a declaration through the M1 host.
pub const UNSUPPORTED_M1: &str = "unsupported capability: KeryxFlux declaration plans are not executable by M1; CLR plugin_location must be migrated to an explicitly pinned native/Grapheme-WASM binding";

pub fn compile_yaml(yaml: &str) -> Result<Plan, SpecError> {
    compile(read_yaml(yaml)?)
}

fn merge(layers: &[&Option<Variables>]) -> Variables {
    layers
        .iter()
        .flat_map(|layer| layer.iter().flatten())
        .map(|(k, v)| (fold(k), v.clone()))
        .collect()
}
fn merge_dates(layers: &[&Option<Vec<DateVariable>>]) -> BTreeMap<String, DateVariable> {
    layers
        .iter()
        .flat_map(|layer| layer.iter().flatten())
        .map(|v| (fold(&v.name), v.clone()))
        .collect()
}
fn poller(
    s: &Scheduler,
    cron: Option<&str>,
    pagination: Option<&Pagination>,
    address: Option<&str>,
) -> Result<Ingress, SpecError> {
    let address = address
        .or_else(|| s.server.as_ref().map(|s| s.address.as_str()))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            SpecError("scheduler.server.address or effective matrix base_url is required".into())
        })?;
    let pagination = pagination.or(s.pagination.as_ref());
    Ok(Ingress::Poller {
        cron_expression: cron.unwrap_or(&s.cron_expression).to_owned(),
        queue: s.queue.clone(),
        server: s.server.clone().map(Box::new),
        address_template: address.to_owned(),
        pagination: pagination.cloned().map(Box::new),
        pagination_options: pagination.map(paging::options).unwrap_or_default(),
    })
}

/// Validate structural and cross-field invariants (including matrix expansion
/// constraints). Open protocol kinds/options need not be executable to be valid.
pub fn validate(docket: &Docket) -> Result<(), SpecError> {
    expand(docket).map(drop)
}

fn expand(docket: &Docket) -> Result<Vec<Job>, SpecError> {
    let overrides = validate::validate(docket)?;
    let tenants = docket.tenants.as_deref().unwrap_or_default();
    let endpoints = docket.endpoints.as_deref().unwrap_or_default();
    let mut jobs = Vec::new();
    if tenants.is_empty() {
        let ingress = match docket.kind {
            DocketType::Receiver => Ingress::Receiver {
                declaration: Box::new(docket.receiver.clone().expect("validated receiver")),
            },
            DocketType::Poller => poller(
                docket.scheduler.as_ref().expect("validated scheduler"),
                None,
                docket
                    .scheduler
                    .as_ref()
                    .and_then(|s| s.pagination.as_ref())
                    .or(docket.pagination.as_ref()),
                None,
            )?,
        };
        jobs.push(Job {
            id: None,
            upstream_job_id: docket.name.clone(),
            configuration: merge(&[&docket.configuration]),
            date_variables: merge_dates(&[&docket.date_variables]),
            ingress,
            forwarding: docket.forwarding.clone(),
        });
        return Ok(jobs);
    }
    let scheduler = docket
        .scheduler
        .as_ref()
        .expect("validated matrix scheduler");
    let mut budget = MAX_PLAN_BYTES;
    for t in tenants.iter().filter(|t| t.enabled) {
        for e in endpoints.iter().filter(|e| e.enabled) {
            let o = overrides
                .get(&(fold(&t.tenant_id), fold(&e.endpoint_id)))
                .copied();
            if o.and_then(|o| o.enabled) == Some(false) {
                continue;
            }
            let mut configuration = merge(&[
                &docket.base_configuration,
                &t.configuration,
                &e.configuration,
                o.map_or(&None, |o| &o.configuration),
            ]);
            for (key, value) in [
                ("tenant_id", t.tenant_id.as_str()),
                ("endpoint_id", e.endpoint_id.as_str()),
                (
                    "tenant_display_name",
                    t.display_name.as_deref().unwrap_or_default(),
                ),
                (
                    "endpoint_display_name",
                    e.display_name.as_deref().unwrap_or_default(),
                ),
            ] {
                if !value.is_empty() {
                    configuration.insert(key.into(), value.into());
                }
            }
            let date_variables =
                merge_dates(&[&docket.date_variables, &t.date_variables, &e.date_variables]);
            let id = JobId {
                tenant_id: t.tenant_id.clone(),
                endpoint_id: e.endpoint_id.clone(),
            };
            let upstream_job_id = format!("{}-{}", t.tenant_id, e.endpoint_id);
            let inherited = e
                .pagination
                .as_ref()
                .or(scheduler.pagination.as_ref())
                .or(docket.pagination.as_ref());
            let pagination = paging::effective(inherited, o.and_then(|o| o.pagination.as_ref()))?;
            let ingress = poller(
                scheduler,
                o.and_then(|o| o.cron_expression.as_deref())
                    .or(t.cron_expression.as_deref()),
                pagination.as_ref(),
                configuration.get("base_url").map(String::as_str),
            )?;
            let forwarding = o
                .and_then(|o| o.forwarding.as_ref())
                .unwrap_or(&docket.forwarding)
                .clone();
            let job = Job {
                id: Some(id),
                upstream_job_id,
                configuration,
                date_variables,
                ingress,
                forwarding,
            };
            // Bound amplification when large shared declarations fan out.
            budget = budget
                .checked_sub(serde_json::to_vec(&job).map_err(serialization)?.len())
                .ok_or_else(|| {
                    SpecError("matrix expansion exceeds compiled job byte limit".into())
                })?;
            jobs.push(job);
        }
    }
    Ok(jobs)
}

fn serialization(_: serde_json::Error) -> SpecError {
    SpecError("canonical serialization failed".into())
}

/// Compile without consulting the wall clock, environment, filesystem or network.
/// SHA-256 covers the versioned canonical JSON contract, excluding the revision itself.
pub fn compile(docket: Docket) -> Result<Plan, SpecError> {
    let jobs = expand(&docket)?;
    let matrix_execution = docket
        .tenants
        .as_ref()
        .filter(|t| !t.is_empty())
        .map(|_| docket.multi_tenant.clone().unwrap_or_default());
    let plugin = PluginDeclaration::Clr {
        plugin_location: docket.plugin_location.clone(),
        executable: false,
    };
    let contract = Contract {
        format: FORMAT,
        docket,
        plugin,
        matrix_execution,
        jobs,
    };
    let bytes = serde_json::to_vec(&contract).map_err(serialization)?;
    let revision = format!("sha256:{:x}", Sha256::digest(bytes));
    Ok(Plan { contract, revision })
}
