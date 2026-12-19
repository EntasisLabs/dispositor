use super::{RevisionLifecycle, job_id, known_job, revision_id, safe_link, work};
use crate::{
    IntegrationPlan, Sdk,
    execution::Work,
    sdk::{error, key},
};
use serde::Serialize;
use stasis::{
    application::runtime::sqlite_runtime::SqliteRuntime,
    domain::{
        errors::Result,
        runtime::{
            job::{Job, JobState},
            job_attempt::JobAttemptOutcome,
        },
    },
    ports::outbound::runtime::job_store::JobStore,
};
use std::collections::{BTreeMap, HashMap};

pub const MAX_INSPECTION_ROWS: usize = 512;
const MAX_OUTCOMES: usize = 8;
const STATES: [JobState; 7] = [
    JobState::Enqueued,
    JobState::Leased,
    JobState::Running,
    JobState::Succeeded,
    JobState::Failed,
    JobState::DeadLetter,
    JobState::Canceled,
];

/// Lexicographical pagination by ledger job ID. Not a consistency snapshot across workers.
#[derive(Clone, Debug)]
pub struct InspectionQuery<'a> {
    pub run: Option<&'a str>,
    pub after: Option<&'a str>,
    pub dead_letters_only: bool,
    pub limit: usize,
}
impl Default for InspectionQuery<'_> {
    fn default() -> Self {
        Self {
            run: None,
            after: None,
            dead_letters_only: false,
            limit: MAX_INSPECTION_ROWS,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Inspection {
    pub version: u8,
    /// Current configured (tenant, integration, revision), not the historical join.
    pub active: Vec<(String, String, String)>,
    pub active_truncated: bool,
    pub jobs: Vec<JobInspection>,
    pub next_after: Option<String>,
    /// Counts for the returned page only; no dynamic telemetry labels.
    pub states_on_page: BTreeMap<String, usize>,
}
#[derive(Debug, Serialize)]
pub struct JobInspection {
    pub id: String,
    pub correlation: String,
    pub causation: String,
    pub revision: Option<String>,
    pub docket: Option<(String, String)>,
    pub revision_lifecycle: Option<RevisionLifecycle>,
    /// Policy fence only; not a complete resume eligibility decision.
    pub resume_blocked_by_cancel: bool,
    pub kind: Option<String>,
    pub run: Option<String>,
    pub record: Option<String>,
    pub destination: Option<String>,
    pub state: String,
    pub failures: u32,
    pub max_attempts: u32,
    pub completed_attempts: usize,
    pub outcomes: Vec<String>,
    pub outcomes_truncated: bool,
    pub attempt_history: Vec<AttemptInspection>,
    pub execution_epoch: u64,
    pub incarnation: u64,
    pub terminal_cycle: u64,
    /// A fixed allowlisted diagnostic, never a ledger/downstream error verbatim.
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AttemptInspection {
    pub number: u32,
    pub finished_at: String,
    pub outcome: String,
    pub delivery_evidence: Option<&'static str>,
    pub error: Option<String>,
}

fn delivery_evidence(outcome: &str, error: Option<&str>) -> &'static str {
    match (outcome, error) {
        ("Succeeded", _) => "acknowledged",
        (
            _,
            Some(
                "delivery pre-send connection failed"
                | "delivery pre-send credential unavailable"
                | "native delivery transport unavailable",
            ),
        ) => "failed_before_send",
        (_, Some("delivery permanent rejection" | "delivery retryable rejection")) => "failed_send",
        _ => "unknown_remote_outcome",
    }
}

pub(super) fn label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
}

fn state(s: JobState) -> &'static str {
    match s {
        JobState::Enqueued => "Enqueued",
        JobState::Leased => "Leased",
        JobState::Running => "Running",
        JobState::Succeeded => "Succeeded",
        JobState::Failed => "Failed",
        JobState::DeadLetter => "DeadLetter",
        JobState::Canceled => "Canceled",
    }
}

// Match exact internal literals and return static constants. No substring extraction or
// fallback formatting of the downstream message. Keep legacy known labels stable.
fn diagnostic(message: &str) -> &'static str {
    macro_rules! allow {
        ($($literal:literal),+ $(,)?) => { match message { $($literal => $literal,)+ _ => "unclassified failure" } }
    }
    allow!(
        "job cancelled",
        "retired docket revision",
        "delivery unknown outcome; remote acceptance possible",
        "delivery permanent rejection",
        "delivery retryable rejection",
        "delivery pre-send connection failed",
        "delivery pre-send credential unavailable",
        "native delivery transport unavailable",
        "delivery execution authority lost",
        "poll request failed",
        "poll retryable rejection",
        "poll permanent rejection",
        "poll pre-send credential unavailable",
        "invalid poll response",
        "missing or corrupt plan revision",
        "missing exact transform revision",
        "transform capability denied",
        "transform permanent failure",
        "transform retryable failure",
        "unrecognized date-window occurrence identity",
        "invalid enrichment decision",
        "invalid enrichment lookup id",
        "invalid enrichment response",
        "enrichment permanent rejection",
        "enrichment retryable rejection",
        "enrichment pre-send credential unavailable",
        "enrichment request failed",
        "HTTP body exceeds configured limit",
        "enrichment expects a bounded JSON object",
    )
}

fn project(job: Job, run_filter: Option<&str>) -> Option<JobInspection> {
    let work = work(&job);
    let revision = work.as_ref().map(Work::revision);
    let kind = work.as_ref().map(|w| w.kind().to_owned());
    let (run, record_id, destination) = match work.as_ref() {
        Some(Work::MatrixStart { revision }) => {
            (Some(key(&["matrix-root", revision, &job.id])), None, None)
        }
        Some(Work::DateStart { .. }) => (Some(job.id.clone()), None, None),
        Some(Work::Page { run, .. }) => (
            Some(run.clone().unwrap_or_else(|| job.id.clone())),
            None,
            None,
        ),
        Some(Work::Record { run, record_id, .. }) => (Some(run.clone()), Some(record_id), None),
        Some(Work::Enrichment { item, .. }) => {
            (Some(item.run.clone()), Some(&item.record_id), None)
        }
        Some(Work::Mapping {
            run,
            record_id,
            destination,
            ..
        })
        | Some(Work::Delivery {
            run,
            record_id,
            destination,
            ..
        }) => (Some(run.clone()), Some(record_id), Some(destination)),
        None => (None, None, None),
    };
    let run = run.filter(|r| job_id(r));
    if run_filter.is_some_and(|filter| run.as_deref() != Some(filter)) {
        return None;
    }
    let record = record_id
        .zip(run.as_deref())
        .zip(revision)
        .map(|((record, run), revision)| key(&["record", revision, run, record]));
    Some(JobInspection {
        correlation: safe_link(&job.correlation_id, revision),
        causation: safe_link(&job.causation_id, revision),
        revision: revision.map(str::to_owned),
        docket: None,
        revision_lifecycle: None,
        resume_blocked_by_cancel: false,
        id: job.id,
        kind,
        run,
        record,
        destination: destination.filter(|s| label(s)).cloned(),
        state: state(job.state).into(),
        failures: job.attempts,
        max_attempts: job.max_attempts,
        completed_attempts: 0,
        outcomes: Vec::new(),
        outcomes_truncated: false,
        attempt_history: Vec::new(),
        execution_epoch: job.execution_epoch,
        incarnation: job.incarnation,
        terminal_cycle: job.terminal_cycle,
        error: job
            .last_error
            .as_deref()
            .map(diagnostic)
            .or_else(|| work.is_none().then_some("unsupported work metadata"))
            .map(str::to_owned),
    })
}

/// An inspection-only handle. It cannot perform execution or lifecycle changes,
/// and can coexist with the owning runtime. Stasis can initialize ledger schema
/// when opening an older ledger; this is not a filesystem read-only mode.
pub struct InspectionLedger(Sdk);

impl InspectionLedger {
    pub fn open(path: &str) -> Result<Self> {
        if path.starts_with("file:") || !std::fs::metadata(path).is_ok_and(|m| m.is_file()) {
            return Err(error("operator database must be an existing regular file"));
        }
        let open = || {
            Sdk::with_runtime(
                SqliteRuntime::open_path(path)?,
                Default::default(),
                None,
                None,
            )
        };
        open()
            .map(Self)
            .map_err(|_| error("operator ledger unavailable"))
    }

    pub async fn inspect(&self) -> Result<Inspection> {
        self.inspect_ops(InspectionQuery::default()).await
    }

    pub async fn inspect_ops(&self, query: InspectionQuery<'_>) -> Result<Inspection> {
        self.0.inspect_ops(query).await
    }
}

impl Sdk {
    pub async fn inspect(&self) -> Result<Inspection> {
        self.inspect_ops(InspectionQuery::default()).await
    }

    pub async fn inspect_ops(&self, query: InspectionQuery<'_>) -> Result<Inspection> {
        if !(1..=MAX_INSPECTION_ROWS).contains(&query.limit)
            || query.run.is_some_and(|r| !job_id(r))
            || query.after.is_some_and(|a| !job_id(a))
        {
            return Err(error("invalid inspection query"));
        }
        self.inspect_ops_inner(query, None, false)
            .await
            .map_err(|_| error("inspection unavailable"))
    }

    /// Scope is matched against the verified historical plan before pagination.
    pub async fn inspect_scoped(
        &self,
        query: InspectionQuery<'_>,
        tenant: &str,
        integration: &str,
    ) -> Result<Inspection> {
        if !label(tenant)
            || !label(integration)
            || !(1..=MAX_INSPECTION_ROWS).contains(&query.limit)
            || query.run.is_some_and(|r| !job_id(r))
            || query.after.is_some_and(|a| !job_id(a))
        {
            return Err(error("invalid inspection query"));
        }
        self.inspect_ops_inner(query, Some((tenant, integration)), false)
            .await
            .map_err(|_| error("inspection unavailable"))
    }

    // Only for a quiescent isolated lab ledger; public inspection stays bounded.
    #[cfg(test)]
    pub(crate) async fn inspect_lab_full(&self) -> Result<Inspection> {
        self.inspect_ops_inner(InspectionQuery::default(), None, true)
            .await
    }

    async fn inspect_ops_inner(
        &self,
        query: InspectionQuery<'_>,
        scope: Option<(&str, &str)>,
        lab_full: bool,
    ) -> Result<Inspection> {
        let active: Vec<(String, String, String)> = if let Some((t, i)) = scope {
            self.engine.rt.job_store.session().query_map("SELECT tenant,integration,revision FROM dispositor_active WHERE tenant=?1 AND integration=?2", (t,i), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        } else {
            self.engine.rt.job_store.session().query_map(
            "SELECT tenant,integration,revision FROM dispositor_active ORDER BY tenant,integration LIMIT ?1",
            [MAX_INSPECTION_ROWS as i64 + 1], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?
        };
        let active_truncated = active.len() > MAX_INSPECTION_ROWS;
        let active = active
            .into_iter()
            .take(MAX_INSPECTION_ROWS)
            .filter(|(tenant, integration, revision)| {
                label(tenant)
                    && label(integration)
                    && revision_id(revision)
                    && scope.is_none_or(|(t, i)| t == tenant && i == integration)
            })
            .collect();
        let mut rows = BTreeMap::new();
        let mut more = false;
        for state in STATES
            .into_iter()
            .filter(|s| !query.dead_letters_only || *s == JobState::DeadLetter)
        {
            for job in self.engine.rt.job_store.list_by_state(state).await? {
                if !known_job(&job) || query.after.is_some_and(|a| job.id.as_str() <= a) {
                    continue;
                }
                if let Some(row) = project(job, query.run) {
                    if let Some((tenant, integration)) = scope {
                        let Some(plan) = row
                            .revision
                            .as_deref()
                            .and_then(|r| self.engine.plan(r).ok())
                        else {
                            continue;
                        };
                        if plan.docket().tenant != tenant
                            || plan.docket().integration != integration
                        {
                            continue;
                        }
                    }
                    rows.insert(row.id.clone(), row);
                    if !lab_full && rows.len() > query.limit {
                        rows.pop_last();
                        more = true;
                    }
                }
            }
        }
        let mut jobs: Vec<_> = rows.into_values().collect();
        let next_after = more.then(|| jobs.last().expect("nonempty truncated page").id.clone());
        let mut plans: HashMap<String, Option<(IntegrationPlan, RevisionLifecycle)>> =
            HashMap::new();
        let mut states_on_page = BTreeMap::new();
        for row in &mut jobs {
            *states_on_page.entry(row.state.clone()).or_insert(0) += 1;
            if let Some(revision) = &row.revision {
                let plan = match plans.entry(revision.clone()) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let plan = match self.engine.plan(revision) {
                            Ok(plan) => Some({
                                let lifecycle = self.revision_lifecycle(&plan)?;
                                (plan, lifecycle)
                            }),
                            Err(_) => None,
                        };
                        entry.insert(plan)
                    }
                };
                if let Some((plan, lifecycle)) = plan {
                    row.revision_lifecycle = Some(*lifecycle);
                    row.resume_blocked_by_cancel = row.state == "DeadLetter"
                        && (*lifecycle == RevisionLifecycle::Canceled
                            || self.resume_blocked(revision, &row.id, row.incarnation)?);
                    let d = plan.docket();
                    if label(&d.tenant) && label(&d.integration) {
                        row.docket = Some((d.tenant.clone(), d.integration.clone()));
                    }
                    row.destination = row.destination.take().filter(|dest| {
                        d.destinations.iter().any(|d| &d.id == dest)
                            || plan.native_destinations().contains_key(dest)
                    });
                } else {
                    row.destination = None;
                    row.error
                        .get_or_insert_with(|| "missing or corrupt plan revision".into());
                }
            }
            let mut attempts = self.engine.rt.list_job_attempts(&row.id).await?;
            // Stasis sorts by attempt number; it can restart at one on resume.
            attempts.sort_by_key(|a| a.finished_at);
            row.completed_attempts = attempts.len();
            row.outcomes_truncated = attempts.len() > MAX_OUTCOMES;
            row.outcomes = attempts
                .iter()
                .skip(attempts.len().saturating_sub(MAX_OUTCOMES))
                .map(|a| {
                    match a.outcome {
                        JobAttemptOutcome::Succeeded => "Succeeded",
                        JobAttemptOutcome::RetryableFailure => "RetryableFailure",
                        JobAttemptOutcome::FatalFailure => "FatalFailure",
                        JobAttemptOutcome::Deferred => "Deferred",
                    }
                    .to_owned()
                })
                .collect();
            row.attempt_history = attempts
                .iter()
                .skip(attempts.len().saturating_sub(MAX_OUTCOMES))
                .zip(&row.outcomes)
                .map(|(a, outcome)| {
                    let error = a.error_message.as_deref().map(diagnostic);
                    AttemptInspection {
                        number: a.attempt_number,
                        finished_at: a.finished_at.to_rfc3339(),
                        outcome: outcome.clone(),
                        delivery_evidence: (row.kind.as_deref() == Some("delivery"))
                            .then(|| delivery_evidence(outcome, error)),
                        error: error.map(str::to_owned),
                    }
                })
                .collect();
        }
        Ok(Inspection {
            version: 1,
            active,
            active_truncated,
            jobs,
            next_after,
            states_on_page,
        })
    }
}
