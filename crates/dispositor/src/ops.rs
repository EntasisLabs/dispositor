//! Redacted operator projections and explicit local controls.
mod control;
mod inspect;
mod live;
pub use live::{LiveResume, ResumeReceipt};

pub use control::{ControlError, DuplicateRisk, ResumeTicket};
pub use inspect::{
    Inspection, InspectionLedger, InspectionQuery, JobInspection, MAX_INSPECTION_ROWS,
};

use crate::{IntegrationPlan, Sdk};
use serde::Serialize;
use stasis::domain::errors::Result;

/// Lifecycle of the exact retained docket revision, not of the job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RevisionLifecycle {
    Active,
    Draining,
    Canceled,
    Inactive,
}

impl Sdk {
    fn revision_lifecycle(&self, plan: &IntegrationPlan) -> Result<RevisionLifecycle> {
        let d = plan.docket();
        let (retired, active, managed): (bool, bool, bool) = self.engine.rt.job_store.session().query_opt(
            "SELECT EXISTS(SELECT 1 FROM dispositor_retirement WHERE revision=?3),
                    EXISTS(SELECT 1 FROM dispositor_active WHERE tenant=?1 AND integration=?2 AND revision=?3),
                    EXISTS(SELECT 1 FROM dispositor_desired WHERE id=1)",
            (&d.tenant, &d.integration, &plan.revision().0),
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?.expect("SQLite SELECT without FROM returns one row");
        Ok(match (retired, active, managed) {
            (true, _, _) => RevisionLifecycle::Canceled,
            (_, true, _) => RevisionLifecycle::Active,
            (_, _, true) => RevisionLifecycle::Draining,
            _ => RevisionLifecycle::Inactive,
        })
    }

    fn resume_blocked(&self, revision: &str, job_id: &str, incarnation: u64) -> Result<bool> {
        let incarnation = i64::try_from(incarnation).map_err(|_| {
            crate::sdk::error("resume fence incarnation exceeds SQLite INTEGER range")
        })?;
        Ok(self.engine.rt.job_store.session().query_opt(
            "SELECT 1 FROM dispositor_resume_fence WHERE revision=?1 AND job_id=?2 AND incarnation=?3",
            (revision, job_id, incarnation), |row| row.get::<_, i64>(0),
        )?.is_some())
    }
}

use crate::{execution::Work, sdk::schedule_id};
use stasis::domain::runtime::{
    job::Job,
    typed_contract::{StasisJob, TypedJobEnvelope},
};

fn hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn revision_id(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(hex_digest)
}

fn derived_id(value: &str) -> bool {
    value.strip_prefix("dsp-").is_some_and(hex_digest)
}

fn job_id(value: &str) -> bool {
    derived_id(value)
        || value.strip_prefix("dispositor:").is_some_and(|suffix| {
            suffix.split_once('-').is_some_and(|(rev, seq)| {
                revision_id(rev)
                    && seq
                        .parse::<i64>()
                        .is_ok_and(|n| n > 0 && n.to_string() == seq)
            })
        })
}

fn known_job(job: &Job) -> bool {
    job_id(&job.id) && job.job_type == Work::NAME && job.queue == "default"
}

fn work(job: &Job) -> Option<Work> {
    if !known_job(job) {
        return None;
    }
    let env = serde_json::from_str::<TypedJobEnvelope<Work>>(&job.payload_ref).ok()?;
    (env.version == Work::VERSION && revision_id(env.payload.revision())).then_some(env.payload)
}

fn safe_link(value: &str, revision: Option<&str>) -> String {
    if job_id(value) || revision.is_some_and(|r| value == r || value == schedule_id(r)) {
        value.to_owned()
    } else {
        "redacted".into()
    }
}

#[cfg(test)]
mod tests;
