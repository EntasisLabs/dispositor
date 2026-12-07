//! Redacted operator projections and explicit single-docket controls.
mod control;
mod inspect;

pub use control::{ControlError, DuplicateRisk, ResumeTicket};
pub use inspect::{Inspection, InspectionQuery, JobInspection, MAX_INSPECTION_ROWS};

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
