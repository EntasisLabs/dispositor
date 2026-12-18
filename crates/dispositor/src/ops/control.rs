use super::{RevisionLifecycle, derived_id, job_id, revision_id, work};
use crate::{
    Sdk,
    execution::Work,
    sdk::{AdmissionFailure, key},
};
use stasis::{
    domain::runtime::job::{Job, JobState},
    ports::outbound::runtime::job_store::JobStore,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DuplicateRisk {
    Reject,
    Acknowledge,
}

/// Exact dead-letter identity from the redacted inspection. Retrying an old
/// command cannot resume a later dead-letter cycle.
#[derive(Clone, Copy, Debug)]
pub struct ResumeTicket<'a> {
    pub job_id: &'a str,
    pub revision: &'a str,
    pub incarnation: u64,
    pub terminal_cycle: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlError {
    InvalidRequest,
    NotFound,
    Unsupported,
    StaleTarget,
    RevisionNotActive,
    RevisionCanceled,
    DuplicateRiskNotAcknowledged,
    Capacity,
    LedgerUnavailable,
    /// The operation may have committed. Inspect before retrying.
    OutcomeUncertain,
}
impl std::fmt::Display for ControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidRequest => "invalid operator request",
            Self::NotFound => "job not found",
            Self::Unsupported => "unsupported operator transition",
            Self::StaleTarget => "job is no longer in the selected state or cycle",
            Self::RevisionNotActive => "exact docket revision is not active",
            Self::RevisionCanceled => "operator target is fenced by revision cancellation",
            Self::DuplicateRiskNotAcknowledged => "duplicate side effect risk must be acknowledged",
            Self::Capacity => "admission capacity exceeded",
            Self::LedgerUnavailable => "operator ledger unavailable",
            Self::OutcomeUncertain => "operator outcome uncertain; inspect before retrying",
        })
    }
}
impl std::error::Error for ControlError {}

type Result<T> = std::result::Result<T, ControlError>;

impl Sdk {
    pub(super) async fn control_target(&self, id: &str) -> Result<(Job, Work)> {
        if !job_id(id) {
            return Err(ControlError::InvalidRequest);
        }
        let job = self
            .engine
            .rt
            .job_store
            .get(id)
            .await
            .map_err(|_| ControlError::LedgerUnavailable)?
            .ok_or(ControlError::NotFound)?;
        let work = work(&job).ok_or(ControlError::Unsupported)?;
        Ok((job, work))
    }

    pub(super) fn require_supported_operator_mode(&self) -> Result<()> {
        if self
            .managed()
            .map_err(|_| ControlError::LedgerUnavailable)?
        {
            return Ok(());
        }
        // Legacy multi-docket writers have no explicit retirement policy.
        let active: Vec<String> = self
            .engine
            .rt
            .job_store
            .session()
            .query_map("SELECT revision FROM dispositor_active LIMIT 2", [], |r| {
                r.get(0)
            })
            .map_err(|_| ControlError::LedgerUnavailable)?;
        if active.len() > 1 {
            return Err(ControlError::Unsupported);
        }
        Ok(())
    }

    pub(super) fn retained_operator_plan(&self, revision: &str) -> Result<crate::IntegrationPlan> {
        self.engine
            .plan(revision)
            .map_err(|_| ControlError::LedgerUnavailable)
    }

    /// Cancel one currently nonterminal job through the Stasis execution fence.
    /// It is not a run-wide cascade and cannot retract an external send.
    pub async fn cancel_job(&self, id: &str) -> Result<bool> {
        let _intake = self.intake.lock().await;
        self.require_supported_operator_mode()?;
        let (_, work) = self.control_target(id).await?;
        self.retained_operator_plan(work.revision())?;
        self.engine
            .rt
            .cancel(id)
            .await
            .map_err(|_| ControlError::OutcomeUncertain)
    }

    /// Resume one dead letter in place, not a new run. Delivery may already have
    /// reached the recipient; acknowledgement does not imply delivery is safe.
    /// Use only on the owning SDK, or while all other hosts of this DB are stopped.
    pub async fn resume_dead_letter(
        &self,
        ticket: ResumeTicket<'_>,
        policy: DuplicateRisk,
    ) -> Result<()> {
        let _intake = self.intake.lock().await;
        // An abandoned live request must never attribute an offline/SDK resume.
        let session = self.engine.rt.job_store.session();
        session.execute("CREATE TEMP TABLE IF NOT EXISTS dispositor_resume_arm (action_id TEXT PRIMARY KEY)", []).map_err(|_| ControlError::LedgerUnavailable)?;
        session
            .execute("DELETE FROM temp.dispositor_resume_arm", [])
            .map_err(|_| ControlError::LedgerUnavailable)?;
        let job = self.validate_resume(ticket, policy).await?;
        self.commit_resume(job).await
    }

    pub(super) async fn validate_resume(
        &self,
        ticket: ResumeTicket<'_>,
        policy: DuplicateRisk,
    ) -> Result<Job> {
        let (job, work) = self.control_target(ticket.job_id).await?;
        if !revision_id(ticket.revision) || ticket.incarnation == 0 || ticket.terminal_cycle == 0 {
            return Err(ControlError::InvalidRequest);
        }
        if job.state != JobState::DeadLetter
            || job.incarnation != ticket.incarnation
            || job.terminal_cycle != ticket.terminal_cycle
            || work.revision() != ticket.revision
        {
            return Err(ControlError::StaleTarget);
        }
        // Do not attempt to repair inconsistent lease metadata.
        if job.lease_owner.is_some() || job.lease_expires_at.is_some() || job.heartbeat_at.is_some()
        {
            return Err(ControlError::Unsupported);
        }
        if policy != DuplicateRisk::Acknowledge {
            return Err(ControlError::DuplicateRiskNotAcknowledged);
        }
        self.require_supported_operator_mode()?;
        let plan = self.retained_operator_plan(ticket.revision)?;
        match self
            .revision_lifecycle(&plan)
            .map_err(|_| ControlError::LedgerUnavailable)?
        {
            RevisionLifecycle::Canceled => return Err(ControlError::RevisionCanceled),
            RevisionLifecycle::Inactive => return Err(ControlError::RevisionNotActive),
            RevisionLifecycle::Active | RevisionLifecycle::Draining => {}
        }
        if self
            .resume_blocked(ticket.revision, ticket.job_id, ticket.incarnation)
            .map_err(|_| ControlError::LedgerUnavailable)?
        {
            return Err(ControlError::RevisionCanceled);
        }
        Ok(job)
    }

    pub(super) async fn commit_resume(&self, mut job: Job) -> Result<()> {
        // Same transition as Stasis replay_dead_letter, but that API re-reads by
        // ID. Use the pinned native control-plane CAS on this exact snapshot.
        job.state = JobState::Enqueued;
        job.attempts = 0;
        job.last_error = None;
        job.scheduled_at = self.engine.rt.clock().now();
        job.finished_at = None;
        self.engine
            .rt
            .job_store
            .save(job)
            .await
            .map_err(|_| ControlError::OutcomeUncertain)
    }

    /// Replay an original, terminal webhook root as a new run on its exact,
    /// still-active revision. Same source/revision/request key deduplicates while
    /// the ledger retains the new root. External side effects may be duplicated.
    /// Use only on the owning SDK, or while all other hosts of this DB are stopped.
    pub async fn replay_webhook_root(
        &self,
        source: &str,
        revision: &str,
        request_key: &str,
        policy: DuplicateRisk,
    ) -> Result<String> {
        if !derived_id(source)
            || !revision_id(revision)
            || request_key.is_empty()
            || request_key.len() > 256
        {
            return Err(ControlError::InvalidRequest);
        }
        if policy != DuplicateRisk::Acknowledge {
            return Err(ControlError::DuplicateRiskNotAcknowledged);
        }
        let _intake = self.intake.lock().await;
        let (original, work) = self.control_target(source).await?;
        let Work::Record {
            revision: original_revision,
            run,
            record_id,
            payload,
        } = work
        else {
            return Err(ControlError::Unsupported);
        };
        if original_revision != revision {
            return Err(ControlError::StaleTarget);
        }
        if !matches!(original.state, JobState::Succeeded | JobState::Canceled) {
            // Dead letters should be resumed, not concurrently used as replay sources.
            return Err(ControlError::Unsupported);
        }
        if run != source
            || original.correlation_id != source
            || original.idempotency_key != source
            || original.causation_id != revision
        {
            return Err(ControlError::Unsupported);
        }
        // The owning intake guard stays held from the exact active check
        // through Stasis insertion (including the idempotent lookup).
        self.require_supported_operator_mode()?;
        let plan = self.retained_operator_plan(revision)?;
        match self
            .revision_lifecycle(&plan)
            .map_err(|_| ControlError::LedgerUnavailable)?
        {
            RevisionLifecycle::Active => {}
            RevisionLifecycle::Canceled => return Err(ControlError::RevisionCanceled),
            RevisionLifecycle::Draining | RevisionLifecycle::Inactive => {
                return Err(ControlError::RevisionNotActive);
            }
        }
        if !plan.docket().webhook
            || plan.http_receiver().is_some()
            || plan.native_receiver().is_some()
            || plan.http_source().is_some()
            || plan.has_http_forwarding()
            || !plan.native_destinations().is_empty()
        {
            return Err(ControlError::Unsupported);
        }
        self.validate_webhook(request_key, &record_id, &payload)
            .map_err(|_| ControlError::InvalidRequest)?;
        let identity = ["operator-replay", source, revision, request_key];
        let expected = key(&identity);
        let admitted = self
            .admit_with_cause(
                Work::Record {
                    revision: revision.into(),
                    run: expected.clone(),
                    record_id,
                    payload,
                },
                &identity,
                None,
                source,
            )
            .await
            .map_err(|e| match e {
                AdmissionFailure::Capacity => ControlError::Capacity,
                _ => ControlError::OutcomeUncertain,
            })?;
        if admitted != expected {
            return Err(ControlError::OutcomeUncertain);
        }
        Ok(expected)
    }
}
