//! Durable scoped resume receipts. The connection-local trigger observes, but
//! never performs, the pinned Stasis CAS. Its audit update commits with that CAS.
use super::{ControlError, DuplicateRisk, ResumeTicket, inspect::label, job_id, revision_id};
use crate::{Sdk, execution::Work, sdk::key};
use serde::Serialize;

pub struct LiveResume<'a> {
    pub actor: &'a str,
    pub tenant: &'a str,
    pub integration: &'a str,
    pub request_id: &'a str,
    pub reason: &'a str,
    pub ticket: ResumeTicket<'a>,
    pub duplicate_risk: DuplicateRisk,
}

#[derive(Debug, Serialize)]
pub struct ResumeReceipt {
    pub version: u8,
    pub action_id: String,
    pub job_id: String,
    pub result: String,
}

impl Sdk {
    /// Caller authenticates actor; this method verifies scope against the job's
    /// retained plan, then serializes audit + CAS against lifecycle changes.
    pub async fn live_resume(
        &self,
        request: LiveResume<'_>,
    ) -> Result<ResumeReceipt, ControlError> {
        use ControlError::*;
        if self.engine._owner.is_none() {
            return Err(Unsupported);
        }
        let LiveResume {
            actor,
            tenant,
            integration,
            request_id,
            reason,
            ticket,
            duplicate_risk,
        } = request;
        if ![actor, tenant, integration, request_id]
            .iter()
            .all(|s| label(s))
            || !matches!(
                reason,
                "recipient_recovered" | "operator_reconciled" | "retry_requested"
            )
            || !job_id(ticket.job_id)
            || !revision_id(ticket.revision)
            || ticket.incarnation == 0
            || ticket.terminal_cycle == 0
            || duplicate_risk != DuplicateRisk::Acknowledge
        {
            return Err(InvalidRequest);
        }
        let incarnation = i64::try_from(ticket.incarnation).map_err(|_| InvalidRequest)?;
        let cycle = i64::try_from(ticket.terminal_cycle).map_err(|_| InvalidRequest)?;
        let _intake = self.intake.lock().await;
        let (_, work) = self
            .control_target(ticket.job_id)
            .await
            .map_err(|e| match e {
                LedgerUnavailable => LedgerUnavailable,
                _ => NotFound,
            })?;
        let plan = self
            .retained_operator_plan(work.revision())
            .map_err(|_| NotFound)?;
        if plan.docket().tenant != tenant
            || plan.docket().integration != integration
            || !matches!(work, Work::Delivery { .. })
        {
            return Err(NotFound);
        }
        let action_id = key(&["resume-v1", actor, request_id]);
        let fingerprint = key(&[
            tenant,
            integration,
            ticket.job_id,
            ticket.revision,
            &incarnation.to_string(),
            &cycle.to_string(),
            reason,
        ]);
        let session = self.engine.rt.job_store.session();
        // Only this connection has the arm. A process crash drops it, so an
        // offline action cannot accidentally complete an old pending receipt.
        session.execute("CREATE TABLE IF NOT EXISTS dispositor_live_resume (action_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, actor TEXT NOT NULL, tenant TEXT NOT NULL, integration TEXT NOT NULL, job_id TEXT NOT NULL, revision TEXT NOT NULL, incarnation INTEGER NOT NULL, cycle INTEGER NOT NULL, reason TEXT NOT NULL, requested_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, result TEXT NOT NULL DEFAULT 'pending', completed_at TEXT)", []).map_err(|_| LedgerUnavailable)?;
        session.execute("CREATE TEMP TABLE IF NOT EXISTS dispositor_resume_arm (action_id TEXT PRIMARY KEY)", []).map_err(|_| LedgerUnavailable)?;
        session
            .execute("DELETE FROM temp.dispositor_resume_arm", [])
            .map_err(|_| LedgerUnavailable)?;
        session.execute("CREATE TEMP TRIGGER IF NOT EXISTS dispositor_live_resume_capture AFTER UPDATE ON main.runtime_job
            WHEN OLD.state='DeadLetter' AND NEW.state='Enqueued' AND NEW.incarnation=OLD.incarnation AND NEW.terminal_cycle=OLD.terminal_cycle+1
            AND EXISTS (SELECT 1 FROM dispositor_resume_arm)
            BEGIN
              UPDATE dispositor_live_resume SET result='resumed', completed_at=CURRENT_TIMESTAMP
              WHERE action_id=(SELECT action_id FROM dispositor_resume_arm) AND result='pending'
              AND job_id=OLD.job_id AND incarnation=OLD.incarnation AND cycle=OLD.terminal_cycle;
              SELECT CASE WHEN changes()!=1 THEN RAISE(ABORT,'resume receipt mismatch') END;
              DELETE FROM dispositor_resume_arm;
            END", []).map_err(|_| LedgerUnavailable)?;
        session.execute("INSERT OR IGNORE INTO dispositor_live_resume(action_id,fingerprint,actor,tenant,integration,job_id,revision,incarnation,cycle,reason) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)", (&action_id, &fingerprint, actor, tenant, integration, ticket.job_id, ticket.revision, incarnation, cycle, reason)).map_err(|_| LedgerUnavailable)?;
        let read = || -> Result<(String, String), ControlError> {
            session
                .query_opt(
                    "SELECT fingerprint,result FROM dispositor_live_resume WHERE action_id=?1",
                    [&action_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(|_| OutcomeUncertain)?
                .ok_or(OutcomeUncertain)
        };
        let (stored, mut result) = read()?;
        if stored != fingerprint {
            return Err(InvalidRequest);
        }
        if result == "pending" {
            match self.validate_resume(ticket, duplicate_risk).await {
                Ok(job) => {
                    session
                        .execute(
                            "INSERT INTO temp.dispositor_resume_arm VALUES (?1)",
                            [&action_id],
                        )
                        .map_err(|_| OutcomeUncertain)?;
                    let transition = self.commit_resume(job).await;
                    session
                        .execute("DELETE FROM temp.dispositor_resume_arm", [])
                        .map_err(|_| OutcomeUncertain)?;
                    result = read()?.1;
                    if result != "resumed" {
                        // A durable result is required even when Stasis reports success.
                        let _ = transition;
                        return Err(OutcomeUncertain);
                    }
                }
                Err(e) => {
                    result = match e {
                        StaleTarget => "stale_ticket",
                        RevisionCanceled => "revision_canceled",
                        RevisionNotActive => "revision_inactive",
                        Unsupported => "unsupported",
                        _ => return Err(e),
                    }
                    .into();
                    session.execute("UPDATE dispositor_live_resume SET result=?2,completed_at=CURRENT_TIMESTAMP WHERE action_id=?1 AND result='pending'", (&action_id, &result)).map_err(|_| OutcomeUncertain)?;
                }
            }
        }
        Ok(ResumeReceipt {
            version: 1,
            action_id,
            job_id: ticket.job_id.into(),
            result,
        })
    }
}
