//! Durable desired state for the dedicated, single-process SQLite host.
use crate::{IntegrationPlan, Sdk, contracts::keryx, execution::Engine, sdk::error};
use stasis::domain::errors::Result;
use std::collections::HashSet;

/// Treatment of revisions displaced by a desired-state commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retirement {
    /// Stop intake and future schedules; admitted work keeps its exact plan.
    Drain,
    /// Also fence and cancel outstanding work for the displaced revisions.
    Cancel,
}

impl Sdk {
    /// Replace the complete desired set, including an explicitly empty set.
    /// An error means the candidate was not committed. Schedule projection and
    /// Stasis cancellation are recoverable and driven by `tick`/workers.
    /// Trusted embedders must preflight and reconcile their own transport listeners.
    pub async fn replace_desired(
        &self,
        plans: &[IntegrationPlan],
        retirement: Retirement,
    ) -> Result<()> {
        self.validate_desired(plans).await?;
        let _guard = self.intake.lock().await;
        // Before rolling back to an exact canceled revision, finish all older
        // cancellation for it. Never reclassify those jobs as fresh admissions.
        for plan in plans {
            let revision = &plan.revision().0;
            if self.engine.retired(revision)? {
                self.engine.cancel_revision(revision).await?;
            }
        }
        self.retain_desired(plans, retirement)
    }

    /// Retrieve the last committed whole candidate, even when intentionally empty.
    pub fn desired_plans(&self) -> Result<Vec<IntegrationPlan>> {
        if !self.managed()? {
            return Err(error("no committed desired docket set"));
        }
        self.active_revisions()?
            .iter()
            .map(|r| self.engine.plan(r))
            .collect()
    }

    /// Reverify the retained candidate before reopening ingress after restart.
    pub async fn resume_desired(&self) -> Result<Vec<IntegrationPlan>> {
        let _guard = self.intake.lock().await;
        let plans = self.desired_plans()?;
        self.validate_desired(&plans).await?;
        self.engine.reconcile_cancellations().await?;
        self.reconcile().await?;
        Ok(plans)
    }

    pub(crate) fn managed(&self) -> Result<bool> {
        Ok(self
            .engine
            .rt
            .job_store
            .session()
            .query_opt("SELECT 1 FROM dispositor_desired WHERE id=1", [], |r| {
                r.get::<_, i64>(0)
            })?
            .is_some())
    }

    async fn validate_desired(&self, plans: &[IntegrationPlan]) -> Result<()> {
        use crate::contracts::docket::native::Receiver;
        let mut scopes = HashSet::new();
        let mut sockets = HashSet::new();
        let mut queues = HashSet::new();
        // Shape and resource conflicts must be checked across the entire set.
        for plan in plans {
            let d = plan.docket();
            if d.webhook
                && [&*d.tenant, &*d.integration]
                    .iter()
                    .any(|s| matches!(*s, "." | ".."))
            {
                return Err(error("candidate has an unroutable webhook scope"));
            }
            if !scopes.insert((&d.tenant, &d.integration)) {
                return Err(error("candidate has duplicate docket scope"));
            }
            if let Some(receiver) = plan.native_receiver() {
                if let Some(addr) = receiver.listen()
                    && !sockets.insert(addr)
                {
                    return Err(error("candidate has duplicate native listen address"));
                }
                if let Receiver::Rabbitmq { broker, queue, .. } = receiver
                    && !queues.insert((broker.address, &broker.vhost, queue))
                {
                    return Err(error("candidate has duplicate RabbitMQ queue ownership"));
                }
            }
        }
        for plan in plans {
            if plan.http_receiver().is_some()
                || plan.native_receiver().is_some()
                || (plan.http_source().is_none() && plan.has_http_forwarding())
            {
                keryx::validate_receiver_plan(plan).map_err(|e| error(e.to_string()))?;
                Self::verify_egress_credentials(plan)?;
                self.verify_native_egress(plan)?;
                self.verify_receiver_transform(plan.docket().transform.resolved())
                    .await?;
            } else if plan.http_source().is_some() {
                self.validate_keryx_poller(plan).await?;
            } else {
                self.validate_activation(plan).await?;
            }
        }
        Ok(())
    }
}

impl Engine {
    pub(crate) fn retired(&self, revision: &str) -> Result<bool> {
        Ok(self
            .rt
            .job_store
            .session()
            .query_opt(
                "SELECT 1 FROM dispositor_retirement WHERE revision=?1",
                [revision],
                |r| r.get::<_, i64>(0),
            )?
            .is_some())
    }

    pub(crate) async fn reconcile_cancellations(&self) -> Result<()> {
        let revisions: Vec<String> = self.rt.job_store.session().query_map(
            "SELECT revision FROM dispositor_retirement WHERE pending=1",
            [],
            |r| r.get(0),
        )?;
        for revision in revisions {
            self.cancel_revision(&revision).await?;
        }
        Ok(())
    }
}

impl Engine {
    async fn cancel_revision(&self, revision: &str) -> Result<()> {
        let session = self.rt.job_store.session();
        loop {
            // One read snapshot of the pinned Stasis SQLite v3 row format. A
            // per-state scan can miss a job moving between retry/lease states.
            // Only selectors are read here; Stasis owns every state transition.
            let ids: Vec<String> = session.query_map(
                "SELECT job_id FROM runtime_job
                 WHERE state IN ('Enqueued','Leased','Running')
                 AND json_extract(payload,'$.job_type')='dispositor.work'
                 AND json_extract(json_extract(payload,'$.payload_ref'),'$.payload.revision')=?1
                 ORDER BY job_id LIMIT 64",
                [revision],
                |row| row.get(0),
            )?;
            if ids.is_empty() {
                break;
            }
            for id in ids {
                self.rt.cancel(&id).await?;
            }
            // A parent that settled before its cancellation fence may have
            // published children. Keep sweeping until the snapshot is empty.
            tokio::task::yield_now().await;
        }
        session.execute(
            "UPDATE dispositor_retirement SET pending=0 WHERE revision=?1",
            [revision],
        )?;
        Ok(())
    }
}
