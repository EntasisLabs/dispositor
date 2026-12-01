//! Lower only the executable subset of the existing compiled expansion.
use super::{Ingress, JobId, Plan, ReceiverBinding, SpecError, poller, template};
use crate::docket::{IntegrationPlan, valid_id};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const MAX_PAIRS: usize = 32;
const MAX_DELAY_MS: u32 = 60_000;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Hash, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PairIdentity {
    pub matrix: String,
    pub tenant_id: String,
    pub endpoint_id: String,
}
impl PairIdentity {
    /// Versioned, unambiguous namespace used by existing Stasis and grant keys.
    pub fn integration(&self) -> String {
        let bytes = serde_json::to_vec(&[
            "dispositor.matrix.v1",
            &self.matrix,
            &self.tenant_id,
            &self.endpoint_id,
        ])
        .expect("string tuple");
        format!("matrix-{:x}", Sha256::digest(bytes))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixPair {
    pub identity: PairIdentity,
    pub max_parallel_jobs: u32,
    /// Effective start offset for this pair, not a sleeping worker.
    pub start_delay_ms: u32,
}
impl MatrixPair {
    pub(crate) fn validate(&self, plan: &IntegrationPlan) -> Result<(), SpecError> {
        let d = plan.docket();
        if !valid_id(&self.identity.matrix)
            || !valid_id(&self.identity.tenant_id)
            || !valid_id(&self.identity.endpoint_id)
            || d.tenant != self.identity.tenant_id
            || d.integration != self.identity.integration()
            || !(1..=32).contains(&self.max_parallel_jobs)
            || self.start_delay_ms > MAX_DELAY_MS
        {
            return Err(SpecError(
                "matrix: invalid retained pair policy or identity".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixBinding {
    pub tenant_id: String,
    pub endpoint_id: String,
    pub binding: ReceiverBinding,
}

/// An activation candidate can only be constructed by lowering all active pairs.
#[derive(Debug)]
pub struct MatrixCandidate(Vec<IntegrationPlan>);
impl MatrixCandidate {
    pub fn plans(&self) -> &[IntegrationPlan] {
        &self.0
    }
}

pub fn lower_matrix(plan: &Plan, bindings: &[MatrixBinding]) -> Result<MatrixCandidate, SpecError> {
    let d = plan.docket();
    let policy = plan.matrix_execution().ok_or_else(|| {
        SpecError("matrix: expected compiled tenant × endpoint declaration".into())
    })?;
    if d.receiver.is_some() || d.telemetry.is_some() || d.error_handling.is_some() {
        return Err(SpecError(
            "matrix: receiver, telemetry and error_handling are not executable".into(),
        ));
    }
    if !valid_id(&d.name) || !(1..=MAX_PAIRS).contains(&plan.jobs().len()) {
        return Err(SpecError(
            "matrix: valid name and 1..=32 active pairs required".into(),
        ));
    }
    if !(1..=32).contains(&policy.max_parallel_jobs) || policy.fail_fast {
        return Err(SpecError(
            "multi_tenant: expected max_parallel_jobs in 1..=32 and fail_fast false".into(),
        ));
    }
    if policy.job_start_delay_ms > MAX_DELAY_MS {
        return Err(SpecError(
            "multi_tenant.job_start_delay_ms: maximum is 60000".into(),
        ));
    }
    if d.date_variables.is_some() {
        return Err(SpecError(
            "date_variables: preview-only; use scheduler.date_window".into(),
        ));
    }
    let scheduler = poller::checked_scheduler(d)?;
    if scheduler.enrichment.is_some() {
        return Err(SpecError(
            "scheduler.enrichment: not supported with matrix execution".into(),
        ));
    }
    let last_delay = (plan.jobs().len() as u32 - 1) * policy.job_start_delay_ms;
    if last_delay > MAX_DELAY_MS {
        return Err(SpecError(
            "multi_tenant.job_start_delay_ms: final pair offset exceeds 60000".into(),
        ));
    }
    let mut reviewed = BTreeMap::new();
    for entry in bindings {
        if entry.binding.tenant != entry.tenant_id
            || reviewed
                .insert((&*entry.tenant_id, &*entry.endpoint_id), &entry.binding)
                .is_some()
        {
            return Err(SpecError(
                "matrix_bindings: duplicate pair or binding tenant mismatch".into(),
            ));
        }
    }
    let mut pairs = Vec::with_capacity(plan.jobs().len());
    for (ordinal, job) in plan.jobs().iter().enumerate() {
        let Some(JobId {
            tenant_id,
            endpoint_id,
        }) = &job.id
        else {
            return Err(SpecError("matrix: missing compiled pair identity".into()));
        };
        let binding = reviewed.remove(&(&**tenant_id, &**endpoint_id));
        if binding.is_none() {
            return Err(SpecError(
                "matrix_bindings: exact binding required for each active pair".into(),
            ));
        }
        for (path, index) in [
            (
                "tenants",
                d.tenants.iter().flatten().position(|t| {
                    super::fold(&t.tenant_id) == super::fold(tenant_id)
                        && t.date_variables.is_some()
                }),
            ),
            (
                "endpoints",
                d.endpoints.iter().flatten().position(|e| {
                    super::fold(&e.endpoint_id) == super::fold(endpoint_id)
                        && e.date_variables.is_some()
                }),
            ),
        ] {
            if let Some(index) = index {
                return Err(SpecError(format!(
                    "{path}[{index}].date_variables: preview-only; use scheduler.date_window"
                )));
            }
        }
        let Ingress::Poller {
            address_template,
            pagination,
            ..
        } = &job.ingress
        else {
            return Err(SpecError("matrix: expected compiled poll ingress".into()));
        };
        let identity = PairIdentity {
            matrix: d.name.clone(),
            tenant_id: tenant_id.clone(),
            endpoint_id: endpoint_id.clone(),
        };
        let start_delay_ms = ordinal as u32 * policy.job_start_delay_ms;
        let pair = MatrixPair {
            identity,
            start_delay_ms,
            max_parallel_jobs: policy.max_parallel_jobs,
        };
        let deferred = match poller::lower_pagination(pagination.as_deref())?.0 {
            Some(crate::docket::http_source::Pagination::OffsetLimit {
                mode, path: true, ..
            }) => {
                let (position, size) = mode.names();
                [position.into(), size.into()].into_iter().collect()
            }
            _ => BTreeSet::new(),
        };
        let render = |raw: &str, slots: &BTreeSet<String>| {
            let url = template::render(
                raw,
                &job.configuration,
                &BTreeSet::new(),
                &super::Variables::new(),
                slots,
            )
            .map_err(|_| SpecError("matrix: static URL expansion exceeds bounds".into()))?;
            if !url.unresolved.is_subset(slots) || url.text.contains("${") || url.text.len() > 2048
            {
                return Err(SpecError(
                    "matrix: unresolved or oversized URL template".into(),
                ));
            }
            Ok(url.text)
        };
        let address = render(address_template, &deferred)?;
        let mut forwarding = job.forwarding.clone();
        for dest in &mut forwarding.destinations {
            dest.url = dest
                .url
                .as_deref()
                .map(|url| render(url, &BTreeSet::new()))
                .transpose()?;
        }
        // If no server is declared, the effective URL is still fully checked,
        // with the normal HTTP defaults and no implicit credentials.
        let lowered = poller::lower_job(
            job,
            pagination.as_deref(),
            address,
            &forwarding,
            pair.identity.integration(),
            binding,
            scheduler.date_window.as_ref(),
        )?;
        pairs.push(lowered.with_matrix_pair(pair).map_err(SpecError)?);
    }
    if !reviewed.is_empty() {
        return Err(SpecError(
            "matrix_bindings: bindings must cover only active pairs".into(),
        ));
    }
    Ok(MatrixCandidate(pairs))
}

#[cfg(test)]
mod tests {
    use super::*;
    const YAML: &str = include_str!("../../../../examples/keryx/p07-matrix.yaml");
    fn bindings() -> Vec<MatrixBinding> {
        [("a-b", "c"), ("a-b", "b-c"), ("a", "b-c")]
            .into_iter()
            .map(|(tenant, endpoint)| MatrixBinding {
                tenant_id: tenant.into(),
                endpoint_id: endpoint.into(),
                binding: ReceiverBinding {
                    version: 1,
                    tenant: tenant.into(),
                    entrypoint: "Normalize".into(),
                    bundle_digest: format!("sha256:{}", "a".repeat(64)),
                },
            })
            .collect()
    }
    #[test]
    fn effective_fields_and_retained_identity() {
        let compiled = super::super::compile_yaml(YAML).unwrap();
        assert_eq!(
            compiled.jobs()[0].upstream_job_id,
            compiled.jobs()[2].upstream_job_id
        );
        let matrix = lower_matrix(&compiled, &bindings()).unwrap();
        let [pair, tenant, global] = matrix.plans() else {
            panic!("expected three active pairs")
        };
        for (plan, path, cron, size, dest, ms) in [
            (
                pair,
                "/source/a-b/c/pair",
                "0 0 2 29 2 * *",
                2,
                "/override/a-b/c",
                0,
            ),
            (
                tenant,
                "/source/a-b/b-c/endpoint",
                "0 0 1 29 2 * *",
                3,
                "/sink/a-b/b-c",
                100,
            ),
            (
                global,
                "/source/a/b-c/endpoint",
                "0 0 0 29 2 * *",
                3,
                "/sink/a/b-c",
                200,
            ),
        ] {
            let poll = plan.docket().poll.as_ref().unwrap();
            assert!(poll.url.ends_with(path));
            assert_eq!(poll.schedule, cron);
            assert!(
                matches!(plan.http_source().unwrap().pagination, Some(crate::docket::http_source::Pagination::OffsetLimit {size: n, ..}) if n == size)
            );
            assert_eq!(plan.docket().destinations.len(), 1);
            assert!(plan.docket().destinations[0].url.ends_with(dest));
            assert_eq!(plan.matrix_pair().unwrap().start_delay_ms, ms);
            let retained = crate::docket::decode_retained(&plan.canonical_json()).unwrap();
            assert_eq!(plan.revision(), retained.revision());
            assert_eq!(plan.matrix_pair(), retained.matrix_pair());
        }
        assert_ne!(pair.docket().integration, global.docket().integration);
        let fallback = YAML
            .replace("    configuration: {route: pair}\n", "")
            .replace("    configuration: {route: tenant}\n", "");
        let matrix =
            lower_matrix(&super::super::compile_yaml(&fallback).unwrap(), &bindings()).unwrap();
        assert!(
            matrix.plans()[0]
                .docket()
                .poll
                .as_ref()
                .unwrap()
                .url
                .ends_with("/base")
        );
        let tenant_only = YAML
            .replace("    configuration: {route: pair}\n", "")
            .replace("    pagination: {page_size: 2}\n", "");
        let matrix = lower_matrix(
            &super::super::compile_yaml(&tenant_only).unwrap(),
            &bindings(),
        )
        .unwrap();
        assert!(
            matrix.plans()[0]
                .docket()
                .poll
                .as_ref()
                .unwrap()
                .url
                .ends_with("/tenant")
        );
        assert!(matches!(
            matrix.plans()[0].http_source().unwrap().pagination,
            Some(crate::docket::http_source::Pagination::OffsetLimit { size: 4, .. })
        ));
    }

    #[test]
    fn p08_matrix_date_policy_retained_per_pair_and_legacy_overrides_fail_by_path() {
        let yaml = YAML.replace(
            "scheduler:\n",
            "scheduler:\n  date_window: {lookback_seconds: 300}\n",
        );
        let candidate =
            lower_matrix(&super::super::compile_yaml(&yaml).unwrap(), &bindings()).unwrap();
        for pair in candidate.plans() {
            let retained = crate::docket::decode_retained(&pair.canonical_json()).unwrap();
            assert_eq!(
                retained
                    .http_source()
                    .unwrap()
                    .date_window
                    .as_ref()
                    .unwrap()
                    .lookback_seconds,
                300
            );
            assert_eq!(retained.revision(), pair.revision());
        }
        let yaml = yaml.replacen(
            "  - tenant_id: a-b\n",
            "  - tenant_id: a-b\n    date_variables: [{name: date, offset_expression: '-1h'}]\n",
            1,
        );
        let err =
            lower_matrix(&super::super::compile_yaml(&yaml).unwrap(), &bindings()).unwrap_err();
        assert!(err.to_string().contains("tenants[0].date_variables"));
    }

    #[test]
    fn unsupported_active_declarations_and_missing_or_extra_bindings_fail_closed() {
        for (from, to) in [
            ("fail_fast: false", "fail_fast: true"),
            ("max_parallel_jobs: 2", "max_parallel_jobs: 0"),
            ("job_start_delay_ms: 100", "job_start_delay_ms: 40000"),
            ("    name: fixture", "    name: fixture\n    type: sftp"),
            ("127.0.0.1:8090/source", "127.1:8090/source"),
            ("/source/{tenant_id}", "/source/{unknown}"),
            ("strategy: offset-limit", "strategy: page-based"),
            (
                "plugin_location: inert.dll",
                "plugin_location: inert.dll\nerror_handling: {on_failure: alert}",
            ),
        ] {
            let compiled = super::super::compile_yaml(&YAML.replace(from, to)).unwrap();
            assert!(lower_matrix(&compiled, &bindings()).is_err(), "{to}");
        }
        let compiled = super::super::compile_yaml(YAML).unwrap();
        let mut binds = bindings();
        assert!(lower_matrix(&compiled, &binds[..2]).is_err());
        binds.push(binds[0].clone());
        assert!(lower_matrix(&compiled, &binds).is_err());
        binds[3].endpoint_id = "disabled".into();
        assert!(lower_matrix(&compiled, &binds).is_err());
        binds.pop();
        binds[0].binding.tenant = "a".into();
        assert!(lower_matrix(&compiled, &binds).is_err());
    }
}
