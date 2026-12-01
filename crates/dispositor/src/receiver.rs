//! P01 admission and redacted resolution. Runtime execution is ordinary M1 work.
use crate::{
    DurableTransform, IntegrationPlan,
    contracts::keryx::{Plan, ReceiverBinding, SpecError, lower_receiver},
    sdk::{error, transform_error},
};
use serde::Serialize;
use stasis::domain::errors::Result;
use std::collections::BTreeSet;

#[derive(Clone)]
pub struct ReceiverCandidate {
    plan: IntegrationPlan,
    declaration_revision: String,
}

#[derive(Debug, Serialize)]
pub struct WasmCapability {
    pub module: String,
    pub wasm_digest: String,
    pub operations: BTreeSet<String>,
}

/// Verified candidate metadata, not a dump of the declaration or delivery config.
#[derive(Debug, Serialize)]
pub struct ReceiverCapabilities {
    pub declaration_revision: String,
    pub plan_revision: String,
    pub ingress: &'static str,
    pub acknowledgment: &'static str,
    pub delivery: &'static str,
    pub entrypoint: String,
    pub bundle_digest: String,
    pub modules: Vec<WasmCapability>,
}

impl ReceiverCandidate {
    pub fn lower(
        plan: &Plan,
        binding: Option<&ReceiverBinding>,
    ) -> std::result::Result<Self, SpecError> {
        Ok(Self {
            plan: lower_receiver(plan, binding)?,
            declaration_revision: plan.revision().to_owned(),
        })
    }

    pub fn plan(&self) -> &IntegrationPlan {
        &self.plan
    }

    /// Inspect verified capabilities without a Stasis database or guest execution.
    pub fn capabilities(&self, backend: &dyn DurableTransform) -> Result<ReceiverCapabilities> {
        let reference = self.plan.docket().transform.resolved();
        let modules = verify_pinned_wasm(backend, &reference)?;
        Ok(self.describe(modules))
    }

    pub(crate) fn describe(&self, modules: Vec<WasmCapability>) -> ReceiverCapabilities {
        let reference = self.plan.docket().transform.resolved();
        ReceiverCapabilities {
            declaration_revision: self.declaration_revision.clone(),
            plan_revision: self.plan.revision().0.clone(),
            ingress: self
                .plan
                .native_receiver()
                .map_or("http_json_webhook", |r| r.kind()),
            acknowledgment: "stasis_durable_admission",
            delivery: if !self.plan.native_destinations().is_empty() {
                "revision_pinned_transport_dispatch"
            } else if self.plan.has_http_forwarding() {
                "loopback_http_forwarding"
            } else {
                "loopback_http_post"
            },
            entrypoint: reference.entrypoint,
            bundle_digest: reference.artifact_digest,
            modules,
        }
    }
}

pub(crate) fn verify_pinned_wasm(
    backend: &dyn DurableTransform,
    reference: &crate::contracts::ResolvedTransform,
) -> Result<Vec<WasmCapability>> {
    let modules = backend.verify_pinned_wasm(reference).map_err(|failure| {
        error(format!(
            "binding.bundle_digest: cannot verify exact bundle, entrypoint and module grants ({})",
            transform_error(failure.kind)
        ))
    })?;
    if modules.is_empty() {
        return Err(error(
            "binding.bundle_digest: reviewed WASM dependencies required",
        ));
    }
    Ok(modules)
}
