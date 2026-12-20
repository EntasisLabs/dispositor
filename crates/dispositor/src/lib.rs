//! Embeddable integration SDK. Stasis is the only execution ledger.
pub use dispositor_core as contracts;
pub use dispositor_core::docket::{IntegrationPlan, compile_yaml};
mod execution;
mod forwarding;
mod lifecycle;
pub use lifecycle::Retirement;
mod matrix;
mod native;
pub use native::{NativeAttempt, NativeEgress};
pub mod ops;
pub use ops::{Inspection, JobInspection};
mod pagination;
mod receiver;
mod sdk;
pub use receiver::{ReceiverCandidate, ReceiverCapabilities, WasmCapability};
pub use sdk::{DurableTransform, NativeEcho, Options, ReceiverAdmissionError, Sdk};

#[cfg(test)]
mod tests;

#[cfg(feature = "grapheme")]
impl DurableTransform for dispositor_grapheme::GraphemeTransform {
    fn verify(
        &self,
        reference: &contracts::ResolvedTransform,
    ) -> Result<(), contracts::TransformFailure> {
        dispositor_grapheme::GraphemeTransform::verify(self, reference)
    }

    fn verify_pinned_wasm(
        &self,
        reference: &contracts::ResolvedTransform,
    ) -> Result<Vec<WasmCapability>, contracts::TransformFailure> {
        let manifest = dispositor_grapheme::GraphemeTransform::verify_pinned_wasm(self, reference)?;
        Ok(manifest
            .modules
            .into_iter()
            .map(|(module, spec)| WasmCapability {
                module,
                wasm_digest: spec.wasm_digest,
                operations: spec.operations,
            })
            .collect())
    }
}

#[cfg(test)]
mod sim;
