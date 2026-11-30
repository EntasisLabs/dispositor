//! Embeddable integration SDK. Stasis is the only execution ledger.
pub use dispositor_core as contracts;
pub use dispositor_core::docket::{IntegrationPlan, compile_yaml};
mod execution;
mod sdk;
pub use sdk::{DurableTransform, Inspection, JobInspection, NativeEcho, Options, Sdk};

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
}
