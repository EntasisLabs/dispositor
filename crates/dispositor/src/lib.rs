//! Embeddable integration SDK. Stasis is the only execution ledger.
pub use dispositor_core as contracts;
pub use dispositor_core::docket::{IntegrationPlan, compile_yaml};
mod execution;
mod sdk;
pub use sdk::{Inspection, JobInspection, NativeEcho, Options, Sdk};

#[cfg(test)]
mod tests;
