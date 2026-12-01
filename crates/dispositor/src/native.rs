//! Host port for a single native transport attempt. Stasis owns retries and
//! settles the returned evidence under the same claim that performed the send.
use crate::{
    IntegrationPlan,
    contracts::{DeliveryOutcome, docket::native::Delivery},
};
use serde_json::Value;

pub struct NativeAttempt<'a> {
    pub plan: &'a IntegrationPlan,
    pub destination: &'a str,
    pub delivery: &'a Delivery,
    pub id: &'a str,
    pub output: &'a Value,
}

#[async_trait::async_trait]
pub trait NativeEgress: Send + Sync {
    /// Pure/local preflight, without dialing or exposing credentials.
    fn authorized(&self, plan: &IntegrationPlan, destination: &str, delivery: &Delivery) -> bool;

    /// Do not retry, redirect, or change the retained target or delivery identity.
    async fn send_once(&self, attempt: NativeAttempt<'_>) -> DeliveryOutcome;
}
