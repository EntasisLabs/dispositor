//! Engine-neutral Dispositor contracts. No Stasis or Grapheme dependency.

use serde_json::Value;

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct PlanRevision(pub String);

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct ResolvedTransform {
    pub entrypoint: String,
    pub artifact_digest: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TransformInvocation {
    pub tenant: String,
    pub integration: String,
    pub revision: PlanRevision,
    pub record_id: String,
    pub transform: ResolvedTransform,
    pub payload: Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransformFailureKind {
    Retryable,
    Permanent,
    MissingRevision,
    CapabilityDenied,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransformFailure {
    pub kind: TransformFailureKind,
    /// Redacted diagnostic; never include secrets or raw record payloads.
    pub message: String,
}

/// The slice transform is pure: no transport, queue, or secret access.
pub trait Transform: Send + Sync {
    fn invoke(&self, input: TransformInvocation) -> Result<Value, TransformFailure>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeliveryOutcome {
    Confirmed,
    RetryableRejection,
    PermanentRejection,
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Echo;
    impl Transform for Echo {
        fn invoke(&self, input: TransformInvocation) -> Result<Value, TransformFailure> {
            Ok(input.payload)
        }
    }

    #[test]
    fn native_transform_uses_the_engine_neutral_contract() {
        let payload = serde_json::json!({"id": 42});
        let transform: &dyn Transform = &Echo;
        let result = transform.invoke(TransformInvocation {
            tenant: "fixture".into(),
            integration: "poll".into(),
            revision: PlanRevision("revision-a".into()),
            record_id: "42".into(),
            transform: ResolvedTransform {
                entrypoint: "echo".into(),
                artifact_digest: "native-fixture".into(),
            },
            payload: payload.clone(),
        });
        assert_eq!(result, Ok(payload));
    }
}

pub mod docket;

pub mod keryx;
