use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
};

use dispositor_core::{
    ResolvedTransform, Transform, TransformFailure, TransformFailureKind, TransformInvocation,
};
use grapheme_artifact::{Capability, CapabilityPolicy, ExecutionOutcome};
use grapheme_runtime::{
    CapabilityCall, CapabilityHost, EffectKind, ExportedOp, HostCallError, ModuleAbi,
    ModuleManifest, ResourceLimits, TracePolicy, TraceProjection,
};
use grapheme_sdk::GraphemeEngine;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    BundleManifest, BundleStore,
    bundle::{MAX_BLOB, failure, permanent, storage},
};

/// Bounds enforced at the MIR and JSON boundary. These do **not** meter a single
/// WASM call's CPU/memory: v0.11.0 does not expose that enforcement (see README).
#[derive(Clone, Debug)]
pub struct ExecutionLimits {
    pub max_steps: usize,
    pub max_call_depth: usize,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            max_steps: 1024,
            max_call_depth: 16,
            max_input_bytes: 1024 * 1024,
            max_output_bytes: 1024 * 1024,
        }
    }
}

/// Synchronous pure-transform seam; the SDK/host must run this on its bounded
/// blocking executor, never directly on an async worker thread.
#[derive(Clone, Debug)]
pub struct GraphemeTransform {
    store: BundleStore,
    policy: ModulePolicy,
    limits: ExecutionLimits,
}

#[derive(Clone, Debug)]
enum ModulePolicy {
    // Embedders using this mode must already trust every bundle they invoke.
    TrustedStore(BTreeSet<String>),
    // For hosts accepting new dockets, each approved binary has its own grants.
    Pinned(BTreeMap<String, BTreeSet<String>>),
}

#[derive(Serialize)]
struct InvocationEnvelope<'a> {
    schema_version: u32,
    tenant: &'a str,
    integration: &'a str,
    plan_revision: &'a str,
    record_id: &'a str,
    payload: &'a Value,
}

// Grapheme's pinned WASI backend normalizes both legacy-flat and canonical
// responses to this envelope. Do not expose runtime transport metadata upstream.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilityEnvelope {
    data: Value,
    #[serde(rename = "meta")]
    _meta: Value,
    error: Value,
}

impl GraphemeTransform {
    /// Grants come from trusted host policy, not the bundle. Empty means deny all
    /// (unlike Grapheme's default empty allow-list, which means allow all).
    /// This constructor is only for embedders whose store contains trusted code.
    /// Standalone hosts should use `with_trusted_modules` instead.
    pub fn new(
        store: BundleStore,
        grants: BTreeSet<String>,
        limits: ExecutionLimits,
    ) -> Result<Self, TransformFailure> {
        Self::with_policy(store, ModulePolicy::TrustedStore(grants), limits)
    }

    /// Only allow reviewed module digests. Each digest authorizes exactly the
    /// named capabilities in its grant set. Keep old grants while work drains.
    pub fn with_trusted_modules(
        store: BundleStore,
        approved: BTreeMap<String, BTreeSet<String>>,
        limits: ExecutionLimits,
    ) -> Result<Self, TransformFailure> {
        Self::with_policy(store, ModulePolicy::Pinned(approved), limits)
    }

    fn with_policy(
        store: BundleStore,
        policy: ModulePolicy,
        limits: ExecutionLimits,
    ) -> Result<Self, TransformFailure> {
        if limits.max_steps == 0
            || limits.max_steps > 10_000
            || limits.max_call_depth == 0
            || limits.max_call_depth > 32
            || limits.max_input_bytes == 0
            || limits.max_input_bytes > MAX_BLOB
            || limits.max_output_bytes == 0
            || limits.max_output_bytes > MAX_BLOB
        {
            return Err(permanent("invalid transform limits"));
        }
        Ok(Self {
            store,
            policy,
            limits,
        })
    }

    fn module_grants(&self, digest: &str) -> Result<&BTreeSet<String>, TransformFailure> {
        match &self.policy {
            ModulePolicy::TrustedStore(grants) => Ok(grants),
            ModulePolicy::Pinned(approved) => approved.get(digest).ok_or_else(|| {
                failure(
                    TransformFailureKind::CapabilityDenied,
                    "portable module not trusted",
                )
            }),
        }
    }

    fn verify_trust(&self, manifest: &BundleManifest) -> Result<(), TransformFailure> {
        for module in manifest.modules.values() {
            self.module_grants(&module.wasm_digest)?;
        }
        Ok(())
    }

    /// Verify the exact stored closure and trusted module digests without running code.
    pub fn verify(&self, reference: &ResolvedTransform) -> Result<(), TransformFailure> {
        self.verify_trust(&self.store.verify(reference)?)
    }

    /// P01 preflight is stricter than M1: no trusted-store wildcard and no
    /// denied operations or empty WASM closure. Does not run guest code.
    pub fn verify_pinned_wasm(
        &self,
        reference: &ResolvedTransform,
    ) -> Result<BundleManifest, TransformFailure> {
        if !matches!(self.policy, ModulePolicy::Pinned(_)) {
            return Err(failure(
                TransformFailureKind::CapabilityDenied,
                "digest policy required",
            ));
        }
        let bundle = self.store.load(reference)?;
        bundle.verify_p01_artifact()?;
        let manifest = bundle.manifest;
        for (name, module) in &manifest.modules {
            let grants = self.module_grants(&module.wasm_digest)?;
            if !module
                .operations
                .iter()
                .all(|op| grants.contains(&format!("{name}.{op}")))
            {
                return Err(failure(
                    TransformFailureKind::CapabilityDenied,
                    "declared module operation not granted",
                ));
            }
        }
        Ok(manifest)
    }
}

impl Transform for GraphemeTransform {
    fn invoke(&self, input: TransformInvocation) -> Result<Value, TransformFailure> {
        let envelope = InvocationEnvelope {
            schema_version: 1,
            tenant: &input.tenant,
            integration: &input.integration,
            plan_revision: &input.revision.0,
            record_id: &input.record_id,
            payload: &input.payload,
        };
        let bytes =
            serde_json::to_vec(&envelope).map_err(|_| permanent("invalid input envelope"))?;
        if bytes.len() > self.limits.max_input_bytes {
            return Err(permanent("input envelope exceeds limit"));
        }
        let envelope: Value =
            serde_json::from_slice(&bytes).map_err(|_| permanent("invalid input envelope"))?;
        let bundle = self.store.load(&input.transform)?;
        self.verify_trust(&bundle.manifest)?;

        // SDK accepts paths, not verified in-memory bytes. Snapshot the already
        // verified bytes into a private invocation directory before binding them.
        // Keep snapshots outside the immutable store so read-only mounts work.
        // No shared mutable path/cache can silently select another generation.
        let staging = tempfile::Builder::new()
            .prefix("invoke-")
            .tempdir()
            .map_err(storage)?;
        let mut bindings = Vec::new();
        let mut allowed = Vec::new();
        for (name, spec) in &bundle.manifest.modules {
            let path = staging.path().join(format!("{name}.wasm"));
            fs::write(&path, &bundle.modules[name]).map_err(storage)?;
            let grants = self.module_grants(&spec.wasm_digest)?;
            for op in &spec.operations {
                let cap = format!("{name}.{op}");
                if grants.contains(&cap) {
                    allowed.push(Capability(cap));
                }
            }
            bindings.push((name.clone(), spec.operations.clone(), path));
        }
        if allowed.is_empty() {
            // Grapheme treats [] as unrestricted. This deliberately impossible
            // capability keeps the runtime allow-list fail-closed.
            allowed.push(Capability(String::new()));
        }
        let engine = GraphemeEngine::builder()
            .with_verify_integrity(true)
            .with_stream_step_output(false)
            .with_trace_policy(TracePolicy {
                max_pipeline_steps: 0,
                max_string_bytes: 0,
                projection: TraceProjection::Minimal,
            })
            .with_capability_policy(CapabilityPolicy {
                allowed,
                denied: Vec::new(),
            })
            .with_max_steps(Some(self.limits.max_steps))
            .with_max_call_depth(Some(self.limits.max_call_depth))
            .with_initial_state_current(envelope.clone())
            .with_entrypoint_args(json!({"input": envelope}))
            .with_host_factory(|| Box::new(NoNativeCapabilities))
            .configure_module_registry(|registry| {
                for (name, operations, path) in bindings {
                    registry.register_host_module(ModuleManifest {
                        module_id: name.clone(),
                        version: "bundle-v1".into(),
                        abi: ModuleAbi::WasixV1,
                        entrypoint: "_start".into(),
                        exported_ops: operations
                            .into_iter()
                            .map(|op| ExportedOp {
                                op,
                                input_schema_ref: None,
                                output_schema_ref: None,
                                effect: EffectKind::Pure,
                            })
                            .collect(),
                        required_capabilities: Vec::new(),
                        // Metadata only in the pinned backend; NOT enforced quotas.
                        limits: ResourceLimits {
                            max_cpu_ms: 1000,
                            max_memory_mb: 32,
                            max_io_bytes: self.limits.max_output_bytes as u64,
                            max_network_calls: 0,
                        },
                    });
                    registry.set_wasm_path(&name, path);
                }
            })
            .build();
        let result = engine
            .execute_artifact(&bundle.artifact)
            .map_err(|_| permanent("Grapheme execution failed"))?;
        match result.execution.outcome {
            ExecutionOutcome::Succeeded => {
                let output = result
                    .final_state
                    .get("current")
                    .cloned()
                    .ok_or_else(|| permanent("Grapheme returned no JSON output"))?;
                if serde_json::to_vec(&output)
                    .map_err(|_| permanent("invalid JSON output"))?
                    .len()
                    > self.limits.max_output_bytes
                {
                    return Err(permanent("output exceeds limit"));
                }
                let envelope: CapabilityEnvelope = serde_json::from_value(output)
                    .map_err(|_| permanent("invalid capability result envelope"))?;
                if !envelope.error.is_null() {
                    return Err(permanent("portable capability reported failure"));
                }
                Ok(envelope.data)
            }
            ExecutionOutcome::RetryableFailure => Err(failure(
                TransformFailureKind::Retryable,
                "transform reported retryable failure",
            )),
            ExecutionOutcome::FatalFailure => {
                let denied = result
                    .final_state
                    .get("errors")
                    .and_then(Value::as_array)
                    .is_some_and(|errors| {
                        errors.iter().any(|error| {
                            matches!(
                                error.get("code").and_then(Value::as_str),
                                Some("CAPABILITY_DENIED" | "POLICY_DENIED")
                            )
                        })
                    });
                if denied {
                    Err(failure(
                        TransformFailureKind::CapabilityDenied,
                        "transform capability denied",
                    ))
                } else {
                    Err(permanent("transform reported permanent failure"))
                }
            }
        }
    }
}

struct NoNativeCapabilities;
impl CapabilityHost for NoNativeCapabilities {
    fn call(&mut self, _: &CapabilityCall) -> Result<Value, HostCallError> {
        Err(HostCallError::Fatal(
            "native capability fallback disabled".into(),
        ))
    }
}
