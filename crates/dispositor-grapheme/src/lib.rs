//! Revision-bound, headless Grapheme transforms. No queue, transports or credentials.
//!
//! `ResolvedTransform::artifact_digest` addresses a **bundle manifest**, not a source
//! name or the SDK's MIR hash. Retain its content-addressed blobs for queued work.
//! Every invocation re-verifies them, including on a newly constructed worker.
//! See the crate README for the trust boundary and upstream WASM resource-limit gap.

pub use dispositor_core as contracts;

mod abi;
mod bundle;
mod transform;

pub use bundle::{BundleManifest, BundleStore, ModuleBytes, PortableModule, sha256};
pub use transform::{ExecutionLimits, GraphemeTransform};

pub const GRAPHEME_REVISION: &str = "dadc80fe6435b5c05cbd1d38ccfd736929156738";
