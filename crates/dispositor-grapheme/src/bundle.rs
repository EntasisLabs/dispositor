use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
};

use dispositor_core::{ResolvedTransform, TransformFailure, TransformFailureKind};
use grapheme_artifact::{ArtifactEnvelope, MirFunctionKind, MirInst};
use grapheme_sdk::GraphemeEngine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::GRAPHEME_REVISION;

pub(crate) const MAX_BLOB: usize = 16 * 1024 * 1024;
const MAX_MANIFEST: usize = 64 * 1024;

pub fn sha256(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortableModule {
    pub wasm_digest: String,
    /// Exact operation names exported by this reviewed pure WASI module.
    pub operations: BTreeSet<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BundleManifest {
    pub schema_version: u32,
    pub grapheme_revision: String,
    pub entrypoint: String,
    pub artifact_digest: String,
    pub modules: BTreeMap<String, PortableModule>,
}

/// Packaging input, not an operator capability grant.
pub struct ModuleBytes {
    pub wasm: Vec<u8>,
    pub operations: BTreeSet<String>,
}

/// Small immutable blob repository; not an activation registry or module manager.
/// The host persists `ResolvedTransform` in each plan/job and owns retention.
#[derive(Clone, Debug)]
pub struct BundleStore {
    pub(crate) root: PathBuf,
}

pub(crate) struct VerifiedBundle {
    pub manifest: BundleManifest,
    pub artifact: ArtifactEnvelope,
    pub modules: BTreeMap<String, Vec<u8>>,
}

impl BundleStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, TransformFailure> {
        fs::create_dir_all(root.as_ref()).map_err(storage)?;
        let root = fs::canonicalize(root.as_ref()).map_err(storage)?;
        fs::create_dir_all(root.join("blobs")).map_err(storage)?;
        Ok(Self { root })
    }

    /// Open an existing store without creating files or directories.
    pub fn open_existing(root: impl AsRef<Path>) -> Result<Self, TransformFailure> {
        let root = fs::canonicalize(root.as_ref()).map_err(storage)?;
        if !root.join("blobs").is_dir() {
            return Err(missing("missing bundle store"));
        }
        Ok(Self { root })
    }

    /// Compile with the pinned headless SDK and publish the manifest **last**.
    /// On failure the host must leave its previous active plan unchanged.
    pub fn compile_and_publish(
        &self,
        source: &str,
        entrypoint: &str,
        modules: BTreeMap<String, ModuleBytes>,
    ) -> Result<ResolvedTransform, TransformFailure> {
        if source.len() > MAX_BLOB || modules.len() > 32 {
            return Err(permanent("bundle exceeds packaging limits"));
        }
        let artifact = GraphemeEngine::builder()
            .build()
            .compile_artifact(source)
            .map_err(|_| permanent("Grapheme compilation failed"))?;
        let artifact_bytes = serde_json::to_vec(&artifact)
            .map_err(|_| permanent("artifact serialization failed"))?;
        let mut manifest = BundleManifest {
            schema_version: 1,
            grapheme_revision: GRAPHEME_REVISION.into(),
            entrypoint: entrypoint.into(),
            artifact_digest: sha256(&artifact_bytes),
            modules: BTreeMap::new(),
        };
        if modules
            .values()
            .map(|module| module.wasm.len())
            .sum::<usize>()
            > MAX_BLOB
        {
            return Err(permanent("bundle module bytes exceed limit"));
        }
        for (name, module) in &modules {
            validate_wasm(&module.wasm)?;
            manifest.modules.insert(
                name.clone(),
                PortableModule {
                    wasm_digest: sha256(&module.wasm),
                    operations: module.operations.clone(),
                },
            );
        }
        validate_contract(&manifest, &artifact)?;
        self.put(&artifact_bytes)?;
        for module in modules.values() {
            self.put(&module.wasm)?;
        }
        let bytes = serde_json::to_vec(&manifest)
            .map_err(|_| permanent("manifest serialization failed"))?;
        if bytes.len() > MAX_MANIFEST {
            return Err(permanent("manifest exceeds packaging limits"));
        }
        let resolved = ResolvedTransform {
            entrypoint: entrypoint.into(),
            artifact_digest: self.put(&bytes)?,
        };
        // Do not return a published reference until its entire closure verifies.
        self.verify(&resolved)?;
        Ok(resolved)
    }

    /// Verify a resolved bundle without executing it (activation/startup preflight).
    pub fn verify(&self, resolved: &ResolvedTransform) -> Result<BundleManifest, TransformFailure> {
        Ok(self.load(resolved)?.manifest)
    }

    pub(crate) fn load(
        &self,
        resolved: &ResolvedTransform,
    ) -> Result<VerifiedBundle, TransformFailure> {
        let bytes = self.read(&resolved.artifact_digest, MAX_MANIFEST)?;
        let manifest: BundleManifest =
            serde_json::from_slice(&bytes).map_err(|_| missing("invalid bundle manifest"))?;
        if manifest.entrypoint != resolved.entrypoint {
            return Err(permanent("resolved entrypoint does not match bundle"));
        }
        let bytes = self.read(&manifest.artifact_digest, MAX_BLOB)?;
        let artifact: ArtifactEnvelope =
            serde_json::from_slice(&bytes).map_err(|_| permanent("invalid Grapheme artifact"))?;
        validate_contract(&manifest, &artifact)?;
        let mut modules = BTreeMap::new();
        let mut remaining = MAX_BLOB;
        for (name, module) in &manifest.modules {
            let bytes = self.read(&module.wasm_digest, remaining)?;
            remaining -= bytes.len();
            validate_wasm(&bytes)?;
            modules.insert(name.clone(), bytes);
        }
        Ok(VerifiedBundle {
            manifest,
            artifact,
            modules,
        })
    }

    fn path(&self, digest: &str) -> Result<PathBuf, TransformFailure> {
        let hex = digest
            .strip_prefix("sha256:")
            .filter(|v| {
                v.len() == 64
                    && v.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or_else(|| missing("invalid revision digest"))?;
        Ok(self.root.join("blobs").join(hex))
    }

    fn read(&self, digest: &str, limit: usize) -> Result<Vec<u8>, TransformFailure> {
        let path = self.path(digest)?;
        let metadata = fs::symlink_metadata(&path).map_err(storage)?;
        if !metadata.file_type().is_file() || metadata.len() > limit as u64 {
            return Err(missing("invalid revision blob"));
        }
        let mut bytes = Vec::new();
        fs::File::open(path)
            .map_err(storage)?
            .take(limit as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(storage)?;
        if bytes.len() > limit || sha256(&bytes) != digest {
            return Err(missing("revision blob digest mismatch"));
        }
        Ok(bytes)
    }

    fn put(&self, bytes: &[u8]) -> Result<String, TransformFailure> {
        if bytes.len() > MAX_BLOB {
            return Err(permanent("blob exceeds packaging limits"));
        }
        let digest = sha256(bytes);
        let path = self.path(&digest)?;
        // Same-directory atomic no-clobber publication: concurrent readers never
        // observe a partially written final blob. A crash can leave only an
        // unreferenced temporary file until the fully synced manifest is published.
        let mut pending =
            tempfile::NamedTempFile::new_in(self.root.join("blobs")).map_err(storage)?;
        pending.write_all(bytes).map_err(storage)?;
        pending.as_file().sync_all().map_err(storage)?;
        match pending.persist_noclobber(path) {
            Ok(_) => {}
            Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                self.read(&digest, MAX_BLOB)?;
            }
            Err(error) => return Err(storage(error.error)),
        }
        fs::File::open(self.root.join("blobs"))
            .map_err(storage)?
            .sync_all()
            .map_err(storage)?;
        Ok(digest)
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn validate_wasm(bytes: &[u8]) -> Result<(), TransformFailure> {
    if bytes.len() > MAX_BLOB || !bytes.starts_with(b"\0asm\x01\0\0\0") {
        return Err(permanent("module is not portable WebAssembly v1"));
    }
    Ok(())
}

impl VerifiedBundle {
    pub(crate) fn verify_p01_artifact(&self) -> Result<(), TransformFailure> {
        let artifact = &self.artifact;
        let mir = &artifact.payload.mir;
        let mir_bytes = serde_json::to_vec(mir).map_err(|_| permanent("invalid Grapheme MIR"))?;
        if artifact.payload.format != "grapheme.mir.v1"
            || artifact.integrity_hash != sha256(&mir_bytes)
            || !artifact
                .required_capabilities
                .iter()
                .all(|required| mir.capabilities.iter().any(|cap| &cap.0 == required))
        {
            return Err(permanent("invalid Grapheme artifact format or integrity"));
        }
        if !mir.functions[0]
            .blocks
            .iter()
            .flat_map(|b| &b.instructions)
            .any(|inst| matches!(inst, MirInst::Call { .. }))
        {
            return Err(permanent("entrypoint must declare a portable module call"));
        }
        Ok(())
    }
}

fn validate_contract(
    manifest: &BundleManifest,
    artifact: &ArtifactEnvelope,
) -> Result<(), TransformFailure> {
    let mir = &artifact.payload.mir;
    if manifest.schema_version != 1
        || manifest.grapheme_revision != GRAPHEME_REVISION
        || manifest.entrypoint != artifact.entrypoint
        || manifest.modules.len() > 32
    {
        return Err(permanent("unsupported bundle contract"));
    }
    // M1 is a single pure JSON query, not a workflow/store/task host.
    if mir.functions.len() != 1
        || !mir.stores.is_empty()
        || !mir.views.is_empty()
        || !mir.ui_glyphs.is_empty()
    {
        return Err(permanent("bundle must contain one pure JSON query"));
    }
    let function = &mir.functions[0];
    if !matches!(function.kind, MirFunctionKind::Query)
        || function.name != manifest.entrypoint
        || function.store.is_some()
        || function.params.len() != 1
        || function.params[0].name != "input"
        || function.params[0].type_name.as_deref() != Some("Any")
        || !function.params[0].required
    {
        return Err(permanent("entrypoint must be query Name($input: Any)"));
    }
    let mut bound = BTreeSet::new();
    for (name, module) in &manifest.modules {
        if !identifier(name) || module.operations.is_empty() || module.operations.len() > 64 {
            return Err(permanent("invalid explicit module binding"));
        }
        for op in &module.operations {
            if !identifier(op) {
                return Err(permanent("invalid explicit operation binding"));
            }
            bound.insert(format!("{name}.{op}"));
        }
    }
    // Check actual instructions, not only untrusted envelope capability metadata.
    // No implicit MIR/stdlib fallback is allowed, even for `core`.
    for block in &function.blocks {
        for instruction in &block.instructions {
            if let MirInst::Call {
                module,
                op,
                capability,
                ..
            } = instruction
            {
                let expected = format!("{}.{op}", module.as_deref().unwrap_or("core"));
                if expected != capability.0 || !bound.contains(&expected) {
                    return Err(permanent(
                        "capability lacks explicit portable module binding",
                    ));
                }
            }
        }
    }
    if artifact
        .required_capabilities
        .iter()
        .any(|cap| !bound.contains(cap))
        || mir.capabilities.iter().any(|cap| !bound.contains(&cap.0))
    {
        return Err(permanent(
            "artifact capability lacks explicit module binding",
        ));
    }
    Ok(())
}

pub(crate) fn failure(kind: TransformFailureKind, message: &str) -> TransformFailure {
    TransformFailure {
        kind,
        message: message.into(),
    }
}
pub(crate) fn permanent(message: &str) -> TransformFailure {
    failure(TransformFailureKind::Permanent, message)
}
pub(crate) fn missing(message: &str) -> TransformFailure {
    failure(TransformFailureKind::MissingRevision, message)
}
pub(crate) fn storage(error: std::io::Error) -> TransformFailure {
    if error.kind() == std::io::ErrorKind::NotFound {
        missing("required revision blob is missing")
    } else {
        failure(
            TransformFailureKind::Retryable,
            "bundle storage unavailable",
        )
    }
}
