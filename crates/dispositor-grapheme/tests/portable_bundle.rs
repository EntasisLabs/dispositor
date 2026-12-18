//! Runs the shipped artifact closure (not a rebuilt substitute) through the real adapter.
use dispositor_core::{
    PlanRevision, ResolvedTransform, Transform, TransformFailureKind, TransformInvocation,
};
use dispositor_grapheme::{BundleStore, GraphemeTransform, ModuleBytes, sha256};
use serde_json::json;
use std::{fs, path::Path};

const SCRIPT: &str = include_str!("../fixtures/normalize-a.gr");
const ARTIFACT: &[u8] = include_bytes!("../fixtures/p02/normalize.artifact.json");
const RUST_MANIFEST: &[u8] = include_bytes!("../fixtures/p02/rust.manifest.json");
const C_MANIFEST: &[u8] = include_bytes!("../fixtures/p02/c.manifest.json");
const RUST_WASM: &[u8] = include_bytes!("../fixtures/normalize-a.wasm");
const C_WASM: &[u8] = include_bytes!("../fixtures/p02/typed.wasm");
const ARTIFACT_HASH: &str =
    "sha256:ceb5ccf4a90e8354f5b5aad929fa3761fecfe57a8b412ec9db1e4751d4289d42";
const RUST_MANIFEST_HASH: &str =
    "sha256:486511d9e6eaafe2f25517647ea3786bd9e0ae945b823dfa840bcfc43216c793";
const C_MANIFEST_HASH: &str =
    "sha256:ff4672311295f74b8cff7115e9858eba8dfaf3c9c82d383c539a6c83ef5ae450";
const RUST_WASM_HASH: &str =
    "sha256:ede33e56364d7f4e21865a93a98bb38de275429aa7e8c761ba509f4e68ee8513";
const C_WASM_HASH: &str = "sha256:ab0e7883e6c58abd8d34a1ca18f702cc23ccdac68e94204e5045da4d139cd9bf";

fn path(root: &Path, hash: &str) -> std::path::PathBuf {
    root.join("blobs")
        .join(hash.strip_prefix("sha256:").unwrap())
}

#[test]
fn ships_and_executes_exact_rust_and_c_bundle_bytes() {
    let imported = tempfile::tempdir().unwrap();
    BundleStore::open(imported.path()).unwrap();
    let packed = tempfile::tempdir().unwrap();
    let publisher = BundleStore::open(packed.path()).unwrap();
    for (language, manifest, manifest_hash, wasm, wasm_hash, expected) in [
        (
            "rust",
            RUST_MANIFEST,
            RUST_MANIFEST_HASH,
            RUST_WASM,
            RUST_WASM_HASH,
            json!({"executed_by":"portable-wasm","integration":"portable","module_revision":"A",
                "name":"CAFÉ","plan_revision":"p02-fixture-v1","record_id":"fixture-7",
                "script_revision":"A","tenant":"fixture"}),
        ),
        (
            "c",
            C_MANIFEST,
            C_MANIFEST_HASH,
            C_WASM,
            C_WASM_HASH,
            json!({"flags":[true,null,7],"name":"café","toolchain":"c-clang"}),
        ),
    ] {
        let reference = ResolvedTransform {
            entrypoint: "Normalize".into(),
            artifact_digest: manifest_hash.into(),
        };
        let closure = [
            (ARTIFACT_HASH, ARTIFACT),
            (wasm_hash, wasm),
            (manifest_hash, manifest),
        ];
        for (hash, bytes) in closure {
            assert_eq!(sha256(bytes), hash);
            fs::write(path(imported.path(), hash), bytes).unwrap();
        }
        // Repack separately. Running the imported store cannot accidentally use
        // this host's freshly compiled artifact instead of the shipped bytes.
        let result = publisher
            .compile_and_publish(
                SCRIPT,
                "Normalize",
                [(
                    "core".into(),
                    ModuleBytes {
                        wasm: wasm.into(),
                        operations: ["echo".into()].into(),
                    },
                )]
                .into(),
            )
            .unwrap();
        assert_eq!(result, reference);
        for (hash, bytes) in closure {
            assert_eq!(fs::read(path(packed.path(), hash)).unwrap(), bytes);
        }
        let adapter = GraphemeTransform::with_trusted_modules(
            BundleStore::open_existing(imported.path()).unwrap(),
            [(wasm_hash.into(), ["core.echo".into()].into())].into(),
            Default::default(),
        )
        .unwrap();
        adapter.verify_pinned_wasm(&reference).unwrap();
        let mut invocation = TransformInvocation {
            tenant: "fixture".into(),
            integration: "portable".into(),
            revision: PlanRevision("p02-fixture-v1".into()),
            record_id: "fixture-7".into(),
            transform: reference,
            payload: json!({"flags":[true,null,7],"name":" café "}),
        };
        // Runtime must not create invocation snapshots inside the immutable store.
        #[cfg(unix)]
        let original_permissions = {
            use std::os::unix::fs::PermissionsExt;
            let original = fs::metadata(imported.path()).unwrap().permissions();
            fs::set_permissions(imported.path(), fs::Permissions::from_mode(0o555)).unwrap();
            original
        };
        let result = adapter.invoke(invocation.clone());
        #[cfg(unix)]
        fs::set_permissions(imported.path(), original_permissions).unwrap();
        let result = result.unwrap();
        assert_eq!(result, expected);
        println!(
            "p02 {language}: bundle={manifest_hash} artifact={ARTIFACT_HASH} wasm={wasm_hash} output={result}"
        );
        if language == "c" {
            invocation.payload["flags"][2] = json!("7");
            let error = adapter.invoke(invocation).unwrap_err();
            assert_eq!(error.kind, TransformFailureKind::Permanent);
            assert_eq!(error.message, "portable capability reported failure");
        }
    }
}

#[test]
fn publication_does_not_stage_a_wrong_abi() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    for (old, new) in [
        (b"_start".as_slice(), b"_other".as_slice()),
        (b"fd_write".as_slice(), b"fd_other".as_slice()),
        (
            b"wasi_snapshot_preview1".as_slice(),
            b"wasi_snapshot_preview2".as_slice(),
        ),
    ] {
        let mut wasm = C_WASM.to_vec();
        assert!(wasm.starts_with(b"\0asm\x01\0\0\0"));
        let offset = wasm.windows(old.len()).position(|w| w == old).unwrap();
        wasm[offset..offset + old.len()].copy_from_slice(new);
        let error = store
            .compile_and_publish(
                SCRIPT,
                "Normalize",
                [(
                    "core".into(),
                    ModuleBytes {
                        wasm,
                        operations: ["echo".into()].into(),
                    },
                )]
                .into(),
            )
            .unwrap_err();
        assert_eq!(error.kind, TransformFailureKind::Permanent);
        assert_eq!(
            error.message,
            "module does not implement the portable WASI preview 1 ABI"
        );
        assert_eq!(fs::read_dir(dir.path().join("blobs")).unwrap().count(), 0);
    }
}
