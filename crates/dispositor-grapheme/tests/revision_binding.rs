//! Real embedded SDK -> Grapheme WASIX backend -> portable WASI module.
//! No mock host, capability interceptor, CLI subprocess or native echo substitute.
use std::{collections::BTreeMap, fs, path::Path, process::Command};

use dispositor_core::{
    PlanRevision, ResolvedTransform, Transform, TransformFailureKind, TransformInvocation,
};
use dispositor_grapheme::{BundleStore, ExecutionLimits, GraphemeTransform, ModuleBytes, sha256};
use serde_json::{Value, json};

const SOURCE_A: &str = include_str!("../fixtures/normalize-a.gr");
const SOURCE_B: &str = include_str!("../fixtures/normalize-b.gr");
const WASM_A: &[u8] = include_bytes!("../fixtures/normalize-a.wasm");
const WASM_B: &[u8] = include_bytes!("../fixtures/normalize-b.wasm");

fn modules(wasm: &[u8]) -> BTreeMap<String, ModuleBytes> {
    BTreeMap::from([(
        "core".into(),
        ModuleBytes {
            wasm: wasm.into(),
            operations: ["echo".into()].into(),
        },
    )])
}

fn publish(store: &BundleStore, revision: &str) -> ResolvedTransform {
    let (source, wasm) = if revision == "A" {
        (SOURCE_A, WASM_A)
    } else {
        (SOURCE_B, WASM_B)
    };
    store
        .compile_and_publish(source, "Normalize", modules(wasm))
        .unwrap()
}

fn worker(store: BundleStore) -> GraphemeTransform {
    GraphemeTransform::new(
        store,
        ["core.echo".into()].into(),
        ExecutionLimits::default(),
    )
    .unwrap()
}

fn invocation(resolved: &ResolvedTransform, revision: &str) -> TransformInvocation {
    TransformInvocation {
        tenant: "fixture-tenant".into(),
        integration: "poll".into(),
        revision: PlanRevision(format!("plan-{revision}")),
        record_id: "record-42".into(),
        transform: resolved.clone(),
        payload: json!({"name": "  Ada λ  ", "secret": "DO-NOT-LOG"}),
    }
}

fn expected(revision: &str) -> Value {
    json!({
        "name": "ADA Λ", "tenant": "fixture-tenant", "integration": "poll",
        "record_id": "record-42", "plan_revision": format!("plan-{revision}"),
        "script_revision": revision, "module_revision": revision, "executed_by": "portable-wasm"
    })
}

fn blob(root: &Path, digest: &str) -> std::path::PathBuf {
    root.join("blobs")
        .join(digest.strip_prefix("sha256:").unwrap())
}

#[test]
fn fixture_bytes_have_pinned_digests() {
    assert_eq!(
        sha256(WASM_A),
        "sha256:ede33e56364d7f4e21865a93a98bb38de275429aa7e8c761ba509f4e68ee8513"
    );
    assert_eq!(
        sha256(WASM_B),
        "sha256:daa7fad2c5c55fb60fe80c2e42d118539bf5c1d9b2eeb08fd6f3e8affe1de897"
    );
    assert_ne!(sha256(WASM_A), sha256(WASM_B));
}

#[test]
fn invokes_real_portable_capability_with_typed_json() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let a = publish(&store, "A");
    let manifest = store.verify(&a).unwrap();
    assert_eq!(manifest.modules["core"].wasm_digest, sha256(WASM_A));
    assert_eq!(
        worker(store).invoke(invocation(&a, "A")).unwrap(),
        expected("A")
    );
    // Per-invocation private staging is dropped after success.
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn a_survives_b_activation_and_a_fresh_worker_process() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let queued_a = publish(&store, "A");
    assert_eq!(
        worker(store.clone())
            .invoke(invocation(&queued_a, "A"))
            .unwrap(),
        expected("A")
    );
    let active_b = publish(&store, "B");
    assert_ne!(queued_a.artifact_digest, active_b.artifact_digest);
    assert_ne!(
        store.verify(&queued_a).unwrap().artifact_digest,
        store.verify(&active_b).unwrap().artifact_digest
    );
    assert_eq!(
        worker(store.clone())
            .invoke(invocation(&active_b, "B"))
            .unwrap(),
        expected("B")
    );
    assert_eq!(
        worker(store.clone())
            .invoke(invocation(&queued_a, "A"))
            .unwrap(),
        expected("A")
    );
    // Host activation is outside this crate. Emulate its durable queued A / new B
    // references, then launch an actual new OS process with no engine/module cache.
    let refs = json!([
        {"entrypoint": queued_a.entrypoint, "artifact_digest": queued_a.artifact_digest, "revision": "A"},
        {"entrypoint": active_b.entrypoint, "artifact_digest": active_b.artifact_digest, "revision": "B"},
    ]);
    fs::write(
        dir.path().join("jobs.json"),
        serde_json::to_vec(&refs).unwrap(),
    )
    .unwrap();
    drop(store);
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "fresh_worker_entrypoint",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("DISPOSITOR_FIXTURE_RESTART_ROOT", dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "fresh worker failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let results: Value =
        serde_json::from_slice(&fs::read(dir.path().join("results.json")).unwrap()).unwrap();
    assert_eq!(results, json!([expected("A"), expected("B")]));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("DO-NOT-LOG"));
}

#[test]
fn fresh_worker_entrypoint() {
    let Some(root) = std::env::var_os("DISPOSITOR_FIXTURE_RESTART_ROOT") else {
        return;
    };
    let root = Path::new(&root);
    let refs: Vec<Value> =
        serde_json::from_slice(&fs::read(root.join("jobs.json")).unwrap()).unwrap();
    let transform = worker(BundleStore::open(root).unwrap());
    let mut results = Vec::new();
    for item in refs {
        let resolved = ResolvedTransform {
            entrypoint: item["entrypoint"].as_str().unwrap().into(),
            artifact_digest: item["artifact_digest"].as_str().unwrap().into(),
        };
        results.push(
            transform
                .invoke(invocation(&resolved, item["revision"].as_str().unwrap()))
                .unwrap(),
        );
    }
    fs::write(
        root.join("results.json"),
        serde_json::to_vec(&results).unwrap(),
    )
    .unwrap();
}

#[test]
fn empty_or_unrelated_grants_deny_capability_in_grapheme() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let a = publish(&store, "A");
    for grants in [Default::default(), ["http.get".into()].into()] {
        let transform =
            GraphemeTransform::new(store.clone(), grants, ExecutionLimits::default()).unwrap();
        let failure = transform.invoke(invocation(&a, "A")).unwrap_err();
        assert_eq!(failure.kind, TransformFailureKind::CapabilityDenied);
        assert_eq!(failure.message, "transform capability denied");
    }
    // Failure paths clean their private snapshots too.
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn missing_revision_never_falls_back_to_b_or_latest() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let a = publish(&store, "A");
    let b = publish(&store, "B");
    fs::remove_file(blob(dir.path(), &a.artifact_digest)).unwrap();
    let fresh = worker(BundleStore::open(dir.path()).unwrap());
    assert_eq!(
        fresh.invoke(invocation(&a, "A")).unwrap_err().kind,
        TransformFailureKind::MissingRevision
    );
    assert_eq!(fresh.invoke(invocation(&b, "B")).unwrap(), expected("B"));
}

#[test]
fn missing_or_tampered_manifest_artifact_and_module_are_explicit() {
    for component in ["manifest", "artifact", "module"] {
        for tampered in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = BundleStore::open(dir.path()).unwrap();
            let a = publish(&store, "A");
            let manifest = store.verify(&a).unwrap();
            let digest = match component {
                "manifest" => &a.artifact_digest,
                "artifact" => &manifest.artifact_digest,
                _ => &manifest.modules["core"].wasm_digest,
            };
            let path = blob(dir.path(), digest);
            if tampered {
                fs::write(path, b"tampered DO-NOT-LOG").unwrap();
            } else {
                fs::remove_file(path).unwrap();
            }
            let failure = worker(BundleStore::open(dir.path()).unwrap())
                .invoke(invocation(&a, "A"))
                .unwrap_err();
            assert_eq!(
                failure.kind,
                TransformFailureKind::MissingRevision,
                "{component}/{tampered}"
            );
            assert!(!failure.message.contains("DO-NOT-LOG"));
        }
    }
}

#[test]
fn invalid_activation_does_not_replace_retained_reference() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let active_a = publish(&store, "A");
    let error = store
        .compile_and_publish("not valid DO-NOT-LOG", "Normalize", modules(WASM_B))
        .unwrap_err();
    assert_eq!(error.kind, TransformFailureKind::Permanent);
    assert!(!error.message.contains("DO-NOT-LOG"));
    assert_eq!(
        worker(store).invoke(invocation(&active_a, "A")).unwrap(),
        expected("A")
    );
}

#[test]
fn entrypoint_and_binding_validation_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    assert_eq!(
        store
            .compile_and_publish(SOURCE_A, "NotNormalize", modules(WASM_A))
            .unwrap_err()
            .kind,
        TransformFailureKind::Permanent
    );
    assert_eq!(
        store
            .compile_and_publish(SOURCE_A, "Normalize", BTreeMap::new())
            .unwrap_err()
            .kind,
        TransformFailureKind::Permanent
    );
    let a = publish(&store, "A");
    let wrong = ResolvedTransform {
        entrypoint: "Other".into(),
        ..a.clone()
    };
    assert_eq!(
        worker(store.clone())
            .invoke(invocation(&wrong, "A"))
            .unwrap_err()
            .kind,
        TransformFailureKind::Permanent
    );
    let traversal = ResolvedTransform {
        artifact_digest: "sha256:../../secret".into(),
        ..a
    };
    assert_eq!(
        worker(store)
            .invoke(invocation(&traversal, "A"))
            .unwrap_err()
            .kind,
        TransformFailureKind::MissingRevision
    );
}

#[test]
fn bounds_and_failure_diagnostics_do_not_echo_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let a = publish(&store, "A");
    for limits in [
        ExecutionLimits {
            max_input_bytes: 16,
            ..Default::default()
        },
        ExecutionLimits {
            max_output_bytes: 16,
            ..Default::default()
        },
    ] {
        let transform =
            GraphemeTransform::new(store.clone(), ["core.echo".into()].into(), limits).unwrap();
        let error = transform.invoke(invocation(&a, "A")).unwrap_err();
        assert_eq!(error.kind, TransformFailureKind::Permanent);
        assert!(!error.message.contains("DO-NOT-LOG"));
    }
}

#[test]
fn packaging_is_deterministic_and_exposes_exact_digest_closure() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    for revision in ["A", "B"] {
        let resolved = publish(&store, revision);
        assert_eq!(resolved, publish(&store, revision));
        let manifest = store.verify(&resolved).unwrap();
        println!(
            "fixture-{revision}: manifest={} artifact={} wasm={}",
            resolved.artifact_digest,
            manifest.artifact_digest,
            manifest.modules["core"].wasm_digest
        );
    }
}

#[test]
fn canonical_module_error_is_not_a_successful_payload() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let a = publish(&store, "A");
    let mut input = invocation(&a, "A");
    input.payload = json!({"fail": true});
    let error = worker(store).invoke(input).unwrap_err();
    assert_eq!(error.kind, TransformFailureKind::Permanent);
    assert_eq!(error.message, "portable capability reported failure");
    assert!(!error.message.contains("DO-NOT-LOG"));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn existing_corrupt_blob_is_not_accepted_or_silently_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let a = publish(&store, "A");
    let manifest = store.verify(&a).unwrap();
    let path = blob(dir.path(), &manifest.modules["core"].wasm_digest);
    fs::write(&path, b"corrupt-existing-blob").unwrap();
    let error = store
        .compile_and_publish(SOURCE_A, "Normalize", modules(WASM_A))
        .unwrap_err();
    assert_eq!(error.kind, TransformFailureKind::MissingRevision);
    assert_eq!(fs::read(path).unwrap(), b"corrupt-existing-blob");
}

#[test]
fn concurrent_publication_is_atomic_and_no_clobber() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let references = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| publish(&store, "A")))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(references.iter().all(|r| r == &references[0]));
    store.verify(&references[0]).unwrap();
    assert_eq!(fs::read_dir(dir.path().join("blobs")).unwrap().count(), 3);
}

#[test]
fn mir_steps_are_bounded_between_capability_calls() {
    let dir = tempfile::tempdir().unwrap();
    let store = BundleStore::open(dir.path()).unwrap();
    let source = SOURCE_A.replace(
        "core.echo(message: \"A\")",
        "core.echo(message: \"A\") |> core.echo(message: \"A\")",
    );
    let resolved = store
        .compile_and_publish(&source, "Normalize", modules(WASM_A))
        .unwrap();
    let transform = GraphemeTransform::new(
        store,
        ["core.echo".into()].into(),
        ExecutionLimits {
            max_steps: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let error = transform.invoke(invocation(&resolved, "A")).unwrap_err();
    assert_eq!(error.kind, TransformFailureKind::Permanent);
}
