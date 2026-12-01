use serde_json::Value;
use std::{path::PathBuf, process::Command};

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_dispositord"))
}

fn workspace() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn read_only_docket_cli_is_deterministic_and_distinct_from_m1() {
    let dir = tempfile::tempdir().unwrap();
    let path = workspace().join("examples/keryx/matrix.yaml");
    let invoke = |operation, extras: &[&str]| {
        let output = cli()
            .current_dir(dir.path())
            .env_clear()
            .args(["docket", operation])
            .arg(&path)
            .args(extras)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    let inspect: Value = serde_json::from_slice(&invoke("inspect", &[])).unwrap();
    assert_eq!(inspect["type"], "poller");
    assert_eq!(inspect["scheduler"]["queue"], "default");
    let validate: Value = serde_json::from_slice(&invoke("validate", &[])).unwrap();
    assert_eq!(validate, serde_json::json!({"valid": true}));
    let compiled = invoke("compile", &[]);
    assert_eq!(compiled, invoke("compile", &[]));
    let plan: Value = serde_json::from_slice(&compiled).unwrap();
    let preview: Value =
        serde_json::from_slice(&invoke("preview", &["2025-03-09T07:00:00Z"])).unwrap();
    assert_eq!(preview["revision"], plan["revision"]);
    assert_eq!(preview["jobs"].as_array().unwrap().len(), 3);
    assert!(dir.path().read_dir().unwrap().next().is_none());
    let compiled_path = dir.path().join("compiled.json");
    std::fs::write(&compiled_path, compiled).unwrap();
    for input in [&path, &compiled_path] {
        let db = dir.path().join("must-not-create.db");
        let output = cli()
            .env_clear()
            .arg("run-native-fixture")
            .arg(input)
            .arg(&db)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("unsupported capability"));
        assert!(!db.exists());
    }
    let m1 = cli()
        .arg("validate")
        .arg(workspace().join("examples/native-http.yaml"))
        .output()
        .unwrap();
    assert!(
        m1.status.success(),
        "{}",
        String::from_utf8_lossy(&m1.stderr)
    );
}

#[test]
fn schema_is_the_checked_in_snapshot_and_failures_are_nonzero() {
    let output = cli().args(["docket", "schema"]).output().unwrap();
    assert!(output.status.success());
    assert_eq!(
        output.stdout,
        std::fs::read(workspace().join("docs/schema/keryx-docket.schema.json")).unwrap()
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bad.yaml");
    let yaml =
        std::fs::read_to_string(workspace().join("examples/keryx/http-receiver.yaml")).unwrap();
    std::fs::write(&path, yaml.replace("1.0.0", "not-a-version")).unwrap();
    assert!(
        cli()
            .args(["docket", "inspect"])
            .arg(&path)
            .output()
            .unwrap()
            .status
            .success()
    );
    for op in ["validate", "compile"] {
        let output = cli().args(["docket", op]).arg(&path).output().unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("version"));
    }
}
