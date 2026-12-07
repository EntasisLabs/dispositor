use dispositor::{NativeEcho, Options, Sdk, contracts::ResolvedTransform};
use serde_json::{Value, json};
use std::{
    process::{Command, Output},
    sync::Arc,
};

fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_dispositord"))
        .args(args)
        .output()
        .unwrap()
}

fn output(result: Output) -> Value {
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(!String::from_utf8_lossy(&result.stdout).contains("DO-NOT-ECHO"));
    serde_json::from_slice(&result.stdout).unwrap()
}

#[tokio::test]
async fn operator_cli_requires_offline_and_duplicate_acknowledgement() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ops.db");
    let db = file.to_str().unwrap();
    let missing = cli(&["ops", "inspect", db]);
    assert!(!missing.status.success());
    assert!(!file.exists());
    let sdk = Sdk::open(db, Options::default()).unwrap();
    sdk.register_transform(
        ResolvedTransform {
            entrypoint: "echo".into(),
            artifact_digest: "native-fixture".into(),
        },
        Arc::new(NativeEcho),
    )
    .unwrap();
    let plan = sdk
        .activate_yaml(
            r#"
version: 1
tenant: fixture
integration: sample
webhook: true
transform: {entrypoint: echo, artifact_digest: native-fixture}
destinations: [{id: sink, url: 'http://127.0.0.1:1/DO-NOT-ECHO'}]
"#,
        )
        .await
        .unwrap();
    let revision = &plan.revision().0;
    let job = sdk
        .submit(
            "fixture",
            "sample",
            "event",
            "DO-NOT-ECHO",
            json!({"secret":"DO-NOT-ECHO"}),
        )
        .await
        .unwrap();
    let owning_clone = sdk.clone();
    drop(sdk);
    let busy = cli(&["ops", "cancel", db, &job, "--offline"]);
    assert!(!busy.status.success());
    assert!(!String::from_utf8_lossy(&busy.stderr).contains(db));
    assert!(Sdk::open(db, Options::default()).is_err());
    assert_eq!(
        output(cli(&["ops", "inspect", db, "--run", &job]))["jobs"][0]["state"],
        "Enqueued"
    );
    drop(owning_clone); // only now is the exclusive owner gone
    assert!(!cli(&["ops", "cancel", db, &job]).status.success());
    assert_eq!(
        output(cli(&["ops", "inspect", db, "--run", &job, "--limit", "1"]))["jobs"][0]["state"],
        "Enqueued"
    );
    assert_eq!(
        output(cli(&["ops", "cancel", db, &job, "--offline"]))["canceled"],
        true
    );
    let unacknowledged = cli(&[
        "ops",
        "replay-webhook",
        db,
        &job,
        revision,
        "DO-NOT-ECHO",
        "--offline",
    ]);
    assert!(!unacknowledged.status.success());
    assert!(!String::from_utf8_lossy(&unacknowledged.stderr).contains("DO-NOT-ECHO"));
    let replay = output(cli(&[
        "ops",
        "replay-webhook",
        db,
        &job,
        revision,
        "DO-NOT-ECHO",
        "--offline",
        "--ack-duplicates",
    ]));
    assert_ne!(replay["run"], job);
    let view = output(cli(&[
        "ops",
        "inspect",
        db,
        "--run",
        replay["run"].as_str().unwrap(),
    ]));
    assert_eq!(view["jobs"][0]["causation"], job);
    assert_eq!(view["jobs"][0]["revision"], revision.as_str());
    assert_eq!(output(cli(&["ops", "dead-letters", db]))["jobs"], json!([]));
}
