#[test]
fn signed_webhook_through_tls_terminator() {
    let output = std::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/signed_ingress.py"
        ))
        .arg(env!("CARGO_BIN_EXE_dispositord"))
        .output()
        .expect("Python 3 required for TLS fixture");
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    print!("{}", String::from_utf8_lossy(&output.stdout));
}
