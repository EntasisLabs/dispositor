//! WASI Preview 1 capability for the example bundle. The Grapheme query builds
//! `value`; this guest only returns it unchanged using the bundle response ABI.
use serde_json::{Value, json};
use std::io::{Read, Write};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut bytes = Vec::new();
    std::io::stdin()
        .take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    let request: Value = serde_json::from_slice(&bytes)?;
    let response = match request["args"].get("value") {
        Some(value) if request["module"] == "projection" && request["op"] == "emit" => {
            json!({"data": value, "meta": {}, "error": null})
        }
        _ => json!({"data": null, "meta": {}, "error": "expected projection.emit(value)"}),
    };
    std::io::stdout().write_all(&serde_json::to_vec(&response)?)?;
    Ok(())
}
