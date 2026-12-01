//! Trusted P09 fixture guest, using the existing WASI JSON stdio ABI.
use serde_json::{Value, json};
use std::io::Read;

fn main() {
    let mut input = String::new();
    std::io::stdin()
        .take(128 * 1024)
        .read_to_string(&mut input)
        .unwrap();
    let request: Value = serde_json::from_str(&input).unwrap();
    assert_eq!(
        (request["module"].as_str(), request["op"].as_str()),
        (Some("core"), Some("echo"))
    );
    let invocation = &request["args"]["__input"];
    let payload = &invocation["payload"];
    let artifact = if cfg!(feature = "revision-b") {
        "B"
    } else {
        "A"
    };
    let output = match payload["stage"].as_str() {
        Some("decide") => match payload["record"]["mode"].as_str() {
            Some("forward") => {
                json!({"action":"forward","output":{"mode":"direct","artifact":artifact}})
            }
            Some("guest_url") => {
                json!({"action":"fetch","url":"http://127.0.0.1:9","id":"x","mapped":{}})
            }
            _ => {
                json!({"action":"fetch","id":payload["record"]["lookup"],"mapped":{"decision_artifact":artifact}})
            }
        },
        Some("map") => {
            json!({"mapping_artifact":artifact,"decision":payload["mapped"],"child":payload["child"],"revision":invocation["plan_revision"]})
        }
        _ => panic!("invalid fixture stage"),
    };
    println!("{output}");
}
