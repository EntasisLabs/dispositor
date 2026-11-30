//! Uses Grapheme's existing WASI JSON stdin/stdout capability ABI. No new ABI.
use serde_json::{Value, json};
use std::io::{Read, Write};

fn main() {
    let mut input = String::new();
    std::io::stdin()
        .take(1024 * 1024 + 4096)
        .read_to_string(&mut input)
        .unwrap();
    let request: Value = serde_json::from_str(&input).unwrap();
    assert_eq!(request["module"], "core");
    assert_eq!(request["op"], "echo");
    let envelope = &request["args"]["__input"];
    if envelope["payload"]["fail"] == true {
        let output = json!({"data": null, "meta": {"fixture": true}, "error": "DO-NOT-LOG"});
        std::io::stdout()
            .write_all(&serde_json::to_vec(&output).unwrap())
            .unwrap();
        return;
    }
    let name = envelope["payload"]["name"]
        .as_str()
        .unwrap_or("")
        .trim()
        .to_uppercase();
    let output = json!({
        "name": name,
        "record_id": envelope["record_id"],
        "tenant": envelope["tenant"],
        "integration": envelope["integration"],
        "plan_revision": envelope["plan_revision"],
        "script_revision": request["args"]["message"],
        "module_revision": if cfg!(feature = "revision-b") { "B" } else { "A" },
        "executed_by": "portable-wasm"
    });
    std::io::stdout()
        .write_all(&serde_json::to_vec(&output).unwrap())
        .unwrap();
}
