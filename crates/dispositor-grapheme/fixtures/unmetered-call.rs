//! Minimal upstream execution-limit gap reproducer. DO NOT execute without an
//! external kill mechanism; intentionally loops inside a single WASI call.
//! Compile only, if needed: rustc --edition 2024 --target wasm32-wasip1 this-file.rs
fn main() {
    loop {
        std::hint::spin_loop();
    }
}
