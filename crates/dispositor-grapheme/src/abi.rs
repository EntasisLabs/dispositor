//! Structural preflight for the trusted v1 WASI command profile. This is not
//! Wasmer linking, a purity proof, or a resource/sandbox policy.
use dispositor_core::TransformFailure;
use wasmparser::{ExternalKind, Parser, Payload, TypeRef, ValType, Validator};

use crate::bundle::{MAX_BLOB, permanent};

pub(crate) fn validate_wasm(bytes: &[u8]) -> Result<(), TransformFailure> {
    let incompatible = || permanent("module does not implement the portable WASI preview 1 ABI");
    if bytes.len() > MAX_BLOB || !bytes.starts_with(b"\0asm\x01\0\0\0") {
        return Err(incompatible());
    }
    let types = Validator::new()
        .validate_all(bytes)
        .map_err(|_| incompatible())?;
    let types = types.as_ref();
    let (mut entry, mut memory, mut stdout) = (false, false, false);
    for payload in Parser::new(0).parse_all(bytes) {
        match payload.map_err(|_| incompatible())? {
            Payload::ImportSection(imports) => {
                use ValType::{I32, I64};
                for import in imports.into_imports() {
                    let import = import.map_err(|_| incompatible())?;
                    let TypeRef::Func(index) = import.ty else {
                        return Err(incompatible());
                    };
                    if import.module != "wasi_snapshot_preview1" {
                        return Err(incompatible());
                    }
                    let (params, results): (&[ValType], &[ValType]) = match import.name {
                        "fd_write" | "fd_read" => (&[I32, I32, I32, I32], &[I32]),
                        "environ_get" | "environ_sizes_get" => (&[I32, I32], &[I32]),
                        "clock_time_get" => (&[I32, I64, I32], &[I32]),
                        "proc_exit" => (&[I32], &[]),
                        _ => return Err(incompatible()),
                    };
                    let ty = types[types.core_type_at_in_module(index)].unwrap_func();
                    if ty.params() != params || ty.results() != results {
                        return Err(incompatible());
                    }
                    stdout |= import.name == "fd_write";
                }
            }
            Payload::ExportSection(exports) => {
                for export in exports {
                    let export = export.map_err(|_| incompatible())?;
                    match (export.name, export.kind) {
                        ("_start", ExternalKind::Func) => {
                            let ty = types[types.core_function_at(export.index)].unwrap_func();
                            entry = ty.params().is_empty() && ty.results().is_empty();
                        }
                        ("memory", ExternalKind::Memory) => {
                            let ty = types.memory_at(export.index);
                            memory = !ty.memory64 && !ty.shared;
                        }
                        _ => {}
                    }
                }
            }
            Payload::StartSection { .. } => return Err(incompatible()),
            _ => {}
        }
    }
    if !entry || !memory || !stdout {
        return Err(incompatible());
    }
    Ok(())
}
