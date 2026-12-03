//! Local feasibility probe for loading the existing remote Rust SDK through an
//! FFI boundary. The caller cannot open a database or obtain owner authority.
use std::{
    ffi::{CString, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr, slice,
    time::Duration,
};

use relay_client::agent::AgentClient;
use serde_json::{Value, json};

const MAX_REQUEST: usize = 512 * 1024;

/// Perform one authenticated HTTP discovery or tool call.
///
/// # Safety
///
/// `data` must point to `len` readable bytes until this function returns.
/// Release the returned string with `relaydb_probe_free` on this same library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn relaydb_probe_json(data: *const u8, len: usize) -> *mut c_char {
    let result = catch_unwind(AssertUnwindSafe(|| {
        if data.is_null() || len == 0 || len > MAX_REQUEST {
            return json!({"error":{"code":"INVALID_ARGUMENTS","status":0}});
        }
        // SAFETY: The caller owns the readable input buffer for this call.
        let incoming = unsafe { slice::from_raw_parts(data, len) };
        let Ok(request) = serde_json::from_slice::<Value>(incoming) else {
            return json!({"error":{"code":"INVALID_ARGUMENTS","status":0}});
        };
        request_json(&request)
    }))
    .unwrap_or_else(|_| json!({"error":{"code":"BRIDGE_FAILURE","status":0}}));
    CString::new(result.to_string()).map_or(ptr::null_mut(), CString::into_raw)
}

/// Release a result returned from `relaydb_probe_json`.
///
/// # Safety
///
/// The pointer must be null or the original, unmodified live allocation from
/// this library. Release each allocation exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn relaydb_probe_free(result: *mut c_char) {
    if !result.is_null() {
        // SAFETY: This takes ownership of the allocation returned by this library.
        drop(unsafe { CString::from_raw(result) });
    }
}

fn request_json(request: &Value) -> Value {
    let (Some(endpoint), Some(credential)) =
        (request["endpoint"].as_str(), request["credential"].as_str())
    else {
        return json!({"error":{"code":"INVALID_ARGUMENTS","status":0}});
    };
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return json!({"error":{"code":"BRIDGE_FAILURE","status":0}});
    };
    let result = runtime.block_on(async {
        let client = AgentClient::new(endpoint, Duration::from_secs(5))?;
        if let Some(tool) = request["tool"].as_str() {
            client
                .call(credential, tool, request["arguments"].clone())
                .await
        } else {
            client.capabilities(credential).await
        }
    });
    match result {
        Ok(value) => json!({"value":value}),
        Err(error) => json!({"error":{"code":error.code,"status":error.status}}),
    }
}
