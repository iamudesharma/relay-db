//! Versioned C bridge for the remote RelayDB SDK.
//!
//! Sessions own a credential and a reusable HTTP connection pool. All request
//! authorization and database operations remain on the authenticated server.
#![deny(unsafe_op_in_unsafe_fn)]

use std::{
    collections::HashMap,
    ffi::{CString, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr, slice,
    sync::{Arc, LazyLock, Mutex, OnceLock},
    time::Duration,
};

use relay_client::agent::{AgentClient, ApiError};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::runtime::{Builder, Runtime};

const ABI_VERSION: u32 = 1;
// Allow room for the local operation name and JSON wrapper around a full request.
const MAX_INPUT_BYTES: usize = 512 * 1024 + 256;
const MAX_CLIENTS: usize = 256;

struct Session {
    transport: AgentClient,
    credential: String,
}

#[derive(Default)]
struct Registry {
    next_id: u32,
    sessions: HashMap<u32, Arc<Session>>,
}

static SESSIONS: LazyLock<Mutex<Registry>> = LazyLock::new(|| Mutex::new(Registry::default()));

fn runtime() -> Result<&'static Runtime, ApiError> {
    static RUNTIME: OnceLock<Result<Runtime, ()>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("relaydb-sdk")
                .enable_all()
                .build()
                .map_err(|_| ())
        })
        .as_ref()
        .map_err(|()| local_error("BRIDGE_FAILURE"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Connect {
    endpoint: String,
    credential: String,
    timeout_ms: u64,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Capabilities {},
    Call { tool: String, arguments: Value },
}

fn local_error(code: &str) -> ApiError {
    ApiError {
        status: 0,
        code: code.into(),
    }
}

fn sessions() -> Result<std::sync::MutexGuard<'static, Registry>, ApiError> {
    SESSIONS.lock().map_err(|_| local_error("BRIDGE_FAILURE"))
}

fn open_client(input: &[u8]) -> Result<Value, ApiError> {
    let config: Connect =
        serde_json::from_slice(input).map_err(|_| local_error("INVALID_ARGUMENTS"))?;
    if config.credential.is_empty()
        || config.credential.len() > 8192
        || !config.credential.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(local_error("INVALID_CREDENTIAL"));
    }
    let _context = runtime()?.enter();
    let transport = AgentClient::new(&config.endpoint, Duration::from_millis(config.timeout_ms))?;
    let mut locked = sessions()?;
    if locked.sessions.len() >= MAX_CLIENTS {
        return Err(local_error("BRIDGE_CAPACITY"));
    }
    let id = locked
        .next_id
        .checked_add(1)
        .ok_or_else(|| local_error("BRIDGE_CAPACITY"))?;
    locked.next_id = id;
    locked.sessions.insert(
        id,
        Arc::new(Session {
            transport,
            credential: config.credential,
        }),
    );
    Ok(json!({ "client": id }))
}

fn request_client(id: u32, input: &[u8]) -> Result<Value, ApiError> {
    let operation: Operation =
        serde_json::from_slice(input).map_err(|_| local_error("INVALID_ARGUMENTS"))?;
    let client = sessions()?
        .sessions
        .get(&id)
        .cloned()
        .ok_or_else(|| local_error("CLIENT_CLOSED"))?;
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    runtime()?.spawn(async move {
        let response = match operation {
            Operation::Capabilities {} => client.transport.capabilities(&client.credential).await,
            Operation::Call { tool, arguments } => {
                client
                    .transport
                    .call(&client.credential, &tool, arguments)
                    .await
            }
        };
        let _ = send.send(response);
    });
    receive.recv().map_err(|_| local_error("BRIDGE_FAILURE"))?
}

fn reply(operation: impl FnOnce() -> Result<Value, ApiError>) -> *mut c_char {
    let value = match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(result)) => json!({ "value": result }),
        Ok(Err(error)) => json!({ "error": { "status": error.status, "code": error.code } }),
        Err(_) => json!({ "error": { "status": 0, "code": "BRIDGE_FAILURE" } }),
    };
    CString::new(value.to_string()).map_or(ptr::null_mut(), CString::into_raw)
}

/// Return the ABI version used by this dynamic library.
#[unsafe(no_mangle)]
pub extern "C" fn relaydb_native_abi_version() -> u32 {
    ABI_VERSION
}

/// Open a scoped client and return its process-local session ID as JSON.
///
/// # Safety
///
/// A non-null `data` pointer must reference at least `len` readable bytes for
/// the duration of the call. Free the returned string with
/// `relaydb_native_free_response` from the same library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn relaydb_native_open(data: *const u8, len: usize) -> *mut c_char {
    reply(|| {
        if data.is_null() || len == 0 {
            return Err(local_error("INVALID_ARGUMENTS"));
        }
        if len > MAX_INPUT_BYTES {
            return Err(local_error("FRAME_TOO_LARGE"));
        }
        // SAFETY: The caller owns a readable buffer for this call.
        open_client(unsafe { slice::from_raw_parts(data, len) })
    })
}

/// Return JSON for one scoped request. May be called concurrently.
///
/// # Safety
///
/// A non-null `data` pointer must reference at least `len` readable bytes for
/// the duration of the call. Free the returned string with
/// `relaydb_native_free_response` from the same library.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn relaydb_native_request(
    id: u32,
    data: *const u8,
    len: usize,
) -> *mut c_char {
    reply(|| {
        if data.is_null() || len == 0 {
            return Err(local_error("INVALID_ARGUMENTS"));
        }
        if len > MAX_INPUT_BYTES {
            return Err(local_error("FRAME_TOO_LARGE"));
        }
        // SAFETY: The caller owns a readable buffer for this call.
        request_client(id, unsafe { slice::from_raw_parts(data, len) })
    })
}

/// Remove a session. Requests already admitted may finish.
#[unsafe(no_mangle)]
pub extern "C" fn relaydb_native_close(id: u32) {
    // Do not drop the client while retaining the registry lock.
    let removed = sessions()
        .ok()
        .and_then(|mut locked| locked.sessions.remove(&id));
    drop(removed);
}

/// Free a response allocated by this library.
///
/// # Safety
///
/// `response` must be null or the original, unmodified live allocation
/// returned by this library. Free each allocation exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn relaydb_native_free_response(response: *mut c_char) {
    if !response.is_null() {
        // SAFETY: Ownership of this library's response moves back to Rust.
        drop(unsafe { CString::from_raw(response) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unsafe_inputs_and_never_reuses_a_closed_handle() {
        assert_eq!(
            open_client(
                br#"{"endpoint":"http://example.com","credential":"secret","timeout_ms":1000}"#
            )
            .unwrap_err()
            .code,
            "INVALID_ENDPOINT"
        );
        assert_eq!(
            open_client(
                br#"{"endpoint":"http://127.0.0.1:1","credential":"secret","timeout_ms":0}"#
            )
            .unwrap_err()
            .code,
            "INVALID_DEADLINE"
        );
        let config =
            br#"{"endpoint":"http://127.0.0.1:1","credential":"secret","timeout_ms":1000}"#;
        let first_id = open_client(config).unwrap()["client"].as_u64().unwrap() as u32;
        relaydb_native_close(first_id);
        relaydb_native_close(first_id);
        let second_id = open_client(config).unwrap()["client"].as_u64().unwrap() as u32;
        assert_ne!(first_id, second_id);
        assert_eq!(
            request_client(first_id, br#"{"op":"capabilities"}"#)
                .unwrap_err()
                .code,
            "CLIENT_CLOSED"
        );
        relaydb_native_close(second_id);
    }
}
