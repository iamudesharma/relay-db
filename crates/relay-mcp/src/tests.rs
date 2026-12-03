//! Wire-level checks against a scoped fixture service. SQLite scenarios run separately.
use super::*;
use crate::http::tests_support;
use axum::{
    Json, Router,
    extract::Path,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode, get_current_timestamp};
use rmcp::ClientHandler;
use serde_json::{Value, json};

async fn spawn(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (url, handle)
}

fn mock_api() -> Router {
    let caps = |headers: HeaderMap| async move {
        let operations: &[&str] = match headers["authorization"].as_bytes() {
            b"Bearer scoped-reader" => &["info", "schema", "memory_recall"],
            b"Bearer health-reader" => &["health"],
            _ => return StatusCode::UNAUTHORIZED.into_response(),
        };
        let tools:Vec<_> = operations.iter().map(|op| json!({
            "name": format!("relaydb_v1_{op}"), "description": "scoped fixture", "readOnly":true,
            "inputSchema":{"type":"object","properties":{},"additionalProperties":false}
        })).collect();
        Json(json!({"version":1,"tools":tools})).into_response()
    };
    let call = |headers: HeaderMap, Path(op): Path<String>, Json(args): Json<Value>| async move {
        assert_eq!(headers["authorization"], "Bearer scoped-reader");
        match op.as_str() {
            "relaydb_v1_info" | "relaydb_v1_schema" => Json(json!({
                "result":args,"evidence":[{"id":"verified"}], "consistency":{"mode":"committed"}, "next_cursor":null
            })).into_response(),
            "relaydb_v1_record_mutate" => (StatusCode::FORBIDDEN,Json(json!({"error":{"code":"FORBIDDEN"}}))).into_response(),
            _ => (StatusCode::NOT_FOUND,Json(json!({"error":{"code":"UNKNOWN_TOOL"}}))).into_response(),
        }
    };
    Router::new()
        .route("/v1/agent/capabilities", get(caps))
        .route("/v1/agent/tools/{name}", post(call))
}

struct SdkClient;
impl ClientHandler for SdkClient {}

#[tokio::test]
async fn official_client_discovers_reads_and_cannot_mutate_or_use_hidden_resources() {
    let (url, upstream) = spawn(mock_api()).await;
    let gw = Gateway::new(&url, Some(Credential("scoped-reader".into()))).unwrap();
    let (server, client) = tokio::io::duplex(16 * 1024);
    let service =
        tokio::spawn(async move { gw.serve(server).await.unwrap().waiting().await.unwrap() });
    let peer = SdkClient.serve(client).await.unwrap();
    let tools = peer.list_all_tools().await.unwrap();
    assert_eq!(tools.len(), 3);
    let info = peer
        .call_tool(CallToolRequestParams::new("relaydb_v1_info"))
        .await
        .unwrap();
    assert_eq!(
        info.structured_content.unwrap()["evidence"][0]["id"],
        "verified"
    );
    let denied = peer
        .call_tool(CallToolRequestParams::new("relaydb_v1_record_mutate"))
        .await
        .unwrap();
    assert_eq!(denied.is_error, Some(true));
    assert_eq!(
        denied.structured_content.unwrap()["error"]["code"],
        "FORBIDDEN"
    );
    assert!(
        peer.call_tool(CallToolRequestParams::new("relaydb_v1_missing"))
            .await
            .is_err()
    );
    let resources = peer.list_all_resources().await.unwrap();
    assert!(!resources.iter().any(|v| v.name == "health"));
    assert!(
        peer.read_resource(ReadResourceRequestParams::new("relaydb://v1/health"))
            .await
            .is_err()
    );
    let schema = peer
        .read_resource(ReadResourceRequestParams::new(
            "relaydb://v1/collections/recipes/schema",
        ))
        .await
        .unwrap();
    assert!(
        serde_json::to_value(schema).unwrap()["contents"][0]["text"]
            .as_str()
            .unwrap()
            .contains("recipes")
    );
    let prompts = peer.list_all_prompts().await.unwrap();
    assert_eq!(prompts.len(), 1);
    let prompt = peer
        .get_prompt(GetPromptRequestParams::new(&prompts[0].name))
        .await
        .unwrap();
    assert_eq!(prompt.messages.len(), 1);
    assert!(
        peer.get_prompt(GetPromptRequestParams::new("relaydb_v1_persistent_memory"))
            .await
            .is_err()
    );
    peer.cancel().await.unwrap();
    service.await.unwrap();
    upstream.abort();
}

fn bearer(claims: Value, typ: &str) -> String {
    let mut header = Header::new(Algorithm::RS256);
    header.typ = Some(typ.into());
    let key = EncodingKey::from_rsa_pem(include_bytes!("../tests/fixtures/test-only-private.pem"))
        .unwrap();
    encode(&header, &claims, &key).unwrap()
}

#[tokio::test]
async fn streamable_http_binds_oauth_audience_client_and_subject_then_maps_backend_credential() {
    let (backend, upstream) = spawn(mock_api()).await;
    let gw = Gateway::new(&backend, None).unwrap();
    let (base, server) = spawn(tests_support(gw)).await;
    let client = reqwest::Client::new();
    let url = format!("{base}/mcp");
    let request = |token: &str, version: &str, msg: Value| {
        let mut req = client
            .post(&url)
            .header("Host", "db.example")
            .bearer_auth(token)
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", version)
            .header("Mcp-Method", msg["method"].as_str().unwrap());
        if let Some(name) = msg["params"]["name"].as_str() {
            req = req.header("Mcp-Name", name)
        }
        req.json(&msg)
    };
    // The destination check runs before JWT verification or request-body decoding.
    assert_eq!(
        client
            .post(&url)
            .header("Host", "foreign.example")
            .body("invalid")
            .send()
            .await
            .unwrap()
            .status(),
        421
    );
    assert_eq!(
        client
            .post(&url)
            .header("Host", "db.example")
            .header("Origin", "https://foreign.example")
            .body("invalid")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let now = get_current_timestamp();
    let claims = json!({"sub":"alice","client_id":"voice","scope":"relaydb:access","aud":"https://db.example/mcp","iss":"https://issuer.example","exp":now+60,"iat":now,"jti":"test"});
    let token = bearer(claims.clone(), "at+jwt");
    let mut other = claims.clone();
    other["sub"] = json!("bob");
    let second = bearer(other, "at+jwt");
    let meta = json!({"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"probe","version":"1"},"io.modelcontextprotocol/clientCapabilities":{}});
    let discover =
        json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":meta}});
    let response = request("", "2026-07-28", discover.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    assert!(
        response.headers()["www-authenticate"]
            .to_str()
            .unwrap()
            .contains("/.well-known/oauth-protected-resource/mcp")
    );
    let metadata: Value = client
        .get(format!("{base}/.well-known/oauth-protected-resource/mcp"))
        .header("Host", "db.example")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(metadata["resource"], claims["aud"]);
    for (field, value, status) in [
        ("exp", json!(now - 1), 401),
        ("aud", json!("https://other.example"), 401),
        ("iss", json!("https://other.example"), 401),
        ("scope", json!("none"), 403),
        ("client_id", json!("other"), 403),
        ("sub", json!("other"), 403),
    ] {
        let mut changed = claims.clone();
        changed[field] = value;
        assert_eq!(
            request(&bearer(changed, "at+jwt"), "2026-07-28", discover.clone())
                .send()
                .await
                .unwrap()
                .status(),
            status,
            "{field}"
        );
    }
    assert_eq!(
        request(&bearer(claims, "JWT"), "2026-07-28", discover.clone())
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        request(&token, "2026-07-28", discover.clone())
            .header("Origin", "https://unsafe.example")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let too_big = request(&token, "2026-07-28", discover.clone())
        .body(vec![b'x'; MAX_REQUEST_BYTES + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(too_big.status(), 413);
    let receive = client
        .get(&url)
        .header("Host", "db.example")
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(receive.status(), 405);
    let discovery: Value = request(&token, "2026-07-28", discover)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        discovery["result"]["supportedVersions"],
        json!(["2025-06-18", "2025-11-25", "2026-07-28"])
    );
    for version in ["2025-06-18", "2025-11-25"] {
        let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":version,"capabilities":{},"clientInfo":{"name":"probe","version":"1"}}});
        let response: Value = request(&token, version, init)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["result"]["protocolVersion"], version, "{response}");
        let legacy_list = json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}});
        let catalogue: Value = request(&token, version, legacy_list)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            catalogue["result"]["tools"].as_array().map(Vec::len),
            Some(3),
            "{catalogue}"
        );
    }
    let list = json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"_meta":meta}});
    let alice = request(&token, "2026-07-28", list.clone()).send();
    let bob = request(&second, "2026-07-28", list.clone()).send();
    let (alice, bob) = tokio::join!(alice, bob);
    let first_catalogue: Value = alice.unwrap().json().await.unwrap();
    let second_catalogue: Value = bob.unwrap().json().await.unwrap();
    assert_eq!(
        first_catalogue["result"]["tools"].as_array().unwrap().len(),
        3
    );
    let subset = second_catalogue["result"]["tools"].as_array().unwrap();
    assert_eq!(subset.len(), 1);
    assert_eq!(subset[0]["name"], "relaydb_v1_health");
    let result: Value = request(&token, "2026-07-28", list)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        result["result"]["tools"].as_array().map(Vec::len),
        Some(3),
        "{result}"
    );
    let call = json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"_meta":meta,"name":"relaydb_v1_info","arguments":{}}});
    let result: Value = request(&token, "2026-07-28", call)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        result["result"]["structuredContent"]["evidence"][0]["id"], "verified",
        "{result}"
    );
    server.abort();
    upstream.abort();
}

#[tokio::test]
async fn stdio_cancellation_drops_the_upstream_http_read_and_keeps_the_session_usable() {
    use rmcp::service::PeerRequestOptions;
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gateway = Gateway::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        Some(Credential("reader".into())),
    )
    .unwrap();
    let (started, request_started) = tokio::sync::oneshot::channel();
    let upstream = tokio::spawn(async move {
        let (mut conn, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 4096];
        let mut data = Vec::new();
        while !data.ends_with(b"\r\n\r\n{}") {
            let count = conn.read(&mut buffer).await.unwrap();
            assert!(count > 0 && data.len() < 8192);
            data.extend_from_slice(&buffer[..count]);
        }
        started.send(()).unwrap();
        // The HTTP peer has accepted the request but is deliberately withholding its response.
        conn.read(&mut buffer).await.unwrap()
    });
    let (server, client) = tokio::io::duplex(8192);
    let task = tokio::spawn(async move {
        gateway
            .serve(server)
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap()
    });
    let peer = SdkClient.serve(client).await.unwrap();
    let request = CallToolRequest::new(CallToolRequestParams::new("relaydb_v1_info"));
    let pending = peer
        .send_cancellable_request(request.into(), PeerRequestOptions::no_options())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), request_started)
        .await
        .unwrap()
        .unwrap();
    pending
        .cancel(Some("caller cancelled".into()))
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), upstream)
            .await
            .unwrap()
            .unwrap(),
        0
    );
    peer.send_request(PingRequest::default().into())
        .await
        .unwrap();
    peer.cancel().await.unwrap();
    task.await.unwrap();
}
