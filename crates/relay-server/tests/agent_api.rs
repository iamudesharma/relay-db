//! End-to-end contracts against the production SQLite router and grant catalogue.
use relay_core::{DEFAULT_PARTITION, Database, Options, Role};
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};

struct Api {
    _root: tempfile::TempDir,
    db: Arc<Database>,
    addr: SocketAddr,
    writer: String,
    reader: String,
    outsider: String,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Api {
    async fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
        let (_, writer) = db.provision_tenant("alpha".into()).await.unwrap();
        let (_, outsider) = db.provision_tenant("other".into()).await.unwrap();
        let reader = db
            .issue_credential(
                "alpha".into(),
                DEFAULT_PARTITION.into(),
                Role::Reader,
                Some("notes".into()),
                3600,
            )
            .await
            .unwrap()
            .api_key;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, finish) = oneshot::channel();
        let task = tokio::spawn(relay_server::serve(listener, db.clone(), 16, async {
            let _ = finish.await;
        }));
        Self {
            _root: root,
            db,
            addr,
            writer,
            reader,
            outsider,
            stop,
            task,
        }
    }
    async fn request(&self, method: &str, path: &str, key: &str, value: Value) -> (u16, Value) {
        let mut stream = TcpStream::connect(self.addr).await.unwrap();
        let body = value.to_string();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {key}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            self.addr,
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            stream.read_to_string(&mut reply),
        )
        .await
        .unwrap()
        .unwrap();
        let (head, body) = reply.split_once("\r\n\r\n").unwrap();
        (
            head.split_ascii_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .unwrap(),
            serde_json::from_str(body).unwrap(),
        )
    }
    async fn tool(&self, key: &str, op: &str, args: Value) -> (u16, Value) {
        self.request(
            "POST",
            &format!("/v1/agent/tools/relaydb_v1_{op}"),
            key,
            args,
        )
        .await
    }
    async fn token(&self, parent: &str, scopes: &[&str]) -> String {
        let (status, body) = self
            .request(
                "POST",
                "/v1/agent/credentials",
                parent,
                json!({"scopes":scopes}),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        body["access_token"].as_str().unwrap().into()
    }
    async fn close(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
        Arc::into_inner(self.db)
            .expect("server released database")
            .close()
            .await
            .unwrap();
    }
}
#[tokio::test]
async fn discovery_delegation_routing_and_idempotent_transactions() {
    let api = Api::start().await;
    let token = api
        .token(&api.reader, &["documents:read", "events:read"])
        .await;
    let (status, info) = api
        .request("GET", "/v1/agent/capabilities", &token, json!(null))
        .await;
    assert_eq!(status, 200);
    assert_eq!(info["collection"], "notes");
    let audit = api.db.audit_entries(0, 100).await.unwrap();
    let issue = audit
        .iter()
        .find(|entry| entry.action == "agent_token_issue")
        .expect("credential mint audited");
    assert_eq!(issue.resource, info["agent_id"]);
    assert!(!issue.detail.contains(&token));
    assert!(!issue.detail.contains(&api.reader));
    let tools = info["tools"].as_array().unwrap();
    assert!(tools.iter().all(|tool| tool["readOnly"] == true));
    assert!(tools.iter().any(|tool| tool["name"] == "relaydb_v1_events"));
    assert!(!tools.iter().any(|tool| tool["scope"] == "memory:read"));
    assert_eq!(
        api.request(
            "POST",
            "/v1/agent/credentials",
            &api.reader,
            json!({"scopes":["documents:write"]})
        )
        .await
        .0,
        403
    );
    assert_eq!(
        api.request(
            "POST",
            "/v1/agent/credentials",
            &token,
            json!({"scopes":["documents:write"]})
        )
        .await
        .0,
        401
    );
    let command = json!({"version":1,"request_id":"read","command":{"op":"get","collection":"notes","id":"a"}});
    for path in ["/v1/command", "/v1/access", "/v1/ws-ticket"] {
        assert_eq!(
            api.request("POST", path, &token, command.clone()).await.0,
            401
        );
    }
    let write = json!({"collection":"notes","mutations":[{"op":"insert","document":{"id":"a","body":{"x":1}}},{"op":"insert","document":{"id":"b","body":{"x":2}}}],"idempotency_key":"insert-a-b"});
    assert_eq!(
        api.tool(&token, "record_mutate", write.clone()).await.0,
        403
    );
    for _ in 0..2 {
        assert_eq!(
            api.tool(&api.writer, "record_mutate", write.clone())
                .await
                .0,
            200
        );
    }
    let mut changed = write;
    changed["mutations"][0]["document"]["body"]["x"] = json!(3);
    assert_eq!(
        api.tool(&api.writer, "record_mutate", changed).await.1["error"]["code"],
        "IDEMPOTENCY_CONFLICT"
    );
    let (_, page) = api
        .tool(&token, "query", json!({"collection":"notes","limit":1}))
        .await;
    assert_eq!(page["result"][0]["id"], "a");
    assert_eq!(page["evidence"][0]["version"], page["result"][0]["version"]);
    assert!(page["result"][0]["version"].as_i64().unwrap() > 0);
    assert_eq!(page["result"][0]["body"]["x"], 1);
    assert_eq!(
        api.tool(
            &token,
            "query",
            json!({"collection":"notes","after_id":page["next_cursor"],"limit":1})
        )
        .await
        .1["result"][0]["id"],
        "b"
    );
    assert_eq!(
        api.tool(&token, "query", json!({"collection":"other","limit":1}))
            .await
            .0,
        403
    );
    assert_eq!(
        api.tool(&token, "query", json!({"collection":"notes","project":"B"}))
            .await
            .0,
        400
    );
    assert!(
        api.tool(
            &api.outsider,
            "record_get",
            json!({"collection":"notes","id":"a"})
        )
        .await
        .1["result"]
            .is_null()
    );
    let delete = json!({"collection":"notes","mutations":[{"op":"delete","id":"a"}],"idempotency_key":"delete-a"});
    assert_eq!(api.tool(&api.writer, "record_mutate", delete).await.0, 400);
    assert_eq!(
        api.tool(&token, "events", json!({"collection":"notes","limit":1}))
            .await
            .1["result"]["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    api.db
        .revoke_credential(info["agent_id"].as_str().unwrap().to_owned())
        .await
        .unwrap();
    assert_eq!(
        api.request("GET", "/v1/agent/capabilities", &token, json!(null))
            .await
            .0,
        401
    );
    api.close().await;
}

#[tokio::test]
async fn versioned_memory_tools_respect_delegation_and_require_explicit_forget() {
    let api = Api::start().await;
    let reader = api.token(&api.writer, &["persistent-memory:read"]).await;
    let writer = api.token(&api.writer, &["persistent-memory:write"]).await;
    let other = api.token(&api.reader, &["persistent-memory:read"]).await;
    let legacy = api.token(&api.reader, &["memory:read"]).await;
    let reply = api
        .request("GET", "/v1/agent/capabilities", &reader, Value::Null)
        .await;
    assert_eq!(reply.0, 200);
    assert_eq!(reply.1["persistent_memory"]["read"], true);
    assert_eq!(reply.1["persistent_memory"]["write"], false);
    assert_eq!(reply.1["persistent_memory"]["conversation"], false);
    let remember = json!({"collection":"notes","request":{
        "op":"remember","id":"decision","mutation_id":"create-decision","input":{
            "category":"procedural","subject":"release","key":"runner","text":"Use the bounded build runner.",
            "source":{"kind":"user","reference":"ADR-41"}
        }
    }});
    assert_eq!(
        api.tool(&reader, "persistent_memory_write", remember.clone())
            .await
            .0,
        403
    );
    for _ in 0..2 {
        let (status, saved) = api
            .tool(&writer, "persistent_memory_write", remember.clone())
            .await;
        assert_eq!(status, 200, "{saved}");
        assert_eq!(saved["result"]["version"], 1);
    }
    let inspect = json!({"collection":"notes","request":{"op":"inspect","id":"decision"}});
    let own = api
        .tool(&reader, "persistent_memory_read", inspect.clone())
        .await;
    assert_eq!(own.0, 200, "{}", own.1);
    assert_eq!(own.1["result"]["record"]["source"]["reference"], "ADR-41");
    assert_eq!(own.1["evidence"][0]["source_verification"], "supplied");
    assert_eq!(
        api.tool(&other, "persistent_memory_read", inspect.clone())
            .await
            .1["result"]["record"],
        Value::Null
    );
    assert_eq!(
        api.tool(&legacy, "persistent_memory_read", inspect.clone())
            .await
            .0,
        403
    );

    let no_voice = json!({"collection":"notes","request":{"op":"recall","query":{
        "voice_fence":{"session_id":"session","generation":"generation","turn_epoch":0},
        "conversation":{"budget_bytes":1024}
    }}});
    assert_eq!(
        api.tool(&reader, "persistent_memory_read", no_voice)
            .await
            .0,
        403
    );
    let mut no_knowledge = remember;
    no_knowledge["request"]["input"]["source"] = json!({"kind":"knowledge","collection":"knowledge","source_id":"manual","source_version":1});
    assert_eq!(
        api.tool(&writer, "persistent_memory_write", no_knowledge)
            .await
            .0,
        403
    );

    let mut forget = json!({"collection":"notes","request":{
        "op":"forget","id":"decision","expected_version":1,"mutation_id":"forget-decision"
    }});
    assert_eq!(
        api.tool(&writer, "persistent_memory_write", forget.clone())
            .await
            .0,
        400
    );
    forget["confirm"] = json!(true);
    assert_eq!(
        api.tool(&writer, "persistent_memory_write", forget).await.0,
        200
    );
    assert_eq!(
        api.tool(&reader, "persistent_memory_read", inspect).await.1["result"]["record"],
        Value::Null
    );
    api.close().await;
}
#[tokio::test]
async fn two_agents_recall_correct_and_delete_without_leaking_private_memory() {
    let api = Api::start().await;
    let base = json!({"collection":"notes","id":"decision","text":"Choose sqlite for production","source":"adr/3","valid_from":100,"valid_until":200});
    assert_eq!(
        api.tool(&api.writer, "memory_correct", base.clone())
            .await
            .0,
        404
    );
    assert_eq!(
        api.tool(&api.writer, "memory_create", base.clone()).await.0,
        200
    );
    assert_eq!(
        api.tool(&api.writer, "memory_create", base.clone()).await.0,
        409
    );
    let (_, stored) = api
        .tool(
            &api.writer,
            "memory_get",
            json!({"collection":"notes","id":"decision"}),
        )
        .await;
    assert_eq!(stored["result"]["source"], "adr/3");
    let (_, hidden) = api
        .tool(
            &api.reader,
            "memory_get",
            json!({"collection":"notes","id":"decision"}),
        )
        .await;
    assert!(hidden["result"].is_null());
    let mut query = json!({"collection":"notes","text":"sqlite","valid_at":100});
    let items = |v: &Value| v["result"]["items"].as_array().unwrap().len();
    assert_eq!(
        items(
            &api.tool(&api.writer, "memory_recall", query.clone())
                .await
                .1
        ),
        1
    );
    assert_eq!(
        items(
            &api.tool(&api.reader, "memory_recall", query.clone())
                .await
                .1
        ),
        0
    );
    let mut shared = base;
    shared["visibility"] = json!("project");
    assert_eq!(
        api.tool(&api.writer, "memory_create", shared.clone())
            .await
            .0,
        200
    );
    query["visibility"] = json!("project");
    assert_eq!(
        items(
            &api.tool(&api.reader, "memory_recall", query.clone())
                .await
                .1
        ),
        1
    );
    assert_eq!(
        items(
            &api.tool(&api.outsider, "memory_recall", query.clone())
                .await
                .1
        ),
        0
    );
    let (_, other_project) = api
        .db
        .provision_partition("alpha".into(), "project-b".into(), "agent-b".into())
        .await
        .unwrap();
    assert_eq!(
        items(
            &api.tool(&other_project, "memory_recall", query.clone())
                .await
                .1
        ),
        0
    );
    let reserved = json!({"version":1,"request_id":"check-public-namespace","command":{"op":"memory","request":{"action":"get","collection":"\0agent_memory_v1/private","ids":["decision"]}}});
    assert_eq!(
        api.request("POST", "/v1/command", &api.writer, reserved)
            .await
            .0,
        400
    );
    query["valid_at"] = json!(200);
    assert_eq!(
        items(
            &api.tool(&api.reader, "memory_recall", query.clone())
                .await
                .1
        ),
        0
    );
    shared["text"] = json!("Choose sqlite after review");
    shared["source"] = json!("adr/4");
    assert_eq!(api.tool(&api.writer, "memory_correct", shared).await.0, 200);
    query["valid_at"] = json!(199);
    assert_eq!(
        api.tool(&api.reader, "memory_recall", query.clone())
            .await
            .1["evidence"][0]["source"],
        "adr/4"
    );
    let token = api.token(&api.reader, &["memory:read"]).await;
    query["budget_bytes"] = json!(16);
    let (_, context) = api.tool(&token, "context", query.clone()).await;
    assert_eq!(items(&context), 0);
    assert_eq!(context["result"]["truncated"], true);
    query["document_ids"] = json!(["d"]);
    assert_eq!(api.tool(&token, "context", query).await.0, 403);
    assert_eq!(
        api.tool(
            &api.writer,
            "memory_delete",
            json!({"collection":"notes","id":"decision","visibility":"project","confirm":true})
        )
        .await
        .0,
        200
    );
    assert_eq!(
        items(
            &api.tool(
                &api.reader,
                "memory_recall",
                json!({"collection":"notes","text":"sqlite","valid_at":199,"visibility":"project"})
            )
            .await
            .1
        ),
        0
    );
    api.close().await;
}

#[tokio::test]
async fn context_selects_document_and_vector_work_and_bounds_evidence() {
    let api = Api::start().await;
    assert_eq!(
        api.tool(&api.writer, "context", json!({"collection":"notes"}))
            .await
            .0,
        400
    );
    assert_eq!(
        api.tool(
            &api.writer,
            "vector_put",
            json!({"collection":"notes","id":"v","text":"blue truck","embedding":[0,1]})
        )
        .await
        .0,
        200
    );
    let (_, hybrid) = api
        .tool(
            &api.writer,
            "hybrid_search",
            json!({"collection":"notes","text":"truck","embedding":[0,1]}),
        )
        .await;
    assert_eq!(hybrid["result"]["hits"][0]["lexical_match"], true);
    let (_, info) = api
        .tool(&api.reader, "vector_info", json!({"collection":"notes"}))
        .await;
    assert_eq!(
        info["result"],
        json!({"kind":"info","count":1,"dimensions":2})
    );
    let write = json!({"collection":"notes","mutations":[{"op":"insert","document":{"id":"d","body":{"source":"customer"}}}],"idempotency_key":"doc-d"});
    assert_eq!(api.tool(&api.writer, "record_mutate", write).await.0, 200);
    let (_,ctx)=api.tool(&api.reader,"context",json!({"collection":"notes","document_ids":["d"],"embedding":[0,1],"budget_bytes":2048})).await;
    assert_eq!(
        ctx["result"]["strategies"],
        json!(["exact_documents", "vector_similarity"])
    );
    assert_eq!(ctx["result"]["items"].as_array().unwrap().len(), 2);
    let used = serde_json::to_vec(&ctx["result"]["items"]).unwrap().len()
        + serde_json::to_vec(&ctx["evidence"]).unwrap().len();
    assert_eq!(ctx["result"]["context_bytes"], used);
    let second = json!({"collection":"notes","mutations":[{"op":"insert","document":{"id":"second","body":{"source":"legacy"}}}],"idempotency_key":"doc-second"});
    assert_eq!(api.tool(&api.writer, "record_mutate", second).await.0, 200);
    let args =
        json!({"collection":"notes","document_ids":["d","second"],"embedding":[0,1],"limit":2});
    let (_, ordered) = api.tool(&api.reader, "context", args.clone()).await;
    assert_eq!(ordered["evidence"][1]["id"], "second");
    let mut balanced = args;
    balanced["selection_policy"] = json!("balanced");
    let (status, ctx) = api.tool(&api.reader, "context", balanced).await;
    assert_eq!(status, 200, "{ctx}");
    assert_eq!(ctx["evidence"][1]["id"], "v");
    assert_eq!(
        ctx["result"]["selection"],
        json!({
            "policy":"balanced","max_per_strategy":null,
            "selected_by_strategy":{"exact_documents":1,"vector_similarity":1}
        })
    );
    assert_eq!(ctx["result"]["truncated"], true);
    api.close().await;
}
#[cfg(feature = "graph")]
#[tokio::test]
async fn graph_relationships_and_customer_preferences_have_shared_evidence() {
    let api = Api::start().await;
    let fact = json!({"valid_from":10,"evidence":"ticket/42","inferred":false});
    let node = |id, kind| json!({"op":"put_node","value":{"node":{"id":id,"properties":{},"fact":fact},"labels":[kind]}});
    let write = json!({"collection":"notes","idempotency_key":"preference","mutations":[node("customer","Customer"),node("brand","Brand"),{"op":"put_edge","value":{"edge":{"id":"preference","from":"customer","to":"brand","relationship":"PREFERS","fact":fact},"properties":{}}}]});
    let (status, body) = api.tool(&api.writer, "graph_mutate", write).await;
    assert_eq!(status, 200, "{body}");
    let (status, schema) = api
        .tool(
            &api.reader,
            "graph_schema",
            json!({"collection":"notes","id":"customer","valid_at":11}),
        )
        .await;
    assert_eq!(status, 200, "{schema}");
    assert_eq!(
        schema["result"]["observed_relationships"],
        json!(["PREFERS"])
    );
    let (status, traversal) = api
        .tool(
            &api.reader,
            "graph_traverse",
            json!({"collection":"notes","start":"customer","valid_at":11}),
        )
        .await;
    assert_eq!(status, 200, "{traversal}");
    let edge = &traversal["evidence"][0];
    assert_eq!(edge["entity"], "edge");
    assert_eq!(edge["id"], "preference");
    assert_eq!(edge["source"], "ticket/42");
    for (kind, id) in [("node", "customer"), ("edge", "preference")] {
        let (status, history) = api
            .tool(
                &api.reader,
                "graph_history",
                json!({"collection":"notes","id":id,"entity":kind,"valid_at":11}),
            )
            .await;
        assert_eq!(status, 200, "{history}");
        let reference = &history["evidence"][0];
        assert_eq!(reference["id"], id);
        assert_eq!(reference["validity"], "current");
        assert_eq!(
            reference["version"],
            history["result"]["data"]["entries"][0]["record"]["record"]["version"]
        );
        assert_eq!(reference["source"], "ticket/42");
    }
    let (status,ctx)=api.tool(&api.reader,"context",json!({"collection":"notes","customer_id":"customer","graph_start":"customer","valid_at":11})).await;
    assert_eq!(status, 200, "{ctx}");
    assert_eq!(ctx["result"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(ctx["evidence"][0]["source"], "ticket/42");
    assert!(
        api.tool(
            &api.outsider,
            "graph_search",
            json!({"collection":"notes","id":"customer","valid_at":11})
        )
        .await
        .1["result"]["data"]["node"]
            .is_null()
    );
    api.close().await;
}

#[tokio::test]
async fn stable_identity_scopes_tokens_and_preserves_retention_on_correction() {
    let api = Api::start().await;
    let record = api
        .db
        .create_agent_identity("alpha".into(), DEFAULT_PARTITION.into(), None)
        .await
        .unwrap();
    let first = api
        .db
        .issue_agent_identity_credential(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            record.id.clone(),
            Role::Writer,
            Some("notes".into()),
            300,
        )
        .await
        .unwrap();
    let first_token = api
        .token(&first.api_key, &["memory:read", "memory:write"])
        .await;
    let (status, info) = api
        .request("GET", "/v1/agent/capabilities", &first_token, json!(null))
        .await;
    assert_eq!(status, 200);
    assert_eq!(info["agent_id"], record.id);
    assert_eq!(info["credential_id"], first.id);
    assert_eq!(info["agent_memory_retention"], true);

    let entry = json!({"collection":"notes","id":"retention","text":"sensitive temporary data","source":"test://identity","retention_seconds":3600});
    assert_eq!(
        api.tool(&first_token, "memory_create", entry.clone())
            .await
            .0,
        200
    );
    let lookup = json!({"collection":"notes","id":"retention"});
    let (_, original) = api.tool(&first_token, "memory_get", lookup.clone()).await;
    let deadline = original["result"]["retention_until_ms"].as_i64().unwrap();
    let (status, hidden) = api.tool(&api.reader, "memory_get", lookup.clone()).await;
    assert_eq!(status, 200);
    assert!(hidden["result"].is_null());
    assert_eq!(
        api.tool(&first_token, "memory_correct", entry).await.0,
        400,
        "correction cannot reset a retention deadline",
    );
    assert_eq!(api.tool(&first_token, "memory_correct", json!({
        "collection":"notes","id":"retention","text":"reviewed data","source":"test://correction"
    })).await.0, 200);

    let second = api
        .db
        .issue_agent_identity_credential(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            record.id.clone(),
            Role::Reader,
            Some("notes".into()),
            300,
        )
        .await
        .unwrap();
    let second_token = api.token(&second.api_key, &["memory:read"]).await;
    api.db.revoke_credential(first.id).await.unwrap();
    assert_eq!(
        api.tool(&first_token, "memory_get", lookup.clone()).await.0,
        401
    );
    let (status, corrected) = api.tool(&second_token, "memory_get", lookup.clone()).await;
    assert_eq!(status, 200);
    assert_eq!(corrected["result"]["retention_until_ms"], deadline);
    assert_eq!(corrected["result"]["text"], "reviewed data");
    assert_eq!(
        api.tool(
            &second_token,
            "memory_delete",
            json!({"collection":"notes","id":"retention","confirm":true})
        )
        .await
        .0,
        403
    );
    api.db
        .set_agent_identity_enabled("alpha".into(), DEFAULT_PARTITION.into(), record.id, false)
        .await
        .unwrap();
    assert_eq!(api.tool(&second_token, "memory_get", lookup).await.0, 401);
    api.close().await;
}

#[cfg(feature = "graph")]
#[tokio::test]
async fn knowledge_and_retrieval_tools_have_separate_scopes_and_authoritative_evidence() {
    let api = Api::start().await;
    let graph_only = api.token(&api.reader, &["graph:read"]).await;
    let reader = api
        .token(&api.reader, &["graphrag:read", "retrieval:read"])
        .await;
    let writer = api
        .token(&api.writer, &["graphrag:write", "retrieval:write"])
        .await;
    let (status, caps) = api
        .request("GET", "/v1/agent/capabilities", &reader, json!(null))
        .await;
    assert_eq!(status, 200);
    assert_eq!(caps["graphrag"]["read"], true);
    assert_eq!(caps["graphrag"]["write"], false);
    assert!(
        caps["graphrag"]["modes"]
            .as_array()
            .unwrap()
            .contains(&json!("hybrid"))
    );
    assert_eq!(caps["retrieval"]["read"], true);
    assert_eq!(caps["retrieval"]["maintain"], false);
    assert!(
        caps["retrieval"]["index_types"]
            .as_array()
            .unwrap()
            .contains(&json!("disk_int8"))
    );
    assert!(
        caps["tools"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["readOnly"] == true)
    );

    let state = json!({"collection":"notes","request":{"op":"status","source_id":"manual"}});
    assert_eq!(
        api.tool(&graph_only, "graphrag_read", state.clone())
            .await
            .0,
        403
    );
    assert_eq!(
        api.tool(
            &reader,
            "graphrag_read",
            json!({"collection":"private","request":state["request"]})
        )
        .await
        .0,
        403
    );
    let configure = json!({"collection":"notes","request":{"op":"configure","definition":{
        "source":"nodes","model":"fixture","model_version":"1","dimensions":384,
        "max_records":64,"max_index_bytes":2097152}}});
    assert_eq!(
        api.tool(&reader, "graphrag_write", configure.clone())
            .await
            .0,
        403
    );
    let configured = api.tool(&writer, "graphrag_write", configure).await;
    assert_eq!(configured.0, 200, "{}", configured.1);
    for request in [
        json!({"op":"begin","source_id":"manual","job_id":"v1","version":1,"parts":1}),
        json!({"op":"stage","source_id":"manual","job_id":"v1","part":0,"data":{
            "text":"Fast shipping requires connector SKU.4.","identifiers":["SKU.4"]}}),
        json!({"op":"publish","source_id":"manual","job_id":"v1"}),
    ] {
        let (status, reply) = api
            .tool(
                &writer,
                "graphrag_write",
                json!({"collection":"notes","request":request}),
            )
            .await;
        assert_eq!(status, 200, "{reply}");
    }
    let (status, reply) = api.tool(&reader, "graphrag_read", state.clone()).await;
    assert_eq!(status, 200, "{reply}");
    assert_eq!(reply["result"]["state"]["published"]["version"], 1);
    assert_eq!(
        api.tool(&api.outsider, "graphrag_read", state).await.1["result"]["state"]["published"],
        Value::Null
    );
    let (status, context) = api
        .tool(
            &reader,
            "graphrag_read",
            json!({"collection":"notes","request":{
        "op":"context","query":{"valid_at":1,"retrieval":{"mode":"identifier","id":"SKU.4"}}}}),
        )
        .await;
    assert_eq!(status, 200, "{context}");
    assert_eq!(context["result"]["kind"], "context");
    assert_eq!(
        context["result"]["evidence"][0]["quote"],
        "Fast shipping requires connector SKU.4."
    );
    assert_eq!(context["evidence"][0]["source_id"], "manual");
    assert_eq!(
        api.tool(
            &reader,
            "retrieval_maintain",
            json!({"collection":"notes","request":{"op":"rebuild"}})
        )
        .await
        .0,
        403
    );
    let input = json!({"collection":"notes","request":{"op":"rebuild"}});
    let (status, rebuild) = api.tool(&writer, "retrieval_maintain", input).await;
    assert_eq!(status, 200, "{rebuild}");
    api.close().await;
}

#[cfg(feature = "graph")]
#[tokio::test]
async fn delegated_graphrag_voice_join_requires_independent_voice_authority() {
    let api = Api::start().await;
    let owner = api.db.authenticate(&api.writer).await.unwrap();
    owner
        .graphrag(
            "notes".into(),
            serde_json::from_value(json!({"op":"configure","definition":{
                "source":"nodes","model":"fixture","model_version":"1","dimensions":384,
                "max_records":64,"max_index_bytes":2097152
            }}))
            .unwrap(),
        )
        .await
        .unwrap();
    let initial = owner
        .open_voice_session("voice-session".into(), "conversation".into(), 60)
        .await
        .unwrap()
        .fence;
    owner
        .commit_voice_turn(
            initial.clone(),
            relay_core::VoiceTurn {
                transcript: "Keep the grounded adapter.".into(),
                generated: "I will remember the grounded adapter.".into(),
            },
        )
        .await
        .unwrap();
    owner
        .voice_action(relay_core::VoiceAction::MemoryPut {
            fence: initial.clone(),
            lease: None,
            id: "adapter".into(),
            text: "Prefers grounded adapters.".into(),
            embedding: vec![1., 0.],
        })
        .await
        .unwrap();
    let fence = owner
        .advance_voice_turn(initial, "next".into())
        .await
        .unwrap();

    let reader = api
        .db
        .issue_credential(
            "alpha".into(),
            DEFAULT_PARTITION.into(),
            Role::Reader,
            None,
            300,
        )
        .await
        .unwrap()
        .api_key;
    let limited = api.token(&reader, &["graphrag:read"]).await;
    let permitted = api.token(&reader, &["graphrag:read", "voice:read"]).await;
    let collection_limited = api
        .token(&api.reader, &["graphrag:read", "voice:read"])
        .await;

    for (credential, conversation) in [
        (&limited, false),
        (&permitted, true),
        (&collection_limited, false),
    ] {
        let (status, caps) = api
            .request("GET", "/v1/agent/capabilities", credential, json!(null))
            .await;
        assert_eq!(status, 200, "{caps}");
        assert_eq!(caps["graphrag"]["read"], true);
        assert_eq!(caps["graphrag"]["conversation"], conversation);
    }

    let request = json!({"collection":"notes","request":{"op":"context","query":{
        "valid_at":1, "retrieval":{"mode":"identifier","id":"unseen"},
        "voice_fence":fence, "conversation":{"budget_bytes":1024,"query_embedding":[1,0]}
    }}});
    for credential in [&limited, &collection_limited] {
        let (status, body) = api.tool(credential, "graphrag_read", request.clone()).await;
        assert_eq!(status, 403, "{body}");
        assert_eq!(body["error"]["code"], "FORBIDDEN");
    }
    let mut probe = request.clone();
    probe["request"]["query"]
        .as_object_mut()
        .unwrap()
        .remove("conversation");
    assert_eq!(api.tool(&limited, "graphrag_read", probe).await.0, 403);

    let (status, body) = api.tool(&permitted, "graphrag_read", request).await;
    assert_eq!(status, 200, "{body}");
    let conversation = &body["result"]["conversation"];
    assert_eq!(conversation["fence"], serde_json::to_value(fence).unwrap());
    assert_eq!(
        conversation["turns"][0]["transcript"],
        "Keep the grounded adapter."
    );
    assert_eq!(
        conversation["memories"][0]["text"],
        "Prefers grounded adapters."
    );
    assert_eq!(body["result"]["evidence"], json!([]));
    api.close().await;
}
