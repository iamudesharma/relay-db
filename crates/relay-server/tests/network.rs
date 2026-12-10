use std::{sync::Arc, time::Duration};

use relay_client::{Client, Command, Message};
use relay_core::{
    Database, Document, EventFilter, Mutation, Options, PartitionOffset, Role, StreamCursor,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

async fn receive(client: &mut Client) -> Message {
    timeout(Duration::from_secs(5), client.recv())
        .await
        .unwrap()
        .unwrap()
}

fn write(id: &str) -> Command {
    Command::Transact {
        mutations: vec![Mutation::Insert {
            collection: "messages".into(),
            document: Document {
                id: id.into(),
                body: json!({"text": id}),
            },
        }],
        idempotency_key: Some(id.into()),
        priority: Default::default(),
    }
}

async fn http(addr: std::net::SocketAddr, key: Option<&str>, body: Value) -> (u16, Value) {
    http_route(addr, "/v1/command", key, body).await
}

async fn http_route(
    addr: std::net::SocketAddr,
    path: &str,
    key: Option<&str>,
    body: Value,
) -> (u16, Value) {
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let body = body.to_string();
    let authorization = key
        .map(|key| format!("Authorization: Bearer {key}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n{authorization}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    conn.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(Duration::from_secs(5), conn.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    let status = headers
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, serde_json::from_str(body).unwrap())
}

async fn structured_document_query_http(options: Options) {
    let db = Arc::new(Database::open(options).await.unwrap());
    let (_, owner) = db.provision_tenant("query".into()).await.unwrap();
    let reader = db
        .issue_credential(
            "query".into(),
            "default".into(),
            Role::Reader,
            Some("notes".into()),
            600,
        )
        .await
        .unwrap();
    db.authenticate(&owner)
        .await
        .unwrap()
        .transact(vec![Mutation::Insert {
            collection: "notes".into(),
            document: Document {
                id: "first".into(),
                body: json!({"category":"approved","amount":4.25}),
            },
        }])
        .await
        .unwrap();
    let running = Running::start(db.clone()).await;
    let request = |collection| {
        json!({"version":1,"request_id":"structured","command":{
            "op":"query_documents","collection":collection,"query":{
                "scan_limit":32,"filters":[{"field":"category","value":"approved"}],
                "ranges":[{"field":"amount","min":4.25,"max":6}],
                "select":{"kind":"aggregate","sum_field":"amount"}
            }
        }})
    };
    let (status, response) = http(running.address, Some(&reader.api_key), request("notes")).await;
    assert_eq!(status, 200);
    assert_eq!(
        response["result"],
        json!({"scanned":1,"complete":true,"next_after":null,"kind":"aggregate",
            "count":1,"sum":4.25,"sum_values":1})
    );
    let mut legacy = request("notes");
    legacy["command"]["query"]
        .as_object_mut()
        .unwrap()
        .remove("ranges");
    let (status, without_ranges) = http(running.address, Some(&reader.api_key), legacy).await;
    assert_eq!(status, 200);
    assert_eq!(without_ranges["result"], response["result"]);
    let full_request = |collection| {
        let mut request = request(collection);
        request["command"]["query"]["select"] = json!({"kind":"full_aggregate","field":"amount"});
        request
    };
    let (status, full) = http(
        running.address,
        Some(&reader.api_key),
        full_request("notes"),
    )
    .await;
    assert_eq!(status, 200);
    let result = &full["result"];
    assert_eq!(result["kind"], "full_aggregate");
    assert_eq!(result["complete"], true);
    assert_eq!(
        result["values"],
        json!({"count":1,"numeric_count":1,"sum":4.25,"min":4.25,"max":4.25,"avg":4.25})
    );
    assert_eq!(result["plan"]["access"], "documents");
    assert_eq!(result["plan"]["actual_candidates"], 1);
    assert_eq!(
        http(
            running.address,
            Some(&reader.api_key),
            full_request("other")
        )
        .await
        .0,
        403
    );
    let (status, response) = http(running.address, Some(&reader.api_key), request("other")).await;
    assert_eq!(status, 403);
    assert_eq!(response["error"]["code"], "FORBIDDEN");
    assert_eq!(http(running.address, None, request("notes")).await.0, 401);
    running.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn structured_document_query_uses_existing_http_authorization() {
    let directory = tempfile::tempdir().unwrap();
    structured_document_query_http(Options::new(directory.path())).await;
}

#[cfg(any(feature = "graph", feature = "native-shared-wal"))]
#[tokio::test]
async fn native_structured_document_query_uses_existing_http_authorization() {
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.native_storage = true;
    structured_document_query_http(options).await;
}

#[tokio::test]
async fn authenticated_relayql_binds_values_and_keeps_query_limits() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(any(feature = "native-shared-wal", feature = "graph"))]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = relay_core::NativeDurability::Global;
        }
        let db = Arc::new(Database::open(options).await.unwrap());
        let (_, owner) = db.provision_tenant("relayql".into()).await.unwrap();
        let (_, other) = db.provision_tenant("other".into()).await.unwrap();
        let reader = db
            .issue_credential(
                "relayql".into(),
                "default".into(),
                Role::Reader,
                Some("notes".into()),
                600,
            )
            .await
            .unwrap();
        let value = "a\" OR TRUE; SELECT * FROM secret";
        for (key, docs) in [
            (&owner, vec![("first", 7), ("second", 19)]),
            (&other, vec![("private", 7)]),
        ] {
            db.authenticate(key)
                .await
                .unwrap()
                .transact(
                    docs.into_iter()
                        .map(|(id, amount)| Mutation::Insert {
                            collection: "notes".into(),
                            document: Document {
                                id: id.into(),
                                body: json!({"category":value,"amount":amount}),
                            },
                        })
                        .collect(),
                )
                .await
                .unwrap();
        }
        let running = Running::start(db.clone()).await;
        let statement = "SELECT amount FROM notes WHERE category = $category AND amount >= $price AND amount <= $price";
        let request = |statement, parameters: Value| {
            json!({"version":1,"request_id":"parameterized","command":{
                "op":"relayql","statement":statement,"parameters":parameters,"scan_limit":8
            }})
        };
        let bindings = json!({"category":value,"price":7});
        let run = |command| http(running.address, Some(&reader.api_key), command);
        assert_eq!(
            http(running.address, None, request(statement, bindings.clone()))
                .await
                .0,
            401
        );
        let capabilities: Value = reqwest::Client::new()
            .get(format!("http://{}/v1/agent/capabilities", running.address))
            .bearer_auth(&reader.api_key)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let (status, reply) = run(request(statement, bindings.clone())).await;
        if cfg!(feature = "relayql") {
            assert_eq!(capabilities["relayql_version"], 1);
            assert_eq!(status, 200, "{reply:?}");
            assert_eq!(reply["result"]["complete"], true);
            assert_eq!(
                reply["result"]["records"],
                json!([{"id":"first","fields":{"amount":7}}])
            );
            let forbidden = run(request("SELECT * FROM secret", json!({}))).await;
            assert_eq!(forbidden.0, 403);
            assert_eq!(forbidden.1["error"]["code"], "FORBIDDEN");
            for (query, bindings) in [
                (statement, json!({"category":value})),
                (statement, json!({"category":value,"price":"7"})),
                (statement, json!({"category":[value],"price":7})),
                (
                    statement,
                    json!({"category":value,"price":7,"unused":false}),
                ),
                (statement, json!({"category":"x".repeat(1025),"price":7})),
                ("SELECT * FROM $collection", json!({"collection":"notes"})),
            ] {
                let (status, reply) = run(request(query, bindings)).await;
                assert_eq!(status, 400, "{query} {reply:?}");
                assert_eq!(reply["error"]["code"], "INVALID_INPUT");
            }
            let mut limited = request("SELECT COUNT(*) FROM notes", json!({}));
            limited["command"]["scan_limit"] = json!(1);
            let (status, result) = run(limited).await;
            assert_eq!(status, 200);
            assert_eq!(result["result"]["complete"], false);
            assert_eq!(result["result"]["count"], Value::Null);
            let mut invalid_deadline = request(statement, bindings.clone());
            invalid_deadline["command"]["timeout_ms"] = json!(3001);
            assert_eq!(run(invalid_deadline).await.0, 400);

            let mut socket = Client::connect(running.address, &reader.api_key)
                .await
                .unwrap();
            socket
                .send_relayql(
                    "parameterized",
                    statement,
                    serde_json::from_value(bindings).unwrap(),
                    8,
                    Some(1000),
                )
                .await
                .unwrap();
            assert_eq!(response(&mut socket).await, reply["result"]);
        } else {
            assert_eq!(capabilities["relayql_version"], Value::Null);
            assert_eq!(status, 501);
            assert_eq!(reply["error"]["code"], "UNSUPPORTED_CAPABILITY");
        }
        running.stop().await;
        Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    }
}

#[tokio::test]
async fn prepared_relayql_is_scoped_bounded_and_revalidated_after_index_change() {
    for native in [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(any(feature = "native-shared-wal", feature = "graph"))]
        true,
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut options = Options::new(root.path());
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = relay_core::NativeDurability::Global;
        }
        let db = Arc::new(Database::open(options).await.unwrap());
        let (_, owner) = db.provision_tenant("prepared".into()).await.unwrap();
        let (_, other) = db.provision_tenant("outside".into()).await.unwrap();
        let reader = db
            .issue_credential(
                "prepared".into(),
                "default".into(),
                Role::Reader,
                Some("notes".into()),
                600,
            )
            .await
            .unwrap();
        let lookalike = db
            .issue_credential(
                "prepared".into(),
                "default".into(),
                Role::Reader,
                Some("notes".into()),
                600,
            )
            .await
            .unwrap();
        let text = "note\" OR TRUE; SELECT * FROM private";
        db.authenticate(&owner)
            .await
            .unwrap()
            .transact(vec![Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: "first".into(),
                    body: json!({"kind":text,"amount":7}),
                },
            }])
            .await
            .unwrap();
        let running = Running::start(db.clone()).await;
        let statement =
            "SELECT amount FROM notes WHERE kind = $key AND amount >= 5 AND amount <= $cap";
        let prepare = |statement, ttl_ms| {
            json!({"op":"relayql_prepare","statement":statement,
            "scan_limit":8,"parameter_types":{"key":"text","cap":"number"},"ttl_ms":ttl_ms})
        };
        let execute = |handle: &str| json!({"op":"relayql_execute","handle":handle,"parameters":{"key":text,"cap":7}});
        let request = |command| json!({"version":1,"request_id":"prepared","command":command});
        let run = |command| http(running.address, Some(&reader.api_key), request(command));
        let capabilities: Value = reqwest::Client::new()
            .get(format!("http://{}/v1/agent/capabilities", running.address))
            .bearer_auth(&reader.api_key)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let registered = run(prepare(statement, 60_000)).await;
        if !cfg!(feature = "prepared-relayql") {
            assert_eq!(registered.0, 501);
            assert_eq!(registered.1["error"]["code"], "UNSUPPORTED_CAPABILITY");
            assert_eq!(capabilities["prepared_relayql_version"], Value::Null);
            running.stop().await;
            Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
            continue;
        }
        assert_eq!(registered.0, 200, "{registered:?}");
        assert_eq!(capabilities["prepared_relayql_version"], 1);
        let handle = registered.1["result"]["handle"].as_str().unwrap();
        assert_eq!(
            http(running.address, None, request(execute(handle)))
                .await
                .0,
            401
        );
        for key in [&lookalike.api_key, &other] {
            let denied = http(running.address, Some(key), request(execute(handle))).await;
            assert_eq!(denied.0, 410);
            assert_eq!(denied.1["error"]["code"], "PREPARED_QUERY_STALE");
            assert_eq!(
                http(
                    running.address,
                    Some(key),
                    request(json!({"op":"relayql_invalidate","handle":handle}))
                )
                .await
                .0,
                410
            );
        }
        assert_eq!(
            run(prepare(
                "SELECT * FROM private WHERE kind = $key AND amount <= $cap",
                60_000
            ))
            .await
            .0,
            403
        );
        assert_eq!(
            run(prepare(
                "SELECT * FROM notes WHERE amount >= $key AND amount <= $cap",
                60_000
            ))
            .await
            .0,
            400
        );
        assert_eq!(run(prepare(statement, 60_001)).await.0, 400);
        for parameters in [
            json!({"key":text}),
            json!({"key":false,"cap":7}),
            json!({"key":text,"cap":"7"}),
            json!({"key":text,"cap":4}),
            json!({"key":text,"cap":7,"extra":1}),
        ] {
            let malformed = json!({"op":"relayql_execute","handle":handle,"parameters":parameters});
            assert_eq!(run(malformed).await.0, 400);
        }
        let current = run(execute(handle)).await;
        assert_eq!(current.0, 200, "{current:?}");
        assert_eq!(
            current.1["result"]["records"],
            json!([{"id":"first","fields":{"amount":7}}])
        );
        let expected = &current.1["result"];
        let mut socket = Client::connect(running.address, &reader.api_key)
            .await
            .unwrap();
        let network_execute = |handle: &str| serde_json::from_value(execute(handle)).unwrap();
        socket.send("first", network_execute(handle)).await.unwrap();
        assert_eq!(&response(&mut socket).await, expected);
        drop(socket);
        let mut reconnect = Client::connect(running.address, &reader.api_key)
            .await
            .unwrap();
        reconnect
            .send("again", network_execute(handle))
            .await
            .unwrap();
        let (parallel, ws) = tokio::join!(run(execute(handle)), response(&mut reconnect));
        assert_eq!(&parallel.1["result"], expected);
        assert_eq!(&ws, expected);
        drop(reconnect);

        // Ordinary data writes are visible on the next execution without a new handle.
        db.authenticate(&owner)
            .await
            .unwrap()
            .transact(vec![Mutation::Upsert {
                collection: "notes".into(),
                document: Document {
                    id: "first".into(),
                    body: json!({"kind":text,"amount":11}),
                },
            }])
            .await
            .unwrap();
        assert_eq!(run(execute(handle)).await.1["result"]["records"], json!([]));
        #[cfg(feature = "sqlite-backend")]
        if !native {
            assert_eq!(
                db.migrate_online(relay_core::OnlineMigration::ConversationEventIndex)
                    .await
                    .unwrap()
                    .len(),
                1,
            );
        }
        #[cfg(any(feature = "native-shared-wal", feature = "graph"))]
        if native {
            db.authenticate(&owner)
                .await
                .unwrap()
                .define_index(
                    "notes".into(),
                    relay_core::IndexDefinition {
                        name: "kind_lookup".into(),
                        fields: vec![relay_core::IndexField {
                            field: "kind".into(),
                            kind: relay_core::IndexKind::Text,
                        }],
                        unique: false,
                    },
                    false,
                )
                .await
                .unwrap();
        }
        let stale = run(execute(handle)).await;
        assert_eq!(
            (stale.0, &stale.1["error"]["code"]),
            (410, &json!("PREPARED_QUERY_STALE"))
        );

        let short = run(prepare(statement, 1)).await.1;
        let short = short["result"]["handle"].as_str().unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(run(execute(short)).await.0, 410);
        let mut handles = Vec::new();
        for _ in 0..8 {
            let registered = run(prepare(statement, 60_000)).await;
            assert_eq!(registered.0, 200, "{registered:?}");
            handles.push(
                registered.1["result"]["handle"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        assert_eq!(run(prepare(statement, 60_000)).await.0, 503);
        let invalidated = run(json!({"op":"relayql_invalidate","handle":handles[0]})).await;
        assert_eq!(invalidated.1["result"]["invalidated"], true);
        assert_eq!(run(execute(&handles[0])).await.0, 410);
        assert_eq!(run(prepare(statement, 60_000)).await.0, 200);
        running.stop().await;

        let reopened = Running::start(db.clone()).await;
        let stale = http(
            reopened.address,
            Some(&reader.api_key),
            request(execute(&handles[1])),
        )
        .await;
        assert_eq!(stale.0, 410);
        let fresh = http(
            reopened.address,
            Some(&reader.api_key),
            request(prepare(statement, 60_000)),
        )
        .await;
        assert_eq!(fresh.0, 200);
        db.revoke_credential(reader.id).await.unwrap();
        let fresh = fresh.1["result"]["handle"].as_str().unwrap();
        assert_eq!(
            http(
                reopened.address,
                Some(&reader.api_key),
                request(execute(fresh))
            )
            .await
            .0,
            401
        );
        reopened.stop().await;
        Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    }
}

#[tokio::test]
async fn request_timing_is_opt_in_and_reports_storage_and_response_stages() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
    let (_, key) = db.provision_tenant("timing".into()).await.unwrap();
    let (_, cold_key) = db.provision_tenant("cold".into()).await.unwrap();
    let running = Running::start(db.clone()).await;
    let address = running.address;
    let read = json!({"op":"get","collection":"notes","id":"missing"});
    let write = json!({"op":"transact","mutations":[{"op":"insert","collection":"notes",
        "document":{"id":"timed","body":{"value":1}}}]});
    for (opt_in, writing, access_key, command) in [
        (false, false, &key, read.clone()),
        (true, false, &cold_key, read),
        (true, true, &key, write),
    ] {
        let message = json!({"version":1,"request_id":"timing","command":command}).to_string();
        let mut connection = TcpStream::connect(address).await.unwrap();
        let header = if opt_in {
            "X-RelayDB-Timing: 1\r\n"
        } else {
            ""
        };
        let request = format!(
            "POST /v1/command HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n{header}Authorization: Bearer {access_key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{message}",
            message.len(),
        );
        connection.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        timeout(
            Duration::from_secs(5),
            connection.read_to_string(&mut reply),
        )
        .await
        .unwrap()
        .unwrap();
        let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
        let result = &serde_json::from_str::<Value>(body).unwrap()["result"];
        if writing {
            assert_eq!(*result, json!({"committed":true}));
        } else {
            assert_eq!(*result, Value::Null);
        }
        let timing = headers
            .lines()
            .find_map(|line| line.strip_prefix("server-timing: "));
        assert_eq!(timing.is_some(), opt_in);
        if let Some(timing) = timing {
            assert!(timing.contains("reader_queue;dur="));
            assert!(timing.contains("reader_service;dur="));
            assert!(timing.contains("writer_queue;dur="));
            assert!(timing.contains("writer_service;dur="));
            assert!(timing.contains("catalog_queue;dur="));
            assert!(timing.contains("catalog_service;dur="));
            let catalog_calls = usize::from(!writing);
            assert!(
                timing.contains(&format!("catalog_calls;desc=\"{catalog_calls}\"")),
                "{timing}"
            );
            assert!(timing.contains("serialize;dur="));
            assert!(timing.contains("arrival_unix_ns;desc=\""));
            assert!(
                timing.contains(if writing {
                    "writer_calls;desc=\"1\""
                } else {
                    "reader_calls;desc=\"1\""
                }),
                "{timing}"
            );
        }
    }
    running.stop().await;
    Arc::into_inner(db)
        .unwrap_or_else(|| panic!("runtime retains the database"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn authenticated_http_and_websocket_resume_committed_partition_events() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, chat_key) = db.provision_tenant("chat".into()).await.unwrap();
    let (_, outsider_key) = db.provision_tenant("other".into()).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve(listener, db.clone(), 16, async {
        let _ = shutdown.await;
    }));

    let head = json!({"version":1,"request_id":"head","command":{"op":"event_head"}});
    assert_eq!(http(address, None, head.clone()).await.0, 401);
    assert!(Client::connect(address, &"0".repeat(64)).await.is_err());
    assert_eq!(
        http(
            address,
            Some(&chat_key),
            json!({
                "version":2,"request_id":"bad","command":{"op":"event_head"}
            })
        )
        .await
        .1["error"]["code"],
        "UNSUPPORTED_VERSION"
    );
    let invalid = json!({
        "version":1,"request_id":"bad","command":{"op":"event_head","tenant_id":"other"}
    });
    assert!(
        serde_json::from_value::<relay_protocol::Request>(invalid.clone()).is_err(),
        "{invalid}"
    );
    let (status, body) = http(address, Some(&chat_key), invalid).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error"]["code"], "INVALID_REQUEST", "{body}");
    let (status, body) = http(address, Some(&chat_key), head).await;
    assert_eq!(status, 200);
    let origin: StreamCursor = serde_json::from_value(body["result"].clone()).unwrap();

    let mut reader = Client::connect(address, &chat_key).await.unwrap();
    let mut writer = Client::connect(address, &chat_key).await.unwrap();
    let filter = EventFilter {
        collection: Some("messages".into()),
        record_id: None,
        ..Default::default()
    };
    reader
        .send(
            "sub",
            Command::Subscribe {
                after: Some(origin.clone()),
                filter: filter.clone(),
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(receive(&mut reader).await, Message::Response { request_id: Some(id), .. } if id == "sub")
    );

    writer.send("write1", write("first")).await.unwrap();
    assert!(
        matches!(receive(&mut writer).await, Message::Response { request_id: Some(id), .. } if id == "write1")
    );
    let Message::Events { page, .. } = receive(&mut reader).await else {
        panic!("expected committed event")
    };
    assert_eq!(page.events[0].record_id, "first");
    drop(reader);

    writer.send("write2", write("second")).await.unwrap();
    assert!(matches!(
        receive(&mut writer).await,
        Message::Response { .. }
    ));
    writer.send("retry", write("second")).await.unwrap();
    assert!(matches!(
        receive(&mut writer).await,
        Message::Response { .. }
    ));
    let mut reconnect = Client::connect(address, &chat_key).await.unwrap();
    reconnect
        .send(
            "resume",
            Command::Subscribe {
                after: Some(page.cursor.clone()),
                filter: filter.clone(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        receive(&mut reconnect).await,
        Message::Response { .. }
    ));
    let Message::Events { page: replay, .. } = receive(&mut reconnect).await else {
        panic!("expected replayed event")
    };
    assert_eq!(replay.events.len(), 1);
    assert_eq!(replay.events[0].record_id, "second");
    let (status, body) = http(address, Some(&outsider_key), json!({
        "version":1,"request_id":"foreign","command":{"op":"replay","after":page.cursor,"limit":16}
    })).await;
    assert_eq!(status, 410);
    assert_eq!(body["error"]["code"], "RESYNC_REQUIRED");

    reconnect
        .send("presence-sub", Command::EphemeralSubscribe {})
        .await
        .unwrap();
    assert!(matches!(
        receive(&mut reconnect).await,
        Message::Response { .. }
    ));
    writer
        .send(
            "presence",
            Command::EphemeralSet {
                key: "presence".into(),
                value: json!("online"),
                ttl_ms: 5_000,
                expected_version: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        receive(&mut writer).await,
        Message::Response { .. }
    ));
    let Message::EphemeralUpdate { key, value, .. } = receive(&mut reconnect).await else {
        panic!("expected ephemeral update")
    };
    assert_eq!(key, "presence");
    assert_eq!(value.value, "online");

    stop.send(()).unwrap();
    assert!(
        timeout(Duration::from_secs(6), reconnect.recv())
            .await
            .unwrap()
            .is_err()
    );
    timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn websocket_holds_a_connection_slot_until_disconnect() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, key) = db.provision_tenant("chat".into()).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve(listener, db.clone(), 1, async {
        let _ = shutdown.await;
    }));

    let first = Client::connect(address, &key).await.unwrap();
    assert!(
        timeout(Duration::from_millis(100), Client::connect(address, &key))
            .await
            .is_err()
    );
    drop(first);
    let second = Client::connect(address, &key).await.unwrap();
    drop(second);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn same_socket_ram_command_can_finish_while_a_durable_write_is_blocked() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, key) = db.provision_tenant("chat".into()).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve(listener, db.clone(), 4, async {
        let _ = shutdown.await;
    }));

    let mut physical =
        rusqlite::Connection::open(directory.path().join("shards/shard-000001/data.db")).unwrap();
    let locked = physical
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let mut client = Client::connect(address, &key).await.unwrap();
    client
        .send("pending-durable", write("blocked"))
        .await
        .unwrap();
    client
        .send(
            "presence",
            Command::EphemeralIncrement {
                key: "status".into(),
                by: 1,
                ttl_ms: 10_000,
            },
        )
        .await
        .unwrap();
    let response = timeout(Duration::from_secs(1), client.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(response, Message::Response { request_id: Some(id), ref result, .. }
        if id == "presence" && result["value"] == 1)
    );
    locked.commit().unwrap();
    assert!(
        matches!(receive(&mut client).await, Message::Response { request_id: Some(id), .. }
        if id == "pending-durable")
    );
    drop(client);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

struct Running {
    address: std::net::SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Running {
    async fn start(db: Arc<Database>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, shutdown) = oneshot::channel();
        let task = tokio::spawn(relay_server::serve(listener, db, 16, async {
            let _ = shutdown.await;
        }));
        Self {
            address,
            stop,
            task,
        }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(10), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

async fn response(client: &mut Client) -> Value {
    match receive(client).await {
        Message::Response { result, .. } => result,
        message => panic!("expected response: {message:?}"),
    }
}

async fn code(client: &mut Client) -> String {
    match receive(client).await {
        Message::Error { error, .. } => error.code,
        message => panic!("expected error: {message:?}"),
    }
}

#[tokio::test]
async fn normal_http_and_websocket_commands_have_no_tenant_rate_quota() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    db.provision_tenant("burst".into()).await.unwrap();
    let reader = db
        .issue_credential(
            "burst".into(),
            "default".into(),
            Role::Reader,
            Some("messages".into()),
            600,
        )
        .await
        .unwrap();
    let running = Running::start(db.clone()).await;
    let request = |collection, id| {
        json!({"version":1,"request_id":id,"command":{
            "op":"get","collection":collection,"id":"missing"
        }})
    };
    let mut socket = Client::connect(running.address, &reader.api_key)
        .await
        .unwrap();
    for i in 0..64 {
        let (status, body) = http(
            running.address,
            Some(&reader.api_key),
            request("messages", format!("http-{i}")),
        )
        .await;
        assert_eq!(status, 200, "{body:?}");
        assert_eq!(body["result"], Value::Null);
        socket
            .send(
                format!("websocket-{i}"),
                Command::Get {
                    collection: "messages".into(),
                    id: "missing".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(response(&mut socket).await, Value::Null);
    }
    let (status, body) = http(
        running.address,
        Some(&reader.api_key),
        request("private", "forbidden".into()),
    )
    .await;
    assert_eq!(status, 403);
    assert_eq!(body["error"]["code"], "FORBIDDEN");
    drop(socket);
    running.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn jwt_roles_revocation_and_single_use_resume_survive_restart() {
    let directory = tempfile::tempdir().unwrap();
    let options = Options::new(directory.path());
    let db = Arc::new(Database::open(options.clone()).await.unwrap());
    let (_, writer_key) = db.provision_tenant("chat".into()).await.unwrap();
    let reader_key = db
        .issue_credential(
            "chat".into(),
            "default".into(),
            Role::Reader,
            Some("messages".into()),
            600,
        )
        .await
        .unwrap();
    let server = Running::start(db.clone()).await;
    let (status, token) = http_route(
        server.address,
        "/v1/access",
        Some(&reader_key.api_key),
        json!({}),
    )
    .await;
    assert_eq!(status, 200);
    let jwt = token["access_token"].as_str().unwrap().to_owned();
    let mut tampered = jwt.as_bytes().to_vec();
    let byte = tampered.last_mut().unwrap();
    *byte = if *byte == b'A' { b'w' } else { b'A' };
    assert!(
        Client::connect(server.address, std::str::from_utf8(&tampered).unwrap())
            .await
            .is_err()
    );
    assert_eq!(
        http_route(server.address, "/v1/access", Some(&jwt), json!({}))
            .await
            .0,
        401
    );

    let mut reader = Client::connect(server.address, &jwt).await.unwrap();
    reader.send("denied", write("no-write")).await.unwrap();
    assert_eq!(code(&mut reader).await, "FORBIDDEN");
    reader
        .send(
            "wrong-collection",
            Command::Get {
                collection: "secrets".into(),
                id: "r".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(code(&mut reader).await, "FORBIDDEN");
    reader
        .send(
            "all-collections",
            Command::Subscribe {
                after: None,
                filter: EventFilter::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(code(&mut reader).await, "FORBIDDEN");
    let filter = EventFilter {
        collection: Some("messages".into()),
        ..Default::default()
    };
    reader
        .send(
            "follow",
            Command::Follow {
                consumer: "chat-client".into(),
                after: None,
                resume_token: None,
                filter: filter.clone(),
            },
        )
        .await
        .unwrap();
    response(&mut reader).await;
    let mut writer = Client::connect(server.address, &writer_key).await.unwrap();
    writer.send("write", write("before-restart")).await.unwrap();
    response(&mut writer).await;
    let Message::Events { page, .. } = receive(&mut reader).await else {
        panic!("expected event page")
    };
    let mut future = page.cursor.clone();
    future.sequence += 100;
    reader
        .send(
            "bad-ack",
            Command::Acknowledge {
                subscription_id: "follow".into(),
                cursor: future,
            },
        )
        .await
        .unwrap();
    assert_eq!(code(&mut reader).await, "INVALID_INPUT");
    reader
        .send(
            "ack",
            Command::Acknowledge {
                subscription_id: "follow".into(),
                cursor: page.cursor.clone(),
            },
        )
        .await
        .unwrap();
    let result = response(&mut reader).await;
    let resume = result["resume_token"].as_str().unwrap().to_owned();
    assert!(Client::connect(server.address, &resume).await.is_err());
    drop(reader);
    drop(writer);
    server.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();

    let db = Arc::new(Database::open(options).await.unwrap());
    let server = Running::start(db.clone()).await;
    let mut writer = Client::connect(server.address, &writer_key).await.unwrap();
    writer.send("write", write("after-restart")).await.unwrap();
    response(&mut writer).await;
    let mut reader = Client::connect(server.address, &jwt).await.unwrap();
    let follow = |token| Command::Follow {
        consumer: "chat-client".into(),
        after: None,
        resume_token: token,
        filter: filter.clone(),
    };
    let mut wrong = Client::connect(server.address, &writer_key).await.unwrap();
    wrong
        .send("foreign-token", follow(Some(resume.clone())))
        .await
        .unwrap();
    assert_eq!(code(&mut wrong).await, "UNAUTHORIZED");
    reader
        .send("resume", follow(Some(resume.clone())))
        .await
        .unwrap();
    response(&mut reader).await;
    let Message::Events { page, .. } = receive(&mut reader).await else {
        panic!("expected replay")
    };
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].record_id, "after-restart");
    reader.send("reuse", follow(Some(resume))).await.unwrap();
    assert_eq!(code(&mut reader).await, "UNAUTHORIZED");

    let mut checkpoint_only = Client::connect(server.address, &jwt).await.unwrap();
    checkpoint_only.send("resume", follow(None)).await.unwrap();
    response(&mut checkpoint_only).await;
    let Message::Events { page, .. } = receive(&mut checkpoint_only).await else {
        panic!("expected checkpoint replay")
    };
    assert_eq!(page.events[0].record_id, "after-restart");

    db.revoke_credential(reader_key.id).await.unwrap();
    assert!(
        timeout(Duration::from_secs(3), reader.recv())
            .await
            .unwrap()
            .is_err()
    );
    assert!(Client::connect(server.address, &jwt).await.is_err());
    assert!(
        Client::connect(server.address, &reader_key.api_key)
            .await
            .is_err()
    );
    drop((wrong, writer, reader, checkpoint_only));
    server.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn fanout_filters_conversation_and_topic_on_multiple_shards() {
    let directory = tempfile::tempdir().unwrap();
    let mut options = Options::new(directory.path());
    options.initial_shards = 2;
    let db = Arc::new(Database::open(options).await.unwrap());
    let (shard_a, key_a) = db.provision_tenant("team".into()).await.unwrap();
    let (shard_b, key_b) = db
        .provision_partition("team".into(), "second".into(), "actor".into())
        .await
        .unwrap();
    assert_ne!(shard_a, shard_b);
    let (_, other_key) = db.provision_tenant("outside".into()).await.unwrap();
    db.provision_partition("outside".into(), "outside".into(), "actor".into())
        .await
        .unwrap();
    let access = db
        .issue_credential(
            "team".into(),
            "default".into(),
            Role::TenantReader,
            None,
            600,
        )
        .await
        .unwrap();
    let server = Running::start(db.clone()).await;
    let mut client = Client::connect(server.address, &access.api_key)
        .await
        .unwrap();
    let mut writer = Client::connect(server.address, &key_a).await.unwrap();
    let partitions = vec![
        PartitionOffset {
            partition_id: "default".into(),
            after: None,
        },
        PartitionOffset {
            partition_id: "second".into(),
            after: None,
        },
    ];
    let filter = EventFilter {
        conversation_id: Some("corridor".into()),
        topic: Some("calls".into()),
        ..Default::default()
    };
    writer
        .send(
            "denied",
            Command::TenantReplay {
                partitions: partitions.clone(),
                filter: filter.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(code(&mut writer).await, "FORBIDDEN");
    client
        .send("discover", Command::TenantPartitions { after: None })
        .await
        .unwrap();
    assert_eq!(response(&mut client).await.as_array().unwrap().len(), 2);
    client
        .send(
            "foreign",
            Command::TenantReplay {
                partitions: vec![PartitionOffset {
                    partition_id: "outside".into(),
                    after: None,
                }],
                filter: filter.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(code(&mut client).await, "NOT_FOUND");
    client
        .send(
            "watch",
            Command::TenantSubscribe {
                partitions: partitions.clone(),
                filter: filter.clone(),
            },
        )
        .await
        .unwrap();
    response(&mut client).await;

    let message = |id: &str, topic: &str| Mutation::Insert {
        collection: "messages".into(),
        document: Document {
            id: id.into(),
            body: json!({"conversation_id":"corridor", "topic":topic}),
        },
    };
    let first = db.authenticate(&key_a).await.unwrap();
    let second = db.authenticate(&key_b).await.unwrap();
    let outsider = db.authenticate(&other_key).await.unwrap();
    first
        .transact(vec![
            message("first", "calls"),
            message("wrong-topic", "music"),
        ])
        .await
        .unwrap();
    second
        .transact(vec![
            message("second", "calls"),
            Mutation::Delete {
                collection: "messages".into(),
                id: "second".into(),
            },
        ])
        .await
        .unwrap();
    outsider
        .transact(vec![message("secret", "calls")])
        .await
        .unwrap();
    let mut seen = Vec::new();
    while seen.len() < 3 {
        let Message::TenantEvents { partitions, .. } = receive(&mut client).await else {
            panic!("expected tenant events")
        };
        seen.extend(partitions.into_iter().flat_map(|entry| entry.page.events));
    }
    assert_eq!(
        seen.iter()
            .map(|event| (event.record_id.as_str(), event.operation.as_str()))
            .collect::<Vec<_>>(),
        [
            ("first", "insert"),
            ("second", "insert"),
            ("second", "delete")
        ]
    );
    assert!(
        seen.iter()
            .all(|event| event.topic.as_deref() == Some("calls"))
    );
    drop((writer, client));
    server.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn expired_credentials_close_existing_sockets() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    db.provision_tenant("tenant".into()).await.unwrap();
    let credential = db
        .issue_credential("tenant".into(), "default".into(), Role::Reader, None, 2)
        .await
        .unwrap();
    let server = Running::start(db.clone()).await;
    let mut client = Client::connect(server.address, &credential.api_key)
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_secs(4), client.recv())
            .await
            .unwrap()
            .is_err()
    );
    assert!(
        Client::connect(server.address, &credential.api_key)
            .await
            .is_err()
    );
    drop(client);
    server.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn voice_interrupt_cancels_over_websocket_while_the_shard_writer_is_locked() {
    use relay_core::{SessionFence, VoiceSession, VoiceTurn};

    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, key) = db.provision_tenant("voice".into()).await.unwrap();
    let server = Running::start(db.clone()).await;
    let mut session_client = Client::connect(server.address, &key).await.unwrap();
    session_client
        .send(
            "open",
            Command::VoiceOpen {
                session_id: "s".into(),
                conversation_id: "conversation".into(),
                ttl_seconds: 120,
            },
        )
        .await
        .unwrap();
    let session: VoiceSession =
        serde_json::from_value(response(&mut session_client).await).unwrap();
    let fence = session.fence;
    session_client
        .send(
            "watch",
            Command::VoiceWatch {
                fence: fence.clone(),
            },
        )
        .await
        .unwrap();
    response(&mut session_client).await;
    let mut writer = Client::connect(server.address, &key).await.unwrap();
    let mut control = Client::connect(server.address, &key).await.unwrap();

    let mut physical =
        rusqlite::Connection::open(directory.path().join("shards/shard-000001/data.db")).unwrap();
    let pending = physical
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    writer
        .send(
            "old",
            Command::VoiceCommit {
                fence: fence.clone(),
                turn: VoiceTurn {
                    transcript: "hello".into(),
                    generated: "old".into(),
                },
            },
        )
        .await
        .unwrap();
    control
        .send(
            "interrupt",
            Command::VoiceInterrupt {
                fence: fence.clone(),
                request_id: "barge-in".into(),
            },
        )
        .await
        .unwrap();
    let event = timeout(Duration::from_secs(1), session_client.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event, Message::VoiceCancelled { fence: actual, .. } if actual == fence));
    pending.commit().unwrap();
    assert_eq!(code(&mut writer).await, "STALE_FENCE");
    let next: SessionFence = serde_json::from_value(response(&mut control).await).unwrap();
    assert_eq!(next.turn_epoch, 1);
    writer
        .send("missing", Command::VoiceTurn { fence })
        .await
        .unwrap();
    assert!(response(&mut writer).await.is_null());
    drop((session_client, control, writer));
    server.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn leased_voice_media_and_client_gate_reject_stale_frames_end_to_end() {
    use relay_client::VoiceFrameGate;
    use relay_core::{VoiceAction, VoiceFrame, VoiceFrameData, VoiceLease, VoiceSession};

    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, key) = db.provision_tenant("voice".into()).await.unwrap();
    let server = Running::start(db.clone()).await;
    let mut worker = Client::connect(server.address, &key).await.unwrap();
    let mut listener = Client::connect(server.address, &key).await.unwrap();
    worker
        .send(
            "open",
            Command::VoiceOpen {
                session_id: "call".into(),
                conversation_id: "c".into(),
                ttl_seconds: 60,
            },
        )
        .await
        .unwrap();
    let session: VoiceSession = serde_json::from_value(response(&mut worker).await).unwrap();
    worker
        .send(
            "lease",
            Command::VoiceManage {
                request: VoiceAction::Acquire {
                    fence: session.fence,
                    previous: None,
                    ttl_seconds: 20,
                },
            },
        )
        .await
        .unwrap();
    let owner: VoiceLease =
        serde_json::from_value(response(&mut worker).await["data"].clone()).unwrap();
    listener
        .send(
            "frames",
            Command::VoiceFrames {
                fence: owner.fence.clone(),
            },
        )
        .await
        .unwrap();
    response(&mut listener).await;
    listener
        .send(
            "notice",
            Command::VoiceWatch {
                fence: owner.fence.clone(),
            },
        )
        .await
        .unwrap();
    response(&mut listener).await;
    let mut client_gate = VoiceFrameGate::default();
    client_gate.follow(owner.fence.clone());
    let mut old = None;
    for (index, data) in [
        VoiceFrameData::Transcript {
            text: "hello".into(),
        },
        VoiceFrameData::Token { text: "hi".into() },
        VoiceFrameData::Audio {
            bytes: vec![1, 2, 3, 4],
        },
    ]
    .into_iter()
    .enumerate()
    {
        let frame = VoiceFrame {
            fence: owner.fence.clone(),
            sequence: index as u32,
            data,
        };
        worker
            .send(
                "publish",
                Command::VoiceFramePublish {
                    lease: owner.token.clone(),
                    frame: frame.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(response(&mut worker).await["accepted"], true);
        let Message::VoiceFrame {
            frame: received, ..
        } = receive(&mut listener).await
        else {
            panic!("expected media")
        };
        assert_eq!(received, frame);
        assert!(client_gate.accept(&received));
        assert!(!client_gate.accept(&received));
        old = Some(frame);
    }
    worker
        .send(
            "interrupt",
            Command::VoiceInterrupt {
                fence: owner.fence.clone(),
                request_id: "barge".into(),
            },
        )
        .await
        .unwrap();
    response(&mut worker).await;
    loop {
        if let Message::VoiceCancelled { fence, .. } = receive(&mut listener).await {
            client_gate.cancel(&fence);
            break;
        }
    }
    let old = old.unwrap();
    assert!(!client_gate.accept(&old));
    worker
        .send(
            "late",
            Command::VoiceFramePublish {
                lease: owner.token,
                frame: old,
            },
        )
        .await
        .unwrap();
    assert_eq!(code(&mut worker).await, "STALE_FENCE");
    drop((worker, listener));
    server.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[cfg(feature = "graph")]
#[tokio::test]
async fn intelligent_context_uses_existing_http_scope() {
    use relay_core::persistent_memory::{MemoryScope, PersistentMemoryRequest};

    for native in [false, true]
        .into_iter()
        .filter(|native| *native || cfg!(feature = "sqlite-backend"))
    {
        let tmp = tempfile::tempdir().unwrap();
        let mut options = Options::new(tmp.path());
        options.native_storage = native;
        let db = Arc::new(Database::open(options).await.unwrap());
        let (_, owner) = db.provision_tenant("context".into()).await.unwrap();
        let reader = db
            .issue_credential(
                "context".into(),
                "default".into(),
                Role::Reader,
                Some("restricted".into()),
                600,
            )
            .await
            .unwrap();
        let tenant = db.authenticate(&owner).await.unwrap();
        tenant
            .persistent_memory(
                "memory".into(),
                MemoryScope::Shared,
                serde_json::from_value::<PersistentMemoryRequest>(json!({
                    "op":"remember", "id":"receipt", "mutation_id":"receipt",
                    "input":{"category":"records","key":"record","text":"first result",
                        "source":{"kind":"application","reference":"receipt-source"}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let running = Running::start(db.clone()).await;
        let request = json!({"version":1,"request_id":"intelligent","command":{
            "op":"intelligent_context","query":{"memory_collection":"memory","scope":"shared",
                "sources":{"lexical":"first","structured":true},
                "recall":{"category":"records", "timeout_ms":1000},
                "execution":"adaptive","max_context_tokens":1024}}});
        let (status, payload) = http(running.address, Some(&owner), request.clone()).await;
        assert_eq!(status, 200, "{payload}");
        assert_eq!(payload["result"]["context"]["records"][0]["id"], "receipt");
        assert_eq!(payload["result"]["sources"][0]["source"], "lexical");
        assert_eq!(payload["result"]["execution"]["mode"], "adaptive");
        assert_eq!(payload["result"]["execution"]["index_hydration_keys"], 1);
        assert_eq!(payload["result"]["token_budget"]["limit"], 1024);
        assert!(
            payload["result"]["token_budget"]["estimated_tokens"]
                .as_u64()
                .is_some()
        );
        let (status, payload) = http(running.address, Some(&reader.api_key), request.clone()).await;
        assert_eq!(status, 403);
        assert_eq!(payload["error"]["code"], "FORBIDDEN");
        assert_eq!(http(running.address, None, request).await.0, 401);
        running.stop().await;
        Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    }
}

#[cfg(feature = "graph")]
#[tokio::test]
async fn structured_graph_commands_share_the_authenticated_http_and_websocket_runtime() {
    let tmp = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(tmp.path())).await.unwrap());
    let (_, writer) = db.provision_tenant("graph".into()).await.unwrap();
    let (_, outsider) = db.provision_tenant("other".into()).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(relay_server::serve(listener, db, 8, async {
        let _ = shutdown.await;
    }));
    let request =
        |command: Value| json!({"version":1,"request_id":"graph-request","command":command});
    let insert = request(
        json!({"op":"graph_transact","collection":"knowledge","idempotency_key":"ingest-42",
        "mutations":[{"op":"put_node","value":{"node":{"id":"person","properties":{"locale":"en"},
        "fact":{"valid_from":0,"valid_until":null,"inferred":false,"evidence":"registration"}},"labels":["Customer"]}}]}),
    );
    assert_eq!(http(address, None, insert.clone()).await.0, 401);
    let (status, body) = http(address, Some(&writer), insert).await;
    assert_eq!(status, 200, "{body}");
    let get = json!({"op":"graph_query","collection":"knowledge","query":{"valid_at":1,"operation":{"op":"get_node","id":"person"}}});
    let (status, body) = http(address, Some(&outsider), request(get.clone())).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body.pointer("/result/data/kind"), Some(&json!("node")));
    assert_eq!(body.pointer("/result/data/node"), Some(&Value::Null));
    let mut limited = get.clone();
    limited["query"]["limits"] = json!({"max_result_bytes":256});
    let (status, denied) = http(address, None, request(limited.clone())).await;
    assert_eq!(status, 401);
    assert!(denied.pointer("/error/reason").is_none());
    let (status, limited_response) = http(address, Some(&writer), request(limited.clone())).await;
    assert_eq!(status, 503, "{limited_response}");
    assert_eq!(
        limited_response["error"],
        json!({"code":"OVERLOADED","reason":"result_bytes"})
    );
    let mut client = Client::connect(address, &writer).await.unwrap();
    client
        .send("small", serde_json::from_value(limited).unwrap())
        .await
        .unwrap();
    let Message::Error { error, .. } = receive(&mut client).await else {
        panic!("expected a bounded rejection");
    };
    assert_eq!(
        error.reason,
        Some(relay_core::GraphOverloadReason::ResultBytes)
    );
    client
        .send("lookup", serde_json::from_value(get).unwrap())
        .await
        .unwrap();
    let Message::Response {
        request_id, result, ..
    } = receive(&mut client).await
    else {
        panic!("expected graph response");
    };
    assert_eq!(request_id.as_deref(), Some("lookup"));
    assert_eq!(result.pointer("/data/node/node/id"), Some(&json!("person")));
    drop(client);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
