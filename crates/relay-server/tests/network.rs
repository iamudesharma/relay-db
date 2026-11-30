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
