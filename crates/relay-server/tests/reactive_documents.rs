use std::{net::SocketAddr, sync::Arc, time::Duration};

use relay_client::Client;
use relay_core::{Database, Options};
use relay_protocol::{Command, Message};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

struct TestServer {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl TestServer {
    async fn start(db: &Arc<Database>) -> Self {
        Self::with_metrics(db, 16, relay_server::ServerMetrics::default()).await
    }

    async fn with_metrics(
        db: &Arc<Database>,
        limit: usize,
        metrics: relay_server::ServerMetrics,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(relay_server::serve_with_metrics(
            listener,
            db.clone(),
            limit,
            metrics,
            async move {
                stopped.await.ok();
            },
        ));
        Self { addr, stop, task }
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(3), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

async fn receive(ws: &mut Client) -> Message {
    timeout(Duration::from_secs(8), ws.recv())
        .await
        .unwrap()
        .unwrap()
}

fn subscribe(query: &Value, resume_token: Option<&str>) -> Command {
    serde_json::from_value(json!({
        "op":"reactive_subscribe", "query":query, "resume_token":resume_token,
    }))
    .unwrap()
}

fn key_query(collection: &str, id: &str) -> Value {
    json!({"collection":collection,"target":{"by":"key","id":id}})
}

#[cfg(all(feature = "sqlite-backend", not(feature = "reactive-subscriptions")))]
#[tokio::test]
async fn disabled_build_says_unsupported_over_existing_websocket() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
    let (_, key) = db
        .provision_tenant("disabled-document-watch".into())
        .await
        .unwrap();
    let server = TestServer::start(&db).await;
    let mut client = Client::connect(server.addr, &key).await.unwrap();
    client
        .send("register", subscribe(&key_query("items", "wanted"), None))
        .await
        .unwrap();
    assert!(matches!(
        receive(&mut client).await,
        Message::Error { error, .. } if error.code == "UNSUPPORTED_CAPABILITY"
    ));
    drop(client);
    server.close().await;
    Arc::into_inner(db).unwrap().close().await.unwrap();
}

#[cfg(feature = "reactive-subscriptions")]
mod enabled {
    use relay_core::{Document, EventPage, Mutation, Role, Tenant};

    use super::*;

    async fn control(ws: &mut Client, id: &str, command: Command) -> Value {
        ws.send(id, command).await.unwrap();
        match receive(ws).await {
            Message::Response {
                request_id, result, ..
            } => {
                assert_eq!(request_id.as_deref(), Some(id));
                result
            }
            message => panic!("expected a control response for {id}, got {message:?}"),
        }
    }

    async fn failure(ws: &mut Client, id: &str, command: Command, code: &str) {
        ws.send(id, command).await.unwrap();
        assert!(matches!(
            receive(ws).await,
            Message::Error { request_id, error, .. }
                if request_id.as_deref() == Some(id) && error.code == code
        ));
    }

    async fn ack(ws: &mut Client, subscription: &str, token: &str) {
        let response = control(
            ws,
            "confirm",
            Command::ReactiveAcknowledge {
                subscription_id: subscription.into(),
                resume_token: token.into(),
            },
        )
        .await;
        assert_eq!(response["acknowledged"], true);
    }

    async fn changes(ws: &mut Client, subscription: &str) -> (EventPage, String) {
        loop {
            let Message::ReactiveChanges {
                subscription_id,
                page,
                resume_token,
                ..
            } = receive(ws).await
            else {
                panic!("expected a reactive change notification")
            };
            assert_eq!(subscription_id, subscription);
            if page.events.is_empty() {
                ack(ws, subscription, &resume_token).await;
            } else {
                return (page, resume_token);
            }
        }
    }

    fn options(path: &std::path::Path, native: bool) -> Options {
        let mut options = Options::new(path);
        options.initial_shards = 1;
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = relay_core::NativeDurability::Global;
        }
        options
    }

    async fn upsert(owner: &Tenant<'_>, collection: &str, id: &str, open: bool, score: i32) {
        owner
            .transact(vec![Mutation::Upsert {
                collection: collection.into(),
                document: Document {
                    id: id.into(),
                    body: json!({"open":open,"score":score}),
                },
            }])
            .await
            .unwrap();
    }

    fn backends() -> &'static [bool] {
        &[
            #[cfg(feature = "sqlite-backend")]
            false,
            #[cfg(feature = "native-shared-wal")]
            true,
        ]
    }

    fn predicate_query(limit: u32) -> Value {
        json!({"collection":"items","target":{"by":"predicate","query":{
            "after_id":"a", "through_id":"x", "scan_limit":16,
            "filters":[{"field":"open","value":true}],
            "ranges":[{"field":"score","min":0,"max":5}],
            "select":{"kind":"indexed_records","limit":limit}
        }}})
    }

    #[cfg(feature = "reactive-shared-evaluation")]
    #[tokio::test]
    async fn equivalent_predicates_reuse_one_exact_projection_across_authorized_sockets() {
        use futures_util::future::join_all;

        for &native in backends() {
            let root = tempfile::tempdir().unwrap();
            let db = Arc::new(Database::open(options(root.path(), native)).await.unwrap());
            let (_, writer_key) = db.provision_tenant("fanout".into()).await.unwrap();
            let (_, other_key) = db.provision_tenant("separate-tenant".into()).await.unwrap();
            let reader = db
                .issue_credential(
                    "fanout".into(),
                    "default".into(),
                    Role::Reader,
                    Some("items".into()),
                    600,
                )
                .await
                .unwrap();
            let restricted = db
                .issue_credential(
                    "fanout".into(),
                    "default".into(),
                    Role::Reader,
                    Some("closed".into()),
                    600,
                )
                .await
                .unwrap();
            let metrics = relay_server::ServerMetrics::default();
            let server = TestServer::with_metrics(&db, 24, metrics.clone()).await;
            let writer = db.authenticate(&writer_key).await.unwrap();
            let other = db.authenticate(&other_key).await.unwrap();
            let query = predicate_query(4);
            let mut denied = Client::connect(server.addr, &restricted.api_key)
                .await
                .unwrap();
            failure(&mut denied, "denied", subscribe(&query, None), "FORBIDDEN").await;
            let mut inverse = query.clone();
            inverse["target"]["query"]["filters"][0]["value"] = json!(false);
            let mut inverse_socket = Client::connect(server.addr, &reader.api_key).await.unwrap();
            let state = control(&mut inverse_socket, "inverse", subscribe(&inverse, None)).await;
            ack(
                &mut inverse_socket,
                "inverse",
                state["resume_token"].as_str().unwrap(),
            )
            .await;

            let mut unrelated = Client::connect(server.addr, &other_key).await.unwrap();
            let state = control(&mut unrelated, "tenant", subscribe(&query, None)).await;
            ack(
                &mut unrelated,
                "tenant",
                state["resume_token"].as_str().unwrap(),
            )
            .await;

            let mut watchers = Vec::new();
            for i in 0..12 {
                let key = if i % 2 == 0 {
                    &writer_key
                } else {
                    &reader.api_key
                };
                let mut watcher = Client::connect(server.addr, key).await.unwrap();
                let state = control(&mut watcher, "tracked", subscribe(&query, None)).await;
                assert_eq!(state["delivery"], "predicate");
                ack(
                    &mut watcher,
                    "tracked",
                    state["resume_token"].as_str().unwrap(),
                )
                .await;
                watchers.push(watcher);
            }

            upsert(&writer, "items", "member", true, 3).await;
            let pages = join_all(
                watchers
                    .iter_mut()
                    .map(|watcher| changes(watcher, "tracked")),
            )
            .await;
            for (page, _) in &pages {
                assert_eq!(page.events, pages[0].0.events);
                assert_eq!(page.events[0].operation, "enter");
            }
            let Message::ReactiveChanges {
                page, resume_token, ..
            } = receive(&mut inverse_socket).await
            else {
                panic!("inverse watch must receive the cursor-only frame");
            };
            assert!(page.events.is_empty());
            assert_eq!(page.cursor, pages[0].0.cursor);
            ack(&mut inverse_socket, "inverse", &resume_token).await;
            assert!(
                timeout(Duration::from_millis(40), unrelated.recv())
                    .await
                    .is_err()
            );
            let measured = metrics.reactive_sharing();
            assert_eq!(
                measured.projection_reads, 2,
                "one read per distinct predicate"
            );
            assert_eq!(measured.projection_reuses, 11);
            assert!(measured.replay_reuses >= 11);
            assert_eq!(measured.projection_capacity_fallbacks, 0);

            let mut wrong_credential = Client::connect(server.addr, &reader.api_key).await.unwrap();
            failure(
                &mut wrong_credential,
                "bound",
                subscribe(&query, Some(&pages[0].1)),
                "UNAUTHORIZED",
            )
            .await;
            upsert(&other, "items", "member", true, 3).await;
            let (other_page, _) = changes(&mut unrelated, "tenant").await;
            assert_eq!(other_page.events[0].tenant_id, "separate-tenant");
            assert_ne!(other_page.cursor.stream_id, pages[0].0.cursor.stream_id);
            assert_eq!(metrics.reactive_sharing().projection_reads, 3);
            drop((
                watchers,
                wrong_credential,
                unrelated,
                inverse_socket,
                denied,
            ));
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();
        }
    }

    #[cfg(feature = "workflow-runtime")]
    #[tokio::test]
    async fn workflow_status_advances_document_cursors_without_a_document_delta() {
        use relay_core::{
            EventFilter,
            durable_jobs::{JobRequest, WORKFLOW_STATUS_TOPIC},
        };

        for &native in backends() {
            let root = tempfile::tempdir().unwrap();
            let db = Arc::new(Database::open(options(root.path(), native)).await.unwrap());
            let (_, key) = db.provision_tenant("workflow-watch".into()).await.unwrap();
            let owner = db.authenticate(&key).await.unwrap();
            let server = TestServer::start(&db).await;
            let before = owner.event_head().await.unwrap();
            let mut predicate = Client::connect(server.addr, &key).await.unwrap();
            let mut query = Client::connect(server.addr, &key).await.unwrap();
            let exact = predicate_query(4);
            let mut coarse = exact.clone();
            coarse["target"]["by"] = "query".into();
            for (watch, target) in [(&mut predicate, &exact), (&mut query, &coarse)] {
                let response = control(watch, "watch", subscribe(target, None)).await;
                ack(watch, "watch", response["resume_token"].as_str().unwrap()).await;
            }
            let request: JobRequest = serde_json::from_value(json!({
                "op":"workflow_enqueue_observed",
                "spec": {"idempotency_key":"observed", "steps":[
                    {"key":"verify", "task":{"kind":"verify", "payload":"fixture"}}
                ]}
            }))
            .unwrap();
            owner.durable_job("items".into(), request).await.unwrap();
            let page = owner
                .read_events(
                    Some(before.clone()),
                    EventFilter {
                        collection: Some("items".into()),
                        topic: Some(WORKFLOW_STATUS_TOPIC.into()),
                        ..EventFilter::default()
                    },
                    8,
                )
                .await
                .unwrap();
            assert_eq!(page.events.len(), 1);
            assert!(page.events[0].is_workflow_status());
            for watch in [&mut predicate, &mut query] {
                let Message::ReactiveChanges { page: delta, .. } = receive(watch).await else {
                    panic!("expected document watch cursor advance");
                };
                assert!(delta.events.is_empty());
                assert_eq!(delta.cursor, page.cursor);
            }
            drop((predicate, query));
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();
        }
    }

    #[cfg(all(
        feature = "reactive-shared-evaluation",
        feature = "remote-durable-workflows",
        feature = "workflow-runtime"
    ))]
    #[tokio::test]
    async fn voice_metadata_and_workflow_replay_share_only_matching_filters() {
        use relay_core::{
            ChangeEvent, EventFilter, StreamCursor,
            durable_jobs::{WORKFLOW_STATUS_TOPIC, WorkflowCursor, WorkflowTickOptions},
        };

        const COLLECTION: &str = "duplex_sessions";
        const SESSION: &str = "session-a";

        fn record_filter(id: &str) -> EventFilter {
            EventFilter {
                collection: Some(COLLECTION.into()),
                record_id: Some(id.into()),
                ..EventFilter::default()
            }
        }

        async fn through(socket: &mut Client, id: &str, head: &StreamCursor) -> Vec<ChangeEvent> {
            let mut events = Vec::new();
            loop {
                let Message::Events {
                    subscription_id,
                    page,
                    ..
                } = receive(socket).await
                else {
                    panic!("expected a durable event page");
                };
                assert_eq!(subscription_id, id);
                assert_eq!(page.cursor.stream_id, head.stream_id);
                assert_eq!(page.cursor.generation, head.generation);
                assert!(page.cursor.sequence <= head.sequence);
                events.extend(page.events);
                if page.cursor == *head {
                    return events;
                }
            }
        }

        for &native in backends() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Arc::new(Database::open(options.clone()).await.unwrap());
            let (_, owner_key) = db.provision_tenant("duplex-replay".into()).await.unwrap();
            let reader_key = db
                .issue_credential(
                    "duplex-replay".into(),
                    "default".into(),
                    Role::Reader,
                    Some(COLLECTION.into()),
                    600,
                )
                .await
                .unwrap()
                .api_key;
            let owner = db.authenticate(&owner_key).await.unwrap();
            let metrics = relay_server::ServerMetrics::default();
            let server = TestServer::with_metrics(&db, 16, metrics.clone()).await;
            let mut writer = Client::connect(server.addr, &owner_key).await.unwrap();
            let workflow_filter = EventFilter {
                collection: Some(COLLECTION.into()),
                topic: Some(WORKFLOW_STATUS_TOPIC.into()),
                ..EventFilter::default()
            };
            let session_filter = record_filter(SESSION);
            let before = owner.event_head().await.unwrap();
            let observed = || Command::DurableWorkflow {
                collection: COLLECTION.into(),
                request: json!({
                    "op":"workflow_enqueue_observed",
                    "spec":{
                        "idempotency_key":"duplex-post-call",
                        "document":{"op":"insert","collection":COLLECTION,
                            "document":{"id":SESSION,"body":{"status":"ended"}}},
                        "steps":[{"key":"verify","task":{"kind":"verify","payload":"fixture"}}]
                    }
                }),
            };
            let mut denied = Client::connect(server.addr, &reader_key).await.unwrap();
            failure(&mut denied, "read-cannot-enqueue", observed(), "FORBIDDEN").await;
            failure(
                &mut denied,
                "off-scope",
                Command::Subscribe {
                    after: Some(before.clone()),
                    filter: EventFilter {
                        collection: Some("unrelated".into()),
                        ..session_filter.clone()
                    },
                },
                "FORBIDDEN",
            )
            .await;
            drop(denied);

            let filters = [
                ("voice-owner", &owner_key, session_filter.clone()),
                ("voice-reader", &reader_key, session_filter.clone()),
                ("workflow-owner", &owner_key, workflow_filter.clone()),
                ("workflow-reader", &reader_key, workflow_filter.clone()),
                ("other-session", &reader_key, record_filter("session-b")),
            ];
            let mut sockets = Vec::new();
            for (id, key, filter) in &filters {
                let mut socket = Client::connect(server.addr, key).await.unwrap();
                control(
                    &mut socket,
                    id,
                    Command::Follow {
                        consumer: (*id).into(),
                        after: Some(before.clone()),
                        resume_token: None,
                        filter: filter.clone(),
                    },
                )
                .await;
                sockets.push(socket);
            }
            timeout(Duration::from_secs(4), async {
                while metrics.reactive_sharing().replay_reuses < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let reply = control(&mut writer, "finalize", observed()).await;
            let workflow_id = reply["workflow"]["id"].as_str().unwrap();
            let head = owner.event_head().await.unwrap();
            let mut deliveries = Vec::new();
            for (socket, (id, _, _)) in sockets.iter_mut().zip(&filters) {
                deliveries.push(through(socket, id, &head).await);
            }
            assert_eq!(deliveries[0], deliveries[1]);
            assert_eq!(deliveries[0].len(), 1);
            assert_eq!(deliveries[0][0].record_id, SESSION);
            assert!(!deliveries[0][0].is_workflow_status());
            assert_eq!(deliveries[2], deliveries[3]);
            assert_eq!(deliveries[2].len(), 1);
            assert_eq!(deliveries[2][0].record_id, workflow_id);
            assert!(deliveries[2][0].is_workflow_status());
            assert!(deliveries[4].is_empty());
            assert_eq!(metrics.reactive_sharing().replay_capacity_fallbacks, 0);

            let mut tokens = Vec::new();
            for index in [1, 3] {
                let response = control(
                    &mut sockets[index],
                    "ack",
                    Command::Acknowledge {
                        subscription_id: filters[index].0.into(),
                        cursor: head.clone(),
                    },
                )
                .await;
                tokens.push(response["resume_token"].as_str().unwrap().to_owned());
            }
            drop((writer, sockets));
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();

            let db = Arc::new(Database::open(options).await.unwrap());
            let owner = db.authenticate(&owner_key).await.unwrap();
            owner.transact(vec![
                Mutation::Update {
                    collection: COLLECTION.into(),
                    document: Document { id: SESSION.into(), body: json!({"status":"archived"}) },
                },
                Mutation::Insert {
                    collection: COLLECTION.into(),
                    document: Document {
                        id: workflow_id.into(),
                        body: json!({"topic":WORKFLOW_STATUS_TOPIC,"conversation_id":"completed"}),
                    },
                },
            ]).await.unwrap();
            let tick = owner
                .advance_workflows(
                    COLLECTION,
                    &WorkflowTickOptions::new("duplex-runner".into()),
                    &mut WorkflowCursor::default(),
                )
                .await
                .unwrap();
            assert_eq!(tick.handled_jobs, 1);
            let latest = owner.event_head().await.unwrap();
            let server = TestServer::start(&db).await;
            let mut wrong = Client::connect(server.addr, &owner_key).await.unwrap();
            for (&index, token) in [1, 3].iter().zip(tokens) {
                let (id, _, filter) = &filters[index];
                let reconnect = |token| Command::Follow {
                    consumer: (*id).into(),
                    after: None,
                    resume_token: Some(token),
                    filter: filter.clone(),
                };
                failure(
                    &mut wrong,
                    "wrong-credential",
                    reconnect(token.clone()),
                    "UNAUTHORIZED",
                )
                .await;
                let mut socket = Client::connect(server.addr, &reader_key).await.unwrap();
                control(&mut socket, id, reconnect(token)).await;
                let events = through(&mut socket, id, &latest).await;
                assert!(events.iter().all(|event| event.sequence > head.sequence));
                if index == 1 {
                    assert_eq!(events.len(), 1);
                    assert_eq!(events[0].record_id, SESSION);
                    assert_eq!(events[0].operation, "update");
                } else {
                    assert_eq!(events.len(), 2);
                    assert!(events.iter().all(|event| event.record_id == workflow_id));
                    assert!(!events[0].is_workflow_status());
                    assert!(events[1].is_workflow_status());
                    assert_eq!(events[1].conversation_id.as_deref(), Some("completed"));
                }
            }
            drop(wrong);
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn predicate_deltas_filter_unrelated_changes_and_replay_the_same_update_after_restart() {
        for &native in backends() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Arc::new(Database::open(options.clone()).await.unwrap());
            let (_, key) = db.provision_tenant("deltas".into()).await.unwrap();
            let reader = db
                .issue_credential(
                    "deltas".into(),
                    "default".into(),
                    Role::Reader,
                    Some("items".into()),
                    600,
                )
                .await
                .unwrap();
            let server = TestServer::start(&db).await;
            let mut ws = Client::connect(server.addr, &reader.api_key).await.unwrap();
            let capability: Value = reqwest::Client::new()
                .get(format!("http://{}/v1/agent/capabilities", server.addr))
                .bearer_auth(&reader.api_key)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(
                capability
                    .to_string()
                    .contains("\"reactive_predicate_subscriptions\":true")
            );
            let query = predicate_query(4);
            let mut forbidden = query.clone();
            forbidden["collection"] = "secret".into();
            failure(
                &mut ws,
                "prohibited",
                subscribe(&forbidden, None),
                "FORBIDDEN",
            )
            .await;
            let registered = control(&mut ws, "deltas", subscribe(&query, None)).await;
            assert_eq!(registered["delivery"], "predicate");
            assert_eq!(registered["snapshot"]["page"]["records"], json!([]));
            ack(
                &mut ws,
                "deltas",
                registered["resume_token"].as_str().unwrap(),
            )
            .await;
            let owner = db.authenticate(&key).await.unwrap();
            upsert(&owner, "items", "member", false, 3).await;
            let Message::ReactiveChanges {
                page, resume_token, ..
            } = receive(&mut ws).await
            else {
                panic!("expected cursor-only advance for unrelated row")
            };
            assert!(page.events.is_empty());
            ack(&mut ws, "deltas", &resume_token).await;
            upsert(&owner, "items", "zzz", true, 3).await;
            let Message::ReactiveChanges {
                page, resume_token, ..
            } = receive(&mut ws).await
            else {
                panic!("expected cursor-only advance for out-of-range row")
            };
            assert!(page.events.is_empty());
            ack(&mut ws, "deltas", &resume_token).await;
            upsert(&owner, "items", "member", true, 3).await;
            let (entered, enter_token) = changes(&mut ws, "deltas").await;
            assert_eq!(entered.events[0].operation, "enter");
            ack(&mut ws, "deltas", &enter_token).await;
            upsert(&owner, "items", "member", true, 4).await;
            let (updated, _) = changes(&mut ws, "deltas").await;
            assert_eq!(updated.events[0].operation, "update");
            let raw = owner
                .read_events(Some(entered.cursor), relay_core::EventFilter::default(), 2)
                .await
                .unwrap();
            assert_eq!(raw.events[0].operation, "upsert");
            assert_eq!(raw.events[0].event_id, updated.events[0].event_id);
            drop(ws);
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();

            let db = Arc::new(Database::open(options).await.unwrap());
            let server = TestServer::start(&db).await;
            let mut ws = Client::connect(server.addr, &reader.api_key).await.unwrap();
            let registered =
                control(&mut ws, "resumed", subscribe(&query, Some(&enter_token))).await;
            assert_eq!(registered["delivery"], "predicate");
            assert!(registered["snapshot"].is_null());
            let (repeated, token) = changes(&mut ws, "resumed").await;
            assert_eq!(repeated.events, updated.events);
            assert_eq!(repeated.cursor, updated.cursor);
            ack(&mut ws, "resumed", &token).await;
            let owner = db.authenticate(&key).await.unwrap();
            upsert(&owner, "items", "member", true, 6).await;
            let (exited, token) = changes(&mut ws, "resumed").await;
            assert_eq!(exited.events[0].operation, "exit");
            ack(&mut ws, "resumed", &token).await;
            upsert(&owner, "items", "member", true, 5).await;
            let (reentered, token) = changes(&mut ws, "resumed").await;
            assert_eq!(reentered.events[0].operation, "enter");
            ack(&mut ws, "resumed", &token).await;
            owner
                .transact(vec![Mutation::Delete {
                    collection: "items".into(),
                    id: "member".into(),
                }])
                .await
                .unwrap();
            let (deleted, token) = changes(&mut ws, "resumed").await;
            assert_eq!(deleted.events[0].operation, "exit");
            ack(&mut ws, "resumed", &token).await;
            owner
                .transact(
                    [("second", true), ("ignored", false), ("first", true)]
                        .into_iter()
                        .map(|(id, open)| Mutation::Insert {
                            collection: "items".into(),
                            document: Document {
                                id: id.into(),
                                body: json!({"open":open,"score":2}),
                            },
                        })
                        .collect(),
                )
                .await
                .unwrap();
            let (batch, token) = changes(&mut ws, "resumed").await;
            assert_eq!(batch.events.len(), 2);
            assert_eq!(batch.events[0].record_id, "second");
            assert_eq!(batch.events[1].record_id, "first");
            assert!(batch.events.iter().all(|event| event.operation == "enter"));
            assert!(batch.events[0].sequence < batch.events[1].sequence);
            assert_eq!(
                batch.events[0].transaction_id,
                batch.events[1].transaction_id
            );
            ack(&mut ws, "resumed", &token).await;
            drop(ws);
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn predicate_falls_back_for_repeated_keys_or_incomplete_membership() {
        for &native in backends() {
            let root = tempfile::tempdir().unwrap();
            let db = Arc::new(Database::open(options(root.path(), native)).await.unwrap());
            let (_, key) = db.provision_tenant("fallback".into()).await.unwrap();
            let server = TestServer::start(&db).await;
            let mut ws = Client::connect(server.addr, &key).await.unwrap();
            let query = predicate_query(2);
            let first = control(&mut ws, "initial", subscribe(&query, None)).await;
            assert_eq!(first["delivery"], "predicate");
            let first = first["resume_token"].as_str().unwrap();
            drop(ws);
            let owner = db.authenticate(&key).await.unwrap();
            upsert(&owner, "items", "member", true, 3).await;
            upsert(&owner, "items", "member", false, 3).await;
            let mut ws = Client::connect(server.addr, &key).await.unwrap();
            control(&mut ws, "replay", subscribe(&query, Some(first))).await;
            let (changeset, invalidated) = changes(&mut ws, "replay").await;
            assert_eq!(
                changeset
                    .events
                    .iter()
                    .map(|event| event.operation.as_str())
                    .collect::<Vec<_>>(),
                ["invalidate", "invalidate"]
            );
            assert!(changeset.events[0].sequence < changeset.events[1].sequence);
            ack(&mut ws, "replay", &invalidated).await;
            let resumed = control(&mut ws, "fallback", subscribe(&query, Some(&invalidated))).await;
            assert_eq!(resumed["delivery"], "invalidate");
            let fresh = control(&mut ws, "fresh", subscribe(&query, None)).await;
            assert_eq!(fresh["delivery"], "predicate");
            ack(&mut ws, "fresh", fresh["resume_token"].as_str().unwrap()).await;
            upsert(&owner, "items", "member", true, 2).await;
            let (_, token) = changes(&mut ws, "fresh").await;
            ack(&mut ws, "fresh", &token).await;
            upsert(&owner, "items", "second", true, 2).await;
            let (_, token) = changes(&mut ws, "fresh").await;
            ack(&mut ws, "fresh", &token).await;
            upsert(&owner, "items", "third", true, 2).await;
            let (over, token) = changes(&mut ws, "fresh").await;
            assert_eq!(over.events[0].operation, "invalidate");
            ack(&mut ws, "fresh", &token).await;
            let incomplete = control(&mut ws, "incomplete", subscribe(&query, None)).await;
            assert_eq!(incomplete["delivery"], "invalidate");
            assert_eq!(incomplete["snapshot"]["page"]["complete"], false);
            drop(ws);
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn key_cursor_reconnects_and_repeats_delivery_across_restart_then_resyncs_after_retention()
     {
        for &native in backends() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Arc::new(Database::open(options.clone()).await.unwrap());
            let (_, owner_key) = db.provision_tenant("watch".into()).await.unwrap();
            let (_, other_tenant_key) = db.provision_tenant("other".into()).await.unwrap();
            let reader = db
                .issue_credential(
                    "watch".into(),
                    "default".into(),
                    Role::Reader,
                    Some("items".into()),
                    600,
                )
                .await
                .unwrap();
            let server = TestServer::start(&db).await;
            let mut ws = Client::connect(server.addr, &reader.api_key).await.unwrap();
            failure(
                &mut ws,
                "restricted",
                subscribe(&key_query("secret", "wanted"), None),
                "FORBIDDEN",
            )
            .await;
            let query = key_query("items", "wanted");
            let registration = control(&mut ws, "watch-key", subscribe(&query, None)).await;
            assert_eq!(registration["snapshot"]["kind"], "record");
            assert!(registration["snapshot"]["record"].is_null());
            assert_eq!(registration["cursor"], registration["snapshot"]["cursor"]);
            let checkpoint = registration["resume_token"].as_str().unwrap().to_owned();
            ack(&mut ws, "watch-key", &checkpoint).await;
            let owner = db.authenticate(&owner_key).await.unwrap();
            let neighbor = db.authenticate(&other_tenant_key).await.unwrap();
            upsert(&neighbor, "items", "wanted", false, -1).await;
            upsert(&owner, "secret", "wanted", false, -1).await;
            upsert(&owner, "items", "unwanted", true, 1).await;
            owner
                .transact(vec![Mutation::Insert {
                    collection: "items".into(),
                    document: Document {
                        id: "wanted".into(),
                        body: json!({"open":true}),
                    },
                }])
                .await
                .unwrap();
            let (before, _) = changes(&mut ws, "watch-key").await;
            assert_eq!(before.events.len(), 1);
            assert_eq!(before.events[0].operation, "insert");
            assert_eq!(before.events[0].record_id, "wanted");
            assert_eq!(before.events[0].tenant_id, "watch");
            drop(ws);
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();

            let db = Arc::new(Database::open(options).await.unwrap());
            let server = TestServer::start(&db).await;
            let mut foreign = Client::connect(server.addr, &other_tenant_key)
                .await
                .unwrap();
            failure(
                &mut foreign,
                "foreign",
                subscribe(&query, Some(&checkpoint)),
                "UNAUTHORIZED",
            )
            .await;
            drop(foreign);
            let mut ws = Client::connect(server.addr, &reader.api_key).await.unwrap();
            failure(
                &mut ws,
                "wrong-query",
                subscribe(&key_query("items", "unwanted"), Some(&checkpoint)),
                "UNAUTHORIZED",
            )
            .await;
            let resumed = control(&mut ws, "replayed", subscribe(&query, Some(&checkpoint))).await;
            assert!(resumed["snapshot"].is_null());
            let (after, resume) = changes(&mut ws, "replayed").await;
            assert_eq!(after.events, before.events);
            assert_eq!(after.cursor, before.cursor);
            ack(&mut ws, "replayed", &resume).await;
            let owner = db.authenticate(&owner_key).await.unwrap();
            owner
                .transact(vec![Mutation::Delete {
                    collection: "items".into(),
                    id: "wanted".into(),
                }])
                .await
                .unwrap();
            let (deleted, resume) = changes(&mut ws, "replayed").await;
            assert_eq!(deleted.events[0].operation, "delete");
            assert!(deleted.cursor.sequence > after.cursor.sequence);
            ack(&mut ws, "replayed", &resume).await;
            assert_eq!(
                control(&mut ws, "stop", Command::ReactiveUnsubscribe {}).await["removed"],
                true
            );
            if native {
                // Native reserves a 4,096-event window. Repeated updates limit
                // the document footprint while crossing that real floor.
                for _ in 0..129 {
                    owner
                        .transact(
                            (0..32)
                                .map(|_| Mutation::Upsert {
                                    collection: "items".into(),
                                    document: Document {
                                        id: "filler".into(),
                                        body: json!({}),
                                    },
                                })
                                .collect(),
                        )
                        .await
                        .unwrap();
                }
            } else {
                db.set_event_retention("watch".into(), "default".into(), 1)
                    .await
                    .unwrap();
            }
            failure(
                &mut ws,
                "gap",
                subscribe(&query, Some(&checkpoint)),
                "RESYNC_REQUIRED",
            )
            .await;
            let new = control(&mut ws, "fresh", subscribe(&query, None)).await;
            assert!(new["snapshot"]["record"].is_null());
            drop(ws);
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn structured_predicate_empty_and_membership_changes_backpressure_and_revocation() {
        for &native in backends() {
            let root = tempfile::tempdir().unwrap();
            let db = Arc::new(Database::open(options(root.path(), native)).await.unwrap());
            let (_, owner_key) = db.provision_tenant("predicate".into()).await.unwrap();
            let reader = db
                .issue_credential(
                    "predicate".into(),
                    "default".into(),
                    Role::Reader,
                    Some("items".into()),
                    600,
                )
                .await
                .unwrap();
            let server = TestServer::start(&db).await;
            let client = reqwest::Client::new();
            let capability: Value = client
                .get(format!("http://{}/v1/agent/capabilities", server.addr))
                .bearer_auth(&reader.api_key)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(
                capability
                    .to_string()
                    .contains("\"reactive_document_subscriptions\":true")
            );
            let mut ws = Client::connect(server.addr, &reader.api_key).await.unwrap();
            let typed = json!({"scan_limit":16,
                "filters":[{"field":"open","value":true}],
                "ranges":[{"field":"score","min":0,"max":5}],
                "select":{"kind":"indexed_records","limit":4}});
            let query = json!({"collection":"items","target":{"by":"query","query":typed}});
            let ordinary: Command = serde_json::from_value(
                json!({"op":"query_documents","collection":"items","query":typed}),
            )
            .unwrap();
            let owner = db.authenticate(&owner_key).await.unwrap();
            upsert(&owner, "items", "changed", false, 2).await;
            let registration = control(&mut ws, "predicates", subscribe(&query, None)).await;
            assert_eq!(registration["snapshot"]["page"]["records"], json!([]));
            let checkpoint = registration["resume_token"].as_str().unwrap().to_owned();
            upsert(&owner, "items", "changed", true, 3).await;
            assert!(
                timeout(Duration::from_millis(100), ws.recv())
                    .await
                    .is_err()
            );
            ack(&mut ws, "predicates", &checkpoint).await;
            let (entered, entered_token) = changes(&mut ws, "predicates").await;
            assert_eq!(entered.events[0].record_id, "changed");
            let after_enter = control(
                &mut ws,
                "verify-enter",
                serde_json::from_value(serde_json::to_value(&ordinary).unwrap()).unwrap(),
            )
            .await;
            assert_eq!(after_enter["records"][0]["id"], "changed");
            ack(&mut ws, "predicates", &entered_token).await;
            upsert(&owner, "items", "changed", true, 6).await;
            let (left, left_token) = changes(&mut ws, "predicates").await;
            assert!(left.cursor.sequence > entered.cursor.sequence);
            let after_leave = control(&mut ws, "verify-exit", ordinary).await;
            assert_eq!(after_leave["records"], json!([]));
            upsert(&owner, "items", "changed", true, 4).await;
            assert!(matches!(
                receive(&mut ws).await,
                Message::SubscriptionError { subscription_id, error, .. }
                    if subscription_id == "predicates" && error.code == "BACKPRESSURE"
            ));
            let resumed = control(&mut ws, "resume", subscribe(&query, Some(&left_token))).await;
            assert!(resumed["snapshot"].is_null());
            let (later, token) = changes(&mut ws, "resume").await;
            assert!(later.cursor.sequence > left.cursor.sequence);
            ack(&mut ws, "resume", &token).await;
            db.revoke_credential(reader.id).await.unwrap();
            assert!(
                timeout(Duration::from_secs(3), ws.recv())
                    .await
                    .unwrap()
                    .is_err()
            );

            let mut ws = Client::connect(server.addr, &owner_key).await.unwrap();
            control(&mut ws, "purged", subscribe(&query, None)).await;
            db.purge_tenant("predicate".into()).await.unwrap();
            assert!(
                timeout(Duration::from_secs(3), ws.recv())
                    .await
                    .unwrap()
                    .is_err()
            );
            assert!(Client::connect(server.addr, &owner_key).await.is_err());
            drop(ws);
            server.close().await;
            Arc::into_inner(db).unwrap().close().await.unwrap();
        }
    }
}
