use super::*;
use relay_core::{Options, Role};

#[tokio::test]
async fn rate_refusal_hint_is_scoped_to_the_tenant_window() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
    let (shutdown, _) = watch::channel(false);
    let app = App {
        db: db.clone(),
        shutdown,
        rate: Some(Arc::new(TenantRateLimit {
            windows: Mutex::default(),
            requests_per_window: NonZeroU32::MIN,
        })),
        signer: tokens::Signer::new(db.token_signing_key().await.unwrap()),
        agent_models: None,
        metrics: ServerMetrics::default(),
        browser: browser::Browser::new(None).unwrap(),
        permit_trace_enabled: false,
        #[cfg(feature = "reactive-shared-evaluation")]
        reactive_sharing: Arc::default(),
        #[cfg(feature = "prepared-relayql")]
        prepared_relayql: Arc::default(),
        #[cfg(feature = "webrtc")]
        rtc: None,
    };
    let windows = &app.rate.as_ref().unwrap().windows;
    let (_, key) = db.provision_tenant("one".into()).await.unwrap();
    let (_, other_key) = db.provision_tenant("two".into()).await.unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let other = db.authenticate(&other_key).await.unwrap();
    let get = || Request {
        version: VERSION,
        request_id: "lookup".into(),
        command: Command::Get {
            collection: "notes".into(),
            id: "missing".into(),
        },
    };
    assert_eq!(execute(&app, &tenant, get()).await.0, StatusCode::OK);
    {
        let mut entries = windows.lock().unwrap();
        entries.get_mut(tenant.id()).unwrap().0 = Instant::now() - Duration::from_millis(200);
    }
    let (status, message) = execute(&app, &tenant, get()).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let Message::Error { error, .. } = message else {
        panic!("expected rate refusal");
    };
    assert_eq!(error.code, "RATE_LIMITED");
    assert!((1..=800).contains(&error.retry_after_ms.unwrap()));
    assert_eq!(execute(&app, &other, get()).await.0, StatusCode::OK);
    windows.lock().unwrap().get_mut(tenant.id()).unwrap().0 = Instant::now() - RATE_WINDOW;
    assert_eq!(execute(&app, &tenant, get()).await.0, StatusCode::OK);
    drop(app);
    Arc::into_inner(db).unwrap().close().await.unwrap();
}

#[tokio::test]
async fn permit_trace_requires_server_and_authenticated_request_opt_in() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(root.path())).await.unwrap());
    let (_, owner) = db.provision_tenant("trace".into()).await.unwrap();
    let restricted = db
        .issue_credential(
            "trace".into(),
            "default".into(),
            Role::Reader,
            Some("other".into()),
            600,
        )
        .await
        .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();

    for enabled in [false, true] {
        let (shutdown, _) = watch::channel(false);
        let app = App {
            db: db.clone(),
            shutdown,
            rate: None,
            signer: tokens::Signer::new(db.token_signing_key().await.unwrap()),
            agent_models: None,
            metrics: ServerMetrics::default(),
            browser: browser::Browser::new(None).unwrap(),
            permit_trace_enabled: enabled,
            #[cfg(feature = "reactive-shared-evaluation")]
            reactive_sharing: Arc::default(),
            #[cfg(feature = "prepared-relayql")]
            prepared_relayql: Arc::default(),
            #[cfg(feature = "webrtc")]
            rtc: None,
        };
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/command", socket.local_addr().unwrap());
        let router = Router::new()
            .route("/v1/command", post(http_command))
            .with_state(app);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(socket, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });

        let request = |key: Option<&str>, trace: Option<&str>, timing| {
            let mut call = client.post(&url).json(&json!({
                "version": 1,
                "request_id": "trace",
                "command": {
                    "op": "memory",
                    "request": {"action": "info", "collection": "notes"}
                }
            }));
            if let Some(key) = key {
                call = call.bearer_auth(key);
            }
            if let Some(value) = trace {
                call = call.header(PERMIT_TRACE_HEADER, value);
            }
            if timing {
                call = call.header("x-relaydb-timing", "1");
            }
            call
        };
        let post = |key, trace, timing| request(key, trace, timing).send();

        let plain = post(Some(&owner), None, false).await.unwrap();
        assert_eq!(plain.status(), StatusCode::OK);
        assert!(!plain.headers().contains_key(PERMIT_TRACE_HEADER));
        assert!(!plain.headers().contains_key("server-timing"));
        let plain_result = plain.json::<Value>().await.unwrap();

        let trace_zero = post(Some(&owner), Some("0"), true).await.unwrap();
        assert_eq!(trace_zero.status(), StatusCode::OK);
        assert!(!trace_zero.headers().contains_key(PERMIT_TRACE_HEADER));
        assert!(trace_zero.headers().contains_key("server-timing"));

        let traced = post(Some(&owner), Some("1"), false).await.unwrap();
        assert_eq!(traced.status(), StatusCode::OK);
        assert!(!traced.headers().contains_key("server-timing"));
        let header = traced.headers().get(PERMIT_TRACE_HEADER);
        assert_eq!(header.is_some(), enabled);
        if let Some(header) = header {
            assert!(header.as_bytes().is_ascii());
            assert!(header.as_bytes().len() <= MAX_PERMIT_TRACE_BYTES);
            let trace: Value = serde_json::from_slice(header.as_bytes()).unwrap();
            assert_eq!(trace["lost"], false);
            assert_eq!(trace["in_flight"], 0);
            assert!(trace["origin_unix_ns"].as_u64().unwrap() > 0);
            let events = trace["events"].as_array().unwrap();
            assert!(events.iter().any(|event| event[1] == 1 && event[3] == 1));
            assert!(events.iter().any(|event| event[1] == 1 && event[3] == 3));
        }
        assert_eq!(traced.json::<Value>().await.unwrap(), plain_result);

        let both = post(Some(&owner), Some("1"), true).await.unwrap();
        assert_eq!(both.headers().contains_key(PERMIT_TRACE_HEADER), enabled);
        assert!(both.headers().contains_key("server-timing"));
        for (header, value) in [
            ("host", "relay.example.test"),
            ("origin", "https://relay.example.test"),
            ("forwarded", "for=192.0.2.1"),
            ("x-forwarded-for", "192.0.2.1"),
            ("x-forwarded-host", "relay.example.test"),
            ("x-forwarded-proto", "https"),
            ("x-real-ip", "192.0.2.1"),
        ] {
            let response = request(Some(&owner), Some("1"), true)
                .header(header, value)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert!(!response.headers().contains_key(PERMIT_TRACE_HEADER));
            assert!(response.headers().contains_key("server-timing"));
        }
        for (key, status) in [
            (None, StatusCode::UNAUTHORIZED),
            (Some(restricted.api_key.as_str()), StatusCode::FORBIDDEN),
        ] {
            let denied = post(key, Some("1"), false).await.unwrap();
            assert_eq!(denied.status(), status);
            assert!(!denied.headers().contains_key(PERMIT_TRACE_HEADER));
        }
        stop.send(()).unwrap();
        server.await.unwrap();
    }
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}
