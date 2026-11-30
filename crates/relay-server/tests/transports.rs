use std::{net::SocketAddr, sync::Arc, time::Duration};

use relay_core::{Database, Options};
use relay_server::{ServerMetrics, ServerOptions};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

struct Running {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Running {
    async fn start(db: Arc<Database>, options: ServerOptions) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, shutdown) = oneshot::channel();
        let task = tokio::spawn(relay_server::serve_with_options(
            listener,
            db,
            16,
            ServerMetrics::default(),
            options,
            async {
                let _ = shutdown.await;
            },
        ));
        Self {
            address,
            stop,
            task,
        }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(15), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

async fn http(
    address: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> (u16, String, Value) {
    let mut socket = TcpStream::connect(address).await.unwrap();
    let body = body.to_string();
    let custom: String = headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n{custom}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(
        Duration::from_secs(18),
        socket.read_to_string(&mut response),
    )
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
    (
        status,
        headers.to_owned(),
        serde_json::from_str(body).unwrap_or(Value::Null),
    )
}

#[test]
fn browser_configuration_is_explicit() {
    assert!(ServerOptions::default().browser_origin.is_none());
}

#[tokio::test]
async fn browser_ticket_is_bound_to_configured_origin_and_consumed_once() {
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{client::IntoClientRequest, http::header},
    };
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(dir.path())).await.unwrap());
    let (_, key) = db.provision_tenant("browser".into()).await.unwrap();
    let origin = "http://127.0.0.1:8077";
    let server = Running::start(
        db.clone(),
        ServerOptions {
            browser_origin: Some(origin.into()),
            #[cfg(feature = "webrtc")]
            rtc: None,
        },
    )
    .await;
    let address = server.address;
    let (status, response, _) = http(
        address,
        "OPTIONS",
        "/v1/ws-ticket",
        &[
            ("Origin", origin),
            ("Access-Control-Request-Method", "POST"),
        ],
        Value::Null,
    )
    .await;
    assert_eq!(status, 204);
    assert!(
        response
            .to_lowercase()
            .contains(&format!("access-control-allow-origin: {origin}"))
    );
    let bearer = format!("Bearer {key}");
    assert_eq!(
        http(
            address,
            "POST",
            "/v1/ws-ticket",
            &[
                ("Origin", "http://untrusted.invalid"),
                ("Authorization", &bearer)
            ],
            json!({})
        )
        .await
        .0,
        403
    );
    let (status, _, body) = http(
        address,
        "POST",
        "/v1/ws-ticket",
        &[("Origin", origin), ("Authorization", &bearer)],
        json!({}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        http(
            address,
            "POST",
            "/v1/rtc/offer",
            &[("Authorization", &bearer)],
            json!({"sdp":"disabled"})
        )
        .await
        .0,
        404
    );
    let ticket = body["ticket"].as_str().unwrap();
    let handshake = |site: &str| {
        let mut request = format!("ws://{address}/v1/ws")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert(header::ORIGIN, site.parse().unwrap());
        request.headers_mut().insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            format!("relaydb.v1, ticket.{ticket}").parse().unwrap(),
        );
        request
    };
    assert!(
        connect_async(handshake("http://untrusted.invalid"))
            .await
            .is_err()
    );
    let (socket, response) = connect_async(handshake(origin)).await.unwrap();
    assert_eq!(
        response.headers()[header::SEC_WEBSOCKET_PROTOCOL],
        "relaydb.v1"
    );
    assert!(connect_async(handshake(origin)).await.is_err());
    drop(socket);
    server.stop().await;
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[cfg(feature = "webrtc")]
#[tokio::test]
async fn native_webrtc_negotiates_two_lanes_and_replays_committed_events() {
    use relay_client::{Command, Message};
    use relay_core::{Document, Mutation};
    use relay_protocol::Request;
    use tokio::sync::mpsc;
    use webrtc::{
        api::{APIBuilder, setting_engine::SettingEngine},
        data_channel::{
            RTCDataChannel, data_channel_init::RTCDataChannelInit,
            data_channel_state::RTCDataChannelState,
        },
        peer_connection::{
            configuration::RTCConfiguration, sdp::session_description::RTCSessionDescription,
        },
    };

    fn inbox(channel: &RTCDataChannel) -> mpsc::Receiver<Message> {
        let (send, recv) = mpsc::channel(8);
        channel.on_message(Box::new(move |frame| {
            let send = send.clone();
            Box::pin(async move {
                if let Ok(message) = serde_json::from_slice(&frame.data) {
                    let _ = send.send(message).await;
                }
            })
        }));
        recv
    }

    async fn command(
        channel: &RTCDataChannel,
        inbox: &mut mpsc::Receiver<Message>,
        command: Command,
    ) -> Message {
        channel
            .send_text(
                serde_json::to_string(&Request {
                    version: 1,
                    request_id: "test".into(),
                    command,
                })
                .unwrap(),
            )
            .await
            .unwrap();
        timeout(Duration::from_secs(5), inbox.recv())
            .await
            .unwrap()
            .unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(dir.path())).await.unwrap());
    let (_, key) = db.provision_tenant("rtc".into()).await.unwrap();
    let server = Running::start(
        db.clone(),
        ServerOptions {
            rtc: Some(relay_server::RtcOptions::default()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        http(
            server.address,
            "POST",
            "/v1/rtc/offer",
            &[],
            json!({"sdp":"invalid"})
        )
        .await
        .0,
        401
    );
    let bearer = format!("Bearer {key}");
    assert_eq!(
        http(
            server.address,
            "POST",
            "/v1/rtc/offer",
            &[("Authorization", &bearer)],
            json!({"sdp":"invalid"})
        )
        .await
        .0,
        400
    );

    let mut settings = SettingEngine::default();
    settings.set_include_loopback_candidate(true);
    settings.set_ip_filter(Box::new(|ip| ip.is_loopback()));
    let api = APIBuilder::new().with_setting_engine(settings).build();
    let peer = api
        .new_peer_connection(RTCConfiguration::default())
        .await
        .unwrap();
    let reliable = peer.create_data_channel("relaydb.v1", None).await.unwrap();
    let lossy = peer
        .create_data_channel(
            "relaydb.ephemeral.v1",
            Some(RTCDataChannelInit {
                ordered: Some(false),
                max_retransmits: Some(0),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let mut messages = inbox(&reliable);
    let mut ephemeral = inbox(&lossy);
    let mut gathered = peer.gathering_complete_promise().await;
    let local = peer.create_offer(None).await.unwrap();
    peer.set_local_description(local).await.unwrap();
    timeout(Duration::from_secs(8), gathered.recv())
        .await
        .unwrap();
    let offer = peer.local_description().await.unwrap();
    let forbidden = format!(
        "{}a=candidate:99 1 UDP 1 192.0.2.10 9999 typ host\r\n",
        offer.sdp
    );
    assert_eq!(
        http(
            server.address,
            "POST",
            "/v1/rtc/offer",
            &[("Authorization", &bearer)],
            json!({"sdp": forbidden})
        )
        .await
        .2["error"]["code"],
        "RTC_LOCAL_CANDIDATE_REQUIRED"
    );

    let (status, _, answer) = http(
        server.address,
        "POST",
        "/v1/rtc/offer",
        &[("Authorization", &bearer)],
        json!({"sdp":offer.sdp}),
    )
    .await;
    assert_eq!(status, 200, "{answer}");
    peer.set_remote_description(
        RTCSessionDescription::answer(answer["sdp"].as_str().unwrap().into()).unwrap(),
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(10), async {
        while reliable.ready_state() != RTCDataChannelState::Open
            || lossy.ready_state() != RTCDataChannelState::Open
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let transaction = || Command::Transact {
        mutations: vec![Mutation::Insert {
            collection: "rtc".into(),
            document: Document {
                id: "probe".into(),
                body: json!({}),
            },
        }],
        idempotency_key: Some("rtc-probe".into()),
        priority: Default::default(),
    };
    assert!(
        matches!(command(&lossy, &mut ephemeral, transaction()).await,
        Message::Error { error, .. } if error.code == "RELIABLE_CHANNEL_REQUIRED")
    );
    assert!(
        matches!(command(&lossy, &mut ephemeral, Command::EphemeralSet {
        key: "presence".into(), value: json!("online"), ttl_ms: 5000, expected_version: None,
    }).await, Message::Response { result, .. } if result["value"] == "online")
    );
    assert!(matches!(
        command(
            &reliable,
            &mut messages,
            Command::Subscribe {
                after: None,
                filter: relay_core::EventFilter {
                    collection: Some("rtc".into()),
                    ..Default::default()
                },
            }
        )
        .await,
        Message::Response { .. }
    ));
    reliable
        .send_text(
            serde_json::to_string(&Request {
                version: 1,
                request_id: "live-rtc-write".into(),
                command: transaction(),
            })
            .unwrap(),
        )
        .await
        .unwrap();
    let (mut committed, mut live) = (false, false);
    for _ in 0..2 {
        match timeout(Duration::from_secs(5), messages.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Message::Response {
                request_id: Some(id),
                result,
                ..
            } => {
                committed = id == "live-rtc-write" && result["committed"] == true;
            }
            Message::Events { page, .. } => live = page.events[0].record_id == "probe",
            _ => panic!("unexpected WebRTC frame"),
        }
    }
    assert!(committed && live);
    assert!(matches!(command(&reliable, &mut messages, Command::Replay {
        after: None, filter: Default::default(), limit: 2,
    }).await, Message::Response { result, .. } if result["events"][0]["record_id"] == "probe"));
    assert!(matches!(
        command(&reliable, &mut messages, Command::Unsubscribe {}).await,
        Message::Response { .. }
    ));
    db.authenticate(&key)
        .await
        .unwrap()
        .transact(vec![Mutation::Insert {
            collection: "large".into(),
            document: Document {
                id: "large".into(),
                body: json!({"text":"x".repeat(20_000)}),
            },
        }])
        .await
        .unwrap();
    assert!(matches!(command(&reliable, &mut messages, Command::Get {
        collection: "large".into(), id: "large".into(),
    }).await, Message::Error { error, .. } if error.code == "RTC_FRAME_TOO_LARGE"));
    peer.close().await.unwrap();
    server.stop().await;
}

#[tokio::test]
async fn rust_sdk_resumes_after_server_restart_from_handled_cursor() {
    use relay_core::{Document, Mutation};
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(Options::new(directory.path()))
            .await
            .unwrap(),
    );
    let (_, key) = db.provision_tenant("rust".into()).await.unwrap();
    let server = Running::start(db.clone(), ServerOptions::default()).await;
    let address = server.address;
    let head = db
        .authenticate(&key)
        .await
        .unwrap()
        .event_head()
        .await
        .unwrap();
    let (events, mut received) = tokio::sync::mpsc::channel(4);
    let access = key.clone();
    let sdk = tokio::spawn(async move {
        relay_client::subscribe(
            address,
            &access,
            Some(head),
            Default::default(),
            8,
            move |page| {
                let events = events.clone();
                async move {
                    for event in page.events {
                        let finish = event.record_id == "after";
                        events.send(event.record_id).await.unwrap();
                        if finish {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
            },
        )
        .await
    });
    let insert = |id: &str| Mutation::Insert {
        collection: "messages".into(),
        document: Document {
            id: id.into(),
            body: json!({}),
        },
    };
    db.authenticate(&key)
        .await
        .unwrap()
        .transact(vec![insert("before")])
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(6), received.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("before")
    );
    server.stop().await;
    db.authenticate(&key)
        .await
        .unwrap()
        .transact(vec![insert("after")])
        .await
        .unwrap();
    let listener = TcpListener::bind(address).await.unwrap();
    let (stop, shutdown) = oneshot::channel();
    let second = tokio::spawn(relay_server::serve(listener, db.clone(), 16, async {
        let _ = shutdown.await;
    }));
    assert_eq!(
        timeout(Duration::from_secs(6), received.recv())
            .await
            .unwrap()
            .as_deref(),
        Some("after")
    );
    assert!(sdk.await.unwrap().unwrap().sequence >= 2);
    stop.send(()).unwrap();
    second.await.unwrap().unwrap();
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
}

#[cfg(feature = "webrtc")]
#[tokio::test]
async fn authenticated_local_turn_relays_a_reliable_data_channel() {
    use std::net::{IpAddr, Ipv4Addr};

    use relay_client::{Command, Message};
    use relay_protocol::Request;
    use tokio::{net::UdpSocket, sync::mpsc};
    use turn::{
        auth::{AuthHandler, generate_auth_key},
        relay::relay_static::RelayAddressGeneratorStatic,
        server::{
            Server,
            config::{ConnConfig, ServerConfig},
        },
    };
    use util::vnet::net::Net;
    use webrtc::{
        api::{APIBuilder, setting_engine::SettingEngine},
        ice_transport::ice_server::RTCIceServer,
        peer_connection::{
            configuration::RTCConfiguration, policy::ice_transport_policy::RTCIceTransportPolicy,
            sdp::session_description::RTCSessionDescription,
        },
    };

    struct Auth;
    impl AuthHandler for Auth {
        fn auth_handle(
            &self,
            username: &str,
            realm: &str,
            _source: SocketAddr,
        ) -> Result<Vec<u8>, turn::Error> {
            if username != "rtc" || realm != "relaydb-test" {
                return Err(turn::Error::ErrFakeErr);
            }
            Ok(generate_auth_key(username, realm, "local-test-only"))
        }
    }

    let udp = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let address = udp.local_addr().unwrap();
    let turn = Server::new(ServerConfig {
        conn_configs: vec![ConnConfig {
            conn: udp,
            relay_addr_generator: Box::new(RelayAddressGeneratorStatic {
                relay_address: IpAddr::V4(Ipv4Addr::LOCALHOST),
                address: "127.0.0.1".into(),
                net: Arc::new(Net::new(None)),
            }),
        }],
        realm: "relaydb-test".into(),
        auth_handler: Arc::new(Auth),
        channel_bind_timeout: Duration::ZERO,
        alloc_close_notify: None,
    })
    .await
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(Options::new(dir.path())).await.unwrap());
    let (_, key) = db.provision_tenant("rtc".into()).await.unwrap();
    let turn_url = format!("turn:{address}?transport=udp");
    let relay = relay_server::IceServer {
        urls: vec![format!("stun:{address}"), turn_url.clone()],
        username: "rtc".into(),
        credential: "local-test-only".into(),
    };
    let server = Running::start(
        db.clone(),
        ServerOptions {
            rtc: Some(relay_server::RtcOptions {
                allow_lan: true,
                ice_servers: vec![relay],
            }),
            ..Default::default()
        },
    )
    .await;
    let mut settings = SettingEngine::default();
    settings.set_include_loopback_candidate(true);
    settings.set_ip_filter(Box::new(|ip| ip.is_loopback()));
    let peer = APIBuilder::new()
        .with_setting_engine(settings)
        .build()
        .new_peer_connection(RTCConfiguration {
            ice_servers: vec![RTCIceServer {
                urls: vec![turn_url],
                username: "rtc".into(),
                credential: "local-test-only".into(),
            }],
            ice_transport_policy: RTCIceTransportPolicy::Relay,
            ..Default::default()
        })
        .await
        .unwrap();
    let channel = peer.create_data_channel("relaydb.v1", None).await.unwrap();
    let (received, mut events) = mpsc::channel(1);
    channel.on_message(Box::new(move |frame| {
        let received = received.clone();
        Box::pin(async move {
            let _ = received.try_send(serde_json::from_slice::<Message>(&frame.data).unwrap());
        })
    }));
    let (opened, ready) = oneshot::channel();
    channel.on_open(Box::new(move || {
        Box::pin(async move {
            let _ = opened.send(());
        })
    }));
    let mut gathering = peer.gathering_complete_promise().await;
    peer.set_local_description(peer.create_offer(None).await.unwrap())
        .await
        .unwrap();
    timeout(Duration::from_secs(8), gathering.recv())
        .await
        .unwrap();
    let local = peer.local_description().await.unwrap().sdp;
    assert!(local.contains("typ relay"));
    assert!(!local.contains("typ host"));
    let (status, _, answer) = http(
        server.address,
        "POST",
        "/v1/rtc/offer",
        &[("Authorization", &format!("Bearer {key}"))],
        json!({"sdp":local}),
    )
    .await;
    assert_eq!(status, 200, "{answer}");
    let answer = answer["sdp"].as_str().unwrap();
    assert!(answer.contains("typ relay"));
    peer.set_remote_description(RTCSessionDescription::answer(answer.into()).unwrap())
        .await
        .unwrap();
    timeout(Duration::from_secs(10), ready)
        .await
        .unwrap()
        .unwrap();
    channel
        .send_text(
            serde_json::to_string(&Request {
                version: 1,
                request_id: "turn".into(),
                command: Command::EventHead {},
            })
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(timeout(Duration::from_secs(5), events.recv()).await.unwrap(),
        Some(Message::Response { request_id: Some(id), .. }) if id == "turn")
    );
    peer.close().await.unwrap();
    server.stop().await;
    turn.close().await.unwrap();
}
