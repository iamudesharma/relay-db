use std::{
    io,
    net::IpAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json,
    body::to_bytes,
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    sync::{Semaphore, mpsc, watch},
    time::{sleep, timeout},
};
use webrtc::{
    api::{API, APIBuilder, setting_engine::SettingEngine},
    data_channel::{RTCDataChannel, data_channel_state::RTCDataChannelState},
    ice_transport::ice_server::RTCIceServer,
    peer_connection::{
        RTCPeerConnection, configuration::RTCConfiguration,
        peer_connection_state::RTCPeerConnectionState,
        sdp::session_description::RTCSessionDescription,
    },
};

use crate::{App, Frame, Identity, WireSocket, authenticate, run_socket};

pub(crate) const MAX_FRAME: usize = 16_384;
const MAX_PEERS: usize = 32;
const OFFER_LIMIT: usize = 64 * 1024;
const NEGOTIATE: Duration = Duration::from_secs(12);
const PEER_LIFETIME: Duration = Duration::from_secs(600);
const RELIABLE: &str = "relaydb.v1";
const EPHEMERAL: &str = "relaydb.ephemeral.v1";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IceServer {
    pub urls: Vec<String>,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub credential: String,
}

#[derive(Default)]
pub struct RtcOptions {
    pub ice_servers: Vec<IceServer>,
    pub allow_lan: bool,
}

pub(crate) struct Rtc {
    api: API,
    configuration: RTCConfiguration,
    allow_lan: bool,
    permits: Arc<Semaphore>,
}

impl Rtc {
    pub fn new(options: RtcOptions) -> io::Result<Self> {
        if options.ice_servers.len() > 8 || (!options.allow_lan && !options.ice_servers.is_empty())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "configure at most eight ICE servers in LAN mode",
            ));
        }
        let mut servers = Vec::new();
        for server in options.ice_servers {
            let valid = (1..=4).contains(&server.urls.len())
                && server.username.len() <= 256
                && server.credential.len() <= 512
                && server.urls.iter().all(|url| {
                    let scheme = url.split_once(':').map(|(scheme, _)| scheme);
                    url.len() <= 512
                        && !url.bytes().any(|byte| byte.is_ascii_whitespace())
                        && (matches!(scheme, Some("stun" | "stuns"))
                            || (matches!(scheme, Some("turn" | "turns"))
                                && !server.username.is_empty()
                                && !server.credential.is_empty()))
                });
            if !valid {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid ICE server configuration",
                ));
            }
            servers.push(RTCIceServer {
                urls: server.urls,
                username: server.username,
                credential: server.credential,
            });
        }
        let configuration = RTCConfiguration {
            ice_servers: servers,
            ..Default::default()
        };
        let mut setting = SettingEngine::default();
        setting.set_include_loopback_candidate(true);
        if !options.allow_lan {
            setting.set_ip_filter(Box::new(|address| address.is_loopback()));
        }
        Ok(Self {
            api: APIBuilder::new().with_setting_engine(setting).build(),
            configuration,
            allow_lan: options.allow_lan,
            permits: Arc::new(Semaphore::new(MAX_PEERS)),
        })
    }

    pub async fn wait_closed(&self) -> io::Result<()> {
        let _drained = timeout(
            Duration::from_secs(8),
            self.permits.acquire_many(MAX_PEERS as u32),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "WebRTC peers did not finish shutting down",
            )
        })?
        .map_err(io::Error::other)?;
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Offer {
    sdp: String,
}

pub(crate) async fn offer(State(app): State<App>, request: Request) -> Response {
    let tenant = match authenticate(&app, request.headers()).await {
        Ok(tenant) => tenant,
        Err((status, code)) => return error(status, code),
    };
    if !app.admit(tenant.id()) {
        return error(StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED");
    }
    let Some(rtc) = &app.rtc else {
        return error(StatusCode::NOT_FOUND, "TRANSPORT_DISABLED");
    };
    // Reserve capacity before reading SDP so callers cannot accumulate outstanding negotiations.
    let Ok(permit) = rtc.permits.clone().try_acquire_owned() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "RTC_BUSY");
    };
    let identity = Identity::from_tenant(&tenant);
    let Ok(Ok(body)) = timeout(
        Duration::from_secs(3),
        to_bytes(request.into_body(), OFFER_LIMIT),
    )
    .await
    else {
        return error(StatusCode::BAD_REQUEST, "INVALID_SDP");
    };
    let Ok(Offer { sdp }) = serde_json::from_slice(&body) else {
        return error(StatusCode::BAD_REQUEST, "INVALID_SDP");
    };
    // Data-only: one SCTP media section. No negotiation of RTP tracks.
    if sdp.lines().filter(|line| line.starts_with("m=")).count() != 1
        || !sdp.lines().any(|line| line.starts_with("m=application "))
        || sdp
            .lines()
            .filter(|line| line.starts_with("a=candidate:"))
            .count()
            > 32
    {
        return error(StatusCode::BAD_REQUEST, "INVALID_SDP");
    }
    if !rtc.allow_lan
        && sdp
            .lines()
            .filter_map(|line| line.strip_prefix("a=candidate:"))
            .any(|candidate| {
                candidate
                    .split_ascii_whitespace()
                    .nth(4)
                    .and_then(|host| host.parse::<IpAddr>().ok())
                    .is_none_or(|address| !address.is_loopback())
            })
    {
        return error(StatusCode::BAD_REQUEST, "RTC_LOCAL_CANDIDATE_REQUIRED");
    }
    let Ok(remote) = RTCSessionDescription::offer(sdp) else {
        return error(StatusCode::BAD_REQUEST, "INVALID_SDP");
    };
    let Ok(Ok(peer)) = timeout(
        NEGOTIATE,
        rtc.api.new_peer_connection(rtc.configuration.clone()),
    )
    .await
    else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "RTC_UNAVAILABLE");
    };
    let peer = Arc::new(peer);
    let (done, _) = watch::channel(false);
    let (opened, ready) = watch::channel(false);
    let mut shutdown = app.shutdown.subscribe();
    let mut terminal = done.subscribe();
    let state = done.clone();
    peer.on_peer_connection_state_change(Box::new(move |value| {
        let state = state.clone();
        Box::pin(async move {
            if matches!(
                value,
                RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed
            ) {
                state.send_replace(true);
            }
        })
    }));

    // Peer resources are reclaimed even if the HTTP offer is abandoned.
    let supervised = peer.clone();
    let supervisor_done = done.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let mut ready = ready;
        if !*shutdown.borrow_and_update() && !*terminal.borrow_and_update() {
            let started = tokio::select! {
                _ = shutdown.changed() => false,
                _ = terminal.changed() => false,
                ready = timeout(NEGOTIATE + NEGOTIATE, ready.wait_for(|open| *open)) => matches!(ready, Ok(Ok(_))),
            };
            if started && !*shutdown.borrow_and_update() && !*terminal.borrow_and_update() {
                tokio::select! {
                    _ = shutdown.changed() => {},
                    _ = terminal.changed() => {},
                    _ = sleep(PEER_LIFETIME) => {},
                }
            }
        }
        supervisor_done.send_replace(true);
        let _ = timeout(Duration::from_secs(3), supervised.close()).await;
    });

    register_channels(&peer, app.clone(), identity, opened, done.clone());
    match timeout(NEGOTIATE, answer(&peer, remote)).await {
        Ok(Ok(sdp)) if sdp.len() <= OFFER_LIMIT => Json(json!({"sdp": sdp})).into_response(),
        _ => {
            done.send_replace(true);
            error(StatusCode::BAD_REQUEST, "RTC_NEGOTIATION_FAILED")
        }
    }
}

async fn answer(peer: &RTCPeerConnection, remote: RTCSessionDescription) -> io::Result<String> {
    peer.set_remote_description(remote)
        .await
        .map_err(io::Error::other)?;
    let answer = peer.create_answer(None).await.map_err(io::Error::other)?;
    let mut gathering = peer.gathering_complete_promise().await;
    peer.set_local_description(answer)
        .await
        .map_err(io::Error::other)?;
    let _ = gathering.recv().await;
    peer.local_description()
        .await
        .map(|description| description.sdp)
        .ok_or_else(|| io::Error::other("missing local SDP answer"))
}

fn register_channels(
    peer: &RTCPeerConnection,
    app: App,
    identity: Identity,
    opened: watch::Sender<bool>,
    done: watch::Sender<bool>,
) {
    let reliable_seen = Arc::new(AtomicBool::new(false));
    let ephemeral_seen = Arc::new(AtomicBool::new(false));
    let active_channels = Arc::new(AtomicUsize::new(0));
    peer.on_data_channel(Box::new(move |channel| {
        let app = app.clone();
        let identity = identity.clone();
        let opened = opened.clone();
        let done = done.clone();
        let reliable_seen = reliable_seen.clone();
        let ephemeral_seen = ephemeral_seen.clone();
        let active_channels = active_channels.clone();
        Box::pin(async move {
            let unreliable = match channel.label() {
                RELIABLE
                    if channel.ordered()
                        && channel.max_retransmits().is_none()
                        && channel.max_packet_lifetime().is_none()
                        && !reliable_seen.swap(true, Ordering::AcqRel) =>
                {
                    false
                }
                EPHEMERAL
                    if !channel.ordered()
                        && (channel.max_retransmits().is_some_and(|n| n <= 3)
                            || channel
                                .max_packet_lifetime()
                                .is_some_and(|ms| (1..=5000).contains(&ms)))
                        && !ephemeral_seen.swap(true, Ordering::AcqRel) =>
                {
                    true
                }
                _ => {
                    let _ = channel.close().await;
                    return;
                }
            };
            active_channels.fetch_add(1, Ordering::AcqRel);
            let socket = RtcSocket::new(channel, done.subscribe(), unreliable);
            tokio::spawn(async move {
                if timeout(Duration::from_secs(5), socket.wait_open()).await == Ok(true)
                    && let Ok(Ok(tenant)) =
                        timeout(Duration::from_secs(3), identity.resolve(&app.db)).await
                {
                    opened.send_replace(true);
                    run_socket(&app, &tenant, WireSocket::Rtc(socket)).await;
                } else {
                    let _ = timeout(Duration::from_secs(2), socket.channel.close()).await;
                }
                if active_channels.fetch_sub(1, Ordering::AcqRel) == 1 {
                    done.send_replace(true);
                }
            });
        })
    }));
}

pub(crate) struct RtcSocket {
    channel: Arc<RTCDataChannel>,
    messages: mpsc::Receiver<String>,
    closed: watch::Receiver<bool>,
    peer_done: watch::Receiver<bool>,
    pub ephemeral: bool,
}

impl RtcSocket {
    fn new(
        channel: Arc<RTCDataChannel>,
        peer_done: watch::Receiver<bool>,
        ephemeral: bool,
    ) -> Self {
        let (messages, inbox) = mpsc::channel(16);
        let (closed, inbox_closed) = watch::channel(false);
        let failure = closed.clone();
        channel.on_message(Box::new(move |message| {
            let messages = messages.clone();
            let failure = failure.clone();
            Box::pin(async move {
                let valid = message.is_string && message.data.len() <= MAX_FRAME;
                if !valid
                    || std::str::from_utf8(&message.data)
                        .ok()
                        .is_none_or(|body| messages.try_send(body.to_owned()).is_err())
                {
                    failure.send_replace(true);
                }
            })
        }));
        channel.on_close(Box::new(move || {
            let closed = closed.clone();
            Box::pin(async move {
                closed.send_replace(true);
            })
        }));
        Self {
            channel,
            messages: inbox,
            closed: inbox_closed,
            peer_done,
            ephemeral,
        }
    }

    async fn wait_open(&self) -> bool {
        loop {
            if *self.peer_done.borrow() || *self.closed.borrow() {
                return false;
            }
            match self.channel.ready_state() {
                RTCDataChannelState::Open => return true,
                RTCDataChannelState::Closed | RTCDataChannelState::Closing => return false,
                _ => sleep(Duration::from_millis(10)).await,
            }
        }
    }

    pub async fn recv(&mut self) -> Option<Result<Frame, ()>> {
        if *self.peer_done.borrow_and_update() || *self.closed.borrow_and_update() {
            return None;
        }
        tokio::select! {
            biased;
            _ = self.peer_done.changed() => None,
            _ = self.closed.changed() => None,
            body = self.messages.recv() => body.map(|body| Ok(Frame::Text(body.into()))),
        }
    }

    pub async fn send(&mut self, frame: Frame) -> Result<(), ()> {
        match frame {
            Frame::Text(text) if text.len() <= MAX_FRAME => {
                if self.channel.buffered_amount().await > 64 * 1024 {
                    return Err(());
                }
                self.channel
                    .send_text(text.to_string())
                    .await
                    .map(|_| ())
                    .map_err(|_| ())
            }
            Frame::Close(_) => self.channel.close().await.map_err(|_| ()),
            Frame::Ping(_) | Frame::Pong(_) => Ok(()),
            _ => Err(()),
        }
    }
}

fn error(status: StatusCode, code: &str) -> Response {
    (status, Json(json!({"error":{"code":code}}))).into_response()
}
