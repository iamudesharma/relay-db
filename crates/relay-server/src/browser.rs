use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use relay_protocol::Message;
use serde_json::json;

use crate::{App, Identity, authenticate};

const TICKET_LIFETIME: Duration = Duration::from_secs(20);
const MAX_TICKETS: usize = 1024;

type Tickets = HashMap<String, (Instant, Identity)>;

#[derive(Clone)]
pub(crate) struct Browser {
    origin: Option<HeaderValue>,
    tickets: Arc<Mutex<Tickets>>,
}

impl Browser {
    pub fn new(origin: Option<String>) -> io::Result<Self> {
        let origin = origin
            .as_deref()
            .map(|origin| {
                let parsed = origin.parse::<Uri>().ok();
                if !parsed.as_ref().is_some_and(|uri| {
                    matches!(uri.scheme_str(), Some("http" | "https"))
                        && uri
                            .authority()
                            .is_some_and(|authority| !authority.as_str().contains('@'))
                        && uri
                            .path_and_query()
                            .is_some_and(|path| path.as_str() == "/")
                        && !origin.ends_with('/')
                }) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "browser origin must be an exact HTTP(S) origin without a path",
                    ));
                }
                origin.parse::<HeaderValue>().map_err(io::Error::other)
            })
            .transpose()?;
        Ok(Self {
            origin,
            tickets: Arc::default(),
        })
    }

    fn issue(&self, identity: Identity) -> Option<String> {
        let mut tickets = self.tickets.lock().expect("browser ticket mutex poisoned");
        let now = Instant::now();
        tickets.retain(|_, (expiry, _)| *expiry > now);
        if tickets.len() >= MAX_TICKETS {
            return None;
        }
        let mut secret = [0; 24];
        getrandom::fill(&mut secret).ok()?;
        let ticket = hex::encode(secret);
        tickets.insert(ticket.clone(), (now + TICKET_LIFETIME, identity));
        Some(ticket)
    }

    pub fn take(&self, headers: &HeaderMap) -> Option<Identity> {
        let protocols = headers.get(header::SEC_WEBSOCKET_PROTOCOL)?.to_str().ok()?;
        if !protocols
            .split(',')
            .any(|value| value.trim() == "relaydb.v1")
        {
            return None;
        }
        let mut tokens = protocols
            .split(',')
            .filter_map(|value| value.trim().strip_prefix("ticket."));
        let token = tokens.next()?;
        if token.len() != 48 || tokens.next().is_some() {
            return None;
        }
        let (expiry, identity) = self
            .tickets
            .lock()
            .expect("browser ticket mutex poisoned")
            .remove(token)?;
        (expiry > Instant::now()).then_some(identity)
    }
}

pub(crate) async fn issue_ticket(State(app): State<App>, headers: HeaderMap) -> Response {
    let tenant = match authenticate(&app, &headers).await {
        Ok(tenant) => tenant,
        Err((status, code)) => return (status, Json(Message::error(None, code))).into_response(),
    };
    if !app.admit(tenant.id()) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(Message::error(None, "RATE_LIMITED")),
        )
            .into_response();
    }
    match app.browser.issue(Identity::from_tenant(&tenant)) {
        Some(ticket) => (
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"ticket": ticket, "expires_in": TICKET_LIFETIME.as_secs()})),
        )
            .into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(Message::error(None, "OVERLOADED")),
        )
            .into_response(),
    }
}

pub(crate) async fn cors(State(browser): State<Browser>, request: Request, next: Next) -> Response {
    let Some(origin) = request.headers().get(header::ORIGIN).cloned() else {
        return next.run(request).await;
    };
    #[cfg(feature = "studio")]
    let studio_origin = crate::studio::same_loopback_origin(&request, &origin);
    #[cfg(not(feature = "studio"))]
    let studio_origin = false;
    if Some(&origin) != browser.origin.as_ref() && !studio_origin {
        return (
            StatusCode::FORBIDDEN,
            Json(Message::error(None, "ORIGIN_NOT_ALLOWED")),
        )
            .into_response();
    }
    let mut response = if request.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("authorization, content-type"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("POST, GET, OPTIONS"),
    );
    headers.append(header::VARY, HeaderValue::from_static("Origin"));
    response
}
