//! Optional same-origin asset shell for the authenticated agent API.
pub(super) mod operator;

use std::net::IpAddr;

use axum::{
    Router,
    extract::Request,
    http::{HeaderValue, Uri, header},
    response::IntoResponse,
    routing::get,
};

use crate::App;

pub(super) fn same_loopback_origin(request: &Request, origin: &HeaderValue) -> bool {
    if !request.uri().path().starts_with("/v1/agent/") {
        return false;
    }
    let Some(uri) = origin
        .to_str()
        .ok()
        .and_then(|value| value.parse::<Uri>().ok())
    else {
        return false;
    };
    let Some(authority) = uri.authority() else {
        return false;
    };
    let host = authority.host().trim_matches(['[', ']']);
    let loopback = host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    loopback
        && uri.scheme_str() == Some("http")
        && uri
            .path_and_query()
            .is_some_and(|path| path.as_str() == "/")
        && request
            .headers()
            .get(header::HOST)
            .is_some_and(|host| host == authority.as_str())
}

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route(
            "/studio",
            get(|| async { axum::response::Redirect::temporary("/studio/") }),
        )
        .route(
            "/studio/",
            get(|| async {
                asset(
                    "text/html; charset=utf-8",
                    include_str!("../studio/index.html"),
                )
            }),
        )
        .route(
            "/studio/studio.css",
            get(|| async {
                asset(
                    "text/css; charset=utf-8",
                    include_str!("../studio/studio.css"),
                )
            }),
        )
        .route(
            "/studio/studio.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../studio/studio.js"),
                )
            }),
        )
}

fn asset(content_type: &'static str, body: &'static str) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; form-action 'none'; base-uri 'none'",
            ),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        body,
    )
}
