use std::{
    collections::HashMap, fs::File, io::Read, net::SocketAddr, path::Path, sync::Arc,
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Semaphore;
use url::{Position, Url};

use crate::{BoxError, Credential, Gateway, MAX_REQUEST_BYTES};

const CONFIG_LIMIT: usize = 128 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const REQUIRED_SCOPE: &str = "relaydb:access";
const METADATA_PATH: &str = "/.well-known/oauth-protected-resource/mcp";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    resource: String,
    issuer: String,
    public_key_pem: String,
    principals: Vec<Principal>,
}

fn read_config(path: &Path) -> Result<Config, BoxError> {
    if !std::fs::metadata(path)?.is_file() {
        return Err("OAuth configuration must be a regular file".into());
    }
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err("OAuth configuration must be a regular file".into());
    }
    parse_config(file)
}

fn parse_config(reader: impl Read) -> Result<Config, BoxError> {
    let mut bytes = Vec::new();
    reader
        .take(CONFIG_LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > CONFIG_LIMIT {
        return Err("OAuth configuration exceeds 128 KiB".into());
    }
    Ok(serde_json::from_slice(&bytes)?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Principal {
    subject: String,
    client_id: String,
    credential_env: String,
}

#[derive(Deserialize)]
struct Access {
    sub: String,
    client_id: String,
    scope: String,
    iat: u64,
    jti: String,
}

enum Rejection {
    InvalidToken,
    InsufficientScope,
    UnmappedPrincipal,
}

struct Auth {
    key: DecodingKey,
    validation: Validation,
    resource: Url,
    origin: String,
    authorities: [String; 2],
    issuer: String,
    upstream: HashMap<(String, String), Credential>,
    inflight: Semaphore,
}

impl Auth {
    fn new(config: Config, lookup: impl Fn(&str) -> Option<String>) -> Result<Self, BoxError> {
        let resource = https_url(&config.resource)?;
        if resource.path() != "/mcp" || resource.as_str() != config.resource {
            return Err("resource must be a canonical HTTPS URI with path /mcp".into());
        }
        https_url(&config.issuer)?;
        let key = DecodingKey::from_rsa_pem(config.public_key_pem.as_bytes())?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_audience(&[resource.as_str()]);
        validation.set_issuer(&[&config.issuer]);
        validation.set_required_spec_claims(&["iss", "sub", "aud", "exp"]);
        validation.leeway = 0;
        validation.validate_nbf = true;
        let mut upstream = HashMap::new();
        for p in config.principals {
            if p.subject.is_empty()
                || p.client_id.is_empty()
                || !p.credential_env.starts_with("RELAYDB_MCP_AGENT_")
                || !p
                    .credential_env
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err("Invalid principal or credential environment reference".into());
            }
            let value = lookup(&p.credential_env)
                .filter(|v| {
                    !v.is_empty() && v.len() <= 8192 && v.bytes().all(|b| b.is_ascii_graphic())
                })
                .ok_or("Missing mapped RelayDB agent credential")?;
            if upstream
                .insert((p.subject, p.client_id), Credential(value.into()))
                .is_some()
            {
                return Err("Duplicate MCP principal mapping".into());
            }
        }
        if upstream.is_empty() {
            return Err("At least one explicit MCP principal mapping is required".into());
        }
        let host = &resource[Position::BeforeHost..Position::AfterHost];
        let authorities = [
            resource[Position::BeforeHost..Position::AfterPort].to_owned(),
            format!("{host}:{}", resource.port_or_known_default().unwrap_or(443)),
        ];
        let origin = resource.origin().ascii_serialization();
        Ok(Self {
            authorities,
            origin,
            key,
            resource,
            issuer: config.issuer,
            validation,
            upstream,
            inflight: Semaphore::new(64),
        })
    }

    fn authenticate(&self, headers: &HeaderMap) -> Result<Credential, Rejection> {
        let mut tokens = headers.get_all(header::AUTHORIZATION).iter();
        let (scheme, token) = tokens
            .next()
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split_once(' '))
            .ok_or(Rejection::InvalidToken)?;
        if tokens.next().is_some() || !scheme.eq_ignore_ascii_case("Bearer") || token.len() > 16_384
        {
            return Err(Rejection::InvalidToken);
        }
        let head = decode_header(token).map_err(|_| Rejection::InvalidToken)?;
        if !head.typ.as_deref().is_some_and(|t| {
            t.eq_ignore_ascii_case("at+jwt") || t.eq_ignore_ascii_case("application/at+jwt")
        }) {
            return Err(Rejection::InvalidToken);
        }
        let access = decode::<Access>(token, &self.key, &self.validation)
            .map_err(|_| Rejection::InvalidToken)?
            .claims;
        if access.iat > jsonwebtoken::get_current_timestamp() || access.jti.is_empty() {
            return Err(Rejection::InvalidToken);
        }
        if !access
            .scope
            .split_ascii_whitespace()
            .any(|s| s == REQUIRED_SCOPE)
        {
            return Err(Rejection::InsufficientScope);
        }
        self.upstream
            .get(&(access.sub, access.client_id))
            .cloned()
            .ok_or(Rejection::UnmappedPrincipal)
    }

    fn challenge(&self, rejection: Rejection) -> Response {
        let origin = &self.origin;
        let (status, reason) = match rejection {
            Rejection::InvalidToken => (StatusCode::UNAUTHORIZED, ""),
            Rejection::InsufficientScope => {
                (StatusCode::FORBIDDEN, ", error=\"insufficient_scope\"")
            }
            Rejection::UnmappedPrincipal => {
                return (StatusCode::FORBIDDEN, [(header::CACHE_CONTROL, "no-store")])
                    .into_response();
            }
        };
        let challenge = format!(
            "Bearer resource_metadata=\"{origin}{METADATA_PATH}\", scope=\"{REQUIRED_SCOPE}\"{reason}"
        );
        (
            status,
            [
                (header::WWW_AUTHENTICATE, challenge),
                (header::CACHE_CONTROL, "no-store".into()),
            ],
        )
            .into_response()
    }
}

fn https_url(value: &str) -> Result<Url, BoxError> {
    let url = Url::parse(value)?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("OAuth issuer and resource require absolute HTTPS URLs without userinfo, query or fragment".into());
    }
    Ok(url)
}

async fn validate_destination(State(auth): State<Arc<Auth>>, req: Request, next: Next) -> Response {
    let allowed = |value: &str| {
        auth.authorities
            .iter()
            .any(|a| a.eq_ignore_ascii_case(value))
    };
    let mut hosts = req.headers().get_all(header::HOST).iter();
    if !hosts
        .next()
        .and_then(|h| h.to_str().ok())
        .is_some_and(allowed)
        || hosts.next().is_some()
        || req.uri().authority().is_some_and(|a| !allowed(a.as_str()))
    {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    let mut origins = req.headers().get_all(header::ORIGIN).iter();
    if let Some(origin) = origins.next()
        && (origins.next().is_some() || origin.as_bytes() != auth.origin.as_bytes())
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(req).await
}

async fn authenticate(State(auth): State<Arc<Auth>>, mut req: Request, next: Next) -> Response {
    let Ok(_permit) = auth.inflight.try_acquire() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match auth.authenticate(req.headers()) {
        Ok(credential) => {
            req.headers_mut().remove(header::AUTHORIZATION);
            req.extensions_mut().insert(credential);
            let Ok(mut result) = tokio::time::timeout(REQUEST_TIMEOUT, next.run(req)).await else {
                return StatusCode::REQUEST_TIMEOUT.into_response();
            };
            result
                .headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            result
        }
        Err(status) => auth.challenge(status),
    }
}

fn router(gateway: Gateway, auth: Arc<Auth>) -> Router {
    let authority = &auth.resource[Position::BeforeHost..Position::AfterPort];
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_allowed_hosts([authority])
        .with_allowed_origins([format!(
            "https://{}:{}",
            &auth.resource[Position::BeforeHost..Position::AfterHost],
            auth.resource.port_or_known_default().unwrap_or(443)
        )])
        .with_max_request_body_bytes(MAX_REQUEST_BYTES);
    let service: StreamableHttpService<Gateway, NeverSessionManager> =
        StreamableHttpService::new(move || Ok(gateway.clone()), Default::default(), config);
    let metadata = json!({
        "resource":auth.resource.as_str(), "authorization_servers":[auth.issuer],
        "scopes_supported":[REQUIRED_SCOPE],"bearer_methods_supported":["header"],
    });
    Router::new()
        .nest_service("/mcp", service)
        .route_layer(middleware::from_fn_with_state(auth.clone(), authenticate))
        .route(METADATA_PATH, get(move || async move { Json(metadata) }))
        .layer(middleware::from_fn_with_state(auth, validate_destination))
}

/// Start a loopback-only Streamable HTTP listener behind a TLS reverse proxy.
pub async fn http(endpoint: &str, listen: SocketAddr) -> Result<(), BoxError> {
    if !listen.ip().is_loopback() {
        return Err(
            "MCP HTTP requires a loopback listener behind the configured HTTPS endpoint".into(),
        );
    }
    let path = std::env::var_os("RELAYDB_MCP_OAUTH_CONFIG")
        .ok_or("RELAYDB_MCP_OAUTH_CONFIG is required")?;
    let config = read_config(Path::new(&path))?;
    let auth = Arc::new(Auth::new(config, |key| std::env::var(key).ok())?);
    let router = router(Gateway::new(endpoint, None)?, auth);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn tests_support(gateway: Gateway) -> Router {
    let config = Config {
        resource: "https://db.example/mcp".into(),
        issuer: "https://issuer.example".into(),
        public_key_pem: include_str!("../tests/fixtures/test-only-public.pem").into(),
        principals: vec![
            Principal {
                subject: "alice".into(),
                client_id: "voice".into(),
                credential_env: "RELAYDB_MCP_AGENT_TEST".into(),
            },
            Principal {
                subject: "bob".into(),
                client_id: "voice".into(),
                credential_env: "RELAYDB_MCP_AGENT_HEALTH".into(),
            },
        ],
    };
    router(
        gateway,
        Arc::new(
            Auth::new(config, |key| match key {
                "RELAYDB_MCP_AGENT_TEST" => Some("scoped-reader".into()),
                "RELAYDB_MCP_AGENT_HEALTH" => Some("health-reader".into()),
                _ => None,
            })
            .unwrap(),
        ),
    )
}

#[cfg(test)]
mod config_tests {
    use super::*;

    #[test]
    fn oversized_config_and_directory_are_rejected() {
        assert!(read_config(&std::env::temp_dir()).is_err());
        assert_eq!(
            parse_config(std::io::repeat(b' '))
                .err()
                .unwrap()
                .to_string(),
            "OAuth configuration exceeds 128 KiB"
        );
    }
}
