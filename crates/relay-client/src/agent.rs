//! HTTP client for the scoped, versioned agent API.
use std::{net::IpAddr, time::Duration};

use relay_protocol::MAX_MESSAGE_BYTES;
use reqwest::{Client, Method, Url, header::HeaderValue};
use serde_json::{Value, json};

#[derive(Debug, thiserror::Error)]
#[error("{code}")]
pub struct ApiError {
    /// Zero for local validation and transport failures.
    pub status: u16,
    pub code: String,
}

impl ApiError {
    fn local(code: &str) -> Self {
        Self {
            status: 0,
            code: code.into(),
        }
    }
}

fn transport(error: reqwest::Error) -> ApiError {
    ApiError::local(if error.is_timeout() {
        "DEADLINE_EXCEEDED"
    } else {
        "TRANSPORT_ERROR"
    })
}

#[derive(Clone)]
pub struct AgentClient {
    client: Client,
    origin: Url,
}

impl AgentClient {
    pub fn new(endpoint: &str, timeout: Duration) -> Result<Self, ApiError> {
        let origin = Url::parse(endpoint).map_err(|_| ApiError::local("INVALID_ENDPOINT"))?;
        let loopback = origin.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if !(origin.scheme() == "https" || origin.scheme() == "http" && loopback)
            || origin.host_str().is_none()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.path() != "/"
            || origin.query().is_some()
            || origin.fragment().is_some()
        {
            return Err(ApiError::local("INVALID_ENDPOINT"));
        }
        if timeout.is_zero() || timeout > Duration::from_secs(60) {
            return Err(ApiError::local("INVALID_DEADLINE"));
        }
        let client = Client::builder()
            .no_proxy()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(transport)?;
        Ok(Self { client, origin })
    }

    pub async fn capabilities(&self, bearer: &str) -> Result<Value, ApiError> {
        self.request(bearer, Method::GET, "/v1/agent/capabilities", None)
            .await
    }

    pub async fn call(&self, bearer: &str, name: &str, args: Value) -> Result<Value, ApiError> {
        if !name.starts_with("relaydb_v1_")
            || name.len() > 100
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            || !args.is_object()
        {
            return Err(ApiError::local("INVALID_ARGUMENTS"));
        }
        self.request(
            bearer,
            Method::POST,
            &format!("/v1/agent/tools/{name}"),
            Some(args),
        )
        .await
    }

    pub async fn issue_credential(
        &self,
        bearer: &str,
        scopes: &[String],
        ttl_seconds: u32,
    ) -> Result<Value, ApiError> {
        self.request(
            bearer,
            Method::POST,
            "/v1/agent/credentials",
            Some(json!({"scopes":scopes, "ttl_seconds":ttl_seconds})),
        )
        .await
    }

    async fn request(
        &self,
        bearer: &str,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, ApiError> {
        if bearer.is_empty() || bearer.len() > 8192 || !bearer.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(ApiError::local("INVALID_CREDENTIAL"));
        }
        let mut header = HeaderValue::from_str(&format!("Bearer {bearer}"))
            .map_err(|_| ApiError::local("INVALID_CREDENTIAL"))?;
        header.set_sensitive(true);
        let mut url = self.origin.clone();
        url.set_path(path);
        let mut req = self
            .client
            .request(method, url)
            .header(reqwest::header::AUTHORIZATION, header);
        if let Some(body) = body {
            let data =
                serde_json::to_vec(&body).map_err(|_| ApiError::local("INVALID_ARGUMENTS"))?;
            if data.len() > MAX_MESSAGE_BYTES {
                return Err(ApiError::local("FRAME_TOO_LARGE"));
            }
            req = req
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(data);
        }
        let mut res = req.send().await.map_err(transport)?;
        let status = res.status();
        let mut data = Vec::new();
        while let Some(bytes) = res.chunk().await.map_err(transport)? {
            if data.len() + bytes.len() > MAX_MESSAGE_BYTES {
                return Err(ApiError::local("FRAME_TOO_LARGE"));
            }
            data.extend_from_slice(&bytes);
        }
        let value = serde_json::from_slice::<Value>(&data);
        if !status.is_success() {
            let code = value
                .as_ref()
                .ok()
                .and_then(|v| v.pointer("/error/code"))
                .and_then(Value::as_str)
                .filter(|code| {
                    code.len() <= 80
                        && !code.is_empty()
                        && code
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                })
                .unwrap_or("HTTP_ERROR");
            return Err(ApiError {
                status: status.as_u16(),
                code: code.to_owned(),
            });
        }
        value
            .ok()
            .filter(Value::is_object)
            .ok_or_else(|| ApiError::local("INVALID_RESPONSE"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reject_unsafe_origins_and_paths_before_io() {
        for origin in [
            "http://relay.example",
            "https://key@relay.example",
            "http://127.0.0.1?secret=123",
            "https://relay.example/db",
        ] {
            assert!(AgentClient::new(origin, Duration::from_secs(1)).is_err());
        }
        let client = AgentClient::new("http://[::1]:7400", Duration::from_secs(1)).unwrap();
        assert_eq!(
            client
                .call("secret", "../credentials", json!({}))
                .await
                .unwrap_err()
                .code,
            "INVALID_ARGUMENTS"
        );
    }
}
