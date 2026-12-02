//! Native Studio calls the same scoped agent API and separately authenticated
//! operator interface as the existing clients.
use std::{
    net::IpAddr,
    sync::mpsc::{self, Receiver, Sender},
    thread,
    time::Duration,
};

use relay_client::agent::AgentClient;
use reqwest::{Client, Method, Url, header::HeaderValue};
use serde_json::{Value, json};
use zeroize::Zeroizing;

const DEADLINE: Duration = Duration::from_secs(8);
const MAX_RESPONSE_BYTES: usize = 512 * 1024;

pub(crate) struct NewConnection {
    pub(crate) origin: String,
    pub(crate) key: Zeroizing<String>,
}

pub(crate) enum MemoryView {
    List,
    Inspect(String),
    History(String),
}

pub(crate) enum Command {
    Connect {
        agent: Option<NewConnection>,
        operator: Option<NewConnection>,
    },
    Disconnect,
    Refresh,
    Documents {
        collection: String,
        id: Option<String>,
        after_id: Option<String>,
    },
    Memory {
        collection: String,
        scope: String,
        view: MemoryView,
    },
    Tool {
        name: String,
        arguments: Value,
        confirmed: bool,
    },
    Credentials {
        tenant: String,
        partition: String,
        after: Option<String>,
    },
    Issue {
        tenant: String,
        partition: String,
        role: String,
        collection: Option<String>,
        ttl_seconds: u64,
    },
    Revoke(String),
    Archives,
    Backup,
}

pub(crate) enum Reply {
    Overview {
        capabilities: Option<Value>,
        metrics: Option<Value>,
    },
    Disconnected,
    Documents(Value),
    Memory(Value),
    Tool(Value),
    Credentials(Value),
    Issued {
        public: Value,
        key: Zeroizing<String>,
    },
    Revoked,
    Archives(Value),
    BackupStarted(Value),
}

pub(crate) struct Update {
    pub(crate) generation: u64,
    pub(crate) result: Result<Reply, String>,
}

pub(crate) struct Worker {
    commands: Sender<(u64, Command)>,
    pub(crate) updates: Receiver<Update>,
}

impl Worker {
    pub(crate) fn new() -> std::io::Result<Self> {
        let (commands, incoming) = mpsc::channel();
        let (outgoing, updates) = mpsc::channel();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        thread::Builder::new()
            .name("relaydb-studio-api".into())
            .spawn(move || {
                let mut session = Session::default();
                while let Ok((generation, command)) = incoming.recv() {
                    let result = runtime.block_on(session.execute(command));
                    if outgoing.send(Update { generation, result }).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self { commands, updates })
    }

    pub(crate) fn send(&self, generation: u64, command: Command) -> Result<(), String> {
        self.commands
            .send((generation, command))
            .map_err(|_| "Studio’s connection worker has stopped. Reopen the app.".into())
    }
}

struct AgentSession {
    client: AgentClient,
    key: Zeroizing<String>,
    capabilities: Value,
}

#[derive(Default)]
struct Session {
    agent: Option<AgentSession>,
    operator: Option<OperatorClient>,
}

impl Session {
    async fn execute(&mut self, command: Command) -> Result<Reply, String> {
        match command {
            Command::Connect { agent, operator } => {
                *self = Self::default();
                let agent = if let Some(agent) = agent {
                    let client = AgentClient::new(&agent.origin, DEADLINE)
                        .map_err(|e| format!("Agent connection · {e}"))?;
                    let capabilities = client
                        .capabilities(&agent.key)
                        .await
                        .map_err(|e| format!("Agent connection · {e}"))?;
                    Some(AgentSession {
                        client,
                        key: agent.key,
                        capabilities,
                    })
                } else {
                    None
                };
                let operator = operator.map(OperatorClient::new).transpose()?;
                if agent.is_none() && operator.is_none() {
                    return Err("Enter an agent token or an operator key.".into());
                }
                let mut pending = Self { agent, operator };
                let overview = pending.overview(false).await?;
                *self = pending;
                Ok(overview)
            }
            Command::Disconnect => {
                *self = Self::default();
                Ok(Reply::Disconnected)
            }
            Command::Refresh => self.overview(true).await,
            Command::Documents {
                collection,
                id,
                after_id,
            } => {
                let (tool, args) = if let Some(id) = id {
                    (
                        "relaydb_v1_record_get",
                        json!({"collection":collection,"id":id}),
                    )
                } else {
                    let mut query = json!({"collection":collection,"limit":8});
                    if let Some(after_id) = after_id {
                        query["after_id"] = json!(after_id);
                    }
                    ("relaydb_v1_query", query)
                };
                self.agent_request(tool, args, false)
                    .await
                    .map(Reply::Documents)
            }
            Command::Memory {
                collection,
                scope,
                view,
            } => {
                let request = match view {
                    MemoryView::List => json!({"op":"list","limit":8}),
                    MemoryView::Inspect(id) => json!({"op":"inspect","id":id}),
                    MemoryView::History(id) => json!({"op":"history","id":id}),
                };
                self.agent_request(
                    "relaydb_v1_persistent_memory_read",
                    json!({"collection":collection,"scope":scope,"request":request}),
                    false,
                )
                .await
                .map(Reply::Memory)
            }
            Command::Tool {
                name,
                arguments,
                confirmed,
            } => self
                .agent_request(&name, arguments, confirmed)
                .await
                .map(Reply::Tool),
            Command::Credentials {
                tenant,
                partition,
                after,
            } => self
                .operator_request(
                    "/v1/operator/credentials/list",
                    Some(json!({"tenant":tenant,"partition":partition,"after":after,"limit":30})),
                )
                .await
                .map(Reply::Credentials),
            Command::Issue {
                tenant,
                partition,
                role,
                collection,
                ttl_seconds,
            } => {
                let mut public = self
                    .operator_request(
                        "/v1/operator/credentials/issue",
                        Some(json!({"tenant":tenant,"partition":partition,"role":role,
                            "collection":collection,"ttl_seconds":ttl_seconds,"confirm":true})),
                    )
                    .await?;
                let Some(Value::String(key)) = public
                    .as_object_mut()
                    .and_then(|object| object.remove("api_key"))
                else {
                    return Err("The issue response did not contain a one-time key.".into());
                };
                Ok(Reply::Issued {
                    public,
                    key: Zeroizing::new(key),
                })
            }
            Command::Revoke(id) => self
                .operator_request(
                    "/v1/operator/credentials/revoke",
                    Some(json!({"id":id,"confirm":id})),
                )
                .await
                .map(|_| Reply::Revoked),
            Command::Archives => self
                .operator_request("/v1/operator/backups", None)
                .await
                .map(Reply::Archives),
            Command::Backup => self
                .operator_request("/v1/operator/backups", Some(json!({"confirm":true})))
                .await
                .map(Reply::BackupStarted),
        }
    }

    async fn overview(&mut self, refresh: bool) -> Result<Reply, String> {
        if let Some(agent) = self.agent.as_mut().filter(|_| refresh) {
            agent.capabilities = agent
                .client
                .capabilities(&agent.key)
                .await
                .map_err(|e| format!("Agent connection · {e}"))?;
        }
        let metrics = match &self.operator {
            Some(operator) => Some(operator.request("/v1/operator/metrics", None).await?),
            None => None,
        };
        Ok(Reply::Overview {
            capabilities: self.agent.as_ref().map(|agent| agent.capabilities.clone()),
            metrics,
        })
    }

    async fn agent_request(
        &self,
        name: &str,
        arguments: Value,
        confirmed: bool,
    ) -> Result<Value, String> {
        let agent = self
            .agent
            .as_ref()
            .ok_or("Connect a scoped agent token first.")?;
        let tool = agent
            .capabilities
            .get("tools")
            .and_then(Value::as_array)
            .and_then(|tools| tools.iter().find(|tool| tool["name"] == name))
            .ok_or("The current token did not discover that tool.")?;
        if tool["readOnly"] != true && !confirmed {
            return Err("Confirm this tool invocation first.".into());
        }
        agent
            .client
            .call(&agent.key, name, arguments)
            .await
            .map_err(|error| format!("Agent request · {error}"))
    }

    async fn operator_request(&self, path: &str, body: Option<Value>) -> Result<Value, String> {
        self.operator
            .as_ref()
            .ok_or("Connect a local operator key first.")?
            .request(path, body)
            .await
    }
}

struct OperatorClient {
    client: Client,
    origin: Url,
    key: Zeroizing<String>,
}

impl OperatorClient {
    fn new(connection: NewConnection) -> Result<Self, String> {
        let origin = operator_origin(&connection.origin)?;
        if !connection
            .key
            .strip_prefix("relaydb-operator-")
            .is_some_and(|key| {
                key.len() == 64
                    && key
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            })
        {
            return Err("Enter a key issued for the local Studio operator listener.".into());
        }
        let client = Client::builder()
            .no_proxy()
            .timeout(DEADLINE)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| "The operator HTTP client could not start.")?;
        Ok(Self {
            client,
            origin,
            key: connection.key,
        })
    }

    async fn request(&self, path: &str, body: Option<Value>) -> Result<Value, String> {
        let mut url = self.origin.clone();
        url.set_path(path);
        let authorization = Zeroizing::new(format!("Bearer {}", self.key.as_str()));
        let mut header =
            HeaderValue::from_str(&authorization).map_err(|_| "Invalid operator key.")?;
        header.set_sensitive(true);
        let method = if body.is_some() {
            Method::POST
        } else {
            Method::GET
        };
        let mut request = self
            .client
            .request(method, url)
            .header(reqwest::header::AUTHORIZATION, header);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let mut response = request.send().await.map_err(transport_error)?;
        let status = response.status();
        let mut bytes = Zeroizing::new(Vec::new());
        while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
            if bytes.len() + chunk.len() > MAX_RESPONSE_BYTES {
                return Err("The operator response exceeds Studio’s display limit.".into());
            }
            bytes.extend_from_slice(&chunk);
        }
        let value = serde_json::from_slice::<Value>(&bytes);
        if !status.is_success() {
            let code = value
                .as_ref()
                .ok()
                .and_then(|value| value.pointer("/error/code"))
                .and_then(Value::as_str)
                .filter(|code| {
                    !code.is_empty()
                        && code.len() < 80
                        && code.bytes().all(|byte| {
                            byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'
                        })
                })
                .unwrap_or("HTTP_ERROR");
            return Err(format!("Operator request · {code} ({})", status.as_u16()));
        }
        value
            .ok()
            .filter(Value::is_object)
            .ok_or_else(|| "The operator listener returned an invalid response.".into())
    }
}

fn operator_origin(input: &str) -> Result<Url, String> {
    let error = || "Enter a numeric loopback HTTP origin for operator access.".to_owned();
    let origin = Url::parse(input).map_err(|_| error())?;
    let loopback = origin
        .host_str()
        .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok())
        .is_some_and(|ip| ip.is_loopback());
    if origin.scheme() != "http"
        || !loopback
        || !origin.username().is_empty()
        || origin.password().is_some()
        || origin.path() != "/"
        || origin.query().is_some()
        || origin.fragment().is_some()
    {
        return Err(error());
    }
    Ok(origin)
}

fn transport_error(error: reqwest::Error) -> String {
    if error.is_timeout() {
        "The operator request timed out. Check the current state before retrying a mutation.".into()
    } else {
        "The operator listener did not complete the request.".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn undiscovered_tools_and_unconfirmed_writes_are_rejected_before_transport() {
        let session = Session {
            agent: Some(AgentSession {
                client: AgentClient::new("http://127.0.0.1:1", DEADLINE).unwrap(),
                key: Zeroizing::new("test-scope".into()),
                capabilities: json!({"tools": [
                    {"name": "relaydb_v1_record_mutate", "readOnly": false}
                ]}),
            }),
            operator: None,
        };
        let absent = session
            .agent_request("relaydb_v1_memory_delete", json!({}), true)
            .await
            .unwrap_err();
        assert_eq!(absent, "The current token did not discover that tool.");
        let unconfirmed = session
            .agent_request("relaydb_v1_record_mutate", json!({}), false)
            .await
            .unwrap_err();
        assert_eq!(unconfirmed, "Confirm this tool invocation first.");
        let operator = session
            .operator_request("/v1/operator/metrics", None)
            .await
            .unwrap_err();
        assert_eq!(operator, "Connect a local operator key first.");
    }

    #[test]
    fn operator_connection_only_accepts_numeric_loopback_http_origins() {
        for valid in ["http://127.0.0.1:7401", "http://[::1]:7401"] {
            assert!(operator_origin(valid).is_ok());
        }
        for invalid in [
            "http://localhost:7401",
            "https://127.0.0.1:7401",
            "http://test.example:7401",
            "http://127.0.0.1:7401/path",
            "http://127.0.0.1:7401/?a=b",
            "http://user@127.0.0.1:7401",
        ] {
            assert!(operator_origin(invalid).is_err(), "{invalid}");
        }
    }
}
