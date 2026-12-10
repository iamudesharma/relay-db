//! Rust WebSocket client for RelayDB's loopback protocol.
#![forbid(unsafe_code)]

pub mod agent;

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use futures_util::{SinkExt, StreamExt};
#[cfg(feature = "graph")]
pub use relay_core::{
    GraphData, GraphLimits, GraphOperation, GraphQuery, GraphResult, ModelMutation,
};
pub use relay_protocol::{Command, Message};
use relay_protocol::{MAX_MESSAGE_BYTES, Request, VERSION};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{self, Message as Frame, client::IntoClientRequest, protocol::WebSocketConfig},
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid bearer credential")]
    InvalidKey,
    #[error("client expects a loopback address")]
    InvalidAddress,
    #[error("WebSocket operation exceeded its deadline")]
    Deadline,
    #[error("WebSocket connection closed")]
    Closed,
    #[error("unexpected non-JSON WebSocket message")]
    InvalidFrame,
    #[error("RelayDB protocol error: {0}")]
    Protocol(String),
    #[doc(hidden)]
    #[error("subscription handler error: {0}")]
    Handler(Box<Error>),
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("WebSocket error: {0}")]
    Transport(#[source] Box<tungstenite::Error>),
}

impl From<tungstenite::Error> for Error {
    fn from(error: tungstenite::Error) -> Self {
        Self::Transport(Box::new(error))
    }
}

pub use relay_core::document_query;
#[cfg(feature = "unified-agent-context")]
pub use relay_core::graph_memory::unified::{
    SourceUnavailable, UnifiedAgentContext, UnifiedAgentContextQuery, UnifiedDocumentRevision,
    UnifiedSource, UnifiedSummary, UnifiedTaskSelector, UnifiedToolResult, UnifiedToolSelector,
    UnifiedVoiceSelector, UnifiedWorkflowStatus,
};
#[cfg(feature = "graph")]
pub use relay_core::graph_memory::{
    GraphMemoryAnchor, GraphMemoryContext, GraphMemoryLink, GraphMemoryQuery, IntelligentContext,
    IntelligentContextExecution, IntelligentContextPlan, IntelligentContextQuery,
    IntelligentContextTokenBudget, IntelligentGraphSource, IntelligentSources,
};
#[cfg(feature = "graph")]
pub use relay_core::graphrag::{GraphRagRequest, GraphRagResult};
pub use relay_core::persistent_memory::{
    self, MemoryScope, PersistentMemoryRequest, PersistentMemoryResult,
};
#[cfg(feature = "graph")]
pub use relay_core::retrieval::{SearchDefinition, SearchQuery, SearchRequest, SearchResult};
#[cfg(feature = "agent-context-checkpoints")]
pub use relay_core::{
    durable_jobs::{ContextCheckpoint, ContextCheckpointRequest},
    graph_memory::unified::{ContextLedgerResult, ContextLedgerSelector},
};

pub struct Client {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Client {
    /// Send a bounded same-partition graph-to-memory request.
    #[cfg(feature = "graph")]
    pub async fn send_graph_memory_context(
        &mut self,
        request_id: impl Into<String>,
        query: GraphMemoryQuery,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::GraphMemoryContext {
                query: Box::new(query),
            },
        )
        .await
    }

    /// Send an explicit bounded union of authorized context sources.
    #[cfg(feature = "graph")]
    pub async fn send_intelligent_context(
        &mut self,
        request_id: impl Into<String>,
        query: IntelligentContextQuery,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::IntelligentContext {
                query: Box::new(query),
            },
        )
        .await
    }

    /// Send a bounded context request under the authenticated partition grant.
    #[cfg(feature = "unified-agent-context")]
    pub async fn send_unified_agent_context(
        &mut self,
        request_id: impl Into<String>,
        query: UnifiedAgentContextQuery,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::UnifiedAgentContext {
                query: Box::new(query),
            },
        )
        .await
    }

    /// Request a bounded structured document query over the authenticated connection.
    pub async fn send_document_query(
        &mut self,
        request_id: impl Into<String>,
        collection: impl Into<String>,
        query: document_query::DocumentQuery,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::QueryDocuments {
                collection: collection.into(),
                query: Box::new(query),
            },
        )
        .await
    }

    /// Send an experimental read-only RelayQL command with named scalar bindings.
    pub async fn send_relayql(
        &mut self,
        request_id: impl Into<String>,
        statement: impl Into<String>,
        parameters: BTreeMap<String, serde_json::Value>,
        scan_limit: u32,
        timeout_ms: Option<u16>,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::RelayQl {
                statement: statement.into(),
                parameters,
                scan_limit,
                timeout_ms,
            },
        )
        .await
    }

    /// Send a scoped persistent-memory lifecycle or recall request.
    pub async fn send_persistent_memory(
        &mut self,
        request_id: impl Into<String>,
        collection: impl Into<String>,
        scope: MemoryScope,
        request: PersistentMemoryRequest,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::PersistentMemory {
                collection: collection.into(),
                scope,
                request: Box::new(request),
            },
        )
        .await
    }

    /// Send an authenticated vector, text or fused search or index command.
    #[cfg(feature = "graph")]
    pub async fn send_search(
        &mut self,
        id: impl Into<String>,
        collection: impl Into<String>,
        request: relay_core::retrieval::SearchRequest,
    ) -> Result<(), Error> {
        self.send(
            id,
            Command::Search {
                collection: collection.into(),
                request: Box::new(request),
            },
        )
        .await
    }

    /// Send a scoped knowledge ingest or evidence-context operation.
    #[cfg(feature = "graph")]
    pub async fn send_graphrag(
        &mut self,
        request_id: impl Into<String>,
        collection: impl Into<String>,
        request: GraphRagRequest,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::GraphRag {
                collection: collection.into(),
                request: Box::new(request),
            },
        )
        .await
    }

    #[cfg(feature = "graph")]
    pub async fn send_graph_query(
        &mut self,
        request_id: impl Into<String>,
        collection: impl Into<String>,
        query: GraphQuery,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::GraphQuery {
                collection: collection.into(),
                query: Box::new(query),
            },
        )
        .await
    }

    /// Send one shard-local graph and document transaction and retain the caller's retry key.
    #[cfg(feature = "graph")]
    pub async fn send_graph_transact(
        &mut self,
        request_id: impl Into<String>,
        collection: impl Into<String>,
        mutations: Vec<ModelMutation>,
        idempotency_key: Option<String>,
        priority: relay_core::WritePriority,
    ) -> Result<(), Error> {
        self.send(
            request_id,
            Command::GraphTransact {
                collection: collection.into(),
                mutations,
                idempotency_key,
                priority,
            },
        )
        .await
    }

    pub async fn connect(address: SocketAddr, token: &str) -> Result<Self, Error> {
        if !address.ip().is_loopback() {
            return Err(Error::InvalidAddress);
        }
        if token.is_empty()
            || token.len() > 4096
            || !token.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(Error::InvalidKey);
        }
        let mut request = format!("ws://{address}/v1/ws").into_client_request()?;
        let mut header = format!("Bearer {token}")
            .parse::<tungstenite::http::HeaderValue>()
            .map_err(|_| Error::InvalidKey)?;
        header.set_sensitive(true);
        request
            .headers_mut()
            .insert(tungstenite::http::header::AUTHORIZATION, header);
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        let (socket, _) = tokio::time::timeout(
            Duration::from_secs(5),
            connect_async_with_config(request, Some(config), false),
        )
        .await
        .map_err(|_| Error::Deadline)??;
        Ok(Self { socket })
    }

    /// Send one correlated command. Read replies and subscriptions with recv.
    pub async fn send(
        &mut self,
        request_id: impl Into<String>,
        command: Command,
    ) -> Result<(), Error> {
        let request = Request {
            version: VERSION,
            request_id: request_id.into(),
            command,
        };
        let payload = serde_json::to_string(&request)?;
        tokio::time::timeout(
            Duration::from_secs(5),
            self.socket.send(Frame::Text(payload.into())),
        )
        .await
        .map_err(|_| Error::Deadline)??;
        Ok(())
    }

    /// Read a protocol message, responding to transport heartbeats along the way.
    pub async fn recv(&mut self) -> Result<Message, Error> {
        while let Some(frame) = self.socket.next().await {
            match frame? {
                Frame::Text(payload) => return Ok(serde_json::from_str(payload.as_str())?),
                Frame::Close(_) => return Err(Error::Closed),
                Frame::Ping(_) => self.socket.flush().await?,
                Frame::Pong(_) => {}
                _ => return Err(Error::InvalidFrame),
            }
        }
        Err(Error::Closed)
    }
}

/// Reject frames from invalidated turns and duplicate or out-of-order packets.
#[derive(Default)]
pub struct VoiceFrameGate {
    fence: Option<relay_core::SessionFence>,
    sequence: Option<u32>,
}

impl VoiceFrameGate {
    pub fn follow(&mut self, fence: relay_core::SessionFence) {
        if self.fence.as_ref() != Some(&fence) {
            self.fence = Some(fence);
            self.sequence = None;
        }
    }

    pub fn cancel(&mut self, fence: &relay_core::SessionFence) {
        if self.fence.as_ref() == Some(fence) {
            self.fence = None;
            self.sequence = None;
        }
    }

    pub fn accept(&mut self, frame: &relay_core::VoiceFrame) -> bool {
        if self.fence.as_ref() != Some(&frame.fence)
            || self
                .sequence
                .is_some_and(|sequence| sequence >= frame.sequence)
        {
            return false;
        }
        self.sequence = Some(frame.sequence);
        true
    }
}

/// A reconnecting durable subscription. Only its successful handler calls advance the cursor.
pub async fn subscribe<F, Fut>(
    address: SocketAddr,
    credential: &str,
    after: Option<relay_core::StreamCursor>,
    filter: relay_core::EventFilter,
    retries: u32,
    mut handler: F,
) -> Result<relay_core::StreamCursor, Error>
where
    F: FnMut(relay_core::EventPage) -> Fut,
    Fut: std::future::Future<Output = Result<bool, Error>>,
{
    let mut cursor = after;
    let mut failures = 0u32;
    loop {
        let attempt = async {
            let mut client = Client::connect(address, credential).await?;
            if cursor.is_none() {
                client.send("head", Command::EventHead {}).await?;
                let head = tokio::time::timeout(Duration::from_secs(5), client.recv())
                    .await
                    .map_err(|_| Error::Deadline)??;
                match head {
                    Message::Response { result, .. } => {
                        cursor = Some(serde_json::from_value(result)?)
                    }
                    Message::Error { error, .. } => return Err(Error::Protocol(error.code)),
                    _ => return Err(Error::InvalidFrame),
                }
            }
            client
                .send(
                    "subscribe",
                    Command::Subscribe {
                        after: cursor.clone(),
                        filter: filter.clone(),
                    },
                )
                .await?;
            loop {
                match client.recv().await? {
                    Message::Events { page, .. } => {
                        let next = page.cursor.clone();
                        // A callback failure must leave its cursor unacknowledged and stop retries.
                        match handler(page).await {
                            Ok(true) => {
                                cursor = Some(next);
                                failures = 0;
                            }
                            Ok(false) => return Ok(next),
                            Err(error) => return Err(Error::Handler(Box::new(error))),
                        }
                    }
                    Message::Error { error, .. } | Message::SubscriptionError { error, .. } => {
                        return Err(Error::Protocol(error.code));
                    }
                    _ => {}
                }
            }
        }
        .await;
        match attempt {
            Ok(cursor) => return Ok(cursor),
            Err(Error::Handler(error)) => return Err(*error),
            Err(error @ (Error::Closed | Error::Deadline | Error::Transport(_)))
                if failures < retries =>
            {
                if matches!(&error, Error::Transport(inner) if matches!(inner.as_ref(), tungstenite::Error::Http(_)))
                {
                    return Err(error);
                }
                tokio::time::sleep(Duration::from_millis(100 << failures.min(4))).await;
                failures += 1;
            }
            Err(error) => return Err(error),
        }
    }
}
