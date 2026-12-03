use std::{
    env,
    error::Error,
    io::{self, IsTerminal, Read, Write},
    net::SocketAddr,
    process::ExitCode,
    time::Duration,
};

use clap::{Args, Subcommand, ValueEnum};
use relay_client::agent::{AgentClient, ApiError};
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum Output {
    Json,
    Jsonl,
}

impl Output {
    pub(crate) fn write(self, value: &Value) -> Result<()> {
        let mut out = io::stdout().lock();
        match self {
            Self::Json => serde_json::to_writer_pretty(&mut out, value)?,
            Self::Jsonl => serde_json::to_writer(&mut out, value)?,
        }
        writeln!(&mut out)?;
        Ok(())
    }
}

pub(crate) fn failure(code: &str) -> ApiError {
    ApiError {
        code: code.into(),
        status: 0,
    }
}

pub(crate) fn report(error: &(dyn Error + 'static)) -> ExitCode {
    if let Some(api) = error.downcast_ref::<ApiError>() {
        let exit = match (api.status, api.code.as_str()) {
            (_, "CANCELLED") => 130,
            (401 | 403, _) | (_, "INVALID_CREDENTIAL") => 3,
            (409, _) => 4,
            (408 | 429 | 502..=504, _)
            | (_, "DEADLINE_EXCEEDED" | "TRANSPORT_ERROR" | "WRITE_OUTCOME_UNKNOWN") => 5,
            (400 | 404 | 422, _)
            | (
                0,
                "INVALID_ARGUMENTS"
                | "INVALID_ENDPOINT"
                | "LOCAL_COMMAND_WITH_URL"
                | "STDIN_REQUIRED"
                | "FRAME_TOO_LARGE",
            ) => 2,
            _ => 1,
        };
        eprintln!(
            "{}",
            json!({"error":{"code":api.code, "http_status":api.status}})
        );
        ExitCode::from(exit)
    } else {
        eprintln!(
            "{}",
            json!({"error":{"code":"OPERATION_FAILED","message":error.to_string()}})
        );
        ExitCode::FAILURE
    }
}

#[derive(Subcommand)]
pub(crate) enum Mcp {
    /// Serve MCP over stdin/stdout with RELAYDB_API_KEY.
    Stdio,
    /// Serve authenticated MCP on a loopback listener with an OAuth resource configuration.
    Http {
        #[arg(long, default_value = "127.0.0.1:7410")]
        listen: SocketAddr,
    },
}

fn bearer() -> Result<String> {
    env::var("RELAYDB_API_KEY").map_err(|_| failure("INVALID_CREDENTIAL").into())
}

impl Mcp {
    pub(crate) async fn serve(self, endpoint: &str) -> Result<()> {
        let result = match self {
            Self::Stdio => relay_mcp::stdio(endpoint, &bearer()?).await,
            Self::Http { listen } => relay_mcp::http(endpoint, listen).await,
        };
        result.map_err(|error| error as Box<dyn Error>)
    }
}

#[derive(Args)]
pub(crate) struct Input {
    /// JSON object matching the discovered inputSchema. Defaults to {}.
    #[arg(long, conflicts_with = "stdin")]
    args: Option<String>,
    /// Read a single JSON object from stdin (up to 512 KiB).
    #[arg(long)]
    stdin: bool,
    /// Print the proposed request without submitting it.
    #[arg(long)]
    dry_run: bool,
}

impl Input {
    async fn read(self, non_interactive: bool) -> Result<Value> {
        let bytes = if self.stdin {
            if non_interactive && io::stdin().is_terminal() {
                return Err(failure("STDIN_REQUIRED").into());
            }
            let (send, receive) = tokio::sync::oneshot::channel();
            // A terminal or FIFO read can block indefinitely. Keep it off
            // Tokio's blocking pool so timeout can still end the process.
            std::thread::Builder::new().spawn(move || {
                let mut bytes = Vec::new();
                let result = io::stdin().lock().take(524_289).read_to_end(&mut bytes);
                let _ = send.send(result.map(|_| bytes));
            })?;
            receive.await??
        } else {
            self.args.unwrap_or_else(|| "{}".to_owned()).into_bytes()
        };
        if bytes.len() > 524_288 {
            return Err(failure("FRAME_TOO_LARGE").into());
        }
        serde_json::from_slice::<Value>(&bytes)
            .ok()
            .filter(|v| v.is_object())
            .ok_or_else(|| failure("INVALID_ARGUMENTS").into())
    }
}

#[derive(Subcommand)]
pub(crate) enum Remote {
    /// Discover authorized tools, scopes and schemas on the running server.
    Capabilities,
    /// Invoke one tool by its versioned discovery name.
    Call {
        name: String,
        #[command(flatten)]
        input: Input,
    },
    /// Query or mutate authorized documents through the running server.
    Documents {
        #[arg(value_enum)]
        operation: DocumentOp,
        #[command(flatten)]
        input: Input,
    },
    /// Run a bounded deterministic context lookup.
    Context(Input),
    /// Retrieve a durable event page.
    Events(Input),
    /// Report scoped service health.
    Health,
    /// Exchange a partition credential for a short-lived, scoped agent token.
    CredentialScope {
        #[arg(long = "scope", required = true)]
        scopes: Vec<String>,
        #[arg(long, default_value_t=3600, value_parser=clap::value_parser!(u32).range(1..=86400))]
        ttl_seconds: u32,
    },
}

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum DocumentOp {
    Get,
    List,
    Mutate,
}

pub(crate) async fn run(
    command: Remote,
    endpoint: &str,
    timeout: Duration,
    non_interactive: bool,
) -> Result<Value> {
    let client = AgentClient::new(endpoint, timeout)?;
    let (name, input) = match command {
        Remote::Capabilities => return Ok(client.capabilities(&bearer()?).await?),
        Remote::Health => {
            return Ok(client
                .call(&bearer()?, "relaydb_v1_health", json!({}))
                .await?);
        }
        Remote::CredentialScope {
            scopes,
            ttl_seconds,
        } => {
            return Ok(client
                .issue_credential(&bearer()?, &scopes, ttl_seconds)
                .await?);
        }
        Remote::Call { name, input } => (name, input),
        Remote::Documents { operation, input } => (
            match operation {
                DocumentOp::Get => "relaydb_v1_record_get",
                DocumentOp::List => "relaydb_v1_query",
                DocumentOp::Mutate => "relaydb_v1_record_mutate",
            }
            .into(),
            input,
        ),
        Remote::Context(input) => ("relaydb_v1_context".into(), input),
        Remote::Events(input) => ("relaydb_v1_events".into(), input),
    };
    let dry_run = input.dry_run;
    let args = input.read(non_interactive).await?;
    if dry_run {
        return Ok(json!({"dry_run":true,"tool":name,"arguments":args}));
    }
    Ok(client.call(&bearer()?, &name, args).await?)
}
