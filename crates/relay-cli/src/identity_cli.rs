use clap::{Subcommand, ValueEnum};
use relay_core::{Database, Result, Role};
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum IdentityRole {
    Reader,
    Writer,
}

impl From<IdentityRole> for Role {
    fn from(role: IdentityRole) -> Self {
        match role {
            IdentityRole::Reader => Self::Reader,
            IdentityRole::Writer => Self::Writer,
        }
    }
}

#[derive(Subcommand)]
pub(crate) enum AgentIdentityCommand {
    /// Register an identity or adopt the private namespace of a legacy key.
    Create {
        tenant: String,
        partition: String,
        /// Public credential ID printed during issuance. Do not pass the key.
        #[arg(long)]
        adopt_credential: Option<String>,
    },
    /// List identities in one tenant partition.
    List {
        tenant: String,
        partition: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 32)]
        limit: u32,
    },
    /// Issue a new key and print it once. Reader access is the default.
    Issue {
        tenant: String,
        partition: String,
        id: String,
        #[arg(long, value_enum, default_value = "reader")]
        role: IdentityRole,
        #[arg(long)]
        collection: Option<String>,
        #[arg(long, default_value_t = 3600)]
        ttl_seconds: u64,
    },
    /// Disable an identity and permanently revoke all its keys.
    Disable {
        tenant: String,
        partition: String,
        id: String,
    },
    /// Re-enable key issuance for a disabled identity.
    Enable {
        tenant: String,
        partition: String,
        id: String,
    },
}

impl AgentIdentityCommand {
    pub(crate) async fn run(self, database: &Database) -> Result<Value> {
        let enabled = matches!(&self, Self::Enable { .. });
        match self {
            Self::Create {
                tenant,
                partition,
                adopt_credential,
            } => {
                let identity = database
                    .create_agent_identity(tenant, partition, adopt_credential)
                    .await?;
                Ok(serde_json::to_value(identity)?)
            }
            Self::List {
                tenant,
                partition,
                after,
                limit,
            } => {
                let page = database
                    .agent_identities(tenant, partition, after, limit)
                    .await?;
                Ok(serde_json::to_value(page)?)
            }
            Self::Issue {
                tenant,
                partition,
                id,
                role,
                collection,
                ttl_seconds,
            } => {
                let key = database
                    .issue_agent_identity_credential(
                        tenant,
                        partition,
                        id.clone(),
                        role.into(),
                        collection,
                        ttl_seconds,
                    )
                    .await?;
                Ok(
                    json!({"agent_id": id, "credential_id": key.id, "api_key": key.api_key, "expires_at":key.expires_at}),
                )
            }
            Self::Disable {
                tenant,
                partition,
                id,
            }
            | Self::Enable {
                tenant,
                partition,
                id,
            } => {
                database
                    .set_agent_identity_enabled(tenant, partition, id.clone(), enabled)
                    .await?;
                Ok(json!({"agent_id": id, "enabled":enabled}))
            }
        }
    }
}
