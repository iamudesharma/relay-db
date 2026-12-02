# Security

The local owner uses the CLI or trusted embedded API to provision a tenant or
partition and issue and revoke API keys. The catalog stores SHA-256 digests of
random 256-bit keys. Existing bootstrap keys remain valid until revoked. Keys
created by `credential-issue` expire after the configured interval, up to 30
days. Credential IDs are safe to use in administrative commands. Keep raw
keys, access JWTs, resume tokens, the data directory and backups private.

Roles grant the following operations within authenticated scope:

| Role | Scope |
| --- | --- |
| `writer` | Read and write in one partition |
| `reader` | Read and subscribe in one partition |
| `tenant_reader` | Read the credential's own partition and discover and subscribe to explicit partitions belonging to that tenant |

An owner can restrict a credential to one collection. Restrictions apply to
structured reads, every mutation in a batch, memory operations and fan-out.
Collection-scoped keys must include that collection in subscription filters.
Ephemeral state has no collection namespace and requires an unrestricted
partition credential. Remote commands cannot run raw SQL or administer keys.

`POST /v1/access` exchanges a valid API key for a five-minute HS256 access JWT
whose expiration is capped by the underlying credential. Each HTTP request
and WebSocket handshake resolves the current grant from the catalog.
Expiration or revocation closes existing WebSockets. Operations admitted
before the credential changed may finish. Access JWTs cannot extend
themselves through the exchange. These JWTs are bearer credentials. Anyone
in possession of an unexpired token can present it until it expires or its
parent credential is revoked.

Resume tokens use a distinct signed audience, expire within five minutes and
require a separate valid credential for the same consumer and filter. They
cannot authorize requests by themselves. Each acknowledgement replaces the
outstanding nonce for that consumer. Exchange consumes the nonce atomically
to prevent token reuse. Restore rotates the signing key and shard generations.

The server listens on loopback. Data files and backups use standard SQLite
with no application-level encryption. Use OS volume encryption where needed.
For network deployments, terminate TLS at Caddy on the same host. The
[deployment guide](PHASE6.md#deployment) shows the loopback upstream and
certificate validation fixture.

[jsonwebtoken 12 API](https://docs.rs/jsonwebtoken/12.0.0/jsonwebtoken/).

## Agent application API

Agent endpoints derive tenant and project from an authenticated partition grant. The request cannot supply another tenant, partition or agent ID. The service intersects declared tool scopes with the current underlying key's role and collection grant. The original partition key can mint a scoped, expiring, agent-audience token through `relaydb credential-scope`. A token inherits the parent key's expiration and revocation and cannot delegate credentials. Local owners can bind consecutive keys to one durable agent identity so they share a private namespace. Separate identities preserve memory isolation within the same partition. Disabling an identity revokes its bound keys and their tokens. [Identity lifecycle](AGENT_MEMORY.md#stable-identities)

The agent credential audience is specific to `/v1/agent`. Conventional commands, WebSocket tickets and access token exchange enforce their own audiences. `administration` is local OS-owner authority and is outside the agent catalogue. Write tools use closed argument schemas and require explicit confirmation for deletion. Mutations and durable events reuse existing transactional semantics. Tool requests share the existing per-tenant rate limiter, and arguments, execution and response sizes are bounded.

The remote MCP adapter authenticates access tokens for its own resource and maps validated subjects to operator-provisioned RelayDB credentials. Keep mapping files and private launcher environments restricted. [MCP transport configuration](MCP.md).

Records, text and references returned by the tool API remain untrusted. Studio renders data as text and keeps the credential in page memory. Existing backup copies can retain earlier versions or retained records even after live deletion. [Agent memory](AGENT_MEMORY.md).

The optional Studio operator console requires a separate key on its own numeric loopback listener. It checks the exact Host and any Origin, rejects forwarding headers and keeps backup paths inside an operator-selected private directory. The agent API continues to use tenant credentials and has no operator route. [Studio operations](STUDIO.md)

Model scopes are granted through explicit delegation by an unrestricted writer when the operator configures a local model. Each request also confirms sharing of the supplied text. RelayDB sends no credential or retrieved record to the provider and validates the returned vector or source excerpt. Externally visible tools do not persist proposals. [Local model tools](AGENT_MEMORY.md#optional-local-model-tools)
