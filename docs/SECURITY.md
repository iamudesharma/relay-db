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
