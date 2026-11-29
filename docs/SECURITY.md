# Security

The local owner provisions a tenant and receives a random 256-bit API key.
The catalog stores a SHA-256 digest of the key. A successful lookup returns an
embedded capability bound to the catalog's tenant and shard. Structured
queries always bind the tenant ID from that capability. The trusted owner can
run shard-wide SQL on the documents table through a read-only connection and
SQLite authorizer. Raw SQL is unavailable to tenant capabilities.

Keep the data directory and API keys accessible only to the service OS account
and intended clients. Use OS volume encryption if required. RelayDB currently
stores data in standard SQLite files without application-level encryption.
Multiple processes with independent access to the underlying files must be
prevented through filesystem permissions. Key rotation, roles, and network
authentication are later milestones.
