# RelayDB Model Context Protocol server

Run `relaydb mcp stdio` from a client with `RELAYDB_URL` and `RELAYDB_API_KEY` supplied through its process environment. Use a scoped agent credential. The adapter calls the configured RelayDB HTTP application API for every tool invocation and catalogue read. SQLite, tenant routing, accounting, authorization and transactions live in the database server. See [Agent installation](AGENT_INSTALLATION.md) and [Security](SECURITY.md).

Run `relaydb agent config` for credential-free launch settings you can register with any stdio MCP client. The executable is `relaydb` and its two arguments are `mcp` and `stdio`. Add environment forwarding through your client's configuration. A portable skill installer and optional native configuration adapters are documented in the [installation guide](AGENT_INSTALLATION.md).

## Protocol and discovery

RelayDB pins the official Rust SDK `rmcp` 3.12.0. It supports the handshake revisions `2025-06-18` and `2025-11-25`, plus the per-request `2026-07-28` revision. For the latter, clients use `server/discover` and per-request metadata. The HTTP transport also uses standard method, name and version headers as required by the selected revision. The SDK implements framing, version negotiation and cancellation signals. Stdio emits only newline-framed JSON-RPC on stdout. [Official Rust SDK](https://docs.rs/rmcp/3.12.0/rmcp/) · [Current MCP specification](https://modelcontextprotocol.io/specification/2026-07-28) · [Legacy transport specification](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)

Use `tools/list` to get the authoritative per-credential names, descriptions, input schemas and read-only hints. Each exposed name begins with `relaydb_v1_`. The compact catalogue fits on a single page. Tool results include a JSON object in `structuredContent` and an equivalent text block. The object carries `result`, `evidence`, `consistency` and `next_cursor`. Consult the particular tool schema for its cursor input. Pages are independent reads. A tool execution failure carries `isError: true` and the application error code. A malformed or unknown tool request can produce a protocol error.

| Tool suffix | Operation |
| --- | --- |
| info, health | Current partition capabilities and a bounded storage probe |
| schema, query, record_get, explain | Inspect fields from a bounded collection sample, page by ID, fetch a versioned document or explain the selected access path |
| record_mutate | Apply one atomic document transaction with an idempotency key |
| events | Replay a committed collection change page from its durable cursor |
| graph_schema, graph_search, graph_traverse, graph_history, graph_mutate | Temporal node lookup, bounded traversal, retained history and atomic graph updates on graph-enabled builds |
| vector_info, vector_put, vector_search, hybrid_search | Inspect count and dimensions, persist a supplied embedding, search it, or combine it with textual retrieval |
| memory_create, memory_recall, memory_correct, memory_delete | Explicitly maintain memories with provenance and visibility controls |
| context | Assemble bounded deterministic context from the authorized retrieval strategies |

Examples of MCP request parameters for agents with document read scope follow.

```json
{"name":"relaydb_v1_record_get","arguments":{"collection":"decisions","id":"adr-007"}}
```

```json
{"name":"relaydb_v1_query","arguments":{"collection":"decisions","limit":4}}
```

Use the same idempotency key and identical payload when retrying an idempotent mutation. Cancellation stops waiting for the result. A write accepted before cancellation can already have committed. The adapter bounds incoming frames at 1 MiB, each upstream HTTP request at 15 seconds and HTTP request handling at 20 seconds. The shared application service applies its own request limits and deadlines.

## Resources and prompts

`resources/list` includes `relaydb://v1/capabilities` and `relaydb://v1/usage`. The current identity's tools determine availability of `schema`, `query`, `health`, `graph`, `vector` and `memory-policy` under the same URI prefix. `resources/templates/list` advertises `relaydb://v1/collections/{collection}/schema` to document readers. Reading the expanded URI runs the authorized, bounded schema-sampling operation. Vector readers can read the collection-specific `relaydb://v1/collections/{collection}/vector` template for its stored count and dimensions. Graph readers can inspect labels and adjacent relationship types observed for a specific node at a valid time through `relaydb://v1/collections/{collection}/nodes/{id}/at/{valid_at}/schema` on graph-enabled builds. The graph sample is bounded.

`prompts/list` filters recipes by the operations required to complete each one. The versioned recipes cover GraphRAG ingestion, customer preference retrieval, evidence-backed recommendations, explicit persistent memory and query optimization. Each accepts zero arguments and returns fixed guidance. Reading resources and getting prompts rechecks the current identity. Retrieved record content remains untrusted data.

## Authenticated Streamable HTTP

Configure an OAuth authorization server that supports MCP clients, resource indicators and the authorization-code flow with PKCE. The resource server accepts signed RS256 JWT access tokens for one configured HTTPS resource URI. It verifies type `at+jwt`, issuer, audience, expiry and optional not-before time, requires `relaydb:access`, and looks up the exact subject/client-ID pair in an operator-maintained mapping. Supply a separate scoped RelayDB credential for each mapping through the environment. The bearer issued for MCP is consumed at the gateway. The upstream service sees only its own RelayDB credential. [MCP authorization](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization) · [JWT access token profile](https://www.rfc-editor.org/rfc/rfc9068.html)

An operator configuration file may contain the following fields. Replace the example hostnames, public-key placeholder and identities.

```json
{
  "resource": "https://db.example.com/mcp",
  "issuer": "https://auth.example.com",
  "public_key_pem": "-----BEGIN PUBLIC KEY-----\n...\n-----END PUBLIC KEY-----\n",
  "principals": [
    {
      "subject": "agent-alice",
      "client_id": "engineering-codex",
      "credential_env": "RELAYDB_MCP_AGENT_ALICE"
    }
  ]
}
```

Point `RELAYDB_MCP_OAUTH_CONFIG` at the regular JSON file (maximum 128 KiB) and provide the named scoped database credential through your secret manager. Run the gateway with the following command.

```sh
relaydb mcp http --listen 127.0.0.1:7410
```

Terminate TLS on an operator-managed reverse proxy, preserve the canonical Host, and forward both `/mcp` and `/.well-known/oauth-protected-resource/mcp` to the loopback listener. The latter endpoint serves public RFC 9728 metadata. The gateway challenges unauthorized requests with a resource metadata URL and scope. The gateway checks Host and optional Origin before credential verification or body reads. Host must match the public HTTPS authority and any Origin must match that HTTPS origin. The gateway limits parallel authenticated HTTP work, serves stateless Streamable HTTP, and disables response caching. The two older revisions support initialize and POST tool requests. Unsolicited server streams and resumable sessions are disabled, so GET on the MCP endpoint returns 405. Restart with revised keys and credential mappings when rotating credentials. The maintained issuer, TLS proxy and client registration are deployment prerequisites.

Authorize the exact client ID and subject that the issuer puts in the access token. With Dynamic Client Registration, provision the newly assigned client ID through the issuer’s registration record and reload the gateway configuration before the first authorized MCP connection. For an issuer with pre-registered applications, set each client's callback URI, request `relaydb:access`, and configure the token audience as the exact HTTPS MCP URL.

The release workflow starts separate loopback HTTPS listeners for an issuer fixture and the MCP reverse proxy. Its test CA and signing key are generated per run. The reference client checks the authorization challenge, both discovery documents, registration, PKCE code exchange, one-use codes and a real scoped SQLite tool call. Local CLI probes optionally use the same fixture to observe native login and negotiation. The synthetic identity in this fixture is for verification.

```sh
python3 scripts/verify_remote_mcp.py target/release/relaydb
python3 scripts/verify_remote_mcp.py target/release/relaydb \
  --client codex --client claude --client opencode --client cursor
```

### Verify a deployed gateway

Use the deployed probe against a gateway and authorization server managed by your operator. Supply a short-lived access token in `RELAYDB_MCP_PROBE_TOKEN` through your secret manager. The issuer must bind the access token to the exact MCP resource URL, grant `relaydb:access`, and identify a mapped principal with the RelayDB scope `operations:read`.

```sh
python3 scripts/verify_deployed_mcp.py \
  --resource https://db.example.com/mcp --issuer https://auth.example.com
```

The probe validates both HTTPS endpoints using Python's default trust store. Use a host whose trust store contains the expected public roots for public-CA qualification. It checks challenges for missing and invalid tokens, matches the protected resource and issuer metadata to the supplied identifiers, confirms that the issuer advertises S256 PKCE, and checks the authenticated tool catalogue and reported SQLite backend. The only tool it calls is `relaydb_v1_info`. It uses a pre-issued token and reports the outcomes as JSON without printing credentials, response bodies or database identifiers. The command defaults to `2026-07-28` and accepts `--protocol 2025-11-25` or `--protocol 2025-06-18` for a legacy handshake check. [Authorization server discovery](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization/authorization-server-discovery) · [Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)

Run the same probe against the disposable loopback fixture with its private test CA using `python3 scripts/verify_remote_mcp.py target/release/relaydb --verify-deployed-probe`. This fixture also exercises token issuance with PKCE. Its local result is labeled `deployed_probe_private_ca` in the JSON report. [Local probe evidence](benchmarks/agent-ecosystem/deployed-probe-local.json)

## Release and compatibility

The registry distributes server metadata and verifies publisher ownership. A public remote deployment or supported package and controlled registry namespace are prerequisites to a real listing. See [Distribution](DISTRIBUTION.md), the [official registry source](https://github.com/modelcontextprotocol/registry) and [publisher instructions](https://modelcontextprotocol.io/registry/quickstart).

Run `cargo test -p relay-mcp` for the protocol and OAuth checks. These tests exercise the SDK client and HTTP wire format against a scoped upstream fixture. The SQLite application scenarios and local client compatibility observations are recorded under [agent benchmarks](benchmarks/agent-ecosystem/).

Run `python3 scripts/verify_portable_agent.py target/debug/relaydb` to exercise the generated settings with a generic stdio MCP client. The recorded macOS arm64 run negotiated `2025-11-25`, discovered only the two operations tools for `operations:read`, read the backend information from SQLite and received `FORBIDDEN` for a document mutation. [Portable verification record](benchmarks/agent-ecosystem/portable-agent.json)

### Observed compatibility on 2026-12-01

| Client | Transport | Observed with disposable SQLite and a scoped credential |
| --- | --- | --- |
| Codex CLI 0.145.0 | stdio | App server listed exactly the two authorized operations tools and read the authenticated capabilities resource |
| Claude Code 2.1.197 | stdio | Native MCP health check reported connected using the installed configuration |
| OpenCode 1.18.33 | stdio | Native MCP health check reported connected using the installed configuration |
| Cursor desktop 3.27.14 | stdio | Negotiated `2025-11-25` and enumerated exactly the two authorized operations tools |

All four adapter tests passed on 2026-12-01. The SDK client exercised structured results, resource and prompt authorization, and cancellation of an outstanding upstream read. The HTTP tests verified calls across supported revisions, concurrent OAuth subjects with different catalogues, rejected hosts, origins and invalid tokens, request-size limits and public resource metadata. A config test covered the regular-file and size requirements.

The stdio probes used isolated profiles. The health probes establish a connection and protocol negotiation. See the [stdio client and HTTP benchmark record](benchmarks/agent-ecosystem/mcp-clients.json) for measured latency and sample sizes.

The staged macOS arm64 release binary passed the three CLI client probes again. Across 30 paired, warm SQLite information calls, direct authenticated HTTP took 0.354 ms at p50 and 0.723 ms at p95. OAuth Streamable HTTP took 0.860 ms at p50 and 1.253 ms at p95. The signed access token was verified on each MCP request. The loopback test excluded TLS and the authorization server. The tested executable SHA-256 matched the binary extracted from the release ZIP. [Release measurements and executable hash](benchmarks/agent-ecosystem/mcp-release.json)

### Remote client qualification with the local HTTPS issuer

| Client | OAuth path exercised | Negotiated revision and scope |
| --- | --- | --- |
| Codex CLI 0.145.0 | Native discovery, registration and S256 PKCE with its loopback callback | `2025-06-18`, two operations tools and an authenticated capabilities read |
| OpenCode 1.18.33 | Native discovery, registration and S256 PKCE with its loopback callback | `2025-11-25`, two operations tools |
| Claude Code 2.1.197 | Fixture-issued access token in its HTTP authorization header | `2025-11-25`, two operations tools |
| Cursor desktop 3.27.14 | Fixture-issued access token in its HTTP authorization header, with the fixture CA applied to its isolated extension host | `2025-11-25`, two operations tools |

Codex and OpenCode sent the resource indicator at both authorization and token exchange. The installed Claude and Cursor connection probes used pre-issued tokens to stay independent of their user credential stores. The stock Cursor process rejected the private CA in the fixture. The test extension added that CA to the bundled Undici dispatcher for the exact fixture origin, with certificate and hostname verification active. The reference client also verified that an incorrect PKCE verifier and a replayed authorization code both fail.

The client-neutral deployed probe uses an operator-provisioned HTTPS gateway and a token from its maintained issuer. OpenCode V2 has separate configuration syntax and version qualification. [Captured local HTTPS results](benchmarks/agent-ecosystem/remote-oauth-local.json) · [Codex MCP](https://developers.openai.com/codex/mcp/) · [Claude Code MCP](https://code.claude.com/docs/en/mcp) · [Cursor MCP](https://cursor.com/docs/mcp) · [OpenCode MCP](https://opencode.ai/docs/mcp-servers/).
