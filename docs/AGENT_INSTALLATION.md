# Install RelayDB for an agent

Put a trusted `relaydb` binary on the client's PATH. The client launches `relaydb mcp stdio`; the launcher contacts the existing authenticated RelayDB server at `RELAYDB_URL`. Start the client with that variable and a scoped `RELAYDB_API_KEY` supplied by your secret manager. For a local server, set `RELAYDB_URL=http://127.0.0.1:7400`. Cursor's config explicitly interpolates both variables. The installer only writes launcher settings and skill files. The database operator issues credentials separately. [Security](SECURITY.md) · [Transport and tools](MCP.md)

## Portable setup

The portable installer works without a named agent, account sign-in or client binary. It writes a credential-free stdio settings fragment to `.relaydb/mcp.json` and installs eleven standard Agent Skills to `.agents/skills`. Run it from the intended project.

```sh
relaydb agent install --client portable --dry-run
relaydb agent install --client portable
relaydb agent doctor --client portable
relaydb agent config
relaydb capabilities
```

Register the settings in your client's MCP configuration. Use `command: relaydb` and the two arguments `mcp` and `stdio`, and allow `RELAYDB_API_KEY` and `RELAYDB_URL` through the launcher environment. Edit the command to an absolute binary path if the client has a restricted PATH. `relaydb agent config` prints the same settings in a common `mcpServers` JSON fragment. Translate the entry into the format your client accepts. MCP specifies the stdio protocol and leaves configuration to each client. [MCP stdio transport](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports#stdio)

Clients with Agent Skills support can discover the installed directories from `.agents/skills` where supported. Use `--skills-dir path/to/skills` to write the packages directly to a different discovery directory. Relative paths are resolved against the project or, with `--scope user`, your home. Repeat the same destination for `status`, `doctor` and `uninstall`. An existing installation in a shared skill root can continue to provide the skills while `relaydb agent config` supplies the launcher settings. Clients without skill discovery can read the applicable `SKILL.md` directly. [Agent Skills specification](https://agentskills.io/specification) · [OpenCode skill discovery](https://opencode.ai/docs/skills/) · [Codex skill discovery](https://developers.openai.com/codex/skills/)

After registering the server, reload the client and check its `tools/list` against `relaydb capabilities`. A healthy `agent doctor` verifies local launch settings and files. Authenticated discovery verifies that the launch environment and database endpoint work.

## Optional client configuration adapters

Use a client adapter when you want RelayDB to merge the launcher into the client's native local configuration.

```sh
relaydb agent list-clients
relaydb agent install --client opencode --scope project --dry-run
relaydb agent install --client opencode --scope project
relaydb agent status --client opencode
```

Choose any client ID from the table below. Use `--scope user` for a personal installation, or `--scope project --project /path/to/repo` to select another local project. Project scope defaults to the current working directory. Open the project in the client, complete its normal trust or MCP approval flow, and reload its MCP servers.

## Client configuration targets

Each skill destination contains one subdirectory per skill, each with a `SKILL.md`. These targets apply to local clients. Hosted agents may use separate storage and trust settings.

| Client ID | Project configuration / skills | User configuration / skills | Server entry |
| --- | --- | --- | --- |
| `codex` | `.codex/config.toml` / `.agents/skills` | `$CODEX_HOME/config.toml` (default `~/.codex/config.toml`) / `~/.agents/skills` | `mcp_servers.relaydb`, launcher arguments and an environment name allowlist |
| `claude-code` | `.mcp.json` / `.claude/skills` | `~/.claude.json` / `~/.claude/skills` | `mcpServers.relaydb`, type `stdio`, environment interpolation |
| `cursor` | `.cursor/mcp.json` / `.cursor/skills` | `~/.cursor/mcp.json` / `~/.cursor/skills` | `mcpServers.relaydb`, launcher arguments and `${env:NAME}` |
| `opencode` | `opencode.json(c)` / `.opencode/skills` | `$XDG_CONFIG_HOME/opencode/opencode.json(c)` / its `skills` directory (default base `~/.config`) | V1 `mcp.relaydb` or V2 `mcp.servers.relaydb`, type `local`, command array |

Codex loads project MCP configuration in trusted projects. Its user skill path follows the home directory even when the Codex configuration home is customized. [Codex MCP](https://developers.openai.com/codex/mcp/) · [Codex skills](https://developers.openai.com/codex/skills/) · [Codex configuration source](https://github.com/openai/codex/blob/main/codex-rs/config/src/types.rs)

Claude's user MCP settings share a file with its local account settings. A custom `CLAUDE_CONFIG_DIR` selects `.claude.json` and `skills/` within that directory. Project MCP servers require the client's usual acceptance. [Claude Code MCP](https://code.claude.com/docs/en/mcp) · [Claude Code skills](https://code.claude.com/docs/en/skills)

Cursor introduced Agent Skills in 2.4. Its editor supports project and user MCP files and skill roots. Generated configurations use the local stdio launcher. [Cursor 2.4 release](https://cursor.com/changelog/2-4) · [Cursor MCP](https://cursor.com/docs/context/mcp) · [Cursor skills](https://cursor.com/docs/context/skills)

OpenCode changed the shape of its MCP configuration in V2. Installation detects the major version using the local `opencode --version` or accepts `--opencode-major 1` or `2` for an offline target. The receipt pins the selected schema. Uninstall before switching major versions. The installer reuses a single existing JSON or JSONC config in the project root or its `.opencode` directory. If several candidates exist it reports ambiguity. Custom, enterprise and inline configuration layers may take precedence in the client. [OpenCode V1 MCP](https://opencode.ai/v1/docs/mcp-servers/) · [V1 skills](https://opencode.ai/v1/docs/skills/) · [V2 MCP](https://opencode.ai/docs/mcp-servers/) · [V2 skills](https://opencode.ai/docs/skills/) · [Config precedence](https://opencode.ai/docs/config/)

## Diffs, backups and removal

Install and uninstall accept `--dry-run`. The report lists affected paths and the exact RelayDB server entry being added or removed. Diffs omit the rest of the configuration, which can contain other servers' credentials.

Each real change to an existing configuration saves a content-addressed private backup under `~/.relaydb/agent-installer/backups/`. These backups may contain other client settings and secrets. Restrict access to this directory and include it in your local secret-retention policy. The installer serializes its writes, checks the original bytes immediately before replacement and renames each staged file atomically. On Unix, each file operation is anchored to open directory handles and refuses symbolic links. New backup files use mode 0600. Windows uses the user profile's inherited ACLs and rejects reparse points during path checks. Close other editors of the same client configuration during installation. Retry an interrupted installation to finish from its local receipt.

```sh
relaydb agent uninstall --client portable --scope project --dry-run
relaydb agent uninstall --client portable --scope project
```

A missing receipt marks a matching entry as unmanaged. Reinstallation refuses to overwrite local edits. Uninstall removes owned, matching entries, preserves changed files and other servers, and reports preserved paths. A project moved to another absolute path is treated as a different installation. A backup is restored byte-for-byte only when the entire current configuration still matches the original installation image. An edited config is merged in place. Empty skill directories created by the installer can be removed when the last owned file is removed. Backups are retained.

## Verification on macOS arm64

| Executable/version observed | Evidence |
| --- | --- |
| Codex CLI 0.145.0 | Native `codex mcp get relaydb --json` parsed the generated user entry and reported the expected command and arguments. |
| Claude Code 2.1.197 | Native `claude mcp get relaydb` parsed the generated user entry. A separate isolated `claude mcp add --scope user` confirmed the custom configuration path. |
| Cursor editor 3.27.14 | The actual editor launched its bundled MCP extension in a disposable profile, negotiated protocol `2025-11-25` with the SQLite-backed stdio server, and listed exactly `relaydb_v1_health` and `relaydb_v1_info` for an `operations:read` credential. GUI skill activation was not exercised. |
| OpenCode 1.18.33 | Native `opencode debug config` parsed the generated V1 entry. `opencode debug skill` discovered all eleven installed skill IDs. V2 has schema fixture coverage. |

Rerun the Cursor check on macOS with `python3 scripts/verify_mcp_cursor.py --binary target/debug/relaydb`. It briefly opens an isolated editor window under a disposable home and profile. The broader client suite exercises native negotiation and authorized database reads. [MCP tests](MCP.md)

The portable verification used the generated launch settings to connect a generic JSON-RPC client to a disposable SQLite server on macOS arm64. A repeat install produced no changes. Uninstall preserved a user file. OpenCode 1.18.33 also discovered all eleven skills from the portable `.agents/skills` project directory. Reproduce the generic check with `python3 scripts/verify_portable_agent.py target/debug/relaydb`. [Portable verification record](benchmarks/agent-ecosystem/portable-agent.json)
