---
name: relaydb-setup
description: Connect an agent to RelayDB over stdio MCP and verify its local configuration and Agent Skills.
license: MIT
metadata:
  version: "1.0"
---

Run `relaydb agent install --client portable --dry-run` from the project. Inspect the paths, then repeat without `--dry-run` when authorized. Use `--skills-dir` if the client discovers `SKILL.md` packages in a custom directory. Run `relaydb agent config` to see the settings and register `relaydb mcp stdio` in the client's MCP configuration. List optional client-specific installers with `relaydb agent list-clients`.

Supply `RELAYDB_API_KEY` through the client launch environment and set `RELAYDB_URL` to the intended endpoint. Use a scoped read credential initially. Run `relaydb agent doctor --client portable`, reload the client, then compare MCP `tools/list` with `relaydb capabilities`. Resolve configuration conflicts with the owner before replacing existing files.

[RelayDB reference](https://github.com/iamudesharma/relay-db/blob/main/docs/AGENT_INSTALLATION.md)
