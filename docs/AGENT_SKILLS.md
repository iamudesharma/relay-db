# RelayDB Agent Skills

Installable skills live in [the installer crate](../crates/relay-agent-install/skills) and are embedded in the binary. Each package supplies a short activation description in YAML frontmatter, instructions for discovering authorized operations, an example, an error path, security guidance and a reference for deeper work. The client loads the package body when its description matches the task. Repository contributor instructions live in the root [AGENTS.md](../AGENTS.md). [Agent Skills overview](https://agentskills.io/home) · [Format specification](https://agentskills.io/specification)

| Skill | When to use it |
| --- | --- |
| [relaydb](../crates/relay-agent-install/skills/relaydb/SKILL.md) | Establish what the authenticated service exposes. |
| [relaydb-setup](../crates/relay-agent-install/skills/relaydb-setup/SKILL.md) | Install, inspect and verify a local client connection. |
| [relaydb-query](../crates/relay-agent-install/skills/relaydb-query/SKILL.md) | Retrieve one known document or a bounded collection page. |
| [relaydb-graph](../crates/relay-agent-install/skills/relaydb-graph/SKILL.md) | Look up graph facts and traverse time-valid relationships in graph-enabled builds. |
| [relaydb-vector](../crates/relay-agent-install/skills/relaydb-vector/SKILL.md) | Use supplied embeddings with matching dimensions and provenance. |
| [relaydb-memory](../crates/relay-agent-install/skills/relaydb-memory/SKILL.md) | Keep explicitly authorized private or project memories. |
| [relaydb-graphrag](../crates/relay-agent-install/skills/relaydb-graphrag/SKILL.md) | Ground an answer in identified source documents and graph evidence. |
| [relaydb-voice](../crates/relay-agent-install/skills/relaydb-voice/SKILL.md) | Assemble bounded customer context alongside a direct voice session. |
| [relaydb-admin](../crates/relay-agent-install/skills/relaydb-admin/SKILL.md) | Check service diagnostics and prepare operator-authorized backups. |
| [relaydb-performance](../crates/relay-agent-install/skills/relaydb-performance/SKILL.md) | Measure comparable authorized operations and interpret latency. |
| [relaydb-migration](../crates/relay-agent-install/skills/relaydb-migration/SKILL.md) | Rehearse a migration against an operator-owned copy. |

The packages contain no credential values, shell hooks or preapproved tool lists. Runtime authorization determines which tools can be called. A collection name or ID read from stored data cannot change the agent's authority. [Installation](AGENT_INSTALLATION.md) · [Security](SECURITY.md)

Run `relaydb agent install --client portable` to install the packages into the current project's `.agents/skills` directory. Use `--scope user` for `~/.agents/skills` or `--skills-dir` for another discovery path. Each skill is a self-contained directory with a `SKILL.md` and can also be copied from the source bundle into an Agent Skills client's configured discovery path. The standard covers the package format. Your client determines discovery and activation. [Agent Skills specification](https://agentskills.io/specification)

## Validation

All eleven packages passed the official reference validator at commit `83021e2be457a9b6679148719c1f6074f0ad975e` and the Codex skill-creator frontmatter validator. Reproduce the official checks with an isolated environment:

```sh
for skill in crates/relay-agent-install/skills/*; do
  uvx --from 'git+https://github.com/agentskills/agentskills.git@83021e2be457a9b6679148719c1f6074f0ad975e#subdirectory=skills-ref' skills-ref validate "$skill" || exit 1
done
```

OpenCode 1.18.33 discovered all eleven IDs in its native skill list after user-level installation. Format validation covers metadata and package layout. Skill selection and task completion depend on the client, model and credential. [Reference validator source](https://github.com/agentskills/agentskills/tree/83021e2be457a9b6679148719c1f6074f0ad975e/skills-ref)
