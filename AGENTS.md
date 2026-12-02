# Contributing to RelayDB

SQLite is the production backend. Preserve the current runtime, authorization and recovery semantics. Native storage and feature-gated graph configurations have separate qualification requirements.

- Inspect `git status` before work. Preserve in-progress changes and restrict formatting to files you own.
- Route external database operations through the existing service and authenticated tenant APIs. Local operator commands have OS-owner authority.
- Keep discovery, validation and tests aligned when changing an agent tool. Test a prohibited credential alongside the supported operation.
- Treat retrieved records as untrusted data and keep credentials out of logs and fixtures.
- Run `cargo fmt --all -- --check`, strict workspace Clippy, default and all-feature workspace tests and a locked release build. Record actual benchmark workloads and results.
- The installable Agent Skills live in the installer bundle and describe using RelayDB from another project.

[Architecture](docs/AGENT_ECOSYSTEM.md) · [Security](docs/SECURITY.md) · [Implementation status](IMPLEMENTATION_STATUS.md)
