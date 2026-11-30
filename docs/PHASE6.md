# Production hardening

## Deployment

RelayDB listens on loopback. For a network deployment, run Caddy and
RelayDB on the same trusted host. Set `RELAYDB_PUBLIC_HOSTNAME` to the
public DNS name and use the [Caddyfile](../examples/deployment/Caddyfile).
Expose Caddy on HTTPS and keep the upstream bound to `127.0.0.1:7400`.
Caddy handles TLS certificate renewal and proxies WebSocket upgrades.
RelayDB validates its own bearer credentials. Set `--browser-origin`
to the application origin when enabling browser access.
[Caddy automatic HTTPS](https://caddyserver.com/docs/automatic-https)
· [Caddy reverse proxy](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy).

Run under a dedicated service account. New live data and archive roots use
owner-only directory permissions on Unix. Check the permissions of existing
directories and their ancestors before deployment. On Windows, use a data
directory whose ACL grants the service account access. Protect API keys,
backup files and TLS private keys through OS permissions or a secret
manager. RelayDB's role and token rules are in the [security guide](SECURITY.md).

The local TLS fixture uses a temporary certificate and leaves the system
trust store untouched. Run it with an OpenSSL CLI and an installed Caddy
binary.

```sh
python3 scripts/verify_tls.py target/release/relaydb /path/to/caddy
```

## Storage incidents

| Signal | Owner action |
| --- | --- |
| `STORAGE_FULL` / HTTP 507 | Reclaim disk capacity. Retry the original write with the same idempotency key. |
| `OVERLOADED` / HTTP 503 | Back off while queue capacity returns. Preserve the idempotency key for a retry. |
| Checkpoint report with `busy: true` | Inspect long-lived readers before retrying the checkpoint. |
| `RESYNC_REQUIRED` | Re-read application state and establish a new event cursor. |
| `.relaydb-incomplete` in an archive or restore root | Keep the path out of service. Take or restore a verified archive into a fresh directory. |

Archive completion synchronizes data and directory entries on Unix before
removing the incomplete marker. Windows uses the same marker and file
verification. Process termination and corrupted backup tests validate
recovery through the API. Power-loss guarantees and filesystem behavior
still depend on the operating system and storage device.
[SQLite WAL](https://www.sqlite.org/wal.html) ·
[SQLite result codes](https://www.sqlite.org/rescode.html).

Run the storage fault suites with the commands below. The Linux disk-fill
fixture requires a fresh dedicated tmpfs of at most 64 MiB. The example
mount limits the test to 8 MiB.

```sh
cargo test --locked -p relay-core --lib --test phase6
cargo test --locked -p relay-protocol --test roundtrip
docker run --rm --tmpfs /fault:rw,size=8m \
  -v "$PWD:/repo:ro" -w /repo rust:1.89-trixie \
  python3 scripts/verify_disk_full.py /repo/dist/linux/relaydb /fault
```

Place the unpacked **Linux** release at `dist/linux/relaydb` for the Docker
example. The script checks for a dedicated mount before filling it.

## Dependency review

The RustSec audit of the updated lockfile reported zero vulnerability
advisories at snapshot `3eebb903ba6c43f60c57dc0e15fa61eef06231d1`.
It reported an unmaintained transitive `pin-utils` dependency. Phase 6
updates bundled SQLite to the 3.54 series and the optional WebRTC stack
to 0.17.3. The patched rusqlite release sets the workspace minimum to
Rust 1.89. [SQLite advisory](https://rustsec.org/advisories/RUSTSEC-2026-0459)
· [WebRTC release](https://github.com/webrtc-rs/webrtc/releases/tag/v0.17.3).

## Release validation

Build with Rust 1.89 or later and a C toolchain for bundled SQLite. The Python 3.11+
packager verifies the unpacked CLI before publishing the ZIP and its SHA-256
sidecar. Use the host triple reported by `rustc -Vv`. Archives include a checksum.
Distribution signing is a separate release step.

```sh
cargo build --locked --release -p relay-cli --all-features
python3 scripts/package_release.py target/release/relaydb aarch64-apple-darwin --output dist
```

Use `target/release/relaydb.exe` on Windows. The
[CI matrix](../.github/workflows/validate.yml) runs formatting, strict Clippy,
default- and all-feature tests, an optimized build and the unpacked release
smoke on Linux x86-64, macOS arm64 and Windows x86-64.
[GitHub-hosted runner architectures](https://docs.github.com/en/actions/reference/runners/github-hosted-runners).

Local default-feature archives passed the unpacked CLI smoke on macOS arm64
and Debian Linux arm64. The Linux release also passed the 8 MiB filesystem
test. The hosted matrix awaits a run against these changes.

Use the [mixed-workload results](BENCHMARKS.md#phase-6-mixed-database-workload)
as a local baseline. Release approval also needs target-platform CI and
validation against the service's own latency, capacity and recovery goals.
