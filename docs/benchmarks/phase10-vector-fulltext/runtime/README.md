# Runtime source and executable provenance

The integrated customer, shopping and sustained mixed controls used source archive SHA-256 `d24ba21562119ce48170dc84c56fc7186102cd6f1e68f69e619fb072ecad6a21`, with 310 inventoried inputs. The working tree contained existing uncommitted phases and workspace dependencies. The archived bytes identify the candidate more precisely than the Git base revision alone. [File inventory](candidate/source.json) · [Archive](candidate/source.tar.gz)

The customer and shopping API controls and all four SDK probes used the release CLI with SHA-256 `f993b563243d2c8c06af37bfe0b543dba58816505a3b4b8244b2fabee0466834`. The sustained mixed benchmark used a standalone release executable built from the same source archive, SHA-256 `ed0887b556ee7ce9497831e6b60c19c5a4a8821baa388562e2b21dda9e35918a`. Its runtime operations use an authenticated partition through the embedded API. The network controls send actual protocol requests to a local server. [Compiler, flags and SDK probe fingerprint](release.json) · [Mixed driver](../mixed/README.md)

```sh
repo="$PWD"
work="$(mktemp -d)"
mkdir "$work/source"
tar -xzf "$repo/docs/benchmarks/phase10-vector-fulltext/runtime/candidate/source.tar.gz" -C "$work/source"
cd "$work/source"
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$work/build"
cargo build --release --locked --offline -p relay-cli --features graph,native-shared-wal
cargo build --release --locked --offline -p relay-client --features graph --example phase10_search
```

A new machine needs the locked dependencies in its Cargo cache for offline builds. Absolute build paths and compiler versions can affect an executable digest. Use the archived source and the stated flags and inventory when reproducing a run.

## Current retrieval API release

The authenticated 10,000-vector control uses the later CLI build. This source adds typed vector properties and lookup, aligns allowed maintenance requests with transport deadlines, and protects cold budgets, deleted or newly available dependencies and scalar filters. The earlier timed executable remains recorded above. [Final CLI manifest](final-release.json) · [Final archive inventory](final-candidate/source.json) · [Final source archive](final-candidate/source.tar.gz) · [Authenticated scale control](../vector/http-scale/README.md)

The current workspace qualification applies two test-only changes and a Clippy cleanup to the standalone durable benchmark driver on top of the archived runtime source. One checks a monotonic record revision after deletion and reinsertion. The other checks stable event IDs across offline conversion, which rotates cursor generations and can renumber sequences. [Verification source overlay](../verification/test-source.patch) · [Overlay fingerprints](../verification/test-source.json)
