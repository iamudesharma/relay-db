"""Archive both worktrees and report the exact protected source differences."""
import argparse
import json
from pathlib import Path

from freeze_iteration9_source import freeze, sha


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    baseline = root / "docs/benchmarks/phase16-parallel-iteration10/source-regression-final"
    args.output.mkdir(parents=True)
    freeze(root, baseline, args.output, "relaydb")
    freeze(root.parent / "voice-duplex", baseline, args.output, "voice-duplex")
    protected = json.loads((baseline / "protected-boundary.json").read_text())["paths"]
    reasons = {
        "crates/relay-storage-native/src/shared_wal/compact.rs":
            "Collect bounded compressed output without allocating the full raw-size destination.",
        "crates/relay-storage-native/src/shared_wal/domain.rs":
            "Use the configured checksum-preparation switch independently of compact encoding.",
    }
    paths = {name: sha(root / name) for name in protected}
    changes = [
        {"path": name, "before": protected[name], "after": digest, "reason": reasons.get(name)}
        for name, digest in paths.items() if digest != protected[name]
    ]
    (args.output / "protected-boundary.json").write_text(json.dumps({
        "checked": len(paths), "matched": len(paths) - len(changes), "changes": changes, "paths": paths,
    }, indent=2) + "\n")
    return int(any(change["reason"] is None for change in changes))


if __name__ == "__main__":
    raise SystemExit(main())
