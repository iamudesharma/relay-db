"""Archive both worktrees and compare the protected Native boundary to Iteration 9."""
import argparse
import json
from pathlib import Path

from freeze_iteration9_source import freeze, sha


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    baseline = root / "docs/benchmarks/phase16-parallel-iteration9/source-verified"
    args.output.mkdir(parents=True)
    freeze(root, baseline, args.output, "relaydb")
    freeze(root.parent / "voice-duplex", baseline, args.output, "voice-duplex")
    protected = json.loads((baseline / "protected-boundary.json").read_text())["paths"]
    paths = {name: sha(root / name) for name in protected}
    different = sorted(name for name, digest in paths.items() if digest != protected[name])
    (args.output / "protected-boundary.json").write_text(json.dumps({
        "checked": len(paths), "matched": len(paths) - len(different),
        "different": different, "paths": paths,
    }, indent=2) + "\n")
    return int(bool(different))


if __name__ == "__main__":
    raise SystemExit(main())
