#!/usr/bin/env python3
"""Validate the Iteration 12 registries and run bounded, dependency-free models."""

from __future__ import annotations

import argparse
from collections import Counter
from itertools import product
import json
from pathlib import Path
import re
import subprocess
import tomllib


ROOT = Path(__file__).resolve().parents[2]
REGRESSIONS = ROOT / "docs/REGRESSION_REGISTRY.json"
INVARIANTS = ROOT / "docs/INVARIANT_REGISTRY.json"


def repo_reference_exists(reference: str) -> bool:
    name, separator, anchor = reference.partition("#")
    relative = Path(name)
    path = (ROOT / relative).resolve()
    if relative.is_absolute() or ".." in relative.parts or not path.is_relative_to(ROOT):
        return False
    if not path.is_file():
        return False
    if not separator:
        return True
    text = path.read_text()
    if path.suffix == ".rs":
        return bool(re.search(rf"\bfn\s+{re.escape(anchor)}\s*\(", text))
    if path.suffix == ".md":
        for heading in re.findall(r"^#{1,6}\s+(.+)$", text, re.MULTILINE):
            slug = re.sub(r"[^\w\s-]", "", heading.strip().lower()).replace(" ", "-")
            if slug == anchor:
                return True
    return False


def test_target(reference: str) -> tuple[str, str] | None:
    """Resolve a checked registry reference to its standalone or Cargo target."""
    name, _, _ = reference.partition("#")
    path = Path(name)
    if path.parts[0] == "scripts":
        assert path.suffix in {".py", ".sh", ".rs"}, reference
        return None
    assert path.suffix == ".rs" and path.parts[0] == "crates", reference
    manifest = ROOT / Path(*path.parts[:2]) / "Cargo.toml"
    with manifest.open("rb") as source:
        cargo = tomllib.load(source)
    package = cargo["package"]
    if path.parts[2] == "src":
        library = Path(cargo.get("lib", {}).get("path", "src/lib.rs"))
        assert (manifest.parent / library).is_file(), reference
        return package["name"], "--lib"
    assert path.parts[2] == "tests" and len(path.parts) == 4, reference
    integration = next((
        entry for entry in cargo.get("test", [])
        if Path(entry.get("path", f"tests/{entry['name']}.rs")) == Path(*path.parts[2:])
    ), None)
    if integration:
        assert set(integration.get("required-features", ())) <= set(cargo.get("features", {}))
    else:
        assert package.get("autotests", True), reference
    preamble = "\n".join((ROOT / path).read_text().splitlines()[:12])
    for feature in re.findall(r'feature\s*=\s*"([^"]+)"', preamble):
        assert feature in cargo.get("features", {}), (reference, feature)
    return package["name"], f"--test {integration['name'] if integration else path.stem}"


def validate_registries() -> dict:
    registry = json.loads(REGRESSIONS.read_text())
    contracts = json.loads(INVARIANTS.read_text())
    assert registry["schema_version"] == contracts["schema_version"] == 1
    regressions = registry["entries"]
    invariants = contracts["entries"]
    regression_ids = [row["id"] for row in regressions]
    assert regression_ids == [f"RDB-R{number:03d}" for number in range(1, len(regressions) + 1)]
    invariant_ids = {row["id"] for row in invariants}
    assert len(invariant_ids) == len(invariants)
    assert all(re.fullmatch(r"RDB-I-[A-Z0-9]+(?:-[A-Z0-9]+)*", name) for name in invariant_ids)
    regression_id_set = set(regression_ids)
    targets = set()
    for row in regressions:
        assert row["entry_kind"] in {"correctness_contract", "recorded_or_reproduced_failure"}, row["id"]
        assert row["source_evidence"] and row["regression_tests"], row["id"]
        assert len(set(row["regression_tests"])) == len(row["regression_tests"]), row["id"]
        for evidence in row["source_evidence"]:
            assert evidence["kind"], (row["id"], evidence)
            assert repo_reference_exists(evidence["path"]), (row["id"], evidence)
        for reference in row["regression_tests"]:
            assert repo_reference_exists(reference), (row["id"], reference)
            if target := test_target(reference):
                targets.add(target)
        for field in (
            "subsystem", "original_failure", "minimal_counterexample",
            "generalized_invariant", "applicable_profiles", "verification_method",
            "current_status", "remaining_assumptions",
        ):
            assert row[field], (row["id"], field)
    for row in invariants:
        related = set(row["related_regressions"])
        assert related and related <= regression_id_set, row["id"]
        assert len(related) == len(row["related_regressions"]) and row["evidence"], row["id"]
        for field in (
            "preconditions", "state_variables", "allowed_transitions", "postconditions",
            "safety_property", "liveness_property", "failure_assumptions",
            "transaction_and_durability_boundary", "counterexample_conditions",
            "verification",
        ):
            assert row[field], (row["id"], field)
        for reference in row["evidence"]:
            assert repo_reference_exists(reference), (row["id"], reference)
    return {
        "regressions": len(regressions),
        "invariants": len(invariants),
        "cargo_test_targets": len(targets),
        "classification_counts": dict(Counter(row["entry_kind"] for row in regressions)),
        "subsystem_counts": dict(Counter(row["subsystem"] for row in regressions)),
    }


def histories(actions: tuple[str, ...], depth: int):
    for length in range(depth + 1):
        yield from product(actions, repeat=length)


def deadline_model(depth: int) -> dict:
    """Linearized atomic transition model for one deadline shared by workers."""
    checked = 0
    for history in histories(("admit", "expire_clock", "cancel", "check"), depth):
        checked += 1
        clock_live = True
        state = 0
        cancelled_history = False
        admitted_history = False
        for step in history:
            # Bit operations mirror the documented atomic abstraction. Time
            # advances only between model steps, never inside an actual CAS.
            if step == "expire_clock":
                clock_live = False
                continue
            previous = state
            accepted = previous & 1 == 0 and clock_live
            if step == "admit" and accepted:
                state = previous | 2
            if step == "cancel" or not accepted:
                state |= 1
                reported_possible_write = bool(previous & 2)
                assert reported_possible_write == admitted_history, history
            # The oracle states order constraints using history, rather than
            # reproducing the bit update or its previous-state return value.
            if step == "admit" and accepted:
                assert clock_live and not cancelled_history, history
                admitted_history = True
            if step == "cancel" or not clock_live:
                cancelled_history = True
            assert bool(state & 1) == cancelled_history, history
            assert bool(state & 2) == admitted_history, history
    return {"depth": depth, "histories": checked}


def retention_model(depth: int) -> dict:
    """Partition-local retention, with independent physical-shard noise."""
    checked = 0
    for history in histories(("insert", "neighbor", "keep_1", "keep_2", "keep_4"), depth):
        checked += 1
        policy = 4
        floor = 0
        head = 0
        events: list[int] = []
        full_inserts: list[int] = []
        rules: list[tuple[int, int]] = []
        for physical_sequence, step in enumerate(history, 1):
            previous_floor = floor
            previous_head = head
            if step == "insert":
                head = physical_sequence
                events.append(head)
                full_inserts.append(head)
            elif step.startswith("keep_"):
                policy = int(step[-1])
            rules.append((physical_sequence, policy))

            evict = len(events) - policy
            if evict > 0:
                floor = events[evict - 1]
                del events[:evict]

            # Independent reference: each old event remains visible exactly
            # when it has never had enough newer events at any prefix to be
            # excluded by the policy then in force.
            survivors = [
                candidate
                for candidate in full_inserts
                if all(
                    sum(candidate < later <= time for later in full_inserts) < keep
                    for time, keep in rules
                    if time >= candidate
                )
            ]
            discarded = set(full_inserts) - set(survivors)
            assert events == survivors, history
            assert floor == max(discarded, default=0) >= previous_floor, history
            assert head == (physical_sequence if step == "insert" else previous_head), history
            assert len(events) <= policy, history
            assert not events or floor < events[0] <= events[-1] <= head, history
    return {"depth": depth, "histories": checked}


def inventory_component(path: Path) -> tuple[str, str]:
    parts = path.parts
    if parts[0] == "crates":
        component = parts[1]
        if parts[2] == "tests" or path.stem.endswith("_tests") or "tests" in parts or path.stem == "tests":
            return component, "test_source"
        if parts[2] in {"examples", "benches"}:
            return component, "example_or_benchmark"
        if parts[2] != "src":
            return component, "build_or_support"
        if path.name == "unicode61.rs":
            return component, "generated_tables"
        if path.stem == "layout_migration" or "transfer" in parts or path.stem == "transfer":
            return component, "migration_or_compatibility"
        if component == "relay-storage-native" or any(
            part.startswith(("native_", "sqlite")) or part == "native.rs" for part in parts[3:]
        ):
            return component, "backend_specific_runtime"
        if any(
            part.startswith((
                "durable_jobs", "materialized_query", "document_query", "reactive_", "graphrag",
                "graph_memory", "optimizer_statistics", "relayql", "studio",
            ))
            for part in parts[3:]
        ):
            return component, "optional_runtime"
        return component, "shared_runtime"
    if parts[:2] == ("docs", "benchmarks") or parts[0] == "experiments":
        return "/".join(parts[:2]), "historical_research"
    return parts[0], "integration_or_support"


def rust_inventory() -> dict:
    paths = subprocess.check_output(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        cwd=ROOT,
    ).decode().split("\0")
    inventory = Counter()
    files = Counter()
    for name in set(paths):
        path = Path(name)
        if path.suffix != ".rs" or not (ROOT / path).is_file():
            continue
        key = inventory_component(path)
        inventory[key] += len((ROOT / path).read_bytes().splitlines())
        files[key] += 1
    return {
        "measurement": (
            "Tracked and non-ignored untracked Rust source in this checkout. Includes physical "
            "blank, comment and inline test lines. Categories are path-level, so shared files "
            "can contain optional or backend-specific branches. Compressed archives are excluded."
        ),
        "total_rust_lines": sum(inventory.values()),
        "workspace_src_lines": sum(
            len((ROOT / name).read_bytes().splitlines()) for name in set(paths)
            if len(Path(name).parts) > 3 and Path(name).parts[0] == "crates"
            and Path(name).parts[2] == "src" and Path(name).suffix == ".rs"
            and (ROOT / name).is_file()
        ),
        "components": [
            {"component": component, "category": category, "files": files[component, category],
             "lines": count}
            for (component, category), count in sorted(inventory.items())
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", action="store_true", help="Print the checkout inventory")
    args = parser.parse_args()
    result = (
        rust_inventory()
        if args.inventory
        else {
            "registries": validate_registries(),
            "atomic_deadline_model": deadline_model(6),
            "retention_suffix_model": retention_model(6),
        }
    )
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
