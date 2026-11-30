#!/usr/bin/env python3
"""
Checks that the public API of the scylla crate does not leak any types
from the scylla_cql crate. Only scylla_cql_core types are acceptable
in the public API.

Usage: python3 check-rustdoc-cql-leaks.py <path-to-rustdoc-json>

Generate the JSON with:
  RUSTDOCFLAGS="-Zunstable-options" cargo +nightly rustdoc -p scylla -- --output-format json
"""

import json
import sys
from typing import Any


def to_int_id(value: Any) -> int:
    """Convert a rustdoc JSON ID to int.

    Raises ValueError/TypeError if the value is not a numeric int or string,
    so that rustdoc format changes are caught loudly instead of causing
    silent false negatives.
    """
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        if value.isdigit():
            return int(value)
        raise ValueError(f"Expected numeric ID string, got {value!r}")
    raise TypeError(
        f"Expected int or numeric string ID, got {type(value).__name__}: {value!r}"
    )


def find_path_refs(obj: Any, target_ids: set[int]) -> set[int]:
    """Recursively find all path IDs from target_ids referenced in a JSON object."""
    found: set[int] = set()
    if isinstance(obj, dict):
        if "id" in obj:
            int_id = to_int_id(obj["id"])
            if int_id in target_ids:
                found.add(int_id)
        for v in obj.values():
            found |= find_path_refs(v, target_ids)
    elif isinstance(obj, list):
        for v in obj:
            found |= find_path_refs(v, target_ids)
    return found


def format_location(span: dict[str, Any] | None) -> str:
    if span is None:
        return "unknown location"
    return f"{span['filename']}:{span['begin'][0]}"


def main() -> None:
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <rustdoc-json-path>", file=sys.stderr)
        sys.exit(2)

    with open(sys.argv[1]) as f:
        data: dict[str, Any] = json.load(f)

    # Find the crate_id for scylla_cql in external_crates.
    scylla_cql_id: int | None = None
    for crate_id, crate_info in data["external_crates"].items():
        if crate_info["name"] == "scylla_cql":
            scylla_cql_id = to_int_id(crate_id)
            break

    if scylla_cql_id is None:
        print("OK: scylla_cql not found in external_crates (nothing leaks).")
        sys.exit(0)

    # Collect all path IDs belonging to scylla_cql.
    scylla_cql_paths: dict[int, dict[str, Any]] = {}
    for path_id, path_info in data["paths"].items():
        if to_int_id(path_info["crate_id"]) == scylla_cql_id:
            scylla_cql_paths[to_int_id(path_id)] = path_info

    if not scylla_cql_paths:
        print("OK: No scylla_cql paths found.")
        sys.exit(0)

    target_ids: set[int] = set(scylla_cql_paths.keys())

    # Walk the index to find which scylla_cql types are actually referenced
    # from public API items (function signatures, struct fields, re-exports, etc.).
    # The `paths` map is just a lookup table; many entries are never referenced.
    refs_by_target: dict[int, list[dict[str, str]]] = {}
    for item_id, item_info in data["index"].items():
        # Skip auto trait impls (Send, Sync, ...) synthesized by rustdoc. They
        # are not declared API. Their bounds only explain how the compiler
        # derived the impl, and with the next trait solver rustdoc writes them
        # in terms of private field types, e.g.
        # `impl Send for ColumnSpecsGuard where HybridProtection<Arc<ResultMetadata>>: Send`.
        # See https://github.com/rust-lang/rust/issues/162274.
        if item_info.get("inner", {}).get("impl", {}).get("is_synthetic"):
            continue

        found_ids = find_path_refs(item_info.get("inner", {}), target_ids)
        if not found_ids:
            continue

        loc = format_location(item_info.get("span"))
        name: str = item_info.get("name") or "(unnamed)"
        inner: dict[str, Any] = item_info.get("inner", {})
        kind: str = next(iter(inner), "?")

        for fid in found_ids:
            refs_by_target.setdefault(fid, []).append(
                {"name": name, "location": loc, "kind": kind}
            )

    if not refs_by_target:
        print("OK: No public API items reference scylla_cql types.")
        sys.exit(0)

    # Print results grouped by leaked type, with the locations that cause the leak.
    print(
        f"ERROR: Found {len(refs_by_target)} scylla_cql type(s) leaking "
        f"into the scylla public API.\n"
        f"These types need to be migrated to scylla_cql_core.\n"
    )
    for pid in sorted(
        refs_by_target, key=lambda x: "::".join(scylla_cql_paths[x]["path"])
    ):
        p = scylla_cql_paths[pid]
        path_str = "::".join(p["path"])
        print(f"  {p['kind']}: {path_str}")
        for ref in refs_by_target[pid]:
            print(f"    <- {ref['kind']} \"{ref['name']}\" at {ref['location']}")
        print()

    sys.exit(1)


if __name__ == "__main__":
    main()
