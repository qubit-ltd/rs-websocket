#!/usr/bin/env python3
"""Write Cargo patch configuration for the project's pinned sibling crates."""

from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "check_consumer_registry", Path(__file__).with_name("check-consumer-registry.py"))
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", required=True, type=Path)
    args = parser.parse_args()
    if not args.project_root.is_absolute():
        parser.error("--project-root must be an absolute path")
    for value in probe.local_dependency_config_args(args.project_root):
        print(value)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
