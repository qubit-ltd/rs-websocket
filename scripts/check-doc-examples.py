#!/usr/bin/env python3
"""Compile the Rust examples marked in the bilingual Markdown documentation."""
from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ("README.md", "README.zh_CN.md", "doc/user_guide.md", "doc/user_guide.zh_CN.md")
MARKER = re.compile(r"^<!-- doc-example: id=([A-Za-z0-9_-]+) group=([A-Za-z0-9_-]+) modes=([a-z,]+) -->$")
OPEN_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
CLOSE_FENCE = re.compile(r"^ {0,3}(`+|~+)[ \t]*$")
ALLOWED_MODES = {"default", "config"}


class ExampleError(ValueError):
    pass


@dataclass(frozen=True)
class Example:
    example_id: str
    group: str
    modes: tuple[str, ...]
    path: str
    line: int
    source: str
    language: str


def extract_blocks(markdown: str, path: str) -> list[Example]:
    lines = markdown.splitlines()
    blocks: list[Example] = []
    marker = None
    in_fence = False
    fence_char = ""
    fence_length = 0
    language = ""
    start = 0
    contents: list[str] = []
    ids: set[str] = set()
    for number, line in enumerate(lines, 1):
        if not in_fence:
            match = MARKER.fullmatch(line)
            if match:
                if marker is not None:
                    raise ExampleError(f"{path}:{number}: metadata without a Rust fence")
                modes = tuple(match.group(3).split(","))
                if not modes or len(set(modes)) != len(modes) or set(modes) - ALLOWED_MODES:
                    raise ExampleError(f"{path}:{number}: unknown mode in metadata")
                marker = (match.group(1), match.group(2), modes)
                continue
            opening = OPEN_FENCE.fullmatch(line)
            if opening and not (opening.group(1).startswith("`") and "`" in opening.group(2)):
                fence_char = opening.group(1)[0]
                fence_length = len(opening.group(1))
                language = opening.group(2).strip()
                is_rust = language == "rust" or language.startswith("rust,")
                if marker is not None and not is_rust:
                    raise ExampleError(f"{path}:{number}: Rust metadata precedes non-Rust fence {language!r}")
                in_fence, start, contents = True, number, []
            elif marker is not None and line.strip():
                raise ExampleError(f"{path}:{number}: metadata is not immediately before a fence")
        else:
            closing = CLOSE_FENCE.fullmatch(line)
            is_closing = bool(
                closing
                and closing.group(1)[0] == fence_char
                and len(closing.group(1)) >= fence_length
            )
            if not is_closing:
                contents.append(line)
                continue
            if language == "rust" or language.startswith("rust,"):
                if language not in ("rust", "rust,no_run"):
                    raise ExampleError(f"{path}:{start}: unknown Rust fence tags {language!r}")
                if marker is None:
                    raise ExampleError(f"{path}:{start}: unassigned Rust block")
                example_id, group, modes = marker
                if example_id in ids:
                    raise ExampleError(f"{path}:{start}: duplicate ID {example_id!r}")
                ids.add(example_id)
                blocks.append(Example(example_id, group, modes, path, start, "\n".join(contents) + "\n", language))
                marker = None
            in_fence = False
    if in_fence:
        kind = "Rust " if language == "rust" or language.startswith("rust,") else ""
        raise ExampleError(f"{path}:{start}: unterminated {kind}fence")
    if marker is not None:
        raise ExampleError(f"{path}: metadata without a Rust fence")
    return blocks


def check_bilingual_sets(documents: dict[str, list[Example]]) -> None:
    english = {b.example_id for b in documents["README.md"] + documents["doc/user_guide.md"]}
    chinese = {b.example_id for b in documents["README.zh_CN.md"] + documents["doc/user_guide.zh_CN.md"]}
    if english != chinese:
        raise ExampleError(f"bilingual Rust block IDs differ: English-only={sorted(english-chinese)}, Chinese-only={sorted(chinese-english)}")


def load_manifest(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("documents") != list(DOCS) or not isinstance(data.get("groups"), dict):
        raise ExampleError("manifest must list the four required documents and a groups object")
    return data


def check_manifest(documents: dict[str, list[Example]], manifest: dict) -> None:
    actual = {(b.path, b.example_id): b for blocks in documents.values() for b in blocks}
    declared = manifest.get("examples", [])
    expected = {(item["document"], item["id"]): item for item in declared}
    if actual.keys() != expected.keys():
        raise ExampleError(f"manifest block set differs: missing={sorted(actual.keys()-expected.keys())}, stale={sorted(expected.keys()-actual.keys())}")
    for key, block in actual.items():
        item = expected[key]
        if item["group"] != block.group or tuple(item["modes"]) != block.modes:
            raise ExampleError(f"{block.path}:{block.line}: ID {block.example_id} metadata differs from manifest")
        if block.group not in manifest["groups"]:
            raise ExampleError(f"{block.path}:{block.line}: unknown group {block.group}")
    if set(documents) != set(DOCS):
        raise ExampleError("missing required document")


def config_dependency(manifest_path: Path) -> tuple[dict, str]:
    """Returns the effective config dependency and its actual source label."""
    data = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    dependency = data["dependencies"]["qubit-config"]
    if isinstance(dependency, str):
        dependency = {"version": dependency}
    else:
        dependency = dict(dependency)
    if "path" in dependency:
        source = (manifest_path.parent / dependency["path"]).resolve()
        dependency["path"] = str(source)
        return dependency, str(source)
    return dependency, "crates.io"


def workspace_patch(manifest_data: dict, manifest_path: Path) -> str:
    """Renders root Cargo patches so generated standalone workspaces match."""
    patch = manifest_data.get("patch", {})
    if not patch:
        return ""
    lines = []
    for registry, packages in patch.items():
        lines.append(f"[patch.{registry}]")
        for name, value in packages.items():
            if isinstance(value, str):
                lines.append(f'{name} = "{value}"')
            else:
                fields = ", ".join(
                    f"{key} = {json.dumps(str((manifest_path.parent / item).resolve()) if key == 'path' else item)}"
                    for key, item in value.items()
                )
                lines.append(f"{name} = {{ {fields} }}")
    return "\n".join(lines) + "\n"


def compile_mode(documents: dict[str, list[Example]], manifest: dict, mode: str, output: Path | None) -> int:
    groups: dict[str, list[Example]] = {}
    for language, paths in (("en", ("README.md", "doc/user_guide.md")), ("zh", ("README.zh_CN.md", "doc/user_guide.zh_CN.md"))):
        for path in paths:
            for block in documents[path]:
                if mode in block.modes:
                    groups.setdefault(f"{block.group}_{language}", []).append(block)
    failures = 0
    config_feature = mode == "config"
    client_manifest_path = ROOT / "Cargo.toml"
    client_manifest = tomllib.loads(client_manifest_path.read_text(encoding="utf-8"))
    config_dependency_spec, config_source = config_dependency(client_manifest_path)
    client_features = ', features = ["config"]' if config_feature else ""
    with tempfile.TemporaryDirectory(prefix="qubit-doc-examples-") as tmp:
        temp_root = Path(tmp)
        for group_name, blocks in groups.items():
            original_group = group_name.rsplit("_", 1)[0]
            options = manifest["groups"][original_group]
            crate = temp_root / group_name
            crate.mkdir()
            needs_qubit_config = config_feature and options.get("config", False)
            dependencies = [f'qubit-websocket = {{ path = {json.dumps(str(ROOT))}{client_features} }}']
            for name, dependency in options.get("dependencies", {}).items():
                if isinstance(dependency, str):
                    dependencies.append(f'{name} = "{dependency}"')
                else:
                    features = dependency.get("features", [])
                    suffix = ", features = " + json.dumps(features) if features else ""
                    dependencies.append(f'{name} = {{ version = "{dependency["version"]}"{suffix} }}')
            if needs_qubit_config:
                config_fields = {key: value for key, value in config_dependency_spec.items() if key != "optional"}
                config_fields["default-features"] = False
                rendered = []
                for key, value in config_fields.items():
                    rendered.append(f"{key} = {json.dumps(value)}")
                dependencies.append("qubit-config = { " + ", ".join(rendered) + " }")
            generated_manifest = ('[package]\nname = "doc-' + group_name + '"\nversion = "0.0.0"\nedition = "2024"\n\n[workspace]\nresolver = "3"\n\n[dependencies]\n' + "\n".join(dependencies) + "\n\n" + workspace_patch(client_manifest, client_manifest_path))
            (crate / "Cargo.toml").write_text(generated_manifest, encoding="utf-8")
            shutil.copy2(ROOT / "Cargo.lock", crate / "Cargo.lock")
            source = "\n".join(f"// {b.path}:{b.line} [{b.example_id}]\n{b.source}" for b in blocks)
            (crate / "src").mkdir()
            (crate / "src/lib.rs").write_text(source, encoding="utf-8")
            if output:
                dest = output / mode / group_name
                dest.mkdir(parents=True, exist_ok=True)
                shutil.copytree(crate, dest, dirs_exist_ok=True)
                mapping = {"client_source": str(ROOT), "config_source": config_source if config_feature else None,
                           "config_requirement": config_dependency_spec.get("version") if config_feature else None,
                           "examples": [b.__dict__ for b in blocks]}
                (dest / "mapping.json").write_text(json.dumps(mapping, ensure_ascii=False, indent=2), encoding="utf-8")
            cmd = ["cargo", "check", "--manifest-path", str(crate / "Cargo.toml"), "--target-dir", str(temp_root / "target")]
            result = subprocess.run(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
            print(f"[{mode}] group {group_name}: cargo exit {result.returncode}")
            if result.returncode:
                failures += 1
                for block in blocks:
                    print(f"  source {block.path}, block {block.example_id}, line {block.line}")
                print(result.stdout)
    return failures


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("default", "config"), required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    try:
        docs = {doc: extract_blocks((ROOT / doc).read_text(encoding="utf-8"), doc) for doc in DOCS}
        manifest = load_manifest(ROOT / "scripts/doc-examples.json")
        check_manifest(docs, manifest)
        check_bilingual_sets(docs)
        output = args.output.resolve() if args.output else None
        if output:
            output.mkdir(parents=True, exist_ok=True)
        return int(bool(compile_mode(docs, manifest, args.mode, output)))
    except (OSError, json.JSONDecodeError, ExampleError) as error:
        print(f"doc example validation failed: {error}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
