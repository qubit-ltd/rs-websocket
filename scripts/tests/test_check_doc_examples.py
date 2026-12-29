import importlib.util
import json
import sys
import tempfile
import tomllib
import unittest
from types import SimpleNamespace
from unittest import mock
from pathlib import Path

SCRIPT = Path(__file__).parents[1] / "check-doc-examples.py"
spec = importlib.util.spec_from_file_location("check_doc_examples", SCRIPT)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


class MarkdownExtractionTests(unittest.TestCase):
    def test_resolves_relative_config_source_from_manifest_directory(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            manifest_dir = root / "consumer"
            manifest_dir.mkdir()
            manifest = manifest_dir / "Cargo.toml"
            manifest.write_text('[dependencies]\nqubit-config = { version = "^0.17", path = "../rs-config", optional = true }\n')
            dependency, source = module.config_dependency(manifest)
            self.assertEqual(dependency["path"], str((root / "rs-config").resolve()))
            self.assertEqual(source, str((root / "rs-config").resolve()))
            self.assertEqual(dependency["version"], "^0.17")

    def test_preserves_registry_declared_config_source(self):
        with tempfile.TemporaryDirectory() as temp:
            manifest = Path(temp) / "Cargo.toml"
            manifest.write_text('[dependencies]\nqubit-config = { version = "^0.17", default-features = false, optional = true }\n')
            dependency, source = module.config_dependency(manifest)
            self.assertEqual(dependency["version"], "^0.17")
            self.assertFalse(dependency["default-features"])
            self.assertEqual(source, "crates.io")

    def test_extracts_only_marked_rust_blocks_with_unicode_line_numbers(self):
        markdown = "intro\n<!-- doc-example: id=one group=sample modes=default,config -->\n```rust,no_run\nfn 示例() {}\n```\n```python\nx = 1\n```\n"
        blocks = module.extract_blocks(markdown, "guide.md")
        self.assertEqual(len(blocks), 1)
        self.assertEqual((blocks[0].example_id, blocks[0].group, blocks[0].line), ("one", "sample", 3))
        self.assertIn("示例", blocks[0].source)

    def test_extracts_rust_fences_with_one_to_three_space_indentation(self):
        for indentation in (" ", "  ", "   "):
            with self.subTest(indentation=len(indentation)):
                markdown = f"<!-- doc-example: id=indented group=g modes=default -->\n{indentation}```rust,no_run\nfn example() {{}}\n{indentation}```\n"
                blocks = module.extract_blocks(markdown, "guide.md")
                self.assertEqual(len(blocks), 1)
                self.assertEqual(blocks[0].source, "fn example() {}\n")

    def test_longer_fence_keeps_triple_backticks_as_code(self):
        markdown = "<!-- doc-example: id=long group=g modes=default -->\n````rust,no_run\nlet text = \"```\";\n```\n````\n"
        blocks = module.extract_blocks(markdown, "guide.md")
        self.assertEqual(len(blocks), 1)
        self.assertIn("```\n", blocks[0].source)

    def test_closer_with_trailing_text_does_not_end_fence(self):
        markdown = "<!-- doc-example: id=invalid-close group=g modes=default -->\n```rust,no_run\nfn example() {}\n``` trailing text\n````\n"
        blocks = module.extract_blocks(markdown, "guide.md")
        self.assertEqual(len(blocks), 1)
        self.assertIn("``` trailing text\n", blocks[0].source)
        self.assertNotIn("````", blocks[0].source)

    def test_unterminated_non_rust_fence_fails_instead_of_hiding_rust(self):
        markdown = "```python\nvalue = 1\n```rust\nfn hidden_example() {}"
        with self.assertRaisesRegex(module.ExampleError, "unterminated fence"):
            module.extract_blocks(markdown, "guide.md")

    def test_rejects_unassigned_rust(self):
        with self.assertRaisesRegex(module.ExampleError, "unassigned"):
            module.extract_blocks("```rust\nfn main() {}\n```", "a.md")

    def test_rejects_duplicate_ids(self):
        text = "<!-- doc-example: id=x group=g modes=default -->\n```rust\na\n```\n<!-- doc-example: id=x group=g modes=default -->\n```rust\nb\n```"
        with self.assertRaisesRegex(module.ExampleError, "duplicate"):
            module.extract_blocks(text, "a.md")

    def test_rejects_missing_fence_and_unknown_rust_tags(self):
        with self.assertRaisesRegex(module.ExampleError, "unterminated"):
            module.extract_blocks("<!-- doc-example: id=x group=g modes=default -->\n```rust\nfn main() {}", "a.md")
        with self.assertRaisesRegex(module.ExampleError, "unknown"):
            module.extract_blocks("<!-- doc-example: id=x group=g modes=default -->\n```rust,compile\nfn main() {}\n```", "a.md")

    def test_rejects_incomplete_metadata(self):
        with self.assertRaises(module.ExampleError):
            module.extract_blocks("<!-- doc-example: id=x -->\n```rust\nx\n```", "a.md")

    def test_marker_cannot_attach_across_non_rust_fence(self):
        text = "<!-- doc-example: id=x group=g modes=default -->\n```python\nx = 1\n```\n```rust\nfn main() {}\n```"
        with self.assertRaisesRegex(module.ExampleError, "non-Rust"):
            module.extract_blocks(text, "a.md")

    def test_config_mode_enables_client_feature_for_every_group(self):
        readme = module.extract_blocks("<!-- doc-example: id=r group=readme modes=default,config -->\n```rust,no_run\nfn readme_example() {}\n```", "README.md")
        private_ca = module.extract_blocks("<!-- doc-example: id=p group=guide_private_ca modes=default,config -->\n```rust,no_run\nfn private_ca_example() {}\n```", "doc/user_guide.md")
        config_example = module.extract_blocks("<!-- doc-example: id=c group=guide_config modes=config -->\n```rust,no_run\nfn config_example() {}\n```", "doc/user_guide.md")
        config_example_zh = module.extract_blocks("<!-- doc-example: id=c group=guide_config modes=config -->\n```rust,no_run\nfn config_example_zh() {}\n```", "doc/user_guide.zh_CN.md")
        documents = {"README.md": readme, "README.zh_CN.md": [], "doc/user_guide.md": private_ca + config_example, "doc/user_guide.zh_CN.md": config_example_zh}
        manifest = {"groups": {"readme": {}, "guide_private_ca": {}, "guide_config": {"config": True}}}

        with tempfile.TemporaryDirectory() as output_dir:
            def generated_manifests(mode):
                captured = {}

                def fake_cargo(command, **_kwargs):
                    manifest_path = Path(command[command.index("--manifest-path") + 1])
                    generated = tomllib.loads(manifest_path.read_text())
                    self.assertEqual(generated["workspace"], {"resolver": "3"})
                    dependencies = generated["dependencies"]
                    self.assertEqual(dependencies["qubit-websocket"]["path"], str(module.ROOT))
                    self.assertIn("tungstenite", generated["patch"]["crates-io"])
                    self.assertEqual(
                        generated["patch"]["crates-io"]["tungstenite"]["path"],
                        str((module.ROOT / "vendor/tungstenite").resolve()),
                    )
                    self.assertEqual(
                        (manifest_path.parent / "Cargo.lock").read_bytes(),
                        (module.ROOT / "Cargo.lock").read_bytes(),
                    )
                    captured[generated["package"]["name"]] = dependencies
                    return SimpleNamespace(returncode=0, stdout="")

                with mock.patch.object(module.subprocess, "run", side_effect=fake_cargo):
                    self.assertEqual(module.compile_mode(documents, manifest, mode, Path(output_dir)), 0)
                return captured

            default_manifests = generated_manifests("default")
            self.assertEqual(len(default_manifests), 2)
            self.assertTrue(all("features" not in deps["qubit-websocket"] for deps in default_manifests.values()))
            self.assertTrue(all("qubit-config" not in deps for deps in default_manifests.values()))

            config_manifests = generated_manifests("config")
            self.assertEqual(len(config_manifests), 4)
            self.assertTrue(all(deps["qubit-websocket"]["features"] == ["config"] for deps in config_manifests.values()))
            for package, dependencies in config_manifests.items():
                self.assertEqual("qubit-config" in dependencies, package in {"doc-guide_config_en", "doc-guide_config_zh"})
            root_config = tomllib.loads((module.ROOT / "Cargo.toml").read_text())["dependencies"]["qubit-config"]
            config_spec = config_manifests["doc-guide_config_en"]["qubit-config"]
            self.assertEqual(config_spec["version"], root_config["version"])
            self.assertEqual(config_spec["path"], str((module.ROOT / root_config["path"]).resolve()))
            self.assertFalse(config_spec["default-features"])
            for language in ("en", "zh"):
                output_manifest = Path(output_dir) / "config" / f"guide_config_{language}" / "Cargo.toml"
                self.assertTrue(output_manifest.exists())
                mapping = json.loads(output_manifest.with_name("mapping.json").read_text())
                self.assertEqual(mapping["config_source"], config_spec["path"])

    def test_checks_bilingual_id_sets(self):
        en = [module.Example("x", "g", ("default",), "a.md", 1, "fn main() {}", "rust")]
        zh = [module.Example("y", "g", ("default",), "b.md", 1, "fn main() {}", "rust")]
        with self.assertRaisesRegex(module.ExampleError, "bilingual"):
            module.check_bilingual_sets({"README.md": en, "doc/user_guide.md": [], "README.zh_CN.md": zh, "doc/user_guide.zh_CN.md": []})


if __name__ == "__main__":
    unittest.main()
