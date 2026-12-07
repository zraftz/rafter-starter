"""Regression tests for the rolling builder and release receipt checks."""

import importlib.util
import json
from pathlib import Path
import tempfile
import tomllib
from types import SimpleNamespace
import unittest

from rolling import build_pair, file_digest

spec = importlib.util.spec_from_file_location(
    "build_rolling", Path(__file__).with_name("build-rolling.py")
)
builder = importlib.util.module_from_spec(spec)
spec.loader.exec_module(builder)


def git_source(repository):
    revision = "a" * 40
    return f"git+https://github.com/zraftz/{repository}.git?rev={revision}#{revision}"


class LocalizeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.sources = Path(temporary.name)
        for repository in builder.REPOSITORIES:
            (self.sources / repository).mkdir()
            (self.sources / repository / "Cargo.toml").touch()
        entries = []
        for crate, path in builder.CRATES.items():
            directory = self.sources / path
            directory.mkdir(parents=True, exist_ok=True)
            (directory / "Cargo.toml").write_text('[package]\nversion = "1.1.0"\n')
            entries.append(
                f'\n[[package]]\nname = "{crate}"\nversion = "1.0.0"\n'
                f'source = "{git_source(Path(path).parts[0])}"\n'
            )
        self.lockfile = self.sources / "rafter-starter" / "Cargo.lock"
        self.lockfile.write_text("version = 4\n" + "".join(entries))

    def test_component_dev_dependency_stays_pinned(self):
        manifest = self.sources / "rafter-app" / "Cargo.toml"
        revision = "a" * 40
        dev = (
            f'rafter-invariant-test = {{ git = "https://github.com/zraftz/rafter-qualification.git", '
            f'rev = "{revision}" }}'
        )
        manifest.write_text(
            f'[dependencies]\nrafter = {{ git = "https://github.com/zraftz/rafter.git", '
            f'rev = "{revision}" }}\n\n[dev-dependencies]\n{dev}\n'
        )
        builder.localize_sources(self.sources, builder.REPOSITORIES)
        self.assertIn('rafter = { path = "../rafter" }', manifest.read_text())
        self.assertIn(dev, manifest.read_text().splitlines())
        for package in tomllib.loads(self.lockfile.read_text())["package"]:
            self.assertEqual(package["version"], "1.1.0")
            self.assertNotIn("source", package)

    def test_unexpected_git_source_in_starter_lock_still_fails(self):
        with self.lockfile.open("a") as lock:
            lock.write(
                '\n[[package]]\nname = "rafter-invariant-test"\nversion = "1.0.0"\n'
                f'source = "{git_source("rafter-qualification")}"\n'
            )
        with self.assertRaisesRegex(ValueError, "unexpected|expected Rafter crates"):
            builder.localize_sources(self.sources, builder.REPOSITORIES)


class BuildPairTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.pins = dict.fromkeys(builder.REPOSITORIES, "a" * 40)

    def executable(self, location):
        location.write_bytes(b"same executable\n")
        location.chmod(0o700)
        return location

    def write_receipt(self, side, pins):
        directory = self.root / side
        lockfile = directory / "sources" / "rafter-starter" / "Cargo.lock"
        lockfile.parent.mkdir(parents=True, exist_ok=True)
        lockfile.write_text("version = 4\n")
        executable = self.executable(directory / "rafter-starter")
        receipt = {
            "schema": 1,
            "variant": side,
            "binary_sha256": file_digest(executable),
            "lockfile_sha256": file_digest(lockfile),
            "revisions": pins,
        }
        (directory / "receipt.json").write_text(json.dumps(receipt))

    def test_equal_binaries_with_distinct_valid_pins_are_accepted(self):
        self.write_receipt("baseline", self.pins)
        self.write_receipt("candidate", {**self.pins, "rafter": "b" * 40})
        baseline, candidate = build_pair(SimpleNamespace(build_dir=self.root))
        self.assertEqual(baseline[1], candidate[1])
        self.assertNotEqual(baseline[2]["revisions"], candidate[2]["revisions"])

    def test_equal_raw_binaries_are_still_rejected(self):
        first = self.executable(self.root / "first")
        second = self.executable(self.root / "second")
        with self.assertRaisesRegex(ValueError, "byte-identical"):
            build_pair(SimpleNamespace(build_dir=None, baseline=first, candidate=second))

    def test_identical_or_out_of_scope_pins_are_still_rejected(self):
        self.write_receipt("baseline", self.pins)
        self.write_receipt("candidate", self.pins)
        args = SimpleNamespace(build_dir=self.root)
        with self.assertRaisesRegex(ValueError, "different source revisions"):
            build_pair(args)
        self.write_receipt("candidate", {**self.pins, "unreviewed": "b" * 40})
        with self.assertRaisesRegex(ValueError, "invalid build receipt"):
            build_pair(args)


if __name__ == "__main__":
    unittest.main()
