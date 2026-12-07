#!/usr/bin/env python3
"""Build two exact Rafter kernel revisions with the pinned starter stack."""

import argparse
import fcntl
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

KERNELS = {
    "baseline": "53f472c5f152312e985f18f80768488e2b6f4756",
    "candidate": "a31a61f063b00fe09bc68737291e46f295ace3cd",
}
COMPANIONS = {
    "rafter-app": "e6bb1f0ccc52dcaf1dd04ae00c096ccd59f8b42e",
    "rafter-runtime": "ac8c67a4c4f75590f2bc8aafe09e4dc48d20083d",
    "rafter-transport": "79c974f89c0025b9a0b409ecfdf84ed203f2f091",
}
CRATES = {
    "rafter": "rafter",
    "rafter-app": "rafter-app/crates/rafter-app",
    "rafter-service": "rafter-app/crates/rafter-service",
    "rafter-runtime": "rafter-runtime/crates/rafter-runtime",
    "rafter-runtime-api": "rafter-runtime/crates/rafter-runtime-api",
    "rafter-storage": "rafter-runtime/crates/rafter-storage",
    "rafter-crc32": "rafter-runtime/crates/rafter-crc32",
    "rafter-codec": "rafter-transport/crates/rafter-codec",
    "rafter-transport-tls": "rafter-transport/crates/rafter-transport-tls",
}
COMMIT_HASH = re.compile(r"[0-9a-f]{40}")
REPOSITORIES = {"rafter", "rafter-starter", *COMPANIONS}
GIT_DEPENDENCY = re.compile(
    r'^([\w-]+) = \{ git = "https://github\.com/zraftz/[\w-]+\.git", '
    r'rev = "[0-9a-f]{40}" \}$',
    re.MULTILINE,
)
GIT_SOURCE = re.compile(
    r'^source = "git\+https://github\.com/zraftz/[\w-]+\.git\?rev=[0-9a-f]{40}#[0-9a-f]{40}"\n',
    re.MULTILINE,
)


def contains_commit(repo, revision):
    if not (repo / ".git").exists():
        return False
    result = subprocess.run(
        ["git", "-C", repo, "rev-parse", "--verify", "--quiet", f"{revision}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode == 0 and result.stdout.strip() == revision


def fetch_commit(repo, name, revision):
    has_checkout = (repo / ".git").exists()
    if not has_checkout:
        if repo.exists() and (not repo.is_dir() or any(repo.iterdir())):
            raise ValueError(f"cannot initialize a Git checkout in {repo}")
        repo.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init", "--quiet", repo], check=True)
    command = ["git", "-C", repo, "fetch", "--no-tags", "--no-write-fetch-head"]
    shallow = not has_checkout or subprocess.check_output(
        ["git", "-C", repo, "rev-parse", "--is-shallow-repository"], text=True
    ).strip() == "true"
    if shallow:
        command.append("--depth=1")
    command.extend([f"https://github.com/zraftz/{name}.git", revision])
    subprocess.run(command, check=True)


def archive(repo, revision, destination):
    if not contains_commit(repo, revision):
        raise ValueError(f"{repo} does not contain the pinned commit {revision}")
    contents = subprocess.check_output(["git", "-C", repo, "archive", revision])
    destination.mkdir()
    subprocess.run(["tar", "-xf", "-", "-C", destination], input=contents, check=True)


def manifest_revisions(path):
    manifest = json.loads(path.read_text())
    if not isinstance(manifest, dict) or any(
        type(manifest.get(key)) is not int or manifest[key] != 1
        for key in ("schema", "wire_format", "storage_format")
    ):
        raise ValueError(f"{path} must declare schema, wire format, and storage format 1")
    revisions = manifest.get("revisions")
    if not isinstance(revisions, dict) or revisions.keys() != REPOSITORIES or any(
        not isinstance(revision, str) or not COMMIT_HASH.fullmatch(revision)
        for revision in revisions.values()
    ):
        raise ValueError(f"{path} must pin exactly the five stack repositories by full commit SHA")
    return revisions


def package_version(sources, crate):
    directory = sources / CRATES[crate]
    package = tomllib.loads((directory / "Cargo.toml").read_text())["package"]
    version = package["version"]
    if isinstance(version, dict) and version.get("workspace") is True:
        repo = sources / Path(CRATES[crate]).parts[0]
        version = tomllib.loads((repo / "Cargo.toml").read_text())["workspace"]["package"]["version"]
    if not isinstance(version, str):
        raise ValueError(f"{crate} manifest must declare its package version")
    return version


def localize_sources(sources, repositories):
    def local_dependency(match):
        path = CRATES.get(match[1])
        if path is None:
            return match[0]
        return f'{match[1]} = {{ path = "../{path}" }}'

    # Resolve the starter's locked crates from the archived source. Component
    # manifests can also declare their own pinned dev dependencies.
    for repo in repositories:
        manifest = sources / repo / "Cargo.toml"
        original = manifest.read_text()
        localized = GIT_DEPENDENCY.sub(local_dependency, original)
        if localized != original:
            manifest.write_text(localized)

    lockfile = sources / "rafter-starter" / "Cargo.lock"
    original_digest = sha256(lockfile)
    original = lockfile.read_text()
    original_packages = tomllib.loads(original)["package"]
    git_crates = {
        item["name"] for item in original_packages if item.get("source", "").startswith("git+")
    }
    if git_crates != CRATES.keys():
        raise ValueError(f"starter lockfile does not pin the expected Rafter crates: {sorted(git_crates)}")
    localized, edits = GIT_SOURCE.subn("", original)
    if edits != len(CRATES):
        raise ValueError("starter lockfile contains an unexpected Git source")
    for item in original_packages:
        crate = item["name"]
        if crate not in CRATES or not item.get("source", "").startswith("git+"):
            continue
        version = package_version(sources, crate)
        heading = f'\n[[package]]\nname = "{crate}"\nversion = '
        old_entry = heading + json.dumps(item["version"]) + "\n"
        if localized.count(old_entry) != 1:
            raise ValueError(f"starter lockfile does not contain a unique {crate} package entry")
        localized = localized.replace(old_entry, heading + json.dumps(version) + "\n", 1)
    # Cargo verifies the dependency graph with every registry record unchanged.
    lockfile.write_text(localized)
    return original_digest, sha256(lockfile)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    starter = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="new directory for builds and receipts")
    parser.add_argument(
        "--source-root", type=Path, default=starter.parent,
        help="directory with the four component Git clones",
    )
    parser.add_argument(
        "--starter-rev", help="full starter commit hash, defaults to the checkout's HEAD"
    )
    for variant in KERNELS:
        parser.add_argument(
            f"--{variant}-kernel", metavar="COMMIT",
            help=f"full kernel commit hash for the {variant} kernel-only build",
        )
        parser.add_argument(
            f"--{variant}-manifest", type=Path, metavar="FILE",
            help=f"release manifest pinning the complete {variant} stack",
        )
    parser.add_argument(
        "--fetch-missing", action="store_true",
        help="fetch missing exact commits from the zraftz component repositories",
    )
    parser.add_argument(
        "--target-dir", type=Path, help="reuse a Cargo target directory across builds"
    )
    parser.add_argument("--offline", action="store_true", help="use the local Cargo registry cache")
    args = parser.parse_args()

    root = args.directory.resolve()
    source_root = args.source_root.resolve()
    manifests = {"baseline": args.baseline_manifest, "candidate": args.candidate_manifest}
    if any(manifests.values()):
        if not all(manifests.values()) or any((args.starter_rev, args.baseline_kernel, args.candidate_kernel)):
            parser.error("provide both release manifests without individual commit overrides")
        revisions_by_variant = {variant: manifest_revisions(path) for variant, path in manifests.items()}
    else:
        starter_rev = args.starter_rev or subprocess.check_output(
            ["git", "-C", starter, "rev-parse", "HEAD"], text=True
        ).strip()
        if not COMMIT_HASH.fullmatch(starter_rev):
            parser.error("--starter-rev must be a full commit hash")
        kernels = {
            "baseline": args.baseline_kernel or KERNELS["baseline"],
            "candidate": args.candidate_kernel or KERNELS["candidate"],
        }
        for variant, revision in kernels.items():
            if not COMMIT_HASH.fullmatch(revision):
                parser.error(f"--{variant}-kernel must be a full commit hash")
        revisions_by_variant = {
            variant: {"rafter": kernel, **COMPANIONS, "rafter-starter": starter_rev}
            for variant, kernel in kernels.items()
        }
    if revisions_by_variant["baseline"] == revisions_by_variant["candidate"]:
        parser.error("baseline and candidate stack revisions must differ")

    root.mkdir()
    target = args.target_dir.resolve() if args.target_dir else root / "target"
    target.mkdir(parents=True, exist_ok=True)
    tools = {
        tool: subprocess.check_output([tool, "--version"], text=True).strip()
        for tool in ("cargo", "rustc")
    }
    for variant, revisions in revisions_by_variant.items():
        folder = root / variant
        sources = folder / "sources"
        sources.mkdir(parents=True)
        for repo, revision in revisions.items():
            checkout = starter if repo == "rafter-starter" else source_root / repo
            if args.fetch_missing and not contains_commit(checkout, revision):
                fetch_commit(checkout, repo, revision)
            archive(checkout, revision, sources / repo)
        release_lock, build_lock = localize_sources(sources, revisions)
        command = ["cargo", "build", "--locked", "--target-dir", target]
        if args.offline:
            command.append("--offline")
        binary = folder / "rafter-starter"
        # Both variants use the same Cargo output name. Hold the lock through
        # the copy if multiple runs reuse this target directory.
        with (target / ".build-rolling.lock").open("a") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            subprocess.run(command, cwd=sources / "rafter-starter", check=True)
            shutil.copy2(target / "debug/rafter-starter", binary)
        receipt = {
            "schema": 1,
            "variant": variant,
            "wire_format": 1,
            "storage_format": 1,
            "revisions": revisions,
            "tools": tools,
            "source_lockfile_sha256": release_lock,
            "lockfile_sha256": build_lock,
            "binary": binary.name,
            "binary_sha256": sha256(binary),
        }
        (folder / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
        print(binary, flush=True)


if __name__ == "__main__":
    try:
        main()
    except (KeyError, OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"build-rolling: {error}")
