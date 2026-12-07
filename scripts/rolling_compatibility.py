"""Exercise the v1 startup compatibility guard against a candidate replica fixture."""

import hashlib
import json
import subprocess
import tempfile
import zlib
from pathlib import Path
from shutil import copytree


def fingerprints(directory):
    return {
        str(path.relative_to(directory)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(directory.rglob("*"))
        if path.is_file()
    }


def verify_startup_refusal(baseline, fixtures, run_dir, base_port):
    """An unknown authoritative snapshot must block startup before log-tail repair."""
    manifests = sorted((fixtures / "candidate").glob("node-*/snapshots/current.snapshot"))
    if not manifests:
        raise RuntimeError("no candidate snapshot fixture is available for the startup probe")
    source = manifests[0].parents[1]
    with tempfile.TemporaryDirectory(prefix="incompatible-", dir=run_dir) as temp:
        root = Path(temp)
        replica = root / source.name
        copytree(source, replica)
        manifest = replica / "snapshots" / "current.snapshot"
        body = bytearray(manifest.read_bytes()[:-4])
        if body[:5] != b"RFSM\x01":
            raise RuntimeError("candidate fixture did not emit a v1 snapshot manifest")
        body[4] = 2
        manifest.write_bytes(body + zlib.crc32(body).to_bytes(4, "big"))
        with (replica / "log").open("ab") as log:
            log.write(b"\x00\x00\x00")
        before = fingerprints(replica)
        try:
            startup = subprocess.run(
                [baseline, "serve", root, source.name.removeprefix("node-"), str(base_port)],
                capture_output=True,
                text=True,
                timeout=8,
                check=False,
            )
            diagnostic = startup.stderr
            exit_code = startup.returncode
        except subprocess.TimeoutExpired:
            diagnostic = "incompatible startup did not exit within 8 seconds"
            exit_code = None
        after = fingerprints(replica)
        changed = sorted(name for name in before.keys() | after.keys() if before.get(name) != after.get(name))
        evidence = {
            "baseline": str(baseline),
            "candidate_replica": source.name,
            "manifest_version": 2,
            "torn_log_tail_bytes": 3,
            "exit_code": exit_code,
            "diagnostic": diagnostic.strip(),
            "files_checked": len(before),
            "changed_paths": changed,
        }
        (run_dir / "startup-compatibility.json").write_text(json.dumps(evidence, indent=2) + "\n")
        normalized = diagnostic.lower().replace(" ", "")
        unsupported = "unsupportedversion" in normalized or "version2isnotsupported" in normalized
        if exit_code is None or exit_code <= 0 or "snapshot" not in normalized or not unsupported:
            raise RuntimeError(f"baseline did not refuse the unsupported snapshot envelope: {diagnostic.strip()}")
        if changed:
            raise RuntimeError(f"incompatible startup modified the replica directory: {', '.join(changed)}")
    return evidence
