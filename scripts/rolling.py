#!/usr/bin/env python3
"""Exercise a rolling binary upgrade and rollback on three durable starter nodes."""

import argparse
import hashlib
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

NODES = (1, 2, 3)
STATUS = re.compile(
    r"OK status role=(\w+) term=(\d+) commit=(\d+) applied=(\d+) snapshot=(\d+)"
)
WAIT_SECONDS = 25
LEADERSHIP_ERRORS = {
    "get": ("canceled: leadership was lost", "read rejected: this node is not leader"),
    "put": ("write rejected: this node is not leader",),
    "compact": ("compaction requires the leader",),
}


class LeadershipChanged(RuntimeError):
    """The contacted replica lost leadership before completing the command."""


def log(message):
    print(message, flush=True)


def binary_digest(path):
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"starter binary is missing or not executable: {path}")
    with path.open("rb") as binary:
        return hashlib.file_digest(binary, "sha256").hexdigest()


def check_ports(base):
    with ExitStack() as stack:
        for port in range(base, base + 6):
            listener = stack.enter_context(socket.socket())
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                listener.bind(("127.0.0.1", port))
                listener.listen()
            except OSError as error:
                raise RuntimeError(f"loopback port {port} unavailable; choose --base-port") from error


class Cluster:
    def __init__(self, root, base, crash):
        self.root = root
        self.base = str(base)
        self.crash = crash
        self.processes = {}
        self.binaries = {}
        self.values = {}
        self.index = 0

    def start(self, node, binary):
        with (self.root / f"node-{node}.log").open("ab") as output:
            output.write(f"\nStarting node {node} with {binary}\n".encode())
            output.flush()
            self.processes[node] = subprocess.Popen(
                [binary, "serve", self.root, str(node), self.base],
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        self.binaries[node] = binary

    def stop(self, node):
        process = self.processes[node]
        if self.crash:
            process.kill()
            expected = -signal.SIGKILL
        else:
            response = self.client(node, "stop")
            if response != "OK stop":
                raise RuntimeError(f"node {node} refused to stop: {response}")
            expected = 0
        code = process.wait(timeout=7)
        if code != expected:
            raise RuntimeError(f"node {node} exit code {code}, expected {expected}")
        del self.processes[node]

    def cleanup(self):
        for process in self.processes.values():
            process.terminate()
        for process in self.processes.values():
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def client(self, node, *command, timeout=7):
        result = subprocess.run(
            [self.binaries[node], "client", str(node), self.base, *command],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if result.returncode:
            message = f"node {node} {' '.join(command)}: {result.stderr.strip()}"
            if any(text in result.stderr for text in LEADERSHIP_ERRORS.get(command[0], ())):
                raise LeadershipChanged(message)
            raise RuntimeError(message)
        return result.stdout.strip()

    def leader_command(self, leader, *command):
        deadline = time.monotonic() + WAIT_SECONDS
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                return leader, self.client(leader, *command, timeout=min(7, remaining))
            except LeadershipChanged as error:
                log(f"Retrying after leadership changed: {error}")
                leader = self.ready(deadline=deadline)
        raise RuntimeError(f"timed out running {' '.join(command)} on a leader")

    def ready(self, snapshot_node=None, snapshot_index=0, *, deadline=None):
        """Wait for every live node to agree on the term and apply all writes."""
        if deadline is None:
            deadline = time.monotonic() + WAIT_SECONDS
        last = {}
        while time.monotonic() < deadline:
            last = {}
            for node, process in self.processes.items():
                if process.poll() is not None:
                    raise RuntimeError(f"node {node} exited with {process.returncode}")
                try:
                    last[node] = self.client(node, "status", timeout=1)
                except (RuntimeError, subprocess.TimeoutExpired) as error:
                    last[node] = str(error)
            states = {node: STATUS.fullmatch(line) for node, line in last.items()}
            if all(states.values()):
                leaders = []
                terms = set()
                caught_up = True
                for node, state in states.items():
                    role, term, commit, applied, snapshot = state.groups()
                    terms.add(term)
                    if role == "Leader":
                        leaders.append(node)
                    if (
                        role not in ("Leader", "Follower")
                        or min(int(commit), int(applied)) < self.index
                        or (node == snapshot_node and int(snapshot) < snapshot_index)
                    ):
                        caught_up = False
                if len(leaders) == 1 and len(terms) == 1 and caught_up:
                    return leaders[0]
            time.sleep(0.1)
        raise RuntimeError(
            f"timed out at applied index {self.index}, "
            f"snapshot floor {snapshot_index}: {last}"
        )

    def write(self, leader, phase):
        key = f"write-{len(self.values) + 1}"
        leader, response = self.leader_command(leader, "put", key, phase)
        receipt = re.fullmatch(r"OK put index=(\d+)", response)
        if receipt is None or int(receipt[1]) <= self.index:
            raise RuntimeError(f"node {leader} returned an invalid write receipt: {response}")
        self.index = int(receipt[1])
        self.values[key] = phase
        return leader

    def check_values(self, leader):
        for key, value in self.values.items():
            leader, response = self.leader_command(leader, "get", key)
            if response != f"OK value {value}":
                raise RuntimeError(f"node {leader} read {key} as {response}; expected {value}")
        return leader

    def compact(self, leader):
        leader, response = self.leader_command(leader, "compact")
        receipt = re.fullmatch(r"OK compact snapshot=(\d+)", response)
        if receipt is None or int(receipt[1]) < self.index:
            raise RuntimeError(f"node {leader} returned an invalid snapshot receipt: {response}")
        return leader, int(receipt[1])

    def roll(self, phase, binary):
        leader = self.ready()
        # Reopen a local snapshot, then force a newer one across the version boundary.
        leader, _ = self.compact(leader)
        order = [leader, *(node for node in NODES if node != leader)]
        for step, node in enumerate(order, start=1):
            log(f"{phase} {step}/3: stopping node {node}")
            self.stop(node)
            stopped = time.monotonic()
            survivor = self.ready()
            survivor = self.write(survivor, f"{phase}-{step}-offline")
            elapsed = time.monotonic() - stopped
            reader = self.check_values(survivor)

            snapshot = self.compact(reader)[1] if step == 1 else 0
            self.start(node, binary)
            leader = self.ready(snapshot_node=node, snapshot_index=snapshot)
            self.write(leader, f"{phase}-{step}-rejoined")
            self.check_values(self.ready())
            recovery = f"snapshot {snapshot}" if snapshot else "log"
            log(
                f"{phase} {step}/3: replaced node {node}; "
                f"quorum wrote in {elapsed:.2f}s via node {survivor}; "
                f"node {node} caught up via {recovery}"
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path, help="original rafter-starter executable")
    parser.add_argument("candidate", type=Path, help="replacement rafter-starter executable")
    parser.add_argument("--base-port", type=int, default=7100, help="first of six local ports")
    parser.add_argument("--run-dir", type=Path, help="new directory for retained data and logs")
    parser.add_argument("--crash", action="store_true", help="kill each replaced node with SIGKILL")
    args = parser.parse_args()
    if not 1024 <= args.base_port <= 65530:
        parser.error("--base-port must be between 1024 and 65530")

    baseline, candidate = args.baseline.resolve(), args.candidate.resolve()
    baseline_hash, candidate_hash = map(binary_digest, (baseline, candidate))
    if baseline_hash == candidate_hash:
        raise ValueError("baseline and candidate are byte-identical")
    check_ports(args.base_port)

    if args.run_dir is None:
        root = Path(tempfile.mkdtemp(prefix="rafter-rolling-"))
    else:
        root = args.run_dir.resolve()
        root.mkdir(mode=0o700)

    log(f"Run directory: {root}")
    log(f"Baseline SHA-256:  {baseline_hash}  {baseline}")
    log(f"Candidate SHA-256: {candidate_hash}  {candidate}")
    cluster = Cluster(root, args.base_port, args.crash)
    try:
        subprocess.run(
            [Path(__file__).resolve().with_name("init-tls.sh"), root / "tls"],
            check=True,
        )
        for node in NODES:
            cluster.start(node, baseline)
        cluster.write(cluster.ready(), "baseline")
        cluster.check_values(cluster.ready())
        cluster.roll("upgrade", candidate)
        cluster.roll("rollback", baseline)
    finally:
        cluster.cleanup()
    log(f"PASS: all three nodes applied {len(cluster.values)} verified writes.")


def terminate(signum, _frame):
    raise KeyboardInterrupt(f"signal {signum}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"FAIL: {error}")
    except KeyboardInterrupt:
        sys.exit("Interrupted")
