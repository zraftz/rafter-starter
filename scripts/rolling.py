#!/usr/bin/env python3
"""Exercise a rolling binary upgrade and rollback on three durable starter nodes."""

import argparse
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from shutil import copytree

from rolling_compatibility import verify_startup_refusal
from rolling_traffic import Traffic

NODES = (1, 2, 3)
STATUS = re.compile(
    r"OK status role=(\w+) term=(\d+) commit=(\d+) applied=(\d+) snapshot=(\d+)"
)
WAIT_SECONDS = 25
DRAIN = re.compile(r"OK drain draining=(true|false) pending_reads=(\d+) pending_writes=(\d+)")
DRAIN_REFUSAL = "ERR maintenance admission closed"
LEADERSHIP_ERRORS = {
    "get": (
        "canceled: leadership was lost",
        "read rejected: this node is not leader",
        ", not the leader",
        "the leader has not committed an entry in its current term",
    ),
    "put": ("write rejected: this node is not leader",),
    "compact": ("compaction requires the leader",),
}


class LeadershipChanged(RuntimeError):
    """The contacted replica lost leadership before completing the command."""


class ControlUnavailable(RuntimeError):
    def __init__(self, error, *, may_have_run=False):
        super().__init__(str(error))
        self.may_have_run = may_have_run


class RunLog:
    def __init__(self, root):
        self.path = root / "rolling.log"
        self.started = time.monotonic()
        self.lock = threading.Lock()

    def __call__(self, message):
        line = f"{time.monotonic() - self.started:7.2f}s {message}"
        with self.lock, self.path.open("a") as output:
            output.write(line + "\n")
            print(line, flush=True)


def binary_digest(path):
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"starter binary is missing or not executable: {path}")
    return file_digest(path)


def file_digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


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
    def __init__(self, root, base, crash, log, diagnostic_after, ready_timeout):
        self.root = root
        self.base = str(base)
        self.crash = crash
        self.log = log
        self.diagnostic_after = diagnostic_after
        self.ready_timeout = ready_timeout
        self.processes = {}
        self.binaries = {}
        self.live_nodes = ()
        self.values = {}
        self.index = 0
        self.phase = "baseline"
        self.capture_count = 0
        self.snapshot_wait = (None, 0)
        self.traffic = Traffic(root / "history.jsonl", lambda: self.live_nodes, self.request, log)

    def set_phase(self, phase):
        self.phase = phase
        self.traffic.set_phase(phase)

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
        self.live_nodes = tuple(self.processes)
        self.log(f"Node {node} started as PID {self.processes[node].pid}")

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
        self.live_nodes = tuple(self.processes)

    def cleanup(self):
        for process in self.processes.values():
            process.terminate()
        for process in self.processes.values():
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def exchange(self, node, command, timeout):
        try:
            stream = socket.create_connection(("127.0.0.1", int(self.base) + node + 2), timeout=0.25)
        except OSError as error:
            raise ControlUnavailable(error) from error
        try:
            with stream:
                stream.settimeout(timeout)
                stream.sendall((" ".join(command) + "\n").encode())
                with stream.makefile("rb") as reader:
                    line = reader.readline(16385)
        except OSError as error:
            raise ControlUnavailable(error, may_have_run=True) from error
        if len(line) > 16384:
            raise RuntimeError(f"node {node} exceeded the control response limit")
        if not line.endswith(b"\n"):
            raise ControlUnavailable("missing complete reply", may_have_run=True)
        return line.decode().rstrip("\r\n")

    def client(self, node, *command, timeout=12):
        response = self.exchange(node, command, timeout)
        if response.startswith("OK "):
            return response
        message = f"node {node} {' '.join(command)}: {response}"
        if (
            any(error in response for error in LEADERSHIP_ERRORS.get(command[0], ()))
            or command[0] in ("get", "put") and response == DRAIN_REFUSAL
        ):
            raise LeadershipChanged(message)
        if response.startswith("ERR write outcome is unknown") or response == "ERR read timed out":
            raise ControlUnavailable(message, may_have_run=True)
        raise RuntimeError(message)

    def request(self, node, *command):
        """Record one workload attempt, including uncertainty after sending a write."""
        try:
            return "ok", self.client(node, *command, timeout=6.5)
        except LeadershipChanged as error:
            return "rejected", str(error)
        except ControlUnavailable as error:
            if command[0] == "put" and error.may_have_run:
                return "unknown", str(error)
            return "rejected", str(error)
        except RuntimeError as error:
            return "error", str(error)

    def capture(self, reason):
        """Sample live peer diagnostics before any process is stopped for cleanup."""
        snapshot_node, snapshot_index = self.snapshot_wait
        self.capture_count += 1
        output = self.root / f"diagnostics-{self.capture_count:02d}.json"

        def inspect(node):
            process = self.processes.get(node)
            log_path = self.root / f"node-{node}.log"
            tail = ""
            if log_path.exists():
                with log_path.open("rb") as node_log:
                    node_log.seek(max(0, log_path.stat().st_size - 8192))
                    tail = node_log.read(8192).decode(errors="replace")
            replica = {
                "pid": process.pid if process else None,
                "exit_code": process.poll() if process else None,
                "binary": str(self.binaries.get(node, "")),
                "log_tail": tail,
            }
            if process and replica["exit_code"] is None:
                for command in ("status", "diagnostics"):
                    try:
                        timeout = 3 if command == "diagnostics" else 1
                        replica[command] = self.client(node, command, timeout=timeout)
                    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                        replica[command] = {"error": str(error)}
            return replica

        with ThreadPoolExecutor(max_workers=3) as executor:
            replicas = dict(zip(NODES, executor.map(inspect, NODES)))
        output.write_text(json.dumps({
            "phase": self.phase,
            "reason": reason,
            "applied_floor": self.index,
            "snapshot_node": snapshot_node,
            "snapshot_floor": snapshot_index,
            "traffic": self.traffic.stats(),
            "replicas": replicas,
        }, indent=2) + "\n")
        self.log(f"Diagnostics captured in {output}")

    def leader_command(self, leader, *command):
        deadline = time.monotonic() + self.ready_timeout
        while (remaining := deadline - time.monotonic()) > 0:
            self.traffic.check()
            try:
                return leader, self.client(leader, *command, timeout=min(12, remaining))
            except (LeadershipChanged, ControlUnavailable) as error:
                if isinstance(error, ControlUnavailable) and command[0] == "compact":
                    raise
                self.log(f"Retrying {' '.join(command)} after node {leader} replied unsuccessfully: {error}")
                leader = self.ready(deadline=deadline)
        raise RuntimeError(f"timed out running {' '.join(command)} on a leader")

    def ready(self, snapshot_node=None, snapshot_index=0, *, deadline=None):
        """Wait for every live node to agree on the term and apply all writes."""
        started = time.monotonic()
        self.snapshot_wait = (snapshot_node, snapshot_index)
        if deadline is None:
            deadline = started + self.ready_timeout
        last = {}
        captured = False
        while time.monotonic() < deadline:
            self.traffic.check()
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
                    self.snapshot_wait = (None, 0)
                    return leaders[0]
            if snapshot_index and not captured and time.monotonic() - started >= self.diagnostic_after:
                self.log(f"{self.phase}: snapshot catch-up is still pending")
                self.capture("waiting for snapshot catch-up")
                captured = True
            time.sleep(0.1)
        raise RuntimeError(
            f"{self.phase}: timed out at applied index {self.index}, "
            f"snapshot floor {snapshot_index}: {last}"
        )

    def write(self, leader, phase, *, exact_deadline=None):
        key = f"write-{len(self.values) + 1}"
        if exact_deadline is None:
            leader, response = self.leader_command(leader, "put", key, phase)
        else:
            remaining = exact_deadline - time.monotonic()
            if remaining <= 0:
                raise ControlUnavailable("quorum probe deadline expired")
            response = self.client(leader, "put", key, phase, timeout=min(7, remaining))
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

    def drain(self, node, deadline):
        response = self.client(node, "drain")
        while time.monotonic() < deadline:
            status = DRAIN.fullmatch(response)
            if status is None or status[1] != "true":
                raise RuntimeError(f"node {node} did not close admission: {response}")
            if int(status[2]) == 0 and int(status[3]) == 0:
                rejected = self.exchange(node, ("get", "write-1"), timeout=2)
                if rejected != DRAIN_REFUSAL:
                    raise RuntimeError(f"node {node} accepted a request during drain: {rejected}")
                self.log(f"Node {node} drained with no pending requests")
                return
            time.sleep(0.1)
            response = self.client(node, "drain-status", timeout=2)
        raise RuntimeError(f"node {node} did not drain before the readiness deadline")

    def planned_stop(self, node, phase):
        if set(self.processes) != set(NODES):
            raise RuntimeError("planned replacement requires all three replicas before drain")
        deadline = time.monotonic() + self.ready_timeout
        self.ready(deadline=deadline)
        handed_off = False
        try:
            self.drain(node, deadline)
            leader = self.ready(deadline=deadline)
            if leader == node:
                target = next(peer for peer in NODES if peer != node)
                response = self.client(node, "transfer", str(target))
                if response != f"OK transfer target={target}":
                    raise RuntimeError(f"node {node} did not accept transfer to {target}: {response}")
                while time.monotonic() < deadline:
                    if self.ready(deadline=deadline) == target:
                        try:
                            self.write(target, f"{phase}-handoff", exact_deadline=deadline)
                        except (LeadershipChanged, ControlUnavailable) as error:
                            self.log(f"Waiting for a fresh write on transfer target {target}: {error}")
                        else:
                            self.log(f"Verified handoff {node} -> {target} with committed write at {self.index}")
                            handed_off = True
                            break
                    time.sleep(0.1)
                else:
                    raise RuntimeError(f"leadership handoff {node} -> {target} did not complete")
            else:
                self.write(leader, f"{phase}-preflight")
            serving = self.ready(deadline=deadline)
            if handed_off and serving != target:
                raise RuntimeError(f"leadership changed after verified handoff to node {target}")
            self.log(f"Both survivors applied the pre-stop floor {self.index}")
            self.stop(node)
        except (OSError, RuntimeError, KeyboardInterrupt):
            if node in self.processes and self.processes[node].poll() is None:
                try:
                    self.client(node, "resume", timeout=2)
                except (OSError, RuntimeError) as error:
                    self.log(f"Could not resume admission on node {node}: {error}")
            raise
        return handed_off

    def roll(self, phase, binary, *, planned=False, fixtures=None):
        self.set_phase(phase)
        leader = self.ready()
        # Reopen a local snapshot, then force a newer one across the version boundary.
        leader, _ = self.compact(leader)
        order = [leader, *(node for node in NODES if node != leader)]
        handoffs = 0
        for step, node in enumerate(order, start=1):
            if planned:
                self.set_phase(f"{phase}-{step}-maintenance")
            self.log(f"{phase} {step}/3: preparing node {node} for replacement")
            if planned:
                handoffs += int(self.planned_stop(node, f"{phase}-{step}"))
            else:
                self.stop(node)
            stopped = time.monotonic()
            self.set_phase(f"{phase}-{step}-offline")
            if fixtures is not None:
                variant = "baseline" if phase == "upgrade" else "candidate"
                copytree(self.root / f"node-{node}", fixtures / variant / f"node-{node}")
            survivor = self.ready()
            survivor = self.write(survivor, f"{phase}-{step}-offline")
            elapsed = time.monotonic() - stopped
            reader = self.check_values(survivor)

            snapshot = self.compact(reader)[1] if step == 1 else 0
            # Planned maintenance accepts either valid recovery path. The fault
            # runs separately require snapshot installation across the versions.
            required_snapshot = 0 if planned else snapshot
            self.set_phase(f"{phase}-{step}-catchup")
            requirement = f"fixed applied floor {self.index}"
            if required_snapshot:
                requirement += f" and snapshot >= {required_snapshot}"
            self.log(f"{phase} {step}/3: starting node {node} with {binary}; waiting for {requirement}")
            self.start(node, binary)
            leader = self.ready(snapshot_node=node, snapshot_index=required_snapshot)
            recovered_floor = self.index
            self.write(leader, f"{phase}-{step}-rejoined")
            self.check_values(self.ready())
            if planned:
                recovery = f"fixed applied floor {recovered_floor}"
            else:
                recovery = f"snapshot {snapshot}" if snapshot else "log"
            self.log(
                f"{phase} {step}/3: replaced node {node}; "
                f"quorum wrote in {elapsed:.2f}s via node {survivor}; "
                f"node {node} caught up via {recovery}"
            )
        if planned and handoffs == 0:
            raise RuntimeError(f"{phase} completed without exercising a verified leadership handoff")


def build_pair(args):
    if args.build_dir is None:
        binaries = (args.baseline.resolve(), args.candidate.resolve())
        builds = [(binary, binary_digest(binary), None) for binary in binaries]
        if builds[0][1] == builds[1][1]:
            raise ValueError("baseline and candidate are byte-identical")
        return builds

    builds = []
    components = {"rafter", "rafter-app", "rafter-runtime", "rafter-starter", "rafter-transport"}
    for label in ("baseline", "candidate"):
        directory = args.build_dir.resolve() / label
        binary = directory / "rafter-starter"
        digest = binary_digest(binary)
        receipt = json.loads((directory / "receipt.json").read_text())
        revisions = receipt.get("revisions") if isinstance(receipt, dict) else None
        lockfile = directory / "sources" / "rafter-starter" / "Cargo.lock"
        if (
            not isinstance(revisions, dict)
            or revisions.keys() != components
            or any(not isinstance(rev, str) or not re.fullmatch(r"[0-9a-f]{40}", rev)
                   for rev in revisions.values())
            or type(receipt.get("schema")) is not int
            or receipt["schema"] != 1
            or receipt.get("variant") != label
            or receipt.get("binary_sha256") != digest
            or receipt.get("lockfile_sha256") != file_digest(lockfile)
        ):
            raise ValueError(f"invalid build receipt or executable hash for {directory}")
        builds.append((binary, digest, receipt))
    if builds[0][2]["revisions"] == builds[1][2]["revisions"]:
        raise ValueError("pinned builds must use different source revisions")
    return builds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path, nargs="?", help="original rafter-starter executable")
    parser.add_argument("candidate", type=Path, nargs="?", help="replacement rafter-starter executable")
    parser.add_argument("--build-dir", type=Path, help="directory from build-rolling.py with both receipts")
    parser.add_argument("--base-port", type=int, default=7100, help="first of six local ports")
    parser.add_argument("--run-dir", type=Path, help="new directory for retained data and logs")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--crash", action="store_true", help="kill each replaced node with SIGKILL")
    mode.add_argument("--planned", action="store_true", help="drain and verify handoff before stopping")
    parser.add_argument("--fixtures-dir", type=Path, help="retain stopped replica directories in a new path")
    parser.add_argument("--ready-timeout", type=float, default=WAIT_SECONDS, metavar="SECONDS",
                        help="time limit for an election or for a node to catch up (default 25)")
    parser.add_argument("--diagnostic-after", type=float, default=4, metavar="SECONDS",
                        help="capture diagnostics if snapshot catch-up is still pending (default 4)")
    args = parser.parse_args()
    if not 1024 <= args.base_port <= 65530:
        parser.error("--base-port must be between 1024 and 65530")

    if (
        args.build_dir is not None and (args.baseline is not None or args.candidate is not None)
        or args.build_dir is None and (args.baseline is None or args.candidate is None)
    ):
        parser.error("provide --build-dir or both executable paths")
    if not 0 < args.ready_timeout <= 300 or not 0 <= args.diagnostic_after <= 300:
        parser.error("ready timeout must be in (0, 300] and diagnostic delay in [0, 300]")

    builds = build_pair(args)
    (baseline, baseline_hash, _), (candidate, candidate_hash, _) = builds
    check_ports(args.base_port)

    if args.run_dir is None:
        root = Path(tempfile.mkdtemp(prefix="rafter-rolling-"))
    else:
        root = args.run_dir.resolve()
        root.mkdir(mode=0o700)

    fixtures = args.fixtures_dir.resolve() if args.fixtures_dir is not None else None
    if fixtures is not None:
        fixtures.mkdir(mode=0o700, parents=True)
        for variant in ("baseline", "candidate"):
            (fixtures / variant).mkdir()

    log = RunLog(root)
    log(f"Run directory: {root}")
    if baseline_hash == candidate_hash:
        log("The two reviewed stack revisions produced byte-identical executables")
    for label, (binary, digest, receipt) in zip(("baseline", "candidate"), builds):
        log(f"{label} SHA-256 {digest} {binary}")
        if receipt:
            (root / f"{label}-build.json").write_text(json.dumps(receipt, indent=2) + "\n")
            log(f"{label} pinned Rafter revision {receipt['revisions']['rafter']}")
    cluster = Cluster(root, args.base_port, args.crash, log, args.diagnostic_after, args.ready_timeout)
    traffic = cluster.traffic
    try:
        with (root / "tls.log").open("w") as output:
            subprocess.run(
                [Path(__file__).resolve().with_name("init-tls.sh"), root / "tls"],
                stdout=output, stderr=subprocess.STDOUT, check=True,
            )
        for node in NODES:
            cluster.start(node, baseline)
        cluster.write(cluster.ready(), "baseline")
        cluster.check_values(cluster.ready())
        traffic.start()
        for phase, binary in (("upgrade", candidate), ("rollback", baseline)):
            before = traffic.stats()
            cluster.roll(phase, binary, planned=args.planned, fixtures=fixtures)
            after = traffic.stats()
            if any(after[name] <= before[name] for name in ("reads", "writes")):
                raise RuntimeError(f"no successful continuous reads or writes during {phase}")
        cluster.set_phase("final")
        traffic.finish()
        # A final write after the workload stops fixes the convergence floor for every replica.
        cluster.write(cluster.ready(), "final")
        leader = cluster.check_values(cluster.ready())
        _, response = cluster.leader_command(leader, "get", "rolling-traffic")
        sequence = traffic.check_final(response)
        log(f"Final shared key verified at traffic-{sequence}")
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError, KeyboardInterrupt) as error:
        log(f"FAIL: {error}")
        try:
            cluster.capture(str(error))
        except (OSError, RuntimeError, subprocess.SubprocessError) as capture_error:
            log(f"Could not capture diagnostics: {capture_error}")
        raise
    finally:
        try:
            stats = traffic.finish(validate=False)
            (root / "traffic-summary.json").write_text(json.dumps(stats, indent=2) + "\n")
            log(
                f"Traffic: {stats['reads']} reads, {stats['writes']} writes, "
                f"{stats['unknown_writes']} unknown writes, {stats['rejected']} rejected; "
                f"max read gap {stats['max_read_gap_s']:.2f}s, "
                f"max write gap {stats['max_write_gap_s']:.2f}s."
            )
        finally:
            cluster.cleanup()
    if args.planned and fixtures is not None:
        verify_startup_refusal(baseline, fixtures, root, args.base_port)
        log("Verified baseline startup refused incompatible snapshot before repairing the torn log tail")
    log(f"PASS: all three nodes applied {len(cluster.values)} verified marker writes.")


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
