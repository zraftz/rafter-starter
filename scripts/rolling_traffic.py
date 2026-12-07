"""Drive a shared KV register while the rolling harness replaces replicas."""

import json
import re
import threading
import time

KEY = "rolling-traffic"
PUT = re.compile(r"OK put index=(\d+)")
GET = re.compile(r"OK value traffic-(\d+)")
INTERVAL_SECONDS = 0.12


class Traffic:
    """Check a monotonic KV register with one writer and one reader.

    A read must reflect at least the latest write acknowledged before the read
    began, and may reflect a newer in-flight or ambiguous write.
    """

    def __init__(self, path, nodes, request, log):
        self.path = path
        self.nodes = nodes
        self.request = request
        self.log = log
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.failure = None
        self.phase = "baseline"
        self.phases = {}
        self.counts = {
            "writes": 0,
            "reads": 0,
            "warmup_reads": 0,
            "unknown_writes": 0,
            "unknown_reads": 0,
            "rejected": 0,
        }
        self.issued = 0
        self.acked = 0
        self.index = 0
        self.last_read = 0
        self.observed = set()
        self.rejected = set()
        self.last_success = {"write": 0.0, "read": 0.0, "any": 0.0}
        self.longest_gap = dict(self.last_success)
        self.last_report = 0.0
        self.started = None
        self.ended = None
        self.report = None

    def start(self):
        self.history = self.path.open("x", encoding="utf-8", buffering=1)
        self.started = time.monotonic()
        self._event({"event": "start", "unix_time": time.time(), "phase": self.phase})
        self.threads = [
            threading.Thread(target=self._worker, args=(operation,), name=f"rolling-{operation}")
            for operation in ("write", "read")
        ]
        for thread in self.threads:
            thread.start()

    def set_phase(self, label):
        with self.lock:
            self.phase = label
            if self.started is not None and not self.history.closed:
                self._event({"event": "phase", "phase": label, "at_s": self._elapsed()})

    def stats(self):
        with self.lock:
            now = self._elapsed() if self.ended is None else self.ended
            gaps = {
                operation: max(gap, now - self.last_success[operation])
                for operation, gap in self.longest_gap.items()
            }
            return {
                **self.counts,
                "index": self.index,
                "max_write_gap_s": gaps["write"],
                "max_read_gap_s": gaps["read"],
                "max_success_gap_s": gaps["any"],
                "by_phase": {phase: dict(counts) for phase, counts in self.phases.items()},
            }

    def check(self):
        with self.lock:
            if self.failure is not None:
                raise RuntimeError(f"continuous workload failed: {self.failure}") from self.failure

    def finish(self, *, validate=True):
        if self.started is not None and self.report is None:
            self.stopping.set()
            for thread in self.threads:
                thread.join()
            with self.lock:
                self.ended = self._elapsed()
            self.report = self.stats()
            self._event({"event": "finish", **self.report})
            self.history.close()

        report = self.report if self.report is not None else self.stats()
        if validate:
            self.check()
            if not report["writes"] or not report["reads"]:
                raise RuntimeError("continuous workload needs an acknowledged write and a verified read")
        return report

    def check_final(self, response):
        with self.lock:
            if self.ended is None or self.acked == 0:
                raise RuntimeError("finish the workload before checking the final register")
            return self._check_success("read", None, max(self.acked, self.last_read), response)

    def _elapsed(self):
        return 0.0 if self.started is None else round(time.monotonic() - self.started, 6)

    def _event(self, event):
        self.history.write(json.dumps(event, separators=(",", ":")) + "\n")

    def _worker(self, operation):
        preferred = None
        try:
            while not self.stopping.is_set():
                active = sorted(self.nodes())
                node = None
                if active:
                    node = preferred if preferred in active else active[0]
                outcome = self._attempt(operation, node)
                if node is not None:
                    preferred = node if outcome == "ok" else active[(active.index(node) + 1) % len(active)]
                self.stopping.wait(INTERVAL_SECONDS)
        except Exception as error:
            with self.lock:
                if self.failure is None:
                    self.failure = error
            self.stopping.set()

    def _attempt(self, operation, node):
        with self.lock:
            start = self._elapsed()
            phase = self.phase
            minimum = max(self.acked, self.last_read)
            if operation == "write":
                self.issued += 1
            sequence = self.issued if operation == "write" else None
            fields = {"phase": phase, "op": operation, "node": node, "sequence": sequence, "start_s": start}
            if operation == "read":
                fields["minimum_sequence"] = minimum
            self._event({"event": "invoke", **fields})

        if node is None:
            outcome, response = "rejected", "no live replica"
        elif operation == "write":
            outcome, response = self.request(node, "put", KEY, f"traffic-{sequence}")
        else:
            outcome, response = self.request(node, "get", KEY)

        with self.lock:
            finished = self._elapsed()
            self._event({"event": "complete", **fields, "end_s": finished, "outcome": outcome, "response": response})
            verified = False
            if outcome == "ok":
                verified = self._check_success(operation, sequence, minimum, response)
                if verified:
                    self.counts[f"{operation}s"] += 1
                    for kind in (operation, "any"):
                        self.longest_gap[kind] = max(
                            self.longest_gap[kind], finished - self.last_success[kind]
                        )
                        self.last_success[kind] = finished
                else:
                    self.counts["warmup_reads"] += 1
            elif outcome == "unknown":
                self.counts[f"unknown_{operation}s"] += 1
            elif outcome == "rejected":
                self.counts["rejected"] += 1
                if operation == "write":
                    if sequence in self.observed:
                        raise RuntimeError(f"read observed definitively rejected write traffic-{sequence}")
                    self.rejected.add(sequence)
            else:
                raise RuntimeError(f"{operation} on node {node}: {outcome} {response}")

            by_phase = self.phases.setdefault(phase, {"writes": 0, "reads": 0, "attempts": 0})
            by_phase["attempts"] += 1
            if verified:
                by_phase[f"{operation}s"] += 1
            if finished - self.last_report >= 2:
                self.last_report = finished
                counts = dict(self.counts)
            else:
                counts = None

        if counts is not None:
            self.log(
                f"Traffic {phase}: {counts['writes']} writes, {counts['reads']} reads, "
                f"{counts['unknown_writes']} unknown writes, {counts['rejected']} rejected attempts"
            )
        return outcome

    def _check_success(self, operation, sequence, minimum, response):
        if operation == "write":
            receipt = PUT.fullmatch(response)
            if receipt is None or int(receipt[1]) <= self.index:
                raise RuntimeError(f"invalid continuous write receipt: {response}")
            self.acked = sequence
            self.index = int(receipt[1])
            return sequence

        value = GET.fullmatch(response)
        if value is None and response != "OK missing":
            raise RuntimeError(f"invalid continuous read receipt: {response}")
        observed = int(value[1]) if value else 0
        if not minimum <= observed <= self.issued or observed in self.rejected:
            raise RuntimeError(
                f"continuous read returned {response!r}, expected unrejected sequence "
                f"{minimum}..{self.issued}"
            )
        self.last_read = observed
        self.observed.add(observed)
        return observed
