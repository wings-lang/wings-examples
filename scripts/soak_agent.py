"""Bounded real-business soak and fault verification for the Agent example.

Drives mixed note CRUD traffic across many sessions, including deduplication,
conflicts, timeouts, cancellation and injected upstream failures. Then kills
the runtime after an upstream commit, verifies journal recovery and exact-once
retry, and checks that a corrupt journal affects only its own session.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
import math
from pathlib import Path
import queue
import random
import tempfile
import threading
import time

import aot_support as aot
from verify_agent import NotesHandler, ROUTE, notes_service, open_session, status, wait_completed
from verify_rooms import expect, get, post, serve, wait_for

MAX_REQUESTS = 32
MAX_SESSIONS = 64


def percentile(samples, fraction):
    if not samples:
        return None
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, int(round((len(ordered) - 1) * fraction))))
    return round(ordered[index], 3)


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.operations = 0
        self.latencies = []
        self.checks = 0

    def record(self, elapsed, checks=0):
        with self.lock:
            self.operations += 1
            self.checks += checks
            self.latencies.append(elapsed * 1000)

    def summary(self):
        with self.lock:
            return {
                "operations": self.operations,
                "dedup_conflict_checks": self.checks,
                "latency_ms": {
                    "p50": percentile(self.latencies, 0.50),
                    "p95": percentile(self.latencies, 0.95),
                    "p99": percentile(self.latencies, 0.99),
                    "max": round(max(self.latencies), 3) if self.latencies else None,
                },
            }


class SessionModel:
    def __init__(self, sid, timeout_session=False):
        self.sid = sid
        self.timeout_session = timeout_session
        self.next_id = 1
        self.notes = []
        self.deleted = []
        self.receipts = {}
        self.completed = 0
        self.timed_out = 0
        self.cancelled = 0
        self.failed = 0
        self.last_status = 0
        self.last_note = 0


class Pacer:
    def __init__(self, seconds, rate, max_operations):
        self.start = time.monotonic()
        self.deadline = self.start + seconds
        self.rate = rate
        self.max_operations = max_operations
        self.lock = threading.Lock()
        self.operations = 0

    def acquire(self):
        with self.lock:
            if self.operations >= self.max_operations or time.monotonic() >= self.deadline:
                return False
            slot = self.start + self.operations / self.rate
            self.operations += 1
        delay = slot - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        return time.monotonic() < self.deadline


class MetricsSampler(threading.Thread):
    def __init__(self, address, interval=0.25):
        super().__init__(daemon=True)
        self.address = address
        self.interval = interval
        self.stop = threading.Event()
        self.samples = []
        self.error = None

    def run(self):
        with closing(HTTPConnection(self.address, timeout=3)) as client:
            while not self.stop.is_set():
                try:
                    self.samples.append(get(client, "/metrics"))
                except Exception as error:  # noqa: BLE001 - surfaced after join
                    self.error = error
                    return
                self.stop.wait(self.interval)


def wait_outcome(client, sid, request_id, timeout=10):
    deadline = time.monotonic() + timeout
    while True:
        receipt = post(client, f"/sessions/{sid}/result", [request_id])
        outcome = receipt["outcome"]["string"]
        if outcome != "pending":
            return outcome, receipt
        if time.monotonic() >= deadline:
            raise TimeoutError(f"session {sid} request {request_id} stayed pending")
        time.sleep(0.01)


def upstream_count(path, args):
    with NotesHandler.lock:
        if path == "create":
            return NotesHandler.titles.count(args[1])
        target = f"/notes/{args[1]}"
        return sum(1 for _, call_path in NotesHandler.calls if call_path == target)


def check_dedup_and_conflict(client, model, request_id):
    path, args, outcome, receipt = model.receipts[request_id]
    before = upstream_count(path, args)
    expect(client, f"/sessions/{model.sid}/{path}", args, outcome)
    if upstream_count(path, args) != before:
        raise AssertionError(f"dedup retry repeated upstream work for {path} {args}")
    if post(client, f"/sessions/{model.sid}/result", [request_id]) != receipt:
        raise AssertionError(f"dedup retry changed the receipt for {request_id}")
    if path == "create":
        conflict_args = [args[0], f"{args[1]}-conflict"]
    elif path == "update":
        conflict_args = [args[0], 1_000_000_000, "conflict"]
    else:
        conflict_args = [args[0], 1_000_000_000]
    before = upstream_count(path, conflict_args)
    expect(client, f"/sessions/{model.sid}/{path}", conflict_args, "conflict")
    if upstream_count(path, conflict_args) != before:
        raise AssertionError(f"conflict request reached upstream for {path} {conflict_args}")
    if post(client, f"/sessions/{model.sid}/result", [request_id]) != receipt:
        raise AssertionError(f"conflict request changed the receipt for {request_id}")


def perform_operation(client, model, rng, stats):
    sid = model.sid
    request_id = model.next_id
    model.next_id += 1
    started = time.monotonic()
    path = None
    args = None
    outcome = None
    receipt = None
    choice = rng.random()
    if model.timeout_session and (request_id == 1 or choice < 0.18):
        title = f"slow:timeout-{sid}-{request_id}"
        path, args = "create", [request_id, title]
        expect(client, f"/sessions/{sid}/create", args, "inflight")
        outcome, receipt = wait_outcome(client, sid, request_id)
        if outcome != "timed_out" or receipt["status"] != 0 or receipt["note_id"] != 0:
            raise AssertionError(f"expected timeout for {sid}/{request_id}: {outcome} {receipt}")
        model.timed_out += 1
    elif choice < 0.32 or not model.notes:
        title = f"soak-{sid}-{request_id}-{rng.randrange(1_000_000)}"
        path, args = "create", [request_id, title]
        expect(client, f"/sessions/{sid}/create", args, "inflight")
        outcome, receipt = wait_outcome(client, sid, request_id)
        if outcome != "completed" or receipt["status"] != 201 or receipt["note_id"] <= 0:
            raise AssertionError(f"create failed for {sid}/{request_id}: {outcome} {receipt}")
        model.notes.append(receipt["note_id"])
    elif choice < 0.40 and model.deleted:
        note_id = rng.choice(model.deleted)
        path, args = "read", [request_id, note_id]
        expect(client, f"/sessions/{sid}/read", args, "inflight")
        outcome, receipt = wait_outcome(client, sid, request_id)
        if outcome != "completed" or receipt["status"] != 404:
            raise AssertionError(f"deleted note read failed for {sid}/{request_id}: {outcome} {receipt}")
    elif choice < 0.46:
        title = f"fail:{sid}-{request_id}"
        path, args = "create", [request_id, title]
        expect(client, f"/sessions/{sid}/create", args, "inflight")
        outcome, receipt = wait_outcome(client, sid, request_id)
        if outcome != "completed" or receipt["status"] != 500 or receipt["note_id"] != 0:
            raise AssertionError(f"injected upstream failure mismatch for {sid}/{request_id}: {outcome} {receipt}")
    elif choice < 0.50:
        title = f"reset:{sid}-{request_id}"
        path, args = "create", [request_id, title]
        expect(client, f"/sessions/{sid}/create", args, "inflight")
        outcome, receipt = wait_outcome(client, sid, request_id)
        if outcome != "failed" or receipt["status"] != 0 or receipt["note_id"] != 0:
            raise AssertionError(f"injected transport reset mismatch for {sid}/{request_id}: {outcome} {receipt}")
    elif choice < 0.56:
        title = f"slow:cancel-{sid}-{request_id}"
        path, args = "create", [request_id, title]
        expect(client, f"/sessions/{sid}/create", args, "inflight")
        expect(client, f"/sessions/{sid}/cancel_inflight", [], "cancelling")
        outcome, receipt = wait_outcome(client, sid, request_id)
        if outcome != "cancelled" or receipt["status"] != 0 or receipt["note_id"] != 0:
            raise AssertionError(f"cancellation mismatch for {sid}/{request_id}: {outcome} {receipt}")
    else:
        action = rng.choice(("read", "update", "delete"))
        note_id = rng.choice(model.notes)
        if action == "read":
            path, args, expected_status = "read", [request_id, note_id], 200
        elif action == "update":
            path, args, expected_status = "update", [request_id, note_id, f"updated-{sid}-{request_id}"], 200
        else:
            path, args, expected_status = "delete", [request_id, note_id], 200
        expect(client, f"/sessions/{sid}/{path}", args, "inflight")
        outcome, receipt = wait_outcome(client, sid, request_id)
        if outcome != "completed" or receipt["status"] != expected_status or receipt["note_id"] != note_id:
            raise AssertionError(f"{action} failed for {sid}/{request_id}: {outcome} {receipt}")
        if action == "delete":
            model.notes.remove(note_id)
            model.deleted.append(note_id)
    if outcome == "completed":
        model.completed += 1
        model.last_status = receipt["status"]
        model.last_note = receipt["note_id"]
    elif outcome == "cancelled":
        model.cancelled += 1
    elif outcome == "failed":
        model.failed += 1
    model.receipts[request_id] = (path, list(args), outcome, receipt)
    checks = 0
    if rng.random() < 0.12:
        check_dedup_and_conflict(client, model, request_id)
        checks = 2
    stats.record(time.monotonic() - started, checks)


def verify_session_status(client, model):
    snapshot = post(client, f"/sessions/{model.sid}/status", [])
    expected = {
        "busy": 0,
        "completed": model.completed,
        "timed_out": model.timed_out,
        "cancelled": model.cancelled,
        "stale": 0,
        "failed": model.failed,
        "last_status": model.last_status,
        "last_note": model.last_note,
    }
    if snapshot != expected:
        raise AssertionError(f"session {model.sid} status mismatch: {snapshot} != {expected}")


def business_workload(address, models, *, seconds, rate, clients, seed, stats):
    requested = max(1, round(seconds * rate))
    max_operations = min(requested, len(models) * MAX_REQUESTS)
    pacer = Pacer(seconds, rate, max_operations)
    available = queue.Queue()
    for model in models:
        available.put(model)

    def worker(index):
        rng = random.Random(seed + index * 7919)
        client = HTTPConnection(address, timeout=5)
        operations = 0
        try:
            while pacer.acquire():
                try:
                    model = available.get_nowait()
                except queue.Empty:
                    break
                try:
                    if model.next_id <= MAX_REQUESTS:
                        perform_operation(client, model, rng, stats)
                        operations += 1
                finally:
                    if model.next_id <= MAX_REQUESTS:
                        available.put(model)
                if operations and operations % 25 == 0:
                    client.close()
                    client = HTTPConnection(address, timeout=5)
        finally:
            client.close()

    with ThreadPoolExecutor(max_workers=clients) as pool:
        list(pool.map(worker, range(clients)))


def soak_business(compiler, vm, bundle, parent, arguments):
    requested = max(1, round(arguments.seconds * arguments.rate))
    sessions = max(arguments.sessions, math.ceil(requested / MAX_REQUESTS))
    if sessions > MAX_SESSIONS:
        raise ValueError(
            f"{requested} operations need {sessions} sessions (limit {MAX_SESSIONS}); "
            "lower --seconds/--rate or raise --sessions up to 64"
        )
    models = [SessionModel(sid, timeout_session=(sid == 1)) for sid in range(1, sessions + 1)]
    stats = Stats()
    with tempfile.TemporaryDirectory(prefix="wings-agent-soak-") as store, notes_service() as service:
        options = (vm, bundle, 64, "--host-io", "io.tcp,clock.now_ms", "--journal-dir", store)
        cpu_limit = max(30, int(arguments.seconds * (arguments.workers + 2)) + 10)
        with serve(*options, route=ROUTE, workers=arguments.workers, cpu_limit=cpu_limit) as address, \
                closing(HTTPConnection(address, timeout=5)) as client:
            for model in models:
                budget = 600 if model.timeout_session else 2500
                open_session(client, model.sid, service, budget=budget)
            sampler = MetricsSampler(address)
            sampler.start()
            try:
                business_workload(address, models, seconds=arguments.seconds, rate=arguments.rate,
                                  clients=arguments.clients, seed=arguments.seed, stats=stats)
            finally:
                sampler.stop.set()
                sampler.join(timeout=5)
            if sampler.error is not None:
                raise sampler.error
            with closing(HTTPConnection(address, timeout=5)) as client:
                for model in models:
                    verify_session_status(client, model)
                metrics = get(client, "/metrics")
                if metrics["fault_reports_recorded"] != 0:
                    raise AssertionError(f"normal Agent soak registered faults: {metrics['fault_reports_recorded']}")
                if metrics["requests_active"] != 0 or metrics["queued_messages"] != 0:
                    raise AssertionError(f"runtime did not quiesce: {metrics}")
                if metrics["live_actors"] != sessions + 1:
                    raise AssertionError(f"expected {sessions + 1} live actors, got {metrics['live_actors']}")
                if get(client, "/faults"):
                    raise AssertionError("normal Agent soak produced fault entries")
            first = sampler.samples[0]["allocator_requested_bytes"] if sampler.samples else 0
            peak = max((sample["allocator_requested_bytes"] for sample in sampler.samples), default=0)
            if peak > max(first * 4, 16 * 1024 * 1024):
                raise AssertionError(f"allocator grew without bound during Agent soak: {first} -> {peak}")
    return {
        "sessions": sessions,
        "operations": stats.summary(),
        "metrics": metrics,
        "samples": len(sampler.samples),
        "allocator_requested_bytes": {"first": first, "peak": peak},
    }


def soak_crash_recovery(compiler, vm, bundle, parent, arguments):
    with tempfile.TemporaryDirectory(prefix="wings-agent-fault-") as store, notes_service() as service:
        options = (vm, bundle, 64, "--host-io", "io.tcp,clock.now_ms", "--journal-dir", store)
        with serve(*options, route=ROUTE, workers=arguments.workers, kill_on_exit=True) as address, \
                closing(HTTPConnection(address, timeout=5)) as client:
            open_session(client, 1, service)
            expect(client, "/sessions/1/create", [1, "interrupt"], "inflight")
            if not NotesHandler.committed.wait(timeout=5):
                raise AssertionError("upstream did not commit the interrupted request")
            calls_before = NotesHandler.calls.copy()
        NotesHandler.release.set()
        started = time.monotonic()
        cpu_limit = max(30, int(arguments.seconds * (arguments.workers + 2)) + 10)
        with serve(*options, route=ROUTE, workers=arguments.workers, cpu_limit=cpu_limit) as address, \
                closing(HTTPConnection(address, timeout=5)) as client:
            open_session(client, 1, service)
            recovered = time.monotonic() - started
            expect(client, "/sessions/1/create", [1, "interrupt"], "uncertain")
            snapshot = post(client, "/sessions/1/status", [])
            if snapshot["busy"] or snapshot["completed"] or snapshot["failed"]:
                raise AssertionError(f"interrupted request retained state: {snapshot}")
            expect(client, "/sessions/1/create", [2, "after"], "inflight")
            wait_completed(client, 1, 1)
            with NotesHandler.lock:
                calls = NotesHandler.calls.copy()
            if calls != calls_before + [("POST", "/notes")]:
                raise AssertionError(f"retry repeated upstream work: {calls[calls_before:]}")
            expect(client, "/open", [2, service, 2500], "opened")
            wait_for("session 2 recovery", lambda: post(client, "/sessions/2/recovery", []) == {"string": "ready"})
            expect(client, "/sessions/2/create", [1, "journal-target"], "inflight")
            wait_completed(client, 2, 1)
        journal = Path(store) / "2.journal"
        journal.write_bytes(journal.read_bytes()[:-1])
        cpu_limit = max(30, int(arguments.seconds * (arguments.workers + 2)) + 10)
        with serve(*options, route=ROUTE, workers=arguments.workers, cpu_limit=cpu_limit) as address, \
                closing(HTTPConnection(address, timeout=5)) as client:
            open_session(client, 2, service, phase="unavailable")
            expect(client, "/sessions/2/create", [2, "blocked"], "unavailable")
            open_session(client, 1, service)
            expect(client, "/sessions/1/create", [3, "after-corrupt"], "inflight")
            wait_completed(client, 1, 2)
            with NotesHandler.lock:
                calls = NotesHandler.calls.copy()
            if len(calls) != len(calls_before) + 3:
                raise AssertionError(f"corrupt journal caused repeated upstream work: {calls[len(calls_before):]}")
    return {
        "recovery_s": round(recovered, 3),
        "corrupt_journal_isolated": True,
        "upstream_calls": len(calls),
    }


def verify(compiler, vm, arguments, parent):
    bundle = parent / "business"
    aot.command([compiler, "build-app", aot.ROOT / "examples/agent", "--frozen", "-o", bundle])
    report = {
        "business": soak_business(compiler, vm, bundle, parent, arguments),
        "crash_recovery": soak_crash_recovery(compiler, vm, bundle, parent, arguments),
    }
    print(
        "Agent soak passed: "
        f"{report['business']['sessions']} sessions, "
        f"{report['business']['operations']['operations']} operations, "
        f"recovery {report['crash_recovery']['recovery_s']}s, "
        f"corrupt journal isolated"
    )
    return report


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=10.0)
    parser.add_argument("--rate", type=float, default=20.0, help="target operations per second")
    parser.add_argument("--sessions", type=int, default=8)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--output", type=Path)
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    with tempfile.TemporaryDirectory(prefix="wings-agent-soak-") as temporary:
        report = verify(aot.COMPILER, aot.VM, arguments, Path(temporary))
    if arguments.output is not None:
        arguments.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
