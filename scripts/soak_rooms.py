"""Bounded real-business soak and fault verification for the Rooms example.

Runs mixed room membership traffic against a Python reference model, then
injects entry-actor crashes, abrupt process restarts and idle-room expiry.
Use `--seconds` and `--output` to record a longer local run.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import random
import shutil
import tempfile
import threading
import time

import aot_support as aot
from verify_rooms import expect, get, post, serve, wait_for

ROUTE = "rooms:Room:join,leave,members"
MAX_ROOMS = 128
MAX_MEMBERS = 32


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
        self.errors = 0

    def record(self, elapsed, *, error=False):
        with self.lock:
            self.operations += 1
            self.latencies.append(elapsed * 1000)
            if error:
                self.errors += 1

    def summary(self):
        with self.lock:
            return {
                "operations": self.operations,
                "errors": self.errors,
                "latency_ms": {
                    "p50": percentile(self.latencies, 0.50),
                    "p95": percentile(self.latencies, 0.95),
                    "p99": percentile(self.latencies, 0.99),
                    "max": round(max(self.latencies), 3) if self.latencies else None,
                },
            }


class Model:
    def __init__(self, rooms):
        self.lock = threading.Lock()
        self.rooms = {room: set() for room in range(1, rooms + 1)}
        self.room_locks = {room: threading.Lock() for room in range(1, rooms + 17)}

    def snapshot(self, room):
        with self.lock:
            return set(self.rooms[room])

    def exists(self, room):
        with self.lock:
            return room in self.rooms

    def create(self, room):
        with self.lock:
            if room in self.rooms:
                return "exists"
            if len(self.rooms) >= MAX_ROOMS:
                return "full"
            return "created"

    def add_room(self, room):
        with self.lock:
            self.rooms[room] = set()

    def join(self, room, user):
        with self.lock:
            members = self.rooms[room]
            if user in members:
                return "present"
            if len(members) >= MAX_MEMBERS:
                return "full"
            return "joined"

    def add_member(self, room, user):
        with self.lock:
            self.rooms[room].add(user)

    def leave(self, room, user):
        with self.lock:
            members = self.rooms[room]
            return "left" if user in members else "absent"

    def remove_member(self, room, user):
        with self.lock:
            self.rooms[room].remove(user)

    def rooms_snapshot(self):
        with self.lock:
            return {room: set(members) for room, members in self.rooms.items()}


def timed_request(stats, call):
    started = time.monotonic()
    try:
        return call()
    finally:
        stats.record(time.monotonic() - started)


def run_operation(client, model, rng, stats, room_ids, member_ids):
    room = rng.choice(room_ids)
    if rng.random() < 0.05:
        # Malformed and out-of-range requests exercise the HTTP boundary.
        started = time.monotonic()
        try:
            path, args, status = rng.choice((
                ("/rooms/1/join", ["bad"], 400),
                ("/rooms/1/members", [1], 400),
                ("/rooms/not-a-number/join", [1], 400),
                ("/rooms/0/join", [1], 404),
            ))
            post(client, path, args, status)
        finally:
            stats.record(time.monotonic() - started)
        return
    if rng.random() < 0.08:
        # Unknown room lookup returns 404.
        started = time.monotonic()
        try:
            post(client, f"/rooms/{room_ids[-1] + 1}/members", [], 404)
        finally:
            stats.record(time.monotonic() - started)
        return
    with model.room_locks[room]:
        choice = rng.random()
        if choice < 0.10:
            if model.exists(room):
                expected = "exists"
            else:
                expected = model.create(room)
            timed_request(stats, lambda: expect(client, "/create", [room], expected))
            if expected == "created":
                model.add_room(room)
        elif not model.exists(room):
            path, args = rng.choice((
                (f"/rooms/{room}/join", [rng.choice(member_ids)]),
                (f"/rooms/{room}/leave", [rng.choice(member_ids)]),
                (f"/rooms/{room}/members", []),
            ))
            started = time.monotonic()
            try:
                post(client, path, args, 404)
            finally:
                stats.record(time.monotonic() - started)
        elif choice < 0.55:
            user = rng.choice(member_ids)
            expected = model.join(room, user)
            timed_request(stats, lambda: expect(client, f"/rooms/{room}/join", [user], expected))
            if expected == "joined":
                model.add_member(room, user)
        elif choice < 0.85:
            user = rng.choice(member_ids)
            expected = model.leave(room, user)
            timed_request(stats, lambda: expect(client, f"/rooms/{room}/leave", [user], expected))
            if expected == "left":
                model.remove_member(room, user)
        else:
            expected = sorted(model.snapshot(room))
            started = time.monotonic()
            try:
                reply = post(client, f"/rooms/{room}/members", [])
                actual = sorted(reply["int_list"])
                if actual != expected:
                    raise AssertionError(f"room {room}: expected members {expected}, got {actual}")
            finally:
                stats.record(time.monotonic() - started)


def business_workload(address, model, *, seconds, clients, seed, room_ids, member_ids, stats):
    deadline = time.monotonic() + seconds

    def worker(index):
        rng = random.Random(seed + index * 1009)
        client = HTTPConnection(address, timeout=5)
        operations = 0
        try:
            while time.monotonic() < deadline:
                if operations and operations % 40 == 0:
                    client.close()
                    client = HTTPConnection(address, timeout=5)
                run_operation(client, model, rng, stats, room_ids, member_ids)
                operations += 1
        finally:
            client.close()

    with ThreadPoolExecutor(max_workers=clients) as pool:
        list(pool.map(worker, range(clients)))


def check_members(client, model):
    for room, expected in sorted(model.rooms_snapshot().items()):
        reply = post(client, f"/rooms/{room}/members", [])
        actual = sorted(reply["int_list"])
        if actual != sorted(expected):
            raise AssertionError(f"room {room}: expected members {sorted(expected)}, got {actual}")


class MetricsSampler(threading.Thread):
    def __init__(self, address, interval=0.2):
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


def assert_metrics(metrics, *, rooms, faults=0):
    if metrics["fault_reports_recorded"] != faults:
        raise AssertionError(f"unexpected fault reports: {metrics['fault_reports_recorded']}")
    if metrics["requests_active"] != 0 or metrics["queued_messages"] != 0:
        raise AssertionError(f"runtime did not quiesce: {metrics}")
    if metrics["live_actors"] != rooms + 1:
        raise AssertionError(f"expected {rooms + 1} live actors, got {metrics['live_actors']}")


def soak_business(compiler, vm, parent, arguments):
    bundle = parent / "business"
    aot.command([compiler, "build-app", aot.ROOT / "examples/rooms", "-o", bundle])
    stats = Stats()
    with tempfile.TemporaryDirectory(prefix="wings-rooms-soak-") as temporary:
        cpu_limit = max(30, int(arguments.seconds * (arguments.workers + 2)) + 10)
        with serve(vm, bundle, 64, "--route-messages", "128", workers=arguments.workers,
                   cpu_limit=cpu_limit) as address:
            with closing(HTTPConnection(address, timeout=5)) as setup:
                for room in range(1, arguments.rooms + 1):
                    expect(setup, "/create", [room], "created")
            model = Model(arguments.rooms)
            room_ids = list(range(1, arguments.rooms + 9))
            member_ids = list(range(1, arguments.members + 9))
            sampler = MetricsSampler(address)
            sampler.start()
            try:
                business_workload(address, model, seconds=arguments.seconds, clients=arguments.clients,
                                  seed=arguments.seed, room_ids=room_ids, member_ids=member_ids, stats=stats)
            finally:
                sampler.stop.set()
                sampler.join(timeout=5)
            if sampler.error is not None:
                raise sampler.error
            with closing(HTTPConnection(address, timeout=5)) as client:
                check_members(client, model)
                metrics = get(client, "/metrics")
                assert_metrics(metrics, rooms=len(model.rooms))
                if get(client, "/faults"):
                    raise AssertionError("normal Rooms workload registered a fault")
            first = sampler.samples[0]["allocator_requested_bytes"] if sampler.samples else 0
            peak = max((sample["allocator_requested_bytes"] for sample in sampler.samples), default=0)
            if peak > max(first * 4, 16 * 1024 * 1024):
                raise AssertionError(f"allocator grew without bound during Rooms soak: {first} -> {peak}")
            return {
                "operations": stats.summary(),
                "metrics": metrics,
                "samples": len(sampler.samples),
                "allocator_requested_bytes": {"first": first, "peak": peak},
            }


def fault_bundle(compiler, parent, name, *, crash=False, idle_window=None):
    source = parent / f"{name}-src"
    shutil.copytree(aot.ROOT / "examples/rooms", source)
    if crash:
        registry = source / "src/main.wings"
        registry.write_text(registry.read_text().replace(
            "actor Registry {", 'actor Registry {\n  pub on crash -> int { fail("injected soak crash") }'))
        manifest = source / "wings.json"
        config = json.loads(manifest.read_text())
        config["rpc"] = ["create", "crash"]
        manifest.write_text(json.dumps(config, indent=2) + "\n")
    if idle_window is not None:
        room = source / "src/room.wings"
        room.write_text(room.read_text().replace("const IDLE_WINDOW = 5m", f"const IDLE_WINDOW = {idle_window}"))
    bundle = parent / name
    aot.command([compiler, "build-app", source, "-o", bundle])
    return bundle


def soak_entry_crash(compiler, vm, parent, arguments):
    bundle = fault_bundle(compiler, parent, "crash", crash=True)
    with serve(vm, bundle, 64, workers=arguments.workers) as address, \
            closing(HTTPConnection(address, timeout=5)) as client:
        for room in range(1, 9):
            expect(client, "/create", [room], "created")
            expect(client, f"/rooms/{room}/join", [room], "joined")
        before = get(client, "/metrics")
        started = time.monotonic()
        post(client, "/crash", [], 500)
        wait_for("entry restart", lambda: get(client, "/readyz") == {"ready": True}, timeout=10)
        wait_for("old room cleanup", lambda: post(client, "/rooms/1/members", [], (404, 503)) == "not_found", timeout=10)
        recovered = time.monotonic() - started
        wait_for("registry cleanup", lambda: (
            (metrics := get(client, "/metrics"))["live_actors"] == 1 and metrics["timers_pending"] == 0
        ), timeout=10)
        after = get(client, "/metrics")
        if after["fault_reports_recorded"] <= before["fault_reports_recorded"]:
            raise AssertionError("entry crash did not record a fault report")
        if not get(client, "/faults"):
            raise AssertionError("entry crash produced no fault entry")
        expect(client, "/create", [1], "created")
        expect(client, "/rooms/1/members", [], [])
        expect(client, "/rooms/1/join", [7], "joined")
        model = Model(0)
        for room in range(2, 5):
            expect(client, "/create", [room], "created")
        model.rooms = {1: {7}, 2: set(), 3: set(), 4: set()}
        stats = Stats()
        business_workload(address, model, seconds=min(1.0, max(0.3, arguments.seconds / 4)),
                          clients=min(4, arguments.clients), seed=arguments.seed + 7,
                          room_ids=[1, 2, 3, 4], member_ids=list(range(1, 9)), stats=stats)
        check_members(client, model)
        final = get(client, "/metrics")
        if final["fault_reports_recorded"] != after["fault_reports_recorded"]:
            raise AssertionError("post-crash workload registered an additional fault")
        return {
            "recovery_s": round(recovered, 3),
            "fault_reports": after["fault_reports_recorded"],
            "post_crash_operations": stats.summary(),
        }


def soak_process_restart(compiler, vm, parent, arguments):
    bundle = parent / "restart"
    aot.command([compiler, "build-app", aot.ROOT / "examples/rooms", "-o", bundle])
    with serve(vm, bundle, 64, workers=arguments.workers, kill_on_exit=True) as address, \
            closing(HTTPConnection(address, timeout=5)) as client:
        expect(client, "/create", [5], "created")
        expect(client, "/rooms/5/join", [6], "joined")
        expect(client, "/rooms/5/members", [], [6])
    started = time.monotonic()
    with serve(vm, bundle, 64, workers=arguments.workers) as address, \
            closing(HTTPConnection(address, timeout=5)) as client:
        wait_for("restart readiness", lambda: get(client, "/readyz") == {"ready": True}, timeout=10)
        recovered = time.monotonic() - started
        wait_for("restart room lookup", lambda: post(client, "/rooms/5/members", [], (404, 503)) == "not_found", timeout=10)
        expect(client, "/create", [5], "created")
        expect(client, "/rooms/5/members", [], [])
        expect(client, "/rooms/5/join", [6], "joined")
        if get(client, "/faults"):
            raise AssertionError("clean process restart registered a fault")
    return {"recovery_s": round(recovered, 3)}


def soak_idle_expiry(compiler, vm, parent, arguments):
    bundle = fault_bundle(compiler, parent, "idle", idle_window="400ms")
    with serve(vm, bundle, 16, workers=1) as address, \
            closing(HTTPConnection(address, timeout=5)) as client:
        for room in (1, 2, 3):
            expect(client, "/create", [room], "created")
            expect(client, f"/rooms/{room}/join", [room], "joined")
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            expect(client, "/rooms/1/members", [], [1])
            expect(client, "/rooms/1/leave", [1], "left")
            expect(client, "/rooms/1/join", [1], "joined")
            time.sleep(0.05)
        wait_for("idle room retirement", lambda: (
            post(client, "/rooms/2/members", [], (404, 503)) == "not_found"
            and post(client, "/rooms/3/members", [], (404, 503)) == "not_found"
            and get(client, "/metrics")["live_actors"] == 2
        ), timeout=5)
        if get(client, "/metrics")["fault_reports_recorded"] != 0:
            raise AssertionError("normal idle expiry registered a fault")
        wait_for("active room retirement", lambda: (
            (metrics := get(client, "/metrics"))["live_actors"] == 1 and metrics["timers_pending"] == 0
        ), timeout=5)
        expect(client, "/create", [2], "created")
        expect(client, "/rooms/2/members", [], [])
    return {"idle_window_ms": 400}


def verify(compiler, vm, arguments, parent):
    report = {
        "business": soak_business(compiler, vm, parent, arguments),
        "entry_crash": soak_entry_crash(compiler, vm, parent, arguments),
        "process_restart": soak_process_restart(compiler, vm, parent, arguments),
        "idle_expiry": soak_idle_expiry(compiler, vm, parent, arguments),
    }
    print(
        "Rooms soak passed: "
        f"{report['business']['operations']['operations']} operations, "
        f"entry crash recovery {report['entry_crash']['recovery_s']}s, "
        f"restart recovery {report['process_restart']['recovery_s']}s, "
        f"idle expiry {report['idle_expiry']['idle_window_ms']}ms"
    )
    return report


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=10.0)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--rooms", type=int, default=24)
    parser.add_argument("--members", type=int, default=8)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--output", type=Path)
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    with tempfile.TemporaryDirectory(prefix="wings-rooms-soak-") as temporary:
        report = verify(aot.COMPILER, aot.VM, arguments, Path(temporary))
    if arguments.output is not None:
        arguments.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
