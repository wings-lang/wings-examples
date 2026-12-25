from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from functools import partial
from http.client import HTTPConnection
import json
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
from threading import Barrier
import time

import aot_support as aot


def serve(vm, bundle, slots, *options, route="rooms:Room:join,leave,members", kill_on_exit=False, workers=2, cpu_limit=20):
    command = [vm] if bundle is None else [vm, "serve", "--trusted", bundle]
    command.extend(["--http", "127.0.0.1:0", "--workers", str(workers), "--requests", str(slots), *options])
    if route:
        command.extend(["--http-route", route])
    return http_server(command, kill_on_exit=kill_on_exit, cpu_limit=cpu_limit)


@contextmanager
def http_server(command, *, env=None, kill_on_exit=False, cpu_limit=20, timing=None):
    with subprocess.Popen(command, cwd=aot.ROOT, env=env, start_new_session=True, preexec_fn=partial(aot.limit_child, cpu_limit),
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        try:
            address = aot.tcp_ready(child, timeout=10)["listening"].removeprefix("http://")
            yield address
        finally:
            if kill_on_exit:
                child.kill()
            else:
                child.terminate()
            try:
                output, errors = child.communicate(timeout=7)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
        if child.returncode != (-signal.SIGKILL if kill_on_exit else 0):
            raise AssertionError(f"{command[0]} exited with {child.returncode}: {errors!r}")
        if timing is not None:
            timing.update(json.loads(output))


def get(client, path, status=200):
    client.request("GET", path)
    response = client.getresponse()
    body = json.loads(response.read())
    if response.status not in (status if isinstance(status, tuple) else (status,)):
        raise AssertionError(f"{path}: expected HTTP {status}, got {response.status}: {body}")
    return body


def post(client, path, args, status=200, *, stage=None):
    client.request("POST", path, json.dumps(args), {"Content-Type": "application/json"})
    response = client.getresponse()
    body = json.loads(response.read())
    allowed = status if isinstance(status, tuple) else (status,)
    if response.status not in allowed or (response.status != 200 and "error" not in body):
        raise AssertionError(f"{path} {args}: expected HTTP {status}, got {response.status}: {body}")
    if stage is not None and (body.get("stage") != stage or body.get("error") != "resource_exhausted at Process account"):
        raise AssertionError(f"{path}: expected {stage} pressure, got {body}")
    return body.get("reply") if response.status == 200 else body["error"]


def ready(client):
    return get(client, "/readyz", (200, 503)) == {"ready": True}


def wait_for(description, condition, timeout=4):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"deadline exceeded: {description}")
        time.sleep(0.025)


def expect(client, path, args, expected):
    reply = post(client, path, args)
    if isinstance(expected, str):
        expected = {"string": expected}
    else:
        expected = {"int_list": sorted(expected)}
        if isinstance(reply, dict) and "int_list" in reply:
            reply["int_list"].sort()
    if reply != expected:
        raise AssertionError(f"{path} {args}: expected {expected}, got {reply}")


def check_rooms(address):
    deadline = time.monotonic() + 20
    with closing(HTTPConnection(address, timeout=3)) as client:
        expect(client, "/create", [0, 32], "invalid_id")
        expect(client, "/create", [1, 32], "created")
        expect(client, "/create", [2, 32], "created")
        expect(client, "/rooms/1/join", [7], "joined")
        expect(client, "/create", [1, 32], "exists")
        expect(client, "/rooms/1/join", [7], "present")
        expect(client, "/rooms/1/members", [], [7])
        expect(client, "/rooms/2/members", [], [])
        post(client, "/rooms/3/join", [9], 404)
        post(client, "/rooms/invalid/join", [7], 400)
        post(client, "/rooms/1/join", ["invalid"], 400)
        post(client, "/rooms/1/join", [], 400)
        post(client, "/rooms/1/members", [7], 400)
        post(client, "/rooms/1/create", [1], 404)
        post(client, "/rooms", [1], 404)
        post(client, "/", {"message": "rooms", "args": [1]}, 404)
        expect(client, "/rooms/1/leave", [7], "left")
        expect(client, "/rooms/1/leave", [7], "absent")
        expect(client, "/rooms/1/members", [], [])
        for user in range(1, 33):
            if time.monotonic() > deadline:
                raise TimeoutError("Rooms membership deadline exceeded")
            expect(client, "/rooms/1/join", [user], "joined")
        expect(client, "/rooms/1/join", [33], "full")
        expect(client, "/rooms/1/members", [], range(1, 33))
        expect(client, "/rooms/1/members", [], range(1, 33))
        expect(client, "/rooms/1/leave", [32], "left")
        expect(client, "/rooms/1/members", [], range(1, 32))
        expect(client, "/rooms/1/join", [33], "joined")
        expect(client, "/rooms/1/members", [], [*range(1, 32), 33])
        for room in range(3, 129):
            if time.monotonic() > deadline:
                raise TimeoutError("Rooms creation deadline exceeded")
            expect(client, "/create", [room, 32], "created")
        expect(client, "/create", [129, 32], "full")
        expect(client, "/rooms/2/members", [], [])


def check_reconnect(address):
    with closing(HTTPConnection(address, timeout=3)) as first:
        expect(first, "/create", [42, 32], "created")
        expect(first, "/create", [43, 32], "created")
        expect(first, "/rooms/42/join", [17], "joined")
    with closing(HTTPConnection(address, timeout=3)) as second:
        expect(second, "/create", [42, 32], "exists")
        expect(second, "/rooms/42/join", [17], "present")
        expect(second, "/rooms/42/members", [], [17])
        expect(second, "/rooms/43/members", [], [])


def check_concurrent(address):
    def join(room):
        with closing(HTTPConnection(address, timeout=3)) as client:
            expect(client, "/create", [room, 32], "created")
            expect(client, f"/rooms/{room}/join", [room * 10], "joined")
            expect(client, f"/rooms/{room}/members", [], [room * 10])
            expect(client, "/rooms/1/join", [room], "joined")

    with closing(HTTPConnection(address, timeout=3)) as client:
        expect(client, "/create", [1, 32], "created")
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(join, range(2, 10)))
        expect(client, "/rooms/1/members", [], range(2, 10))


def check_last_seat(address):
    contenders = range(2, 10)

    def race(path, arguments):
        barrier = Barrier(len(contenders), timeout=5)

        def submit(user):
            with closing(HTTPConnection(address, timeout=3)) as client:
                client.connect()
                barrier.wait()
                return post(client, path, arguments(user))["string"]

        with ThreadPoolExecutor(max_workers=len(contenders)) as pool:
            return list(pool.map(submit, contenders))

    with closing(HTTPConnection(address, timeout=3)) as client:
        before = get(client, "/metrics")["live_actors"]
        for capacity in (-1, 0, 33):
            expect(client, "/create", [50, capacity], "invalid_capacity")
        created = race("/create", lambda user: [50, 2])
        if sorted(created) != ["created"] + ["exists"] * (len(contenders) - 1):
            raise AssertionError(f"multiple owners: {created}")
        if get(client, "/metrics")["live_actors"] != before + 1:
            raise AssertionError("expected exactly one new room")
        expect(client, "/create", [50, 32], "exists")
        expect(client, "/rooms/50/join", [1], "joined")
        joined = race("/rooms/50/join", lambda user: [user])
        if sorted(joined) != ["full"] * (len(contenders) - 1) + ["joined"]:
            raise AssertionError(f"last seat: {joined}")
        winner = contenders[joined.index("joined")]
        expect(client, "/rooms/50/members", [], [1, winner])
        expect(client, "/rooms/50/join", [winner], "present")
        expect(client, "/create", [51, 1], "created")
        expect(client, "/rooms/51/join", [10], "joined")
        expect(client, "/rooms/51/join", [11], "full")
        expect(client, "/rooms/50/leave", [winner], "left")
        expect(client, "/rooms/50/join", [10], "joined")
        expect(client, "/rooms/50/members", [], [1, 10])


def check_pipeline(address, *, keyed=False):
    host, port = address.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=3) as client, client.makefile("rb") as reader:
        requests = [("/rooms/999/join", "[5]", 404), ("/rooms/2/join", "[", 400),
                    ("/rooms/2/join", "[5]", 200), ("/rooms/2/members", "[]", 200),
                    ("/rooms/999/members", "[]", 404), ("/rooms/999/members", "[", 404),
                    ("/rooms/2/members", "[]x", 400), ("/rooms/2/members", " {} ", 200),
                    ("/rooms/2/members", "", 200), ("/rooms/2/members", '{"args":[]}', 200)]
        if keyed:
            requests.extend([("/", '{"message":"create","args":[11,32]}', 200),
                             ("/rooms/11/join", "[5]", 200), ("/rooms/2/members", "[]", 200),
                             ("/rooms/11/members", "[]", 200)])
        client.sendall("".join(
            f"POST {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n\r\n{body}" for path, body, _ in requests
        ).encode())
        for path, _, status in requests:
            line = reader.readline()
            if not line.startswith(f"HTTP/1.1 {status} ".encode()):
                raise AssertionError(f"{path}: unexpected pipeline response: {line!r}")
            headers = dict(line.lower().split(b": ", 1) for line in iter(reader.readline, b"\r\n"))
            response = json.loads(reader.read(int(headers[b"content-length"])))
            if status == 200 and path.endswith("/members") and response != {"reply": {"int_list": [5]}}:
                raise AssertionError(f"pipeline lost the routed join: {response}")


def check_partitions(vm, bundle, mode):
    with serve(vm, bundle, 16, "--http-mode", mode, "--entry-instances", "2",
               "--http-partition", "first-int") as address:
        check_last_seat(address)
        check_reconnect(address)
        check_concurrent(address)
        with closing(HTTPConnection(address, timeout=3)) as client:
            expect(client, "/rooms/2/leave", [20], "left")
            post(client, "/create", ["2", 32], 400)
            post(client, "/", {"message": "rooms", "args": [1]}, 404)
        check_pipeline(address, keyed=True)
        with closing(HTTPConnection(address, timeout=3)) as peer:
            expect(peer, "/create", [11, 32], "exists")
            expect(peer, "/rooms/11/members", [], [5])


def check_pressure(compiler, vm, parent):
    source = shutil.copytree(aot.ROOT / "examples/rooms", parent / "pressure-src")
    module = source / "src/main.wings"
    probe = """actor Registry {
  pub on release {}
  pub on occupy(room_id: int) -> str {
    if let room = directory.get(room_id) {
      room.send_after(500ms, release)
      return "occupied"
    }
    "missing"
  }
"""
    room = (source / "src/room.wings").read_text().replace("actor Room {", """actor Room {
  state registry: pid<Registry>? = null
  pub on release {}
  pub on occupy -> str {
    if let entry = registry {
      entry.send_after(500ms, release)
      return "occupied"
    }
    "missing"
  }
""").replace("owner: pid,", "owner: pid<Registry>,").replace("limit = capacity", "registry = owner\n    limit = capacity")
    module.write_text(module.read_text().replace('pub import "./room" { Room, MAX_MEMBERS }', room)
                      .replace("actor Registry {", probe))
    manifest = source / "wings.json"
    config = json.loads(manifest.read_text())
    config["rpc"].append("occupy")
    config["http_route"] += ",occupy"
    manifest.write_text(json.dumps(config))
    bundle = parent / "pressure"
    aot.command([compiler, "build-app", source, "-o", bundle])
    for count in (1, 2):
        partitions = [] if count == 1 else ["--entry-instances", "2", "--http-partition", "first-int"]
        with serve(vm, bundle, 16, "--route-messages", "3", "--messages", str(4 - count),
                   *partitions, route=None) as address, closing(HTTPConnection(address, timeout=3)) as client:
            for key in (1, 2):
                expect(client, "/create", [key, 1], "created")
                expect(client, f"/rooms/{key}/members", [], [])
            for stage, path, args in (("target", "/occupy", [1]), ("entry", "/rooms/1/occupy", [])):
                expect(client, path, args, "occupied")
                post(client, "/rooms/1/members", [], 503, stage=stage)
                post(client, "/rooms/1/join", [7], 503, stage=stage)
                if count == 2 or stage == "target":
                    expect(client, "/rooms/2/members", [], [])
                else:
                    post(client, "/rooms/2/members", [], 503, stage=stage)
                wait_for(f"{stage} quota refund", lambda: get(client, "/metrics")["timers_pending"] == 2)
                expect(client, "/rooms/1/members", [], [])
            expect(client, "/rooms/1/join", [7], "joined")
            expect(client, "/rooms/1/join", [8], "full")


def check_idle(compiler, vm, parent):
    source = shutil.copytree(aot.ROOT / "examples/rooms", parent / "idle-src")
    registry = source / "src/main.wings"
    registry.write_text(registry.read_text().replace(
        "actor Registry {", 'actor Registry {\n  pub on crash -> int { fail("test failure") }'))
    room = source / "src/room.wings"
    room.write_text(room.read_text().replace("const IDLE_WINDOW = 5m", "const IDLE_WINDOW = 500ms"))
    manifest = source / "wings.json"
    config = json.loads(manifest.read_text())
    config["rpc"] = ["create", "crash"]
    manifest.write_text(json.dumps(config, indent=2) + "\n")
    bundle = parent / "idle"
    aot.command([compiler, "build-app", source, "-o", bundle])
    with serve(vm, bundle, 1, "--http-mode", "local", workers=1) as address, \
            closing(HTTPConnection(address, timeout=3)) as client:
        expect(client, "/create", [1, 32], "created")
        time.sleep(0.8)
        wait_for("local idle cleanup", lambda: post(client, "/rooms/1/members", [], (404, 503)) == "not_found")
        post(client, "/crash", [], 500)
        wait_for("local entry replacement", lambda: ready(client))
        expect(client, "/create", [1, 32], "created")
    with serve(vm, bundle, 16, "--actors", "3") as address, closing(HTTPConnection(address, timeout=3)) as client:
        for key in (1, 2):
            expect(client, "/create", [key, 32], "created")
            expect(client, f"/rooms/{key}/join", [key], "joined")

        def idle_retired():
            expect(client, "/rooms/2/members", [], [2])
            return get(client, "/metrics")["live_actors"] == 2

        wait_for("idle actor retirement", idle_retired)
        wait_for("directory cleanup", lambda: post(client, "/rooms/1/members", [], (404, 503)) == "not_found")
        expect(client, "/create", [1, 32], "created")
        expect(client, "/rooms/1/members", [], [])
        expect(client, "/rooms/2/members", [], [2])
        if get(client, "/metrics")["fault_reports_recorded"] != 0:
            raise AssertionError("normal room expiry registered a fault")
        post(client, "/crash", [], 500)

        def registry_only():
            metrics = get(client, "/metrics")
            return ready(client) and metrics["live_actors"] == 1 and metrics["timers_pending"] == 0

        wait_for("old registry's room and timer cleanup", registry_only)
        post(client, "/rooms/2/members", [], 404)
        expect(client, "/create", [2, 32], "created")
        expect(client, "/rooms/2/members", [], [])


def verify(compiler, vm, bundle):
    aot.command([compiler, "build-app", aot.ROOT / "examples/rooms", "-o", bundle])
    for invalid in ("create:Room:join", "rooms:Missing:join", "rooms:Room:missing", "rooms:Room"):
        result = aot.command([vm, "serve", "--trusted", bundle, "--http", "127.0.0.1:0",
                              "--http-route", invalid], expected=1)
        if result.stdout or not result.stderr:
            raise AssertionError(f"expected a startup diagnostic before listening: {invalid}")
    with serve(vm, bundle, 1) as address:
        check_rooms(address)
        check_pipeline(address)
    check_partitions(vm, bundle, "split")
    check_partitions(vm, bundle, "local")
    with serve(vm, bundle, 1, "--http-mode", "local", workers=1) as address:
        check_rooms(address)
        check_pipeline(address)
    with serve(vm, bundle, 16, "--http-mode", "local", workers=1) as address:
        check_last_seat(address)
        check_reconnect(address)
        check_concurrent(address)
    with serve(vm, bundle, 16, "--reactors", "1") as address:
        check_last_seat(address)
        check_reconnect(address)
        check_concurrent(address)
    with serve(vm, bundle, 16, route="rooms:Room:members,join") as address, \
            closing(HTTPConnection(address, timeout=3)) as client:
        expect(client, "/create", [1, 32], "created")
        expect(client, "/rooms/1/join", [7], "joined")
        post(client, "/rooms/1/leave", [7], 404)
        expect(client, "/rooms/1/members", [], [7])
    check_pressure(compiler, vm, bundle.parent)
    check_idle(compiler, vm, bundle.parent)
    print("Rooms HTTP routing, capacity, concurrency, reconnect and idle retirement passed")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="wings-rooms-") as temporary:
        verify(aot.COMPILER, aot.VM, Path(temporary) / "rooms")
