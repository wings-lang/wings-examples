"""End-to-end verification for the AI agent example (milestones 0.0.7 and 0.0.8).

Spins up a stateful plain-HTTP notes CRUD service on loopback and serves
`examples/agent` with `io.tcp` and a private journal directory. The checks cover
out-of-order reply correlation, CRUD round trips, timeouts, cancellation and
the progress of a sibling session, restart recovery and request deduplication.
"""

import argparse
from contextlib import closing, contextmanager
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import shutil
import socket
import tarfile
import tempfile
import threading
import time
from pathlib import Path

import aot_support as aot
import diagnose
from verify_rooms import expect, get, post, serve, wait_for

SLOW_DELAY = 1.2
ROUTE = "sessions:Session:create,read,update,delete,cancel_inflight,status,order,recovery,result,close,wait_ready"


class NotesHandler(BaseHTTPRequestHandler):
    """In-memory notes CRUD service; titles starting with `slow:` stall."""

    protocol_version = "HTTP/1.1"
    notes = {}
    next_id = 1
    lock = threading.Lock()
    committed = threading.Event()
    release = threading.Event()
    calls = []
    titles = []

    def handle_one_request(self):
        try:
            super().handle_one_request()
        except (ConnectionResetError, BrokenPipeError):
            self.close_connection = True

    def parse_request(self):
        if not super().parse_request():
            return False
        with self.lock:
            self.calls.append((self.command, self.path))
        return True

    def log_message(self, *args):
        pass

    def send_json(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        return json.loads(self.rfile.read(length).decode())

    def note_id(self):
        try:
            return int(self.path.removeprefix("/notes/"))
        except ValueError:
            return None

    def stall_if_slow(self, payload):
        if str(payload.get("title", "")).startswith("slow:"):
            time.sleep(SLOW_DELAY)

    def do_POST(self):
        if self.path != "/notes":
            self.send_json(404, {"error": "unknown path"})
            return
        payload = self.read_body()
        title = str(payload.get("title", ""))
        with self.lock:
            NotesHandler.titles.append(title)
        self.stall_if_slow(payload)
        if title.startswith("fail:"):
            self.send_json(500, {"error": "injected"})
            return
        if title.startswith("reset:"):
            self.close_connection = True
            return
        with NotesHandler.lock:
            NotesHandler.next_id += 1
            note_id = NotesHandler.next_id
        note = {"id": note_id, "title": title, "done": False}
        with NotesHandler.lock:
            NotesHandler.notes[note_id] = note
        if note["title"] == "interrupt":
            self.committed.set()
            self.release.wait(timeout=10)
            self.close_connection = True
            return
        self.send_json(201, note)

    def do_GET(self):
        note_id = self.note_id()
        if note_id is None:
            self.send_json(404, {"error": "unknown path"})
            return
        with NotesHandler.lock:
            note = NotesHandler.notes.get(note_id)
        if note is None:
            self.send_json(404, {"error": "missing"})
        else:
            self.send_json(200, note)

    def do_PUT(self):
        note_id = self.note_id()
        if note_id is None:
            self.send_json(404, {"error": "unknown path"})
            return
        payload = self.read_body()
        with self.lock:
            NotesHandler.titles.append(str(payload.get("title", "")))
        self.stall_if_slow(payload)
        with NotesHandler.lock:
            if note_id not in NotesHandler.notes:
                self.send_json(404, {"error": "missing"})
                return
            NotesHandler.notes[note_id] = {
                "id": note_id, "title": str(payload.get("title", "")), "done": bool(payload.get("done", False))
            }
            note = NotesHandler.notes[note_id]
        self.send_json(200, note)

    def do_DELETE(self):
        note_id = self.note_id()
        if note_id is None:
            self.send_json(404, {"error": "unknown path"})
            return
        with NotesHandler.lock:
            note = NotesHandler.notes.pop(note_id, None)
        if note is None:
            self.send_json(404, {"error": "missing"})
        else:
            self.send_json(200, note)


@contextmanager
def notes_service(port=0):
    NotesHandler.committed.clear()
    NotesHandler.release.clear()
    NotesHandler.calls.clear()
    NotesHandler.titles.clear()
    server = ThreadingHTTPServer(("127.0.0.1", port), NotesHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        NotesHandler.release.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def status(client, session):
    return post(client, f"/sessions/{session}/status", [])


def open_session(client, session, service, budget=2500, phase="ready"):
    expect(client, "/open", [session, service, budget], "opened")
    result = post(client, f"/sessions/{session}/wait_ready", [])
    if result != int(phase == "ready"):
        raise AssertionError(f"session {session} readiness: {result}")
    expect(client, f"/sessions/{session}/recovery", [], phase)


def close_session(client, session):
    expect(client, f"/sessions/{session}/close", [], "closing")
    wait_for(f"session {session} removal", lambda: post(
        client, f"/sessions/{session}/recovery", [], (200, 404, 503)) == "not_found")


def wait_completed(client, session, count, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        snapshot = status(client, session)
        if snapshot["completed"] >= count:
            return snapshot
        time.sleep(0.05)
    raise TimeoutError(f"session {session} did not complete {count} operations: {snapshot}")


def check_out_of_order(client):
    expect(client, "/sessions/1/create", [1, "slow:alpha"], "inflight")
    expect(client, "/sessions/1/create", [1, "slow:alpha"], "pending")
    expect(client, "/sessions/1/create", [1, "different"], "conflict")
    expect(client, "/sessions/1/create", [2, "slow:overflow"], "inflight")
    expect(client, "/sessions/1/create", [3, "overflow"], "busy")
    expect(client, "/sessions/1/close", [], "busy")
    expect(client, "/sessions/1/cancel_inflight", [], "cancelling")
    wait_for("both cancellations", lambda: status(client, 1)["cancelled"] == 2)
    expect(client, "/sessions/1/create", [3, "slow:alpha"], "inflight")
    expect(client, "/sessions/1/create", [4, "beta"], "inflight")
    snapshot = wait_completed(client, 1, 2)
    order = post(client, "/sessions/1/order", [])["string"]
    if order != "beta|slow:alpha|":
        raise AssertionError(f"out-of-order correlation lost: {order!r}")
    if snapshot["stale"] or snapshot["failed"] or snapshot["timed_out"] or snapshot["cancelled"] != 2:
        raise AssertionError(f"clean run polluted the counters: {snapshot}")
    if snapshot["last_status"] != 201:
        raise AssertionError(f"unexpected last status: {snapshot}")


def check_crud(client):
    expect(client, "/sessions/2/create", [1, "gamma"], "inflight")
    created = wait_completed(client, 2, 1)
    note_id = created["last_note"]
    if note_id <= 0 or created["last_status"] != 201:
        raise AssertionError(f"creation did not report the note: {created}")

    expect(client, "/sessions/2/read", [2, note_id], "inflight")
    read = wait_completed(client, 2, 2)
    if read["last_status"] != 200 or read["last_note"] != note_id:
        raise AssertionError(f"read did not round-trip the note: {read}")

    expect(client, "/sessions/2/update", [3, note_id, "delta"], "inflight")
    updated = wait_completed(client, 2, 3)
    if updated["last_status"] != 200:
        raise AssertionError(f"update failed: {updated}")

    expect(client, "/sessions/2/delete", [4, note_id], "inflight")
    deleted = wait_completed(client, 2, 4)
    if deleted["last_status"] != 200 or deleted["last_note"] != note_id:
        raise AssertionError(f"delete failed: {deleted}")

    expect(client, "/sessions/2/read", [5, note_id], "inflight")
    missing = wait_completed(client, 2, 5)
    if missing["last_status"] != 404:
        raise AssertionError(f"deleted note still readable: {missing}")


def check_timeout(client):
    expect(client, "/sessions/3/create", [1, "slow:timeout"], "inflight")
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        snapshot = status(client, 3)
        if snapshot["timed_out"] >= 1:
            break
        time.sleep(0.05)
    else:
        raise AssertionError(f"timeout never arrived: {snapshot}")
    if snapshot["completed"] or snapshot["failed"]:
        raise AssertionError(f"timeout polluted the counters: {snapshot}")
    # The lane was freed by the completion; the session keeps working while the
    # driver's late response is discarded internally.
    expect(client, "/sessions/3/create", [2, "zeta"], "inflight")
    recovered = wait_completed(client, 3, 1)
    if recovered["last_status"] != 201:
        raise AssertionError(f"session did not recover after a timeout: {recovered}")


def check_cancellation(client):
    expect(client, "/sessions/4/create", [1, "slow:cancelled"], "inflight")
    expect(client, "/sessions/4/cancel_inflight", [], "cancelling")
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        snapshot = status(client, 4)
        if snapshot["cancelled"] >= 1:
            break
        time.sleep(0.05)
    else:
        raise AssertionError(f"cancellation never arrived: {snapshot}")
    if snapshot["completed"]:
        raise AssertionError(f"a cancelled request still completed: {snapshot}")
    # The sibling session makes progress while session 4 is disrupted.
    expect(client, "/sessions/2/create", [6, "sibling"], "inflight")
    sibling = wait_completed(client, 2, 6)
    if sibling["last_status"] != 201:
        raise AssertionError(f"sibling session stalled: {sibling}")
    # Session 4 itself accepts new work immediately after cancelling.
    expect(client, "/sessions/4/create", [2, "eta"], "inflight")
    recovered = wait_completed(client, 4, 1)
    if recovered["last_status"] != 201:
        raise AssertionError(f"cancelled session did not recover: {recovered}")


def check_routing(client):
    expect(client, "/open", [1, "http://127.0.0.1:1", 1000], "exists")
    expect(client, "/open", [0, "http://127.0.0.1:1", 1000], "invalid_id")
    expect(client, "/open", [5, "http://127.0.0.1:1", 0], "invalid_budget")
    post(client, "/sessions/99/status", [], 404)


def check_recovery(client, service, snapshots, original, calls):
    for session, before in snapshots.items():
        open_session(client, session, service)
        if (status(client, session), post(client, f"/sessions/{session}/order", [])) != before:
            raise AssertionError(f"session {session} changed during recovery")
    open_session(client, 5, service)
    expect(client, "/sessions/5/create", [1, "interrupt"], "uncertain")
    if status(client, 5)["busy"] or status(client, 5)["completed"]:
        raise AssertionError("interrupted operation retained a lane or fabricated a result")
    expect(client, "/sessions/1/create", [3, "slow:alpha"], "completed")
    expect(client, "/sessions/2/create", [1, "gamma"], "completed")
    saved_receipt = post(client, "/sessions/2/result", [1])
    close_session(client, 2)
    open_session(client, 2, service)
    expect(client, "/sessions/2/create", [1, "gamma"], "completed")
    if post(client, "/sessions/2/result", [1]) != saved_receipt:
        raise AssertionError("reopening a session changed its receipt")
    expect(client, "/sessions/2/create", [1, "changed"], "conflict")
    expect(client, "/sessions/2/delete", [1, original["note_id"]], "conflict")
    expect(client, "/sessions/2/read", [2, original["note_id"]], "completed")
    expect(client, "/sessions/2/update", [3, original["note_id"], "delta"], "completed")
    expect(client, "/sessions/2/delete", [4, original["note_id"]], "completed")
    expect(client, "/sessions/2/create", [6, "sibling"], "completed")
    expect(client, "/sessions/3/create", [1, "slow:timeout"], "timed_out")
    expect(client, "/sessions/4/create", [1, "slow:cancelled"], "cancelled")
    if post(client, "/sessions/2/result", [1]) != original:
        raise AssertionError("lost the original creation receipt")
    if NotesHandler.calls != calls:
        raise AssertionError("recovery or retry repeated an upstream request")
    expect(client, "/sessions/5/create", [2, "after"], "inflight")
    wait_completed(client, 5, 1)
    if NotesHandler.calls != calls + [("POST", "/notes")] or get(client, "/faults"):
        raise AssertionError("fresh work after restart did not execute exactly once")


def check_http_sources():
    root = aot.ROOT / "examples/agent"
    digest = "25022e26f3f8e7ea60c35df36be4c840cf8dc5c070400f723a4a0fba0b6744a1"
    archive = root / "vendor/sha256" / f"{digest}.tar.gz"
    if hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
        raise AssertionError("wings-http archive hash mismatch")
    with tarfile.open(archive) as package:
        for name in ("protocol.wings", "response.wings"):
            member = f"wings-http-55439ec705e2a680fd96a0a82d53f94197fca176/src/{name}"
            if (root / "src/http" / name).read_bytes() != package.extractfile(member).read():
                raise AssertionError(f"vendored HTTP source differs from archive: {name}")


def check_migration(compiler, vm, current, service, store):
    source = shutil.copytree(aot.ROOT / "examples/agent", current.parent / "schema-fixture")
    history = source / "src/history.wings"
    before, marker, after = history.read_text().partition('  if let schema = record.snapshot.get("schema")')
    if not marker:
        raise AssertionError("missing snapshot migration")
    legacy = current.parent / "legacy"
    future = current.parent / "future"
    history.write_text(before + '  var view = record.snapshot\n  for offset' + after.split('  for offset', 1)[1])
    aot.command([compiler, "build-app", source, "--frozen", "-o", legacy])
    history.write_text(before + marker + after.replace('"schema", json::int(1)', '"schema", json::int(2)'))
    aot.command([compiler, "build-app", source, "--frozen", "-o", future])
    options = (64, "--host-io", "io.tcp,clock.now_ms", "--journal-dir", store)
    calls = len(NotesHandler.calls)
    for bundle, session, keys in ((legacy, 7, range(1, 4)), (future, 8, range(1, 4)), (current, 7, range(4, 6))):
        with serve(vm, bundle, *options, route=ROUTE) as address, closing(HTTPConnection(address, timeout=6)) as client:
            open_session(client, session, service)
            if bundle == current:
                expect(client, "/sessions/7/create", [1, "old-1"], "completed")
                open_session(client, 8, service, phase="unavailable")
                expect(client, "/sessions/8/create", [9, "blocked"], "unavailable")
            for key in keys:
                expect(client, f"/sessions/{session}/create", [key, f"old-{key}"], "inflight")
                wait_completed(client, session, key)
            close_session(client, session)
    with serve(vm, legacy, *options, route=ROUTE) as address, closing(HTTPConnection(address, timeout=6)) as client:
        open_session(client, 7, service)
        for key in (1, 5):
            expect(client, "/sessions/7/create", [key, f"old-{key}"], "completed")
    if len(NotesHandler.calls) != calls + 8:
        raise AssertionError("snapshot upgrade or rollback repeated a write")


def check_https(client):
    origin = f"http://{client.host}:{client.port}"
    before = diagnose.snapshot(origin)
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(4)
        open_session(client, 9, f"https://127.0.0.1:{listener.getsockname()[1]}")
        expect(client, "/sessions/9/create", [1, "secret"], "inflight")
        with closing(listener.accept()[0]) as peer:
            peer.settimeout(3)
            if peer.recv(1) != b"\x16":
                raise AssertionError("HTTPS did not start with a TLS handshake")
            during = diagnose.snapshot(origin)
            if diagnose.compare(before, during)["host_io_inflight"][1] < 1:
                raise AssertionError("missing in-flight TLS handshake")
        wait_for("TLS failure", lambda: status(client, 9)["failed"] == 1)
        expect(client, "/sessions/9/create", [1, "secret"], "failed")
        wait_for("host I/O drain", lambda: diagnose.snapshot(origin)["host_io_inflight"] == 0)


def verify(compiler, vm, bundle):
    check_http_sources()
    aot.command([compiler, "build-app", aot.ROOT / "examples/agent", "--frozen", "-o", bundle])
    with tempfile.TemporaryDirectory(prefix="wings-journal-") as store, notes_service() as service:
        check_migration(compiler, vm, bundle, service, store)
        options = (vm, bundle, 64, "--host-io", "io.tcp,clock.now_ms", "--journal-dir", store)
        with serve(*options, route=ROUTE, kill_on_exit=True) as address:
            with closing(HTTPConnection(address, timeout=5)) as client:
                for session in range(1, 5):
                    open_session(client, session, service, 600 if session == 3 else 2500)
                check_out_of_order(client)
                check_crud(client)
                check_timeout(client)
                check_cancellation(client)
                check_routing(client)
                check_https(client)
                original = post(client, "/sessions/2/result", [1])
                if original["note_id"] <= 0 or original["status"] != 201:
                    raise AssertionError(f"missing creation receipt: {original}")
                snapshots = {session: (status(client, session), post(client, f"/sessions/{session}/order", []))
                             for session in range(1, 5)}
                open_session(client, 5, service, 15000)
                expect(client, "/sessions/5/create", [1, "interrupt"], "inflight")
                if not NotesHandler.committed.wait(timeout=5):
                    raise AssertionError("upstream did not commit the interrupted request")
                calls = NotesHandler.calls.copy()
        NotesHandler.release.set()
        with serve(*options, route=ROUTE) as address, closing(HTTPConnection(address, timeout=5)) as client:
            check_recovery(client, service, snapshots, original, calls)
        journal = Path(store) / "2.journal"
        journal.write_bytes(journal.read_bytes()[:-1])
        with serve(*options, route=ROUTE) as address, closing(HTTPConnection(address, timeout=5)) as client:
            open_session(client, 2, service, phase="unavailable")
            expect(client, "/sessions/2/create", [1, "gamma"], "unavailable")
            open_session(client, 5, service)
            expect(client, "/sessions/5/create", [2, "after"], "completed")
            if NotesHandler.calls != calls + [("POST", "/notes")]:
                raise AssertionError("corrupt journal or second restart caused a repeated operation")
    print("Agent HTTP CRUD, correlation, timeout, cancellation, restart and deduplication passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--notes-port", type=int, help="only serve the loopback notes test fixture on this port")
    arguments = parser.parse_args()
    if arguments.notes_port is not None:
        with notes_service(arguments.notes_port) as service:
            print(service, flush=True)
            try:
                threading.Event().wait()
            except KeyboardInterrupt:
                pass
    else:
        with tempfile.TemporaryDirectory(prefix="wings-agent-") as temporary:
            verify(aot.COMPILER, aot.VM, Path(temporary) / "agent")
