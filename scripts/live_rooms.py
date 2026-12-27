"""Run the local Rooms browser check and a bounded live-view sample."""

import argparse
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import statistics
import subprocess
import tempfile
import time

import aot_support as aot
from verify_rooms_ssr import ROOMS_OPTIONS, http_req, rpc, wait_for_port, ws_connect, ws_recv_json, ws_send_text


def rss_bytes(proc):
    return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(proc.pid)], timeout=3)) * 1024


def sample(proc, port, count):
    before = rss_bytes(proc)
    clients = []
    with ExitStack() as stack:
        for _ in range(count):
            status, sock, buf = ws_connect(port, "/rooms/1/live", "demo-alice")
            assert status == 101
            stack.callback(sock.close)
            snapshot, buf = ws_recv_json(sock, buf)
            assert snapshot["op"] == "reset"
            clients.append((sock, buf))
        assert rpc(proc, "stats", [])["reply"][3] == count
        delta = rss_bytes(proc) - before
        latencies = []
        sizes = []
        for index in range(10):
            value = "o" if index % 2 == 0 else ""
            start = time.perf_counter_ns()
            for sock, _ in clients:
                ws_send_text(sock, {"event": "set_filter", "params": {"filter": value}})
            for number, (sock, buf) in enumerate(clients):
                patch, buf = ws_recv_json(sock, buf)
                latencies.append((time.perf_counter_ns() - start) / 1e6)
                assert patch["version"] == index + 2 and "ops" in patch, patch
                sizes.append(len(json.dumps(patch, separators=(",", ":"), ensure_ascii=False).encode()))
                clients[number] = sock, buf
        print(json.dumps({
            "concurrent_views": count,
            "samples": len(sizes),
            "rss_delta_per_connection_and_view_bytes": delta // count,
            "median_batch_start_to_reply_ms": round(statistics.median(latencies), 3),
            "max_batch_start_to_reply_ms": round(max(latencies), 3),
            "median_compact_patch_bytes": statistics.median(sizes),
            "initial_html_bytes": len(snapshot["html"].encode()),
        }))


def wait_closed(proc):
    deadline = time.monotonic() + 5
    while rpc(proc, "stats", [])["reply"][3] != 0:
        if time.monotonic() >= deadline:
            raise TimeoutError("live connections were not released")
        time.sleep(0.025)


def preview(proc, port):
    class Demo(BaseHTTPRequestHandler):
        timeout = 3

        def do_GET(self):
            if self.path != "/" or self.headers.get("Host") != address:
                self.send_error(404)
                return
            self.send_response(303)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Set-Cookie", "wings_sid=demo-alice; Path=/rooms/1; Max-Age=3600; HttpOnly; SameSite=Strict")
            self.send_header("Location", f"http://127.0.0.1:{port}/rooms/1?mode=live")
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Demo) as server:
        address = f"127.0.0.1:{server.server_port}"
        print(f"http://{address}/", flush=True)
        server.timeout = 1
        deadline = time.monotonic() + 3600
        try:
            while proc.poll() is None and time.monotonic() < deadline:
                server.handle_request()
        except KeyboardInterrupt:
            return


def run(bundle, args):
    command = [aot.VM, "serve", "--trusted", bundle, *ROOMS_OPTIONS]
    proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        rpc(proc, "start", ["127.0.0.1:0"])
        port = wait_for_port(proc)
        assert rpc(proc, "create_room", [1, 32])["reply"] == "created"
        for uid, name in enumerate(["Alice", "Bob"], 1):
            sid = "demo-" + name.lower()
            assert rpc(proc, "create_session", [sid, uid, name, "demo-token", True, True, 3600000])["reply"] == sid
        status, _, _ = http_req(port, "POST", "/rooms/1/join", headers={"Cookie": "wings_sid=demo-bob"}, body="csrf_token=demo-token")
        assert status == 303
        if args.preview:
            preview(proc, port)
            return
        if args.browser:
            subprocess.run(["node", "tests/rooms.ts", f"http://127.0.0.1:{port}"],
                           cwd=aot.ROOT.parent / "wings-live", timeout=45, check=True)
            wait_closed(proc)
        sample(proc, port, args.views)
        wait_closed(proc)
        rpc(proc, "stop", [])
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--browser", action="store_true")
    mode.add_argument("--preview", action="store_true", help="serve a loopback-only demo for one hour")
    parser.add_argument("--views", type=int, choices=range(1, 17), default=8)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rooms-live-") as tmp:
        bundle = Path(tmp) / "bundle"
        aot.command([aot.COMPILER, "build-app", "examples/rooms-ssr", "-o", bundle], timeout=120, cpu_limit=90)
        run(bundle, args)
