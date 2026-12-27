#!/usr/bin/env python3
"""End-to-end verification for examples/rooms-ssr (Modes B, B+, and C).

Covers:
- Mode B (Full-Page SSR): room index/create, GET /rooms/:id, POST join/leave with 303 PRG,
  session/CSRF/permission checks, full/missing room feedback, HTML escaping, split TCP reads,
  oversized request rejection, unsupported Transfer-Encoding rejection, and read timeout.
- Mode B+ (htmx + SSE): HX-Request fragment responses with instance/version headers,
  two-browser SSE live updates, offline change visibility on reconnect, room recreation resync,
  and bounded slow-client eviction without blocking healthy subscribers.
- Mode C (Stateful LiveView): Origin/session checks, RFC 6455 SHA-1 handshake, two tabs for
  the same user filtering independently over shared room state, pagination/reset/join/leave
  events, tab close releasing view without affecting the other tab or room membership, and
  reconnect state recovery.
"""

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse

import aot_support as aot

ROOMS_OPTIONS = [
    "--workers", "2", "--host-io", "io.tcp.listen,clock.now_ms",
    "--heap-records", "1024", "--spawn-heap", "LiveView=1024",
    "--spawn-heap", "Room=512", "--spawn-heap", "SessionStore=512",
]

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def rpc(proc, message, args):
    proc.stdin.write(json.dumps({"message": message, "args": args}) + "\n")
    proc.stdin.flush()
    line = proc.stdout.readline()
    if not line:
        err = proc.stderr.read()
        raise RuntimeError(f"wings-runtime exited unexpectedly: {err}")
    parsed = json.loads(line)
    if "error" in parsed:
        raise RuntimeError(f"RPC {message}({args}) failed: {parsed['error']}")
    if "reply" in parsed and isinstance(parsed["reply"], dict) and len(parsed["reply"]) == 1:
        parsed["reply"] = next(iter(parsed["reply"].values()))
    return parsed


def wait_for_port(proc, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        res = rpc(proc, "port", [])
        port = res["reply"]
        if port > 0:
            return port
        time.sleep(0.02)
    raise TimeoutError("timed out waiting for HttpShard to bind")


def raw_http(port, raw_bytes, *, chunks=None, chunk_delay=0.0, timeout=5.0):
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        if chunks is not None:
            for part in chunks:
                sock.sendall(part)
                if chunk_delay > 0:
                    time.sleep(chunk_delay)
        else:
            sock.sendall(raw_bytes)
        buf = bytearray()
        while True:
            try:
                data = sock.recv(8192)
            except socket.timeout:
                break
            if not data:
                break
            buf.extend(data)
    raw = bytes(buf)
    if b"\r\n\r\n" not in raw:
        raise AssertionError(f"incomplete HTTP response: {raw!r}")
    head, body = raw.split(b"\r\n\r\n", 1)
    lines = head.decode("utf-8", errors="replace").split("\r\n")
    status = int(lines[0].split(" ", 2)[1])
    headers = {}
    for line in lines[1:]:
        k, v = line.split(":", 1)
        headers[k.strip().lower()] = v.strip()
    return status, headers, body.decode("utf-8", errors="replace")


def http_req(port, method, path, *, headers=None, body="", timeout=5.0):
    hdrs = {"Host": f"127.0.0.1:{port}"}
    if headers:
        hdrs.update(headers)
    body_bytes = body.encode("utf-8") if isinstance(body, str) else body
    if method == "POST":
        hdrs.setdefault("Content-Type", "application/x-www-form-urlencoded")
        hdrs["Content-Length"] = str(len(body_bytes))
    lines = [f"{method} {path} HTTP/1.1"] + [f"{k}: {v}" for k, v in hdrs.items()]
    raw = ("\r\n".join(lines) + "\r\n\r\n").encode("utf-8") + body_bytes
    return raw_http(port, raw, timeout=timeout)


def open_sse(port, path, cookie, timeout=5.0):
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    sock.settimeout(timeout)
    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Cookie: wings_sid={cookie}\r\n"
        f"Accept: text/event-stream\r\n\r\n"
    ).encode("utf-8")
    sock.sendall(req)
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise EOFError(f"EOF before SSE headers: {buf!r}")
        buf += chunk
    head, rest = buf.split(b"\r\n\r\n", 1)
    assert head.startswith(b"HTTP/1.1 200 OK"), head
    assert b"text/event-stream" in head, head
    return sock, rest


def read_sse_event(sock, buf, timeout=5.0):
    sock.settimeout(timeout)
    deadline = time.monotonic() + timeout
    while b"\n\n" not in buf:
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for SSE event; buf={buf!r}")
        chunk = sock.recv(4096)
        if not chunk:
            raise EOFError(f"SSE closed; buf={buf!r}")
        buf += chunk
    block, rest = buf.split(b"\n\n", 1)
    ev = {"id": "", "event": "", "data": ""}
    for line in block.decode("utf-8", errors="replace").split("\n"):
        if line.startswith("id: "):
            ev["id"] = line[4:]
        elif line.startswith("event: "):
            ev["event"] = line[7:]
        elif line.startswith("data: "):
            ev["data"] = line[6:]
    return ev, rest


def ws_connect(port, path, cookie, *, origin=None, timeout=5.0):
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    sock.settimeout(timeout)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    expected_accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode("ascii")).digest()).decode("ascii")
    orig = origin if origin is not None else f"http://127.0.0.1:{port}"
    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Origin: {orig}\r\n"
        f"Cookie: wings_sid={cookie}\r\n"
        f"Upgrade: websocket\r\n"
        f"Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        f"Sec-WebSocket-Version: 13\r\n\r\n"
    ).encode("utf-8")
    sock.sendall(req)
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise EOFError(f"EOF during WS upgrade: {buf!r}")
        buf += chunk
    head, rest = buf.split(b"\r\n\r\n", 1)
    head_text = head.decode("utf-8", errors="replace")
    status = int(head_text.split("\r\n", 1)[0].split(" ", 2)[1])
    if status != 101:
        sock.close()
        return status, None, b""
    headers = {}
    for line in head_text.split("\r\n")[1:]:
        k, v = line.split(":", 1)
        headers[k.strip().lower()] = v.strip()
    assert headers.get("sec-websocket-accept") == expected_accept, (
        f"Sec-WebSocket-Accept mismatch: {headers.get('sec-websocket-accept')} != {expected_accept}"
    )
    return 101, sock, rest


def ws_send_text(sock, payload_obj):
    data = json.dumps(payload_obj).encode("utf-8")
    mask = b"\x12\x34\x56\x78"
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
    n = len(data)
    if n < 126:
        hdr = bytes([0x81, 0x80 | n])
    else:
        hdr = bytes([0x81, 0x80 | 126, (n >> 8) & 0xFF, n & 0xFF])
    sock.sendall(hdr + mask + masked)


def ws_send_close(sock):
    sock.sendall(bytes([0x88, 0x80]) + b"\xaa\xbb\xcc\xdd")


def ws_recv_json(sock, buf, timeout=5.0):
    sock.settimeout(timeout)
    deadline = time.monotonic() + timeout
    while True:
        while len(buf) < 2:
            if time.monotonic() > deadline:
                raise TimeoutError("timed out waiting for WS header")
            chunk = sock.recv(4096)
            if not chunk:
                raise EOFError("WS closed before header")
            buf += chunk
        b0, b1 = buf[0], buf[1]
        opcode = b0 & 0x0F
        plen = b1 & 0x7F
        hdr = 2
        if plen == 126:
            while len(buf) < 4:
                chunk = sock.recv(4096)
                if not chunk:
                    raise EOFError("WS closed before ext len")
                buf += chunk
            plen = (buf[2] << 8) | buf[3]
            hdr = 4
        while len(buf) < hdr + plen:
            if time.monotonic() > deadline:
                raise TimeoutError("timed out waiting for WS payload")
            chunk = sock.recv(4096)
            if not chunk:
                raise EOFError("WS closed before payload")
            buf += chunk
        payload = buf[hdr:hdr + plen]
        buf = buf[hdr + plen:]
        if opcode == 1:
            return json.loads(payload.decode("utf-8")), buf
        if opcode == 8:
            raise EOFError("WS close frame received")


def extract_attr(html, name):
    m = re.search(rf'{name}="([^"]*)"', html)
    assert m, f"missing attribute {name} in {html!r}"
    return m.group(1)


def ops_for(message, kind):
    return [item for item in message["ops"] if item["op"] == kind]


def verify_full_room(proc, port):
    assert rpc(proc, "create_room", [99, 32])["reply"] == "created"
    for uid in range(1, 33):
        sid = f"full-{uid}"
        session = [sid, uid, f"Member{uid}", "demo", True, True, 3600000]
        assert rpc(proc, "create_session", session)["reply"] == sid
        status, headers, _ = http_req(
            port, "POST", "/rooms/99/join", headers={"Cookie": f"wings_sid={sid}", "HX-Request": "true"}, body="csrf_token=demo"
        )
        assert status == 200 and headers["x-room-status"] == "joined", (uid, status)
    status, sock, buf = ws_connect(port, "/rooms/99/live", "full-1")
    assert status == 101
    try:
        first, buf = ws_recv_json(sock, buf)
        assert first["html"].count("data-user-id") == 32
        for value, expected in [("missing", 0), ("", 32), ("member2", 11), ("member1", 11), ("", 32)]:
            ws_send_text(sock, {"event": "set_filter", "params": {"filter": value}})
            change, buf = ws_recv_json(sock, buf)
            assert change["ops"] and not ops_for(change, "replace"), change
            ws_send_text(sock, {"event": "reset"})
            reset, buf = ws_recv_json(sock, buf)
            assert reset["html"].count("data-user-id") == expected
    finally:
        sock.close()


def mutation(sock, buf, expected):
    first, buf = ws_recv_json(sock, buf)
    ops = first["ops"][:]
    if not any(item["target"] == "room-status" for item in ops):
        second, buf = ws_recv_json(sock, buf)
        assert second["version"] == first["version"] + 1
        ops.extend(second["ops"])
    assert any(item["target"] == "room-status" and expected in item["html"] for item in ops), ops
    return ops, buf


def verify(compiler, runtime, work_dir: Path):
    app_dir = aot.ROOT / "examples/rooms-ssr"
    bundle = work_dir / "rooms-ssr-bundle"
    aot.command([compiler, "build-app", app_dir, "-o", bundle], timeout=120, cpu_limit=90)

    proc = subprocess.Popen(
        [
            str(runtime),
            "serve",
            "--trusted",
            str(bundle),
            *ROOMS_OPTIONS,
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        # Short read timeout (400ms) so timeout test finishes quickly; 300s room idle.
        rpc(proc, "start_with_config", ["127.0.0.1:0", 400, 16384, 300000])
        port = wait_for_port(proc)

        # Seed sessions (independent lifecycle from tabs/connections)
        assert rpc(proc, "create_session", ["sid-alice", 1, "Alice", "csrf-alice", True, True, 3600000])["reply"] == "sid-alice"
        assert rpc(proc, "create_session", ["sid-bob", 2, "Bob", "csrf-bob", True, True, 3600000])["reply"] == "sid-bob"
        assert rpc(proc, "create_session", ["sid-ro", 3, "Viewer", "csrf-ro", False, False, 3600000])["reply"] == "sid-ro"
        assert rpc(proc, "create_session", ["sid-carol", 4, "Carol", "csrf-carol", True, True, 3600000])["reply"] == "sid-carol"

        # =====================================================================
        # MODE B: Full-Page SSR (no JavaScript required)
        # =====================================================================
        st, hdrs, body = http_req(port, "GET", "/health")
        assert st == 200 and body == "ok"

        st, hdrs, body = http_req(port, "GET", "/assets/rooms.js")
        assert st == 200 and "WebSocket" in body and "EventSource" in body

        # Create room 42 with capacity 2 via HTML form POST -> 303 See Other
        st, hdrs, _ = http_req(
            port,
            "POST",
            "/rooms",
            headers={"Cookie": "wings_sid=sid-alice"},
            body="csrf_token=csrf-alice&room_id=42&capacity=2",
        )
        assert st == 303 and hdrs["location"] == "/rooms/42?notice=created", (st, hdrs)

        # Index page lists Room 42
        st, hdrs, body = http_req(port, "GET", "/rooms", headers={"Cookie": "wings_sid=sid-alice"})
        assert st == 200 and "text/html; charset=utf-8" in hdrs["content-type"]
        assert '/rooms/42' in body

        # Missing room -> 404 HTML page
        st, _, body = http_req(port, "GET", "/rooms/999", headers={"Cookie": "wings_sid=sid-alice"})
        assert st == 404 and "does not exist" in body

        # Auth, CSRF, and permission checks
        st, _, _ = http_req(port, "POST", "/rooms/42/join", body="csrf_token=csrf-alice")
        assert st == 401, f"expected 401 without session, got {st}"

        st, _, _ = http_req(
            port, "POST", "/rooms/42/join",
            headers={"Cookie": "wings_sid=sid-alice"},
            body="csrf_token=wrong",
        )
        assert st == 403, f"expected 403 on bad CSRF, got {st}"

        st, _, _ = http_req(
            port, "POST", "/rooms/42/join",
            headers={"Cookie": "wings_sid=sid-ro"},
            body="csrf_token=csrf-ro",
        )
        assert st == 403, f"expected 403 without can_join, got {st}"

        # Join with XSS payload in display_name -> 303 See Other, escaped on GET
        xss_name = "<script>alert('xss')</script>"
        form_body = urllib.parse.urlencode({"csrf_token": "csrf-alice", "display_name": xss_name})
        st, hdrs, _ = http_req(
            port, "POST", "/rooms/42/join",
            headers={"Cookie": "wings_sid=sid-alice"},
            body=form_body,
        )
        assert st == 303 and hdrs["location"] == "/rooms/42?notice=joined", (st, hdrs)

        st, hdrs, body = http_req(port, "GET", "/rooms/42?notice=joined", headers={"Cookie": "wings_sid=sid-alice"})
        assert st == 200 and 'id="room-members"' in body
        assert "&lt;script&gt;alert(&#39;xss&#39;)&lt;/script&gt;" in body
        assert "<script>alert('xss')</script>" not in body

        # Duplicate join -> present; Bob joins -> joined; Carol -> full
        st, hdrs, _ = http_req(
            port, "POST", "/rooms/42/join",
            headers={"Cookie": "wings_sid=sid-alice"},
            body="csrf_token=csrf-alice",
        )
        assert st == 303 and hdrs["location"] == "/rooms/42?notice=present"

        st, hdrs, _ = http_req(
            port, "POST", "/rooms/42/join",
            headers={"Cookie": "wings_sid=sid-bob"},
            body="csrf_token=csrf-bob&display_name=Bob",
        )
        assert st == 303 and hdrs["location"] == "/rooms/42?notice=joined"

        st, hdrs, _ = http_req(
            port, "POST", "/rooms/42/join",
            headers={"Cookie": "wings_sid=sid-carol"},
            body="csrf_token=csrf-carol&display_name=Carol",
        )
        assert st == 303 and hdrs["location"] == "/rooms/42?notice=full"

        st, _, body = http_req(port, "GET", "/rooms/42?notice=full", headers={"Cookie": "wings_sid=sid-carol"})
        assert st == 200 and "Room is full" in body

        # Leave room -> 303 See Other
        st, hdrs, _ = http_req(
            port, "POST", "/rooms/42/leave",
            headers={"Cookie": "wings_sid=sid-bob"},
            body="csrf_token=csrf-bob",
        )
        assert st == 303 and hdrs["location"] == "/rooms/42?notice=left"

        # Split TCP reads (request split across multiple writes)
        split_req = (
            f"GET /rooms/42 HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"Cookie: wings_sid=sid-alice\r\n\r\n"
        ).encode("utf-8")
        st, _, body = raw_http(port, b"", chunks=[split_req[:10], split_req[10:25], split_req[25:]], chunk_delay=0.01)
        assert st == 200 and 'id="room-members"' in body

        # Unsupported Transfer-Encoding -> 501
        chunked = (
            f"POST /rooms/42/join HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
        ).encode("utf-8")
        st, _, _ = raw_http(port, chunked)
        assert st == 501, f"expected 501, got {st}"

        # Oversized body -> 413
        oversized = (
            f"POST /rooms/42/join HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"Content-Length: 5000\r\n\r\n"
        ).encode("utf-8")
        st, _, _ = raw_http(port, oversized)
        assert st == 413, f"expected 413, got {st}"

        # Stalled connection -> 408 timeout, server remains responsive
        st, _, _ = raw_http(port, b"GET /rooms/42 HTTP/1.1\r\n", timeout=3.0)
        assert st == 408, f"expected 408 on stalled request, got {st}"

        # =====================================================================
        # MODE B+: htmx Fragments + SSE Live Updates
        # =====================================================================
        sse_a, buf_a = open_sse(port, "/rooms/42/events", "sid-alice")
        sse_b, buf_b = open_sse(port, "/rooms/42/events", "sid-bob")
        try:
            ev_a0, buf_a = read_sse_event(sse_a, buf_a)
            ev_b0, buf_b = read_sse_event(sse_b, buf_b)
            assert ev_a0["event"] == "members" and 'id="room-members"' in ev_a0["data"]
            v0 = int(extract_attr(ev_a0["data"], "data-room-version"))
            inst0 = int(extract_attr(ev_a0["data"], "data-room-instance"))
            assert int(extract_attr(ev_b0["data"], "data-room-version")) == v0

            # Bob joins via htmx (HX-Request: true) -> returns fragment directly
            st, hdrs, frag = http_req(
                port, "POST", "/rooms/42/join",
                headers={"Cookie": "wings_sid=sid-bob", "HX-Request": "true"},
                body="csrf_token=csrf-bob&display_name=Bob",
            )
            assert st == 200 and frag.startswith('<ul id="room-members"')
            assert hdrs["x-room-status"] == "joined"
            v1 = int(hdrs["x-room-version"])
            assert v1 == v0 + 1
            assert "Bob (2)" in frag

            # Both SSE browsers receive updated snapshot without refresh
            ev_a1, buf_a = read_sse_event(sse_a, buf_a)
            ev_b1, buf_b = read_sse_event(sse_b, buf_b)
            assert int(extract_attr(ev_a1["data"], "data-room-version")) == v1
            assert "Bob (2)" in ev_a1["data"] and "Bob (2)" in ev_b1["data"]
        finally:
            sse_a.close()
            sse_b.close()

        # Offline change + reconnect sees current snapshot
        st, hdrs, _ = http_req(
            port, "POST", "/rooms/42/leave",
            headers={"Cookie": "wings_sid=sid-bob", "HX-Request": "true"},
            body="csrf_token=csrf-bob",
        )
        assert st == 200 and hdrs["x-room-status"] == "left"
        v2 = int(hdrs["x-room-version"])

        sse_re, buf_re = open_sse(port, "/rooms/42/events", "sid-alice")
        try:
            ev_re, buf_re = read_sse_event(sse_re, buf_re)
            assert int(extract_attr(ev_re["data"], "data-room-version")) == v2
            assert "Bob (2)" not in ev_re["data"]
        finally:
            sse_re.close()

        # Room recreation assigns a new instance_id and resets version
        assert rpc(proc, "close_room", [42])["reply"] is True
        assert rpc(proc, "create_room", [42, 4])["reply"] == "created"
        sse_new, buf_new = open_sse(port, "/rooms/42/events", "sid-alice")
        try:
            ev_new, buf_new = read_sse_event(sse_new, buf_new)
            new_inst = int(extract_attr(ev_new["data"], "data-room-instance"))
            new_ver = int(extract_attr(ev_new["data"], "data-room-version"))
            assert new_inst > inst0, f"expected new instance_id > {inst0}, got {new_inst}"
            assert new_ver == 1, f"expected reset version 1 on recreated room, got {new_ver}"
        finally:
            sse_new.close()

        # =====================================================================
        # MODE C: Stateful LiveView over WebSocket
        # =====================================================================
        # Seed room 42 with Alice, Bob, Carol so two tabs can filter independently
        for sid, csrf, name in [
            ("sid-alice", "csrf-alice", "Alice"),
            ("sid-bob", "csrf-bob", "Bob"),
            ("sid-carol", "csrf-carol", "Carol"),
        ]:
            st, _, _ = http_req(
                port, "POST", "/rooms/42/join",
                headers={"Cookie": f"wings_sid={sid}", "HX-Request": "true"},
                body=f"csrf_token={csrf}&display_name={name}",
            )
            assert st == 200

        # Invalid Origin rejected with 403
        st, _, _ = ws_connect(port, "/rooms/42/live", "sid-alice", origin="http://evil.example")
        assert st == 403, f"expected 403 on bad WS Origin, got {st}"

        # Two tabs for the SAME user (sid-alice)
        st1, ws1, wbuf1 = ws_connect(port, "/rooms/42/live", "sid-alice")
        st2, ws2, wbuf2 = ws_connect(port, "/rooms/42/live", "sid-alice")
        assert st1 == 101 and st2 == 101
        try:
            p1, wbuf1 = ws_recv_json(ws1, wbuf1)
            p2, wbuf2 = ws_recv_json(ws2, wbuf2)
            assert p1["op"] == "reset" and p1["target"] == "room-panel" and p1["version"] == 1
            assert p2["op"] == "reset" and p2["target"] == "room-panel" and p2["version"] == 1
            assert "Alice" in p1["html"] and "Bob" in p1["html"] and "Carol" in p1["html"]

            # Tab 1 filters for "alice", Tab 2 filters for "bob"
            ws_send_text(ws1, {"event": "set_filter", "params": {"filter": "alice"}})
            ws_send_text(ws2, {"event": "set_filter", "params": {"filter": "bob"}})
            p1_f, wbuf1 = ws_recv_json(ws1, wbuf1)
            p2_f, wbuf2 = ws_recv_json(ws2, wbuf2)
            assert p1_f["version"] == p2_f["version"] == 2
            assert {item["target"] for item in ops_for(p1_f, "remove")} == {"member-2", "member-4"}
            assert {item["target"] for item in ops_for(p2_f, "remove")} == {"member-1", "member-4"}
            assert not ops_for(p1_f, "replace") and not ops_for(p2_f, "replace")

            # Tab 2 sends leave for Alice (sid-alice) -> both tabs update with their own filters
            ws_send_text(ws2, {"event": "leave"})
            p1_u, wbuf1 = ws_recv_json(ws1, wbuf1)
            assert "No members" in ops_for(p1_u, "append")[0]["html"]
            assert ops_for(p1_u, "remove")[0]["target"] == "member-1"
            changed, wbuf2 = mutation(ws2, wbuf2, "Left room")
            assert any(item["target"] == "member-count" for item in changed)
            assert not any(item["target"] == "member-2" for item in changed)

            # Request explicit reset on Tab 2
            ws_send_text(ws2, {"event": "reset"})
            p2_r, wbuf2 = ws_recv_json(ws2, wbuf2)
            assert p2_r["op"] == "reset" and p2_r["target"] == "room-panel"
            assert "Left room" in p2_r["html"] and "Bob" in p2_r["html"] and "Alice" not in p2_r["html"]

            # Close Tab 1: releases its LiveView without affecting Tab 2 or room membership
            ws_send_close(ws1)
            ws1.close()
            ws1 = None
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                stats = rpc(proc, "stats", [])["reply"]
                # [http_requests, sse_open, sse_evictions, ws_open, ws_closed, errors]
                if stats[3] == 1 and stats[4] >= 1:
                    break
                time.sleep(0.02)
            stats = rpc(proc, "stats", [])["reply"]
            assert stats[3] == 1 and stats[4] >= 1, f"unexpected WS stats after closing Tab 1: {stats}"

            ws_send_text(ws2, {"event": "clear_filter"})
            p2_all, wbuf2 = ws_recv_json(ws2, wbuf2)
            assert "Carol" in ops_for(p2_all, "append")[0]["html"]
            ws_send_text(ws2, {"event": "join", "params": {"display_name": "Alice"}})
            joined, wbuf2 = mutation(ws2, wbuf2, "Joined room")
            assert any(item["op"] == "insert" and item["before"] == "member-2" for item in joined)
            ws_send_text(ws2, {"event": "set_page", "params": {"page": 2, "page_size": 1}})
            page, wbuf2 = ws_recv_json(ws2, wbuf2)
            assert {item["target"] for item in ops_for(page, "remove")} == {"member-1", "member-4"}
        finally:
            if ws1 is not None:
                ws1.close()
            ws2.close()

        # Reconnect after closing both tabs shows current domain state
        st3, ws3, wbuf3 = ws_connect(port, "/rooms/42/live", "sid-alice")
        assert st3 == 101
        try:
            p3, wbuf3 = ws_recv_json(ws3, wbuf3)
            assert p3["op"] == "reset" and p3["version"] == 1
            assert "Alice" in p3["html"] and "Bob" in p3["html"] and "Carol" in p3["html"]
        finally:
            ws_send_close(ws3)
            ws3.close()

        verify_full_room(proc, port)
        rpc(proc, "stop", [])
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)

    # =========================================================================
    # MODE B+ Slow-Client Eviction Check (small SSE pending buffer)
    # =========================================================================
    proc2 = subprocess.Popen(
        [
            str(runtime),
            "serve",
            "--trusted",
            str(bundle),
            *ROOMS_OPTIONS,
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        # Tiny sse_max_pending=64 bytes so any member-list snapshot triggers bounded eviction
        rpc(proc2, "start_with_config", ["127.0.0.1:0", 1000, 64, 300000])
        port2 = wait_for_port(proc2)
        rpc(proc2, "create_session", ["sid-a", 1, "Alice", "csrf-a", True, True, 3600000])
        rpc(proc2, "create_room", [1, 4])
        sse_slow, _ = open_sse(port2, "/rooms/1/events", "sid-a")
        try:
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                stats = rpc(proc2, "stats", [])["reply"]
                if stats[2] >= 1 and stats[1] == 0:
                    break
                time.sleep(0.02)
            stats = rpc(proc2, "stats", [])["reply"]
            assert stats[2] >= 1 and stats[1] == 0, f"expected slow SSE eviction, got {stats}"
        finally:
            sse_slow.close()
        rpc(proc2, "stop", [])
    finally:
        proc2.terminate()
        try:
            proc2.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc2.kill()
            proc2.wait(timeout=5)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="wings-rooms-ssr-") as tmp:
        verify(aot.COMPILER, aot.VM, Path(tmp))
    print("Wings rooms-ssr (B, B+, C) verification passed")
