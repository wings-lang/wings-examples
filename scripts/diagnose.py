"""Compare two bounded, read-only Wings metrics snapshots."""

import argparse
from contextlib import closing
from http.client import HTTPConnection, HTTPSConnection
import json
import os
import time
from urllib.parse import urlsplit


MAX_BYTES = 4 << 20


def snapshot(origin):
    target = urlsplit(origin)
    if not target.hostname or target.username is not None or target.path not in ("", "/") or target.query or target.fragment:
        raise ValueError("expected just a metrics origin")
    headers = {}
    if target.scheme == "http" and target.hostname in ("127.0.0.1", "::1"):
        transport = HTTPConnection
    elif target.scheme == "https" and os.getenv("WINGS_METRICS_TOKEN"):
        transport = HTTPSConnection
        headers["Authorization"] = "Bearer " + os.environ["WINGS_METRICS_TOKEN"]
    else:
        raise ValueError("use loopback HTTP or an authenticated HTTPS proxy with WINGS_METRICS_TOKEN")
    with closing(transport(target.hostname, target.port, timeout=3)) as client:
        client.request("GET", "/metrics", headers=headers)
        response = client.getresponse()
        if response.status != 200:
            raise ValueError(f"metrics status {response.status}")
        data = response.read(MAX_BYTES + 1)
        if len(data) > MAX_BYTES:
            raise ValueError("metrics exceed 4 MiB")
        return json.loads(data)


def compare(before, after):
    def value(row, key):
        number = row[key]
        if type(number) is not int or number < 0:
            raise ValueError("invalid counter")
        return number

    def delta(first, last, key):
        change = value(last, key) - value(first, key)
        if change < 0:
            raise ValueError("counter reset; sample again")
        return change

    report = {key: delta(before, after, key) for key in (
        "completed_messages", "rejected_messages", "fault_reports_recorded", "requests_timed_out")}
    for key in ("queued_messages", "host_io_inflight", "requests_active", "live_actors"):
        report[key] = [value(row, key) for row in (before, after)]
    for key in ("schedule_delay", "execution_slice", "gc_pause", "ask_lifecycle"):
        report[key] = {field: delta(before["latencies"][key], after["latencies"][key], field)
                       for field in ("count", "sum_ns")}
    previous = {(row["actor"], row["handler"]): row for row in before["handlers"]}
    hot = []
    for row in after["handlers"]:
        key = row["actor"], row["handler"]
        start = previous.get(key, {"samples": 0, "sum_ns": 0})
        samples = delta(start, row, "samples")
        if samples:
            hot.append(dict(actor=key[0][:128], handler=key[1][:128], samples=samples,
                            sum_ns=delta(start, row, "sum_ns")))
    report["handlers"] = sorted(hot, key=lambda row: row["sum_ns"], reverse=True)[:5]
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("origin")
    parser.add_argument("--seconds", type=int, choices=range(1, 61), default=5)
    args = parser.parse_args()
    first = snapshot(args.origin)
    time.sleep(args.seconds)
    print(json.dumps(compare(first, snapshot(args.origin))))
