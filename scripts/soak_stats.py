from bisect import bisect_left
from contextlib import closing, contextmanager
from http.client import HTTPConnection
import math
import resource
import sys
import threading

from verify_rooms import get


class Stats:
    bounds_ms = tuple(0.001 * 2 ** (step / 16) for step in range(417))

    def __init__(self):
        self.lock = threading.Lock()
        self.operations = 0
        self.checks = 0
        self.buckets = [0] * (len(self.bounds_ms) + 1)
        self.maximum = 0

    def record(self, elapsed, checks=0):
        milliseconds = elapsed * 1000
        bucket = bisect_left(self.bounds_ms, milliseconds)
        with self.lock:
            self.operations += 1
            self.checks += checks
            self.buckets[bucket] += 1
            self.maximum = max(self.maximum, milliseconds)

    def percentile(self, fraction):
        if not self.operations:
            return None
        rank = math.ceil(self.operations * fraction)
        for bound, count in zip(self.bounds_ms, self.buckets):
            rank -= count
            if rank <= 0:
                return round(min(bound, self.maximum), 3)
        return round(self.maximum, 3)

    def summary(self):
        with self.lock:
            return {
                "operations": self.operations,
                "latency_ms": {
                    "p50": self.percentile(0.50),
                    "p95": self.percentile(0.95),
                    "p99": self.percentile(0.99),
                    "max": round(self.maximum, 3) if self.operations else None,
                },
            }


class MetricsSampler(threading.Thread):
    def __init__(self, address, interval):
        super().__init__(daemon=True)
        self.address = address
        self.interval = interval
        self.stop = threading.Event()
        self.samples = 0
        self.first = None
        self.peak = 0
        self.error = None

    def run(self):
        try:
            with closing(HTTPConnection(self.address, timeout=3)) as client:
                while True:
                    current = get(client, "/metrics")["allocator_requested_bytes"]
                    if self.first is None:
                        self.first = current
                    self.peak = max(self.peak, current)
                    self.samples += 1
                    if self.stop.wait(self.interval):
                        break
        except Exception as error:
            self.error = error

    def summary(self):
        if self.peak > max(self.first * 4, 16 * 1024 * 1024):
            raise AssertionError(f"allocator exceeded soak threshold: {self.first} -> {self.peak}")
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return {
            "samples": self.samples,
            "allocator_requested_bytes": {"first": self.first, "peak": self.peak},
            "client_peak_rss_bytes": rss if sys.platform == "darwin" else rss * 1024,
        }


@contextmanager
def sample_metrics(address, interval=0.2):
    sampler = MetricsSampler(address, interval)
    sampler.start()
    try:
        yield sampler
    finally:
        sampler.stop.set()
        sampler.join(timeout=5)
    if sampler.is_alive():
        raise TimeoutError("metrics sampler did not stop")
    if sampler.error is not None:
        raise sampler.error
