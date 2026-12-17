import os
from pathlib import Path, PurePosixPath
import platform
import re
import threading
import time


def read(path, maximum=65536):
    with path.open("rb") as source:
        data = source.read(maximum + 1)
    if len(data) > maximum:
        raise ValueError("CPU quota control file exceeds its bound")
    return data.decode("utf-8")


def number(value):
    if not re.fullmatch(r"[0-9]{1,20}", value) or int(value) >= 2**64:
        raise ValueError("invalid CPU quota integer")
    return int(value)


def counters(text):
    result = {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) != 2 or fields[0] in result or len(result) == 32:
            raise ValueError("invalid CPU quota counters")
        result[fields[0]] = number(fields[1])
    return result


def identifiers(text, maximum):
    values = [number(value) for value in text.split()]
    if len(values) > maximum or len(values) != len(set(values)) or any(value == 0 for value in values):
        raise ValueError("invalid CPU quota member list")
    return sorted(values)


def is_descendant(pid, root):
    seen = set()
    while pid != root:
        if pid == 0 or pid in seen or len(seen) == 64:
            return False
        seen.add(pid)
        fields = read(Path(f"/proc/{pid}/stat"), 8192).rpartition(") ")[2].split()
        if len(fields) < 20:
            raise ValueError("invalid CPU cgroup process identity")
        pid = number(fields[1])
    return True


def current_group():
    lines = read(Path("/proc/self/cgroup"), 8192).splitlines()
    if len(lines) != 1 or not lines[0].startswith("0::/"):
        raise ValueError("CPU quota evidence requires a unified cgroup v2 hierarchy")
    path = lines[0][3:]
    if ".." in PurePosixPath(path).parts or "\0" in path:
        raise ValueError("invalid current CPU cgroup path")
    return path


def mount_path(value):
    substitutions = {"040": " ", "011": "\t", "012": "\n", "134": "\\"}
    return re.sub(r"\\(040|011|012|134)", lambda match: substitutions[match[1]], value)


def locate(path, mountinfo):
    matches = []
    for line in mountinfo.splitlines():
        before, separator, after = line.partition(" - ")
        fields = before.split()
        if not separator or len(fields) < 6 or not after.split():
            raise ValueError("invalid CPU cgroup mount table")
        if after.split()[0] != "cgroup2":
            continue
        root = PurePosixPath(mount_path(fields[3]))
        mount = Path(mount_path(fields[4]))
        if not root.is_absolute() or not mount.is_absolute():
            raise ValueError("invalid CPU cgroup mount path")
        try:
            relative = PurePosixPath(path).relative_to(root)
        except ValueError:
            continue
        matches.append((len(root.parts), mount / relative, mount))
    if not matches:
        raise ValueError("current CPU cgroup has no visible cgroup v2 mount")
    _, group, mount = max(matches, key=lambda item: item[0])
    return group, mount


def add_arguments(parser):
    parser.add_argument("--cpu-quota-us", type=int, help="require this aggregate cgroup v2 CPU budget; does not configure it")
    parser.add_argument("--cpu-period-us", type=int, help="require this cgroup v2 CPU period; use with --cpu-quota-us")


def from_arguments(arguments):
    quota, period = arguments.cpu_quota_us, arguments.cpu_period_us
    if quota is None and period is None:
        return None
    if quota is None or period is None or not 1000 <= period <= 1_000_000 or not 1000 <= quota <= 64 * period:
        raise ValueError("CPU quota requires a 1000..=1000000 us period and 1000 us..=64 periods of budget")
    if platform.system() != "Linux":
        raise ValueError("CPU quota evidence requires native Linux with cgroup v2")
    path = current_group()
    group, mount = locate(path, read(Path("/proc/self/mountinfo"), 1 << 20))
    return CpuQuota(group, mount, path, quota, period)


def schedstat(text):
    fields = text.split()
    if len(fields) != 3:
        raise ValueError("invalid per-thread schedstat")
    return tuple(number(field) for field in fields)


class ThreadSchedstat:
    """Bounded per-TID CPU/runqueue-wait deltas sampled on the driver thread.

    Each sample row points at a global wall-clock interval ending after the
    procfs reads. Values are per-TID deltas since that TID's previous read, so
    request attribution is intentionally coarse and does not claim an exact
    wakeup-to-claim delay.
    """

    MAX_THREADS = 64
    MAX_INTERVALS = 100_000
    DISCOVER_EVERY = 100

    def __init__(self, pid, *, proc_root=Path("/proc"), interval_ns=10_000_000,
                 clock=time.monotonic_ns, runtime="wings"):
        if runtime not in ("wings", "beam"):
            raise ValueError("invalid schedstat runtime")
        self.pid = pid
        self.proc_root = Path(proc_root)
        self.interval_ns = interval_ns
        self.clock = clock
        self.runtime = runtime
        self.intervals = []
        self.threads = {}
        self.truncated = False
        self.task_root_missing = False
        self.error = None
        self.last_at = None
        self.tick = 0
        self._lock = threading.Lock()

    def role(self, tid, comm):
        if self.runtime == "beam":
            return "beam_thread"
        if tid == self.pid:
            return "driver"
        if comm.startswith("wings-worker-"):
            return "wings_worker"
        # Linux task comm is truncated to 15 bytes: wings-deadline-.
        if comm.startswith("wings-deadline-"):
            return "wings_timer"
        return "other"

    def discover(self):
        task_root = self.proc_root / str(self.pid) / "task"
        candidates = []
        try:
            entries = list(task_root.iterdir())
        except FileNotFoundError:
            if not self.threads:
                raise
            # The child can exit between the last stdout read and sampler
            # shutdown. Existing TID rows remain useful; each schedstat read
            # below marks the corresponding thread inactive.
            self.task_root_missing = True
            for state in self.threads.values():
                state["active"] = False
            return
        for entry in entries:
            if not entry.name.isdigit():
                continue
            tid = int(entry.name)
            if tid in self.threads:
                continue
            try:
                comm = read(entry / "comm", 128).strip()
            except FileNotFoundError:
                continue
            role = self.role(tid, comm)
            priority = {"driver": 0, "wings_worker": 1, "wings_timer": 2,
                        "beam_thread": 1, "other": 3}[role]
            candidates.append((priority, tid, comm, role))
        candidates.sort()
        for _priority, tid, comm, role in candidates:
            if len(self.threads) >= self.MAX_THREADS:
                self.truncated = True
                break
            self.threads[tid] = {"comm": comm, "role": role, "previous": None,
                                 "active": None, "samples": []}

    def sample(self):
        with self._lock:
            self._sample_locked()

    def _sample_locked(self):
        if self.error is not None:
            return
        try:
            if self.tick % self.DISCOVER_EVERY == 0:
                self.discover()
            self.tick += 1
            if self.last_at is None:
                self.last_at = self.clock()
                return
            if len(self.intervals) >= self.MAX_INTERVALS:
                raise ValueError("too many schedstat intervals")
            interval = len(self.intervals)
            for tid, state in list(self.threads.items()):
                path = self.proc_root / str(self.pid) / "task" / str(tid) / "schedstat"
                try:
                    current = schedstat(read(path, 4096))
                except FileNotFoundError:
                    state["active"] = False
                    state["previous"] = None
                    continue
                state["active"] = True
                previous = state["previous"]
                state["previous"] = current
                if previous is None:
                    continue
                deltas = tuple(current[index] - previous[index] for index in range(3))
                if any(value < 0 for value in deltas):
                    raise ValueError("per-thread schedstat regressed")
                if any(deltas):
                    assert interval is not None
                    state["samples"].append([interval, *deltas])
            # Timestamp after the proc reads. Each TID delta still spans its
            # own previous-read to current-read interval, not this exact global
            # interval; request association remains deliberately coarse.
            now = self.clock()
            previous_at = self.last_at
            if previous_at is None:
                self.last_at = now
                return
            if now < previous_at:
                raise ValueError("schedstat clock moved backwards")
            self.intervals.append([previous_at, now])
            self.last_at = now
        except (OSError, ValueError) as error:
            self.error = str(error)

    def statistics(self):
        # Sampler shutdown can time out while a read/discover is still active.
        # Never iterate dictionaries that the surviving thread may mutate.
        if not self._lock.acquire(blocking=False):
            error = self.error or "schedstat sampler is active; partial state omitted"
            return {
                "version": 1, "status": "error", "error": error,
                "runtime": self.runtime,
                "scope": "per_thread_schedstat_deltas; whole-interval attribution, not exact wakeup latency",
                "clock": "Linux CLOCK_MONOTONIC via time.monotonic_ns",
                "target_interval_ns": self.interval_ns,
                "interval_count": 0, "intervals": [],
                "thread_limit": self.MAX_THREADS, "threads_truncated": False,
                "task_root_missing_after_exit": False, "sample_rows": 0, "threads": [],
            }
        try:
            threads = []
            for tid, state in sorted(self.threads.items()):
                cpu = wait = slices = 0
                for _interval, cpu_delta, wait_delta, slice_delta in state["samples"]:
                    cpu += cpu_delta
                    wait += wait_delta
                    slices += slice_delta
                threads.append({
                    "tid": tid, "comm": state["comm"], "role": state["role"],
                    "active": state.get("active"), "cpu_ns": cpu, "runqueue_wait_ns": wait,
                    "timeslices": slices,
                    "samples": [list(row) for row in state["samples"]],
                })
            intervals = [list(interval) for interval in self.intervals]
            return {
                "version": 1, "status": "error" if self.error else "ok", "error": self.error,
                "runtime": self.runtime,
                "scope": "per_thread_schedstat_deltas; whole-interval attribution, not exact wakeup latency",
                "clock": "Linux CLOCK_MONOTONIC via time.monotonic_ns",
                "target_interval_ns": self.interval_ns,
                "interval_count": len(intervals), "intervals": intervals,
                "thread_limit": self.MAX_THREADS, "threads_truncated": self.truncated,
                "task_root_missing_after_exit": self.task_root_missing,
                "sample_rows": sum(len(thread["samples"]) for thread in threads),
                "threads": threads,
            }
        finally:
            self._lock.release()


class CpuQuota:
    def __init__(self, group, mount, path, quota, period):
        self.group = group.resolve(strict=True)
        self.mount = mount.resolve(strict=True)
        self.group.relative_to(self.mount)
        self.path = path
        self.quota = quota
        self.period = period
        self.identity = self.file_identity()
        self.previous = None
        self.ancestors = self.configuration()
        self.initial = self.snapshot()
        if self.initial["processes"] != [os.getpid()]:
            raise ValueError("CPU quota measurement must start alone in its cgroup")

    def file_identity(self):
        stat = self.group.stat()
        return [stat.st_dev, stat.st_ino]

    def configuration(self):
        ancestors = []
        group = self.group
        while True:
            quota = read(group / "cpu.max", 128).split() if (group / "cpu.max").exists() else None
            if quota is not None:
                if len(quota) != 2 or (quota[0] != "max" and number(quota[0]) == 0) or number(quota[1]) == 0:
                    raise ValueError("invalid cpu.max")
            burst_path = group / "cpu.max.burst"
            burst = number(read(burst_path, 128).strip()) if burst_path.exists() else None
            ancestors.append({"path": str(group), "cpu_max": quota, "burst_us": burst})
            if group == self.mount:
                break
            if len(ancestors) == 64:
                raise ValueError("CPU cgroup ancestor limit")
            group = group.parent
        if ancestors[0]["cpu_max"] != [str(self.quota), str(self.period)] or ancestors[0]["burst_us"] not in (None, 0):
            raise ValueError("CPU cgroup budget/period mismatch or burst is enabled")
        return ancestors

    def throttle_reading(self):
        """Just the throttle counters, cheap enough to take every few milliseconds.

        `snapshot()` re-validates the whole cgroup (processes, threads, policies)
        and costs milliseconds; this reads the one `cpu.stat` file.
        """
        statistics = counters(read(self.group / "cpu.stat", 8192))
        return (time.monotonic_ns(), statistics["nr_throttled"], statistics["throttled_usec"])

    def snapshot(self):
        started = time.monotonic_ns()
        if current_group() != self.path or self.file_identity() != self.identity:
            raise ValueError("CPU cgroup identity or placement changed")
        if read(self.group / "cgroup.type", 128).strip() != "domain":
            raise ValueError("CPU quota evidence requires a domain cgroup")
        if self.configuration() != self.ancestors:
            raise ValueError("CPU cgroup or ancestor configuration changed")
        events = counters(read(self.group / "cgroup.events", 1024))
        if events.get("populated") != 1 or events.get("frozen") != 0:
            raise ValueError("CPU cgroup is empty or frozen")
        processes = identifiers(read(self.group / "cgroup.procs"), 512)
        threads = identifiers(read(self.group / "cgroup.threads"), 4096)
        if os.getpid() not in processes or not threads:
            raise ValueError("CPU cgroup membership is incomplete")
        for pid in processes:
            if not is_descendant(pid, os.getpid()):
                raise ValueError("CPU cgroup contains a process outside the measurement job")
        for index, entry in enumerate(self.group.iterdir()):
            if index >= 256 or entry.is_dir():
                raise ValueError("CPU quota measurement requires a leaf cgroup")
        policies = []
        for tid in threads:
            try:
                policies.append(os.sched_getscheduler(tid))
            except ProcessLookupError:
                raise ValueError("CPU cgroup thread exited during observation") from None
        if any(policy != os.SCHED_OTHER for policy in policies):
            raise ValueError("CPU quota evidence requires SCHED_OTHER threads")
        statistics = counters(read(self.group / "cpu.stat", 8192))
        required = {"usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec"}
        if not required <= statistics.keys():
            raise ValueError("CPU cgroup accounting fields are missing")
        if self.previous is not None and any(statistics[key] < self.previous[key] for key in required):
            raise ValueError("CPU cgroup accounting regressed")
        self.previous = statistics
        return {"started_ns": started, "finished_ns": time.monotonic_ns(),
                "scope": "whole_measurement_job_including_driver_and_probe_helpers",
                "cgroup_path": self.path, "directory_identity": self.identity,
                "quota_us": self.quota, "period_us": self.period, "processes": processes,
                "threads": threads, "scheduler_policy": "SCHED_OTHER", "statistics": statistics,
                "ancestors": self.ancestors}
