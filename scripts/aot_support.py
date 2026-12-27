from functools import partial
import json
import os
from pathlib import Path
import resource
import select
import shutil
import signal
import subprocess
import time


ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "target"
BIN = os.environ.get("WINGS_BIN_DIR")
COMPILER = Path(BIN).resolve() / "wings" if BIN else shutil.which("wings") or "wings"
VM = Path(BIN).resolve() / "wings-runtime" if BIN else shutil.which("wings-runtime") or "wings-runtime"

# Opt-in bounded native sampling of processes that already exceeded a deadline.
TIMEOUT_SAMPLE = os.environ.get("WINGS_TIMEOUT_SAMPLE") == "1"


def limit_child(cpu_limit=20):
    resource.setrlimit(resource.RLIMIT_CPU, (cpu_limit, cpu_limit))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def limit_sampler():
    limit_child()
    resource.setrlimit(resource.RLIMIT_CPU, (5, 5))
    resource.setrlimit(resource.RLIMIT_FSIZE, (8 * 1024 * 1024, 8 * 1024 * 1024))


def command_result(arguments, expected, result):
    if result.returncode != expected:
        raise AssertionError(
            f"{arguments}: expected exit {expected}, got {result.returncode}\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}"
        )
    return result


def kill_group(child):
    # Do not poll() before killpg(): reaping allows the OS to reuse the PID.
    before_cleanup = child.returncode
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except PermissionError:
        # macOS can return EPERM for a group containing only a zombie.
        before_cleanup = child.poll()
        if before_cleanup is None:
            raise
    return before_cleanup


def command(arguments, text="", expected=0, timeout=30, *, cwd=ROOT, cpu_limit=20):
    arguments = [str(argument) for argument in arguments]
    started = time.monotonic()
    with subprocess.Popen(
        arguments,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=cwd,
        start_new_session=True,
        preexec_fn=partial(limit_child, cpu_limit),
    ) as child:
        try:
            stdout, stderr = child.communicate(input=text, timeout=timeout)
        except subprocess.TimeoutExpired as error:
            sampling = None
            try:
                if TIMEOUT_SAMPLE:
                    sampling = sample_timeout_stacks(child, Path(arguments[0]).name)
            except Exception as sampling_error:
                sampling = f"sample_error={sampling_error!r}"
            finally:
                before_cleanup = kill_group(child)
            if sampling is None:
                raise
            stdout, stderr = child.communicate(timeout=5)
            raise AssertionError(
                f"{arguments}: command timed out after {timeout} seconds; "
                f"elapsed={time.monotonic() - started:.3f}s; exit_before_cleanup={before_cleanup}; "
                f"exit={child.returncode}; {sampling}\nstdout: {stdout}\nstderr: {stderr}"
            ) from error
        except BaseException:
            kill_group(child)
            raise
    return command_result(
        arguments,
        expected,
        subprocess.CompletedProcess(arguments, child.returncode, stdout, stderr),
    )


def sample_timeout_stacks(child, label="tcp-ready"):
    """Sample a process that already exceeded its readiness deadline.

    The failure verdict and elapsed time are decided before this runs and are
    never extended. The sampler has its own CPU/wall/file limits and only
    attaches while the child is still alive. Disabled by default.
    """
    if child.poll() is not None:
        return "sample_skipped=already exited before sampling"
    output = TARGET / "startup-samples"
    output.mkdir(parents=True, exist_ok=True)
    safe_label = "".join(c if c.isalnum() or c in "-_" else "-" for c in label)[:40] or "process"
    destination = output / f"{safe_label}-{os.getpid()}-{time.time_ns()}.txt"
    try:
        result = subprocess.run(
            ["/usr/bin/sample", str(child.pid), "2", "-mayDie", "-file", str(destination)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=3.5,
            preexec_fn=limit_sampler,
            cwd=ROOT,
        )
        exit_status = result.returncode
        stderr_prefix = result.stderr[:4096]
    except subprocess.TimeoutExpired as expired:
        exit_status = "sampler wall deadline exceeded"
        stderr_prefix = (expired.stderr or b"")[:4096]
    sample_bytes = destination.stat().st_size if destination.exists() else None
    return (
        f"sample_exit={exit_status}; sample_file={destination}; "
        f"sample_bytes={sample_bytes}; sample_stderr_prefix={stderr_prefix!r}"
    )


def tcp_ready(child, timeout=5):
    started = time.monotonic()
    line = bytearray()
    try:
        while not line.endswith(b"\n"):
            remaining = timeout - (time.monotonic() - started)
            if remaining <= 0 or not select.select([child.stdout], [], [], max(0, remaining))[0]:
                raise TimeoutError("readiness deadline exceeded")
            block = os.read(child.stdout.fileno(), 1)
            if not block:
                raise ValueError("EOF before readiness")
            line.extend(block)
            if len(line) > 4096:
                raise ValueError("readiness exceeds 4096 bytes")
        ready = json.loads(line)
        if not isinstance(ready, dict) or not isinstance(ready.get("listening"), str):
            raise ValueError("invalid readiness schema")
        return ready
    except (OSError, ValueError) as error:
        sampler = sample_timeout_stacks(child) if TIMEOUT_SAMPLE else None
        before_cleanup = kill_group(child)
        child.wait(timeout=5)
        captured = []
        for stream in (child.stdout, child.stderr):
            os.set_blocking(stream.fileno(), False)
            try:
                captured.append(os.read(stream.fileno(), 4097)[:4096])
            except BlockingIOError:
                captured.append(b"")
        output = (bytes(line) + captured[0])[:4096]
        details = (
            f"TCP startup failed: {error}; elapsed={time.monotonic() - started:.3f}s; "
            f"exit_before_cleanup={before_cleanup}; exit={child.returncode}; "
            f"stdout_prefix={output!r}; stderr_prefix={captured[1]!r}"
        )
        if sampler is not None:
            details += f"; {sampler}"
            if b'"listening"' in captured[0]:
                details += "; readiness_completed_during_sampling=true"
        raise AssertionError(details) from error
