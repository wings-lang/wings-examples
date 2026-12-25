"""Bounded Rooms HTTP benchmark. Requires oha and Python psutil."""

import argparse
from contextlib import ExitStack, closing
from functools import partial
from http.client import HTTPConnection
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

import aot_support as aot
import measure_cpu
from verify_gateway import Client, gateway
from verify_rooms import expect, get, http_server, post, serve


def load(address, path, concurrency, token, duration, args, servers):
    command = ['oha', '-j', '--stats-success-breakdown', '--no-tui', '--http-version', '1.1',
               '-c', str(concurrency), '-z', duration, '-w', '-t', '2s', '-m', 'POST',
               '-T', 'application/json', '-d', '[]']
    if token:
        command.extend(['-H', f'Authorization: Bearer {token}'])
    if args.qps:
        command.extend(['-q', str(args.qps), '--latency-correction'])
    if args.rooms > 1:
        command.append('--rand-regex-url')
    command.append(f'http://{address}{path}')
    deadline = time.monotonic() + args.seconds + 6
    peak = 0
    with subprocess.Popen(command, stdout=subprocess.PIPE, preexec_fn=partial(aot.limit_child, args.cpu_limit)) as child:
        try:
            while True:
                peak = max(peak, sum(server.memory_info().rss for server in servers.values()))
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError('oha exceeded the load deadline')
                try:
                    output, _ = child.communicate(timeout=min(remaining, 0.05))
                    break
                except subprocess.TimeoutExpired:
                    continue
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
        if child.returncode:
            raise RuntimeError(f'oha exited with {child.returncode}')
    return json.loads(output), peak


def vm_deltas(before, after):
    summary = {key: after[key] - before[key] for key in ('completed_messages', 'rejected_messages', 'reactor_wake_writes')
               if key in before and key in after}
    gauges = ('allocator_requested_bytes', 'allocator_usable_bytes', 'allocator_slack_bytes',
              'requests_active', 'requests_ready', 'queued_messages')
    summary['gauges'] = {key: dict(before=before[key], after=after[key], delta=after[key] - before[key])
                         for key in gauges if key in before and key in after}

    def sample(name, start, end, counter):
        count = end[counter] - start.get(counter, 0)
        summary[name] = dict(samples=count, mean_us=round((end['sum_ns'] - start.get('sum_ns', 0)) / count / 1000, 3)
                             if count else None)

    for key in ('gc_pause', 'execution_slice', 'schedule_delay'):
        sample(key, before['latencies'][key], after['latencies'][key], 'count')
    handlers = {(row['actor'], row['handler']): row for row in before['handlers']}
    for row in after['handlers']:
        key = row['actor'], row['handler']
        sample('.'.join(key), handlers.get(key, {}), row, 'samples')
    return summary


def recover(client, path, members):
    started = time.monotonic()
    while True:
        reply = post(client, path, [], (200, 503))
        elapsed = time.monotonic() - started
        if isinstance(reply, dict) and sorted(reply['int_list']) == members:
            return round(elapsed * 1000, 3)
        if not isinstance(reply, str) or elapsed >= 2:
            raise AssertionError('members query failed to recover after load')
        time.sleep(0.005)


def measure(args, concurrency, quota):
    import psutil

    entry = args.mode == 'entry'
    route = None if entry else 'rooms:Room:join,leave,members'

    def endpoint(room, action):
        return f'/{action}' if entry else f'/rooms/{room}/{action}'

    timing = {}
    with ExitStack() as stack:
        token = None
        room_ids = range(1, args.rooms + 1)
        members = list(range(7, 7 + args.members))
        if args.mode == 'node':
            address = stack.enter_context(http_server([
                'node', aot.ROOT / 'scripts/rooms_reference.mjs', str(args.rooms), str(args.members)], cpu_limit=args.cpu_limit))
        else:
            options = ['--route-messages', str(args.route_messages)] if args.route_messages else []
            if entry:
                options.extend(['--rpc', 'join,leave,members'])
            if args.http_mode:
                options.extend(['--http-mode', args.http_mode])
            if args.partitions > 1:
                options.extend(['--entry-instances', str(args.partitions), '--http-partition', 'first-int'])
            if args.reactors is not None:
                options.extend(['--reactors', str(args.reactors)])
            if args.spin_us is not None:
                options.extend(['--spin-us', str(args.spin_us)])
            address = stack.enter_context(serve(args.binary.resolve(), None, 1024, *options, route=route,
                                                workers=args.workers, cpu_limit=args.cpu_limit))
            with closing(HTTPConnection(address, timeout=3)) as setup:
                for room in room_ids:
                    if not entry:
                        expect(setup, '/create', [room, 32], 'created')
                    for member in members:
                        expect(setup, endpoint(room, 'join'), [member], 'joined')
            backend = address
            metrics = stack.enter_context(closing(HTTPConnection(backend, timeout=3)))
            if args.mode == 'gateway':
                token = secrets.token_urlsafe(32)
                log = Path(stack.enter_context(tempfile.TemporaryDirectory())) / 'access.jsonl'
                address = stack.enter_context(gateway(backend, backend, f'http://{backend}', token, log,
                                                       timing=timing, cpu_limit=args.cpu_limit))

        client = stack.enter_context(closing(Client(address, token) if token else HTTPConnection(address, timeout=3)))
        for room in room_ids:
            expect(client, endpoint(room, 'members'), [], members)
        client.close()
        servers = {('node' if args.mode == 'node' else 'gateway' if token and server.name() == 'node' else 'vm'): server
                   for server in psutil.Process().children()}
        if len(servers) != (2 if token else 1):
            raise RuntimeError('unexpected server process count')
        path = endpoint(1 if args.rooms == 1 else '[1-8]', 'members')
        load(address, path, concurrency, token, '500ms', args, servers)
        if args.mode != 'node':
            before = get(metrics, '/metrics')
            metrics.close()
        if quota:
            quota.snapshot()
        start = {name: sum(server.cpu_times()[:2]) for name, server in servers.items()}
        result, peak = load(address, path, concurrency, token, f'{args.seconds}s', args, servers)
        cpu = {name: sum(server.cpu_times()[:2]) - start[name] for name, server in servers.items()}
        elapsed = sum(cpu.values())
        rss = sum(server.memory_info().rss for server in servers.values())
        recovery = recover(client, endpoint(1, 'members'), members)
        if quota:
            quota.snapshot()
        vm = None
        if args.mode != 'node':
            vm = vm_deltas(before, get(metrics, '/metrics'))
        for room in room_ids:
            expect(client, endpoint(room, 'members'), [], members)
        if args.mode != 'node' and get(metrics, '/faults'):
            raise AssertionError('VM fault during benchmark')

    if token:
        timing['log_us_per_write'] = round(timing['log_write_ms'] * 1000 / timing['log_writes'], 3)
        timing['upstream_us_per_reply'] = round(timing['upstream_ms'] * 1000 / timing['upstream_replies'], 3)
    statuses = result['statusCodeDistribution']
    successes = statuses.get('200', 0)
    seconds = result['summary']['total']
    percentiles = result['latencyPercentilesSuccessful']
    return dict(mode=args.mode, rooms=args.rooms, members=args.members, concurrency=concurrency,
                workers=args.workers if args.mode != 'node' else None,
                http_mode=(args.http_mode or 'split') if args.mode != 'node' else None,
                reactors=(args.reactors or args.workers) if args.mode != 'node' else None,
                partitions=args.partitions if args.mode in ('direct', 'gateway') else None,
                spin_us=args.spin_us, target_qps=args.qps,
                duration_s=seconds, job_cpu_quota_us=args.cpu_quota_us, job_cpu_period_us=args.cpu_period_us,
                process_cpu_s=cpu, sampled_peak_rss_bytes=max(peak, rss), recovery_probe_ms=recovery,
                vm=vm, gateway_lifetime=timing or None,
                route_messages=args.route_messages, http=statuses, transport_errors=result['errorDistribution'],
                ok_qps=round(successes / seconds), cores=round(elapsed / seconds, 3), rss_bytes=rss,
                cpu_us_per_ok=round(elapsed * 1e6 / successes, 2) if successes else None,
                success_us={key: round(percentiles[key] * 1e6, 1) for key in ('p50', 'p95', 'p99')} if successes else None)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path)
    parser.add_argument('--mode', choices=['direct', 'entry', 'node', 'gateway'], default='direct')
    parser.add_argument('--qps', type=int, help='target aggregate rate with corrected latency')
    parser.add_argument('--seconds', type=int, default=3)
    parser.add_argument('--repeat', type=int, default=1)
    parser.add_argument('--workers', type=int)
    parser.add_argument('--http-mode', choices=['split', 'local'])
    parser.add_argument('--reactors', type=int, help='network shards (defaults to worker count)')
    parser.add_argument('--partitions', type=int, help='independent registries selected by room ID')
    parser.add_argument('--spin-us', type=int)
    measure_cpu.add_arguments(parser)
    parser.add_argument('--rooms', type=int, choices=[1, 8], default=1)
    parser.add_argument('--members', type=int, choices=[1, 8, 32], default=1)
    parser.add_argument('--route-messages', type=int)
    parser.add_argument('--concurrency', nargs='+', type=int, default=[1, 8, 14, 16, 32, 64])
    args = parser.parse_args(argv)
    if args.mode == 'node' and any(value is not None for value in (args.workers, args.reactors, args.spin_us, args.binary, args.http_mode)):
        parser.error('Node does not accept Wings runtime options')
    if args.mode == 'entry' and args.rooms != 1:
        parser.error('single-stage entry requires one room')
    if args.route_messages is not None and (args.mode not in ('direct', 'gateway') or not 3 <= args.route_messages <= 16384):
        parser.error('--route-messages requires a Wings backend and 3..=16384 slots for Rooms')
    args.binary = args.binary or aot.ROOT / ('target/room-entry' if args.mode == 'entry' else 'target/rooms-server')
    if args.workers is None:
        args.workers = 1 if args.http_mode == 'local' else 2
    if args.http_mode == 'local' and (args.reactors not in (None, args.workers) or args.spin_us is not None):
        parser.error('local HTTP requires one reactor per worker and no --spin-us')
    if args.reactors is not None and not 1 <= args.reactors <= args.workers:
        parser.error('reactors must be 1..=workers')
    if args.partitions is None:
        args.partitions = 1
    elif args.mode not in ('direct', 'gateway') or not 1 <= args.partitions <= (args.reactors or args.workers):
        parser.error('--partitions requires a Wings registry and 1..=reactors instances')
    if not 1 <= args.workers <= 16 or (args.spin_us is not None and not 0 <= args.spin_us <= 1500):
        parser.error('workers must be 1..=16 and spin-us 0..=1500')
    if args.qps is not None and not 1 <= args.qps <= 1_000_000:
        parser.error('qps must be 1..=1000000')
    if not 1 <= args.seconds <= 60 or not 1 <= args.repeat <= 10:
        parser.error('seconds must be 1..=60 and repeat 1..=10')
    args.cpu_limit = max(20, (args.seconds + 2) * (2 * args.workers + 2))
    if not all(1 <= count <= 64 for count in args.concurrency):
        parser.error('concurrency must be in 1..=64')
    return args


def main():
    args = parse_args()
    quota = measure_cpu.from_arguments(args)
    for trial in range(1, args.repeat + 1):
        for count in args.concurrency:
            print(json.dumps(dict(trial=trial, **measure(args, count, quota))), flush=True)


if __name__ == '__main__':
    main()
