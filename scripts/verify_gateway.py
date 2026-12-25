"""Exercise both applications through the loopback gateway, using real VM processes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import secrets
import tempfile
import threading
import time
from urllib.parse import urlsplit
from uuid import UUID

import aot_support as aot
from verify_agent import NotesHandler, notes_service, ROUTE
from verify_rooms import expect, get, http_server, post, serve, wait_for

GATEWAY = aot.ROOT / 'examples/gateway'
OPERATION = 9007199254740993
TITLE = 'private note for retry'


def gateway(rooms, agent, service, token, log, *, timing=None, cpu_limit=20):
    environment = dict(os.environ, WINGS_GATEWAY_TOKEN=token, WINGS_ACCESS_LOG=str(log),
                       WINGS_GATEWAY_PORT='0', WINGS_ROOMS_PORT=str(urlsplit('//' + rooms).port),
                       WINGS_AGENT_PORT=str(urlsplit('//' + agent).port), WINGS_NOTES_PORT=str(urlsplit(service).port))
    environment['WINGS_GATEWAY_TIMING'] = '1' if timing is not None else '0'
    return http_server(['node', GATEWAY / 'server.mjs'], env=environment, cpu_limit=cpu_limit, timing=timing)


class Client(HTTPConnection):
    def __init__(self, address, token):
        super().__init__(address, timeout=6)
        self.authorization = f'Bearer {token}'
        self.responses = []

    def request(self, method, url, body=None, headers=None):
        super().request(method, url, body, {'Authorization': self.authorization, **(headers or {})})

    def getresponse(self):
        response = super().getresponse()
        request_id = response.getheader('X-Request-ID')
        if not request_id or UUID(request_id).version != 4:
            raise AssertionError(f'Invalid request ID: {request_id!r}')
        self.responses.append((request_id, response.status))
        return response


def open_session(client, session):
    expect(client, '/agent/open', [session], 'opened')
    wait_for('agent recovery', lambda: post(client, f'/agent/{session}/recovery', []) == {'string': 'ready'})


def completed(client, session, operation, expected_status):
    def read_receipt():
        nonlocal receipt
        receipt = post(client, f'/agent/{session}/result', [operation])
        return receipt['outcome'] != {'string': 'pending'}

    receipt = None
    wait_for(f'session {session} operation {operation}', read_receipt)
    if (receipt['outcome'] != {'string': 'completed'} or receipt['status'] != expected_status
            or receipt['note_id'] <= 0):
        raise AssertionError(f'Unexpected receipt: {receipt}')
    return receipt


def check_boundary(client):
    for path, body, headers, expected in [
        ('/rooms/create', '[]', {'Authorization': 'Bearer wrong'}, 401),
        ('/rooms/create', '[]', {'Origin': 'https://example.org'}, 403),
        ('/agent/open', '[1,"http://127.0.0.1:1",123]', {}, 400),
        ('/agent/open', '[0]', {}, 400),
        ('/rooms/create', '[', {}, 400),
        ('/rooms/create', '[1]', {'Content-Type': 'text/plain'}, 415),
        ('/rooms/create', ' ' * 4097, {}, 413),
        ('/rooms/1/members?secret=hidden', '[]', {}, 404),
        ('/agent/1/start', '[]', {}, 404),
    ]:
        client.request('POST', path, body, {'Content-Type': 'application/json', **headers})
        response = client.getresponse()
        if response.status != expected or 'error' not in json.loads(response.read()):
            raise AssertionError(f'{path}: expected {expected}, got {response.status}')
    for app in ('rooms', 'agent'):
        get(client, f'/{app}/metrics', 404)
        get(client, f'/{app}/faults', 404)
        if get(client, f'/{app}/readyz') != {'ready': True}:
            raise AssertionError(f'{app} is not ready')


def check_upstream_failures(parent, token):
    replies = iter([b'302 Found\r\nLocation: /other\r\nContent-Length: 0\r\n\r\n',
                    b'200 OK\r\nContent-Length: 42\r\n\r\n{}',
                    b'200 OK\r\nContent-Length: 1048577\r\n\r\n',
                    b'200 OK\r\nContent-Length: 11\r\n\r\n{"ok":true}'])

    class Upstream(BaseHTTPRequestHandler):
        def do_GET(self):
            self.wfile.write(b'HTTP/1.1 ' + next(replies))

    with ThreadingHTTPServer(('127.0.0.1', 0), Upstream) as server, ExitStack() as stack:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        stack.callback(worker.join, 2)
        stack.callback(server.shutdown)
        backend = f'127.0.0.1:{server.server_port}'
        address = stack.enter_context(gateway(backend, backend, f'http://{backend}', token, parent / 'errors.jsonl'))
        client = stack.enter_context(closing(Client(address, token)))
        for _ in range(3):
            if get(client, '/rooms/readyz', 502) != {'error': 'backend_unavailable'}:
                raise AssertionError('expected rejection of invalid upstream response')
        if get(client, '/rooms/readyz') != {'ok': True}:
            raise AssertionError('gateway did not recover after a bad upstream response')


def check_logs(log, token, responses, joined):
    raw = log.read_text()
    if any(secret in raw for secret in (token, TITLE, 'secret=hidden', 'Bearer wrong')):
        raise AssertionError('Gateway recorded sensitive input')
    records = [json.loads(line) for line in raw.splitlines()]
    if (len(dict(responses)) != len(responses) or
            sorted((row['request_id'], row['status']) for row in records) != sorted(responses)):
        raise AssertionError('Expected one distinct log entry for each HTTP response')
    if any(row['duration_ms'] < 0 or not row['time'] for row in records):
        raise AssertionError('Invalid request timing')
    if any(not 0 <= row.get('upstream_ms', -1) <= row['duration_ms'] for row in records if row['status'] == 200):
        raise AssertionError('Invalid upstream timing')
    lookup = ['node', GATEWAY / 'lookup.mjs', log]
    match = json.loads(aot.command([*lookup, joined]).stdout)
    if (match['request_id'], match['app'], match['room_id'], match['handler']) != (joined, 'rooms', '1', 'join'):
        raise AssertionError(f'Incorrect request lookup: {match}')
    aot.command([*lookup, joined[:-1]], expected=1)
    history = aot.command([*lookup, '1', OPERATION]).stdout.splitlines()
    handlers = [json.loads(line)['handler'] for line in history]
    if handlers.count('create') != 2 or handlers.count('result') < 2:
        raise AssertionError(f'Missing agent retry history: {history}')
    aot.command([*lookup, '2', OPERATION], expected=1)


def room_cycle(client, key, turn):
    user = key * 100 + turn
    expect(client, f'/rooms/{key}/join', [user], 'joined')
    expect(client, f'/rooms/{key}/members', [], [user])
    expect(client, f'/rooms/{key}/leave', [user], 'left')
    expect(client, f'/rooms/{key}/members', [], [])


def agent_cycle(client, key, turn):
    operation = turn * 4 + 1
    create = [operation, f'note-{key}-{turn}']
    expect(client, f'/agent/{key}/create', create, 'inflight')
    note = completed(client, key, operation, 201)['note_id']
    expect(client, f'/agent/{key}/create', create, 'completed')
    for handler in ('read', 'update', 'delete'):
        operation += 1
        args = [operation, note]
        if handler == 'update':
            args.append(f'edited-{key}-{turn}')
        expect(client, f'/agent/{key}/{handler}', args, 'inflight')
        if completed(client, key, operation, 200)['note_id'] != note:
            raise AssertionError(f'{handler} returned a note from another session')


def workload(address, token, clients, rounds):
    start = threading.Barrier(clients, timeout=10)
    deadline = time.monotonic() + 60

    def exercise(key):
        samples = {'rooms': [], 'agent': []}
        with closing(Client(address, token)) as client:
            expect(client, '/rooms/create', [key, 32], 'created')
            open_session(client, key)
            start.wait()
            for turn in range(rounds):
                for app, cycle in [('rooms', room_cycle), ('agent', agent_cycle)]:
                    before = time.monotonic()
                    cycle(client, key, turn)
                    after = time.monotonic()
                    if after > deadline:
                        raise TimeoutError('Gateway workload exceeded 60 seconds')
                    samples[app].append((after - before) * 1000)
            return samples, client.responses

    before_calls = len(NotesHandler.calls)
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=clients) as pool:
        results = list(pool.map(exercise, range(2, clients + 2)))
    elapsed = time.monotonic() - started
    if len(NotesHandler.calls) - before_calls != clients * rounds * 4:
        raise AssertionError('Unexpected number of upstream operations during workload')
    responses = [entry for _, batch in results for entry in batch]
    summary = {'clients': clients, 'rounds': rounds, 'http_requests': len(responses),
               'elapsed_s': round(elapsed, 3), 'requests_per_s': round(len(responses) / elapsed, 1)}
    for app in ('rooms', 'agent'):
        samples = sorted(duration for timings, _ in results for duration in timings[app])
        summary[app] = {'cycles': len(samples), 'p50_ms': round(samples[math.ceil(len(samples) * .5) - 1], 3),
                        'p95_ms': round(samples[math.ceil(len(samples) * .95) - 1], 3)}
    print(json.dumps(summary))
    return responses


def verify(vm, parent, clients=2, rounds=1):
    token = secrets.token_hex(32)
    check_upstream_failures(parent, token)
    store = parent / 'journal'
    store.mkdir()
    log = parent / 'access.jsonl'
    responses = []
    with notes_service() as service:
        for restart in (False, True):
            with ExitStack() as stack:
                room_stack = stack.enter_context(ExitStack())
                rooms = room_stack.enter_context(serve(vm, parent / 'rooms', 64))
                agent = stack.enter_context(serve(vm, parent / 'agent', 64, '--host-io', 'io.tcp,clock.now_ms',
                                                  '--journal-dir', store, route=ROUTE))
                address = stack.enter_context(gateway(rooms, agent, service, token, log))
                client = stack.enter_context(closing(Client(address, token)))
                check_boundary(client)
                post(client, '/rooms/1/members', [], 404)
                expect(client, '/rooms/create', [1, 32], 'created')
                expect(client, '/rooms/1/members', [], [])
                expect(client, '/rooms/1/join', [7], 'joined')
                if not restart:
                    joined = client.responses[-1][0]
                client.close()
                expect(client, '/rooms/1/members', [], [7])
                open_session(client, 1)
                expect(client, '/agent/1/create', [OPERATION, TITLE], 'completed' if restart else 'inflight')
                receipt = completed(client, 1, OPERATION, 201)
                if not restart:
                    original = receipt
                elif receipt != original:
                    raise AssertionError('Restart changed the receipt')
                if NotesHandler.calls != [('POST', '/notes')]:
                    raise AssertionError('Retry repeated a committed operation')
                if restart:
                    responses.extend(workload(address, token, clients, rounds))
                room_stack.close()
                get(client, '/rooms/readyz', 502)
                if get(client, '/agent/healthz') != {'ok': True}:
                    raise AssertionError('Rooms shutdown affected the agent')
                responses.extend(client.responses)
    check_logs(log, token, responses, joined)
    print('Gateway isolation, restart, request lookup and workload checks passed')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clients', type=int, choices=range(1, 9), default=4)
    parser.add_argument('--rounds', type=int, choices=range(1, 9), default=2)
    arguments = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='wings-gateway-') as temporary:
        parent = Path(temporary)
        for app in ('rooms', 'agent'):
            aot.command([aot.COMPILER, 'build-app', aot.ROOT / 'examples' / app, '--frozen', '-o', parent / app])
        verify(aot.VM, parent, arguments.clients, arguments.rounds)
