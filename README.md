# Wings examples

Use a matching Wings 0.0.6 source build with named package exports and static HTTP routes. Put `wings` and `wings-runtime` on `PATH`, or set `WINGS_BIN_DIR` to their absolute directory. The tools run trusted source on loopback. The pinned dependencies in each project's `vendor/sha256` allow offline builds without a Wings source checkout.

```sh
wings check examples/agent --frozen
wings check examples/packages --frozen
python3 scripts/verify_examples.py
```

The checks need Python 3.10+ and Node.js 22+. They build temporary bundles and use temporary ports and storage. Run the individual `scripts/verify_*.py` programs to focus on one application.

- [Rooms](examples/rooms): POST `[room_id, capacity]` to `/create` (1 to 32 members). `invalid_capacity` creates no room; `exists` never changes the limit. Run `python3 scripts/verify_rooms.py` to race eight clients for the last seat.
- [Rooms SSR & LiveView](examples/rooms-ssr): HTML, SSE and per-tab incremental views. This example uses sibling `wings-web` and `wings-live` sources instead of pinned archives. Run `python3 scripts/verify_rooms_ssr.py`.
- [Agent](examples/agent): asynchronous HTTP, cancellation and journal recovery. `python3 scripts/verify_agent.py --notes-port 9000` starts the local notes fixture. The direct endpoint accepts a caller-supplied URL; only expose it to trusted clients. POST `[]` to `/sessions/1/close` to retire an idle session. If `busy`, drain first. After `closing`, wait for a 404 before reopening the same journal.
- [Rooms soak](scripts/soak_rooms.py): mixed membership traffic against a reference model, plus entry-actor crash, abrupt process restart and idle expiry. Run `python3 scripts/soak_rooms.py --seconds 10 --output target/rooms-soak.json`.
- [Agent soak](scripts/soak_agent.py): run `python3 scripts/soak_agent.py --sessions 4 --clients 4 --seconds 30 --rate 20`. Full batches drain after 32 IDs per session. The driver reopens an old journal, checks retries and conflicts, then rotates to fresh IDs without restarting. The subsequent kill-and-recover test uses a separate store.
- [Gateway](examples/gateway): authenticated loopback access to Rooms and Agent. Run `python3 scripts/verify_gateway.py --clients 4 --rounds 2`.
- [Snapshot report](examples/packages): combine six pinned Wings libraries without host grants.

Both soak drivers use a fixed-size latency histogram and report Python peak RSS separately from sampled runtime heap. Agent's Python process includes the upstream fixture. Use `--output report.json` for the full report.

The `wings-http` archive at `55439ec705e2a680fd96a0a82d53f94197fca176` still declares `requires`. The current compiler infers grants from source. In `examples/agent/src/http`, `verify_agent.py` checks the protocol exports and response decoder against the pinned archive. The local request encoder adds HTTPS without a plaintext fallback.

## HTTP workload

Use a source build with routed admission stages and `io.tcp` TLS operations 4 and 5. Direct clients can POST `[]` to `/sessions/1/wait_ready` before writing: `1` means ready, `0` unavailable and `-1` another waiter. The gateway does not expose this administrative endpoint.

Use a release compiler with a matching runtime archive, `oha` and Python `psutil`. The Node and gateway modes require Node.js. From this checkout:

```sh
mkdir -p target
wings build-exe examples/rooms --listen http -o target/rooms-server
cp examples/rooms/src/room.wings target/room.wings
wings build-exe target/room.wings --listen http -o target/room-entry
python3 scripts/benchmark_rooms.py --help
python3 -m unittest discover -s scripts/tests -t scripts -p '*_tests.py'
```
