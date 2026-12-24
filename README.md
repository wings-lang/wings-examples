# Wings examples

Use a matching Wings 0.0.6 source build with named package exports and static HTTP routes. Put `wings` and `wings-runtime` on `PATH`, or set `WINGS_BIN_DIR` to their absolute directory. The tools run trusted source on loopback. The pinned dependencies in each project's `vendor/sha256` allow offline builds without a Wings source checkout.

```sh
wings check examples/agent --frozen
wings check examples/packages --frozen
python3 scripts/verify_examples.py
```

The checks need Python 3.10+ and Node.js 22+. They build temporary bundles and use temporary ports and storage. Run the individual `scripts/verify_*.py` programs to focus on one application.

- [Rooms](examples/rooms): keyed PID routes, reconnects, expiry and capacity. Run `python3 scripts/verify_rooms.py`.
- [Agent](examples/agent): asynchronous HTTP, cancellation and journal recovery. `python3 scripts/verify_agent.py --notes-port 9000` starts the local notes fixture. The direct endpoint accepts a caller-supplied URL; only expose it to trusted clients.
- [Rooms soak](scripts/soak_rooms.py): mixed membership traffic against a reference model, plus entry-actor crash, abrupt process restart and idle expiry. Run `python3 scripts/soak_rooms.py --seconds 10 --output target/rooms-soak.json`.
- [Agent soak](scripts/soak_agent.py): mixed note CRUD across sessions with deduplication, conflicts, timeouts, cancellation and injected upstream failures, then a runtime kill and journal recovery check. Run `python3 scripts/soak_agent.py --seconds 10 --output target/agent-soak.json`.
- [Gateway](examples/gateway): authenticated loopback access to Rooms and Agent. Run `python3 scripts/verify_gateway.py --clients 4 --rounds 2`.
- [Snapshot report](examples/packages): combine six pinned Wings libraries without host grants.

## HTTP workload

Use a release compiler with a matching runtime archive, `oha` and Python `psutil`. The Node and gateway modes require Node.js. From this checkout:

```sh
mkdir -p target
wings build-exe examples/rooms --listen http -o target/rooms-server
wings build-exe examples/rooms/src/room.wings --listen http -o target/room-entry
python3 scripts/benchmark_rooms.py --help
python3 -m unittest discover -s scripts/tests -t scripts -p '*_tests.py'
```
