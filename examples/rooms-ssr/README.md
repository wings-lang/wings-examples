# Wings Rooms SSR (Modes B, B+, and C)

Full-stack Wings web application built on `wings-web`, `wings-live` and `io.tcp.listen`, sharing HTML components across:

- **Mode B (Full-Page SSR)**: `GET /rooms`, `POST /rooms`, `GET /rooms/:id`, `POST /rooms/:id/join`, `POST /rooms/:id/leave` with `303 See Other` PRG redirects, session/CSRF/permission checks, context-aware HTML escaping, split TCP reads, request size limits, and read timeouts.
- **Mode B+ (htmx-compatible fragments + SSE)**: the TypeScript client submits the two membership forms with `HX-Request: true` without loading htmx. Form responses and `GET /rooms/:id/events` snapshots preserve the page's filter and share one version guard. The server coalesces pending snapshots and disconnects slow clients. Without JavaScript the same forms use Mode B.
- **Mode C (Stateful LiveView)**: open `/rooms/:id?mode=live` with a valid session. `GET /rooms/:id/live` checks Origin and session before upgrading. Each tab has a `LiveView` actor and a bounded outbox. The view sends a `room-panel` snapshot, then versioned text, attribute, component and keyed member updates. The shared `Room` owns membership. A disconnect releases the subscription; reconnecting builds a new view.

## Run verification

Use matching sibling `wings-web` and `wings-live` sources and a compiler/runtime with per-actor function pruning and `--spawn-heap`. From the `wings-examples` repository root with `wings` and `wings-runtime` on `PATH`:

```sh
wings test examples/rooms-ssr/src/live_tests.wings
python3 scripts/verify_rooms_ssr.py
(cd ../wings-live && npm ci && npm test)
python3 scripts/live_rooms.py --browser --views 8
```

The Python scripts also accept `WINGS_BIN_DIR`. The browser test uses Node.js 22.18+, installed Chrome and temporary loopback sessions. Omit `--browser` to sample only the protocol. The sample uses 1–16 concurrent views and ten rounds. RSS includes connections, actors, shared allocations and allocator noise. Timing starts before sending each round; sizes are compact JSON, not wire bytes. These checks do not establish production capacity.

For a local demo, run `python3 scripts/live_rooms.py --preview` and open the printed URL in two tabs. The preview helper sets a demo cookie scoped to `/rooms/1` and redirects to the Wings application. Both listeners bind to loopback and stop after one hour or on Ctrl+C. Do not expose the preview helper to a network.

`client/rooms.ts` is the browser entry point. Regenerate `src/assets.wings` after changing the client or its dependencies. Append `--check` to the embed command to check for stale assets.

```sh
cd ../wings-live
node_modules/.bin/tsc -p ../wings-examples/examples/rooms-ssr/client
npm run embed -- ../wings-examples/examples/rooms-ssr/client/rooms.ts ../wings-examples/examples/rooms-ssr/src/assets.wings
```

`scripts/verify_rooms_ssr.py` defines the runtime options shared by both checks. The sample allows 32 members and 96 UTF-8 bytes per display name. It sets `--heap-records 1024`, `--spawn-heap LiveView=1024`, `--spawn-heap Room=512` and `--spawn-heap SessionStore=512`. The demo sessions are test fixtures, not a login system.
