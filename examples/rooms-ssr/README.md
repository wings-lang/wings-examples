# Wings Rooms SSR (Modes B, B+, and C)

Full-stack Wings web application built on `wings-web` and `io.tcp.listen`, sharing the same HTML components across:

- **Mode B (Full-Page SSR)**: `GET /rooms`, `POST /rooms`, `GET /rooms/:id`, `POST /rooms/:id/join`, `POST /rooms/:id/leave` with `303 See Other` PRG redirects, session/CSRF/permission checks, context-aware HTML escaping, split TCP reads, request size limits, and read timeouts.
- **Mode B+ (htmx + SSE)**: `HX-Request: true` returns the `#room-members` fragment with `X-Room-Instance` / `X-Room-Version` headers; `GET /rooms/:id/events` streams versioned SSE updates with latest-snapshot coalescing and bounded slow-client eviction.
- **Mode C (Stateful LiveView)**: `GET /rooms/:id/live` upgrades over RFC 6455 WebSocket after Origin and session validation, spawns one `LiveView` actor per tab (independent filter, page, and render version over shared `Room` state), and sends component-level `replace` / `reset` JSON patches.

## Run verification

From the `wings-examples` repository root (with `wings` and `wings-runtime` on `PATH` or `WINGS_BIN_DIR` set):

```sh
python3 scripts/verify_rooms_ssr.py
```
