# MangaHub

Manga tracker built for IT096IU (Net-Centric Programming). Three independent Go programs:

|      Program    |     Path      |                             Role                               |                Default port            |
|-----------------|---------------|----------------------------------------------------------------|----------------------------------------|
| Catalog service | `cmd/catalog` |         gRPC service, owns the `manga` table (SQLite)          |                9092 (gRPC)             |
|      Backend    | `cmd/backend` | Gin REST + WebSocket, TCP hub, UDP hub, users/library (SQLite) | 8080 (HTTP+WS), 9090 (TCP), 9091 (UDP) |
|     TUI client  | `cmd/tui`     |                      `tview` terminal UI                       | - - - - - - - - - - - - - - - - - - - -|

## Prerequisites
- Go 1.25 or later (the module is pinned in `go.mod`)
- No CGO, no Docker, no external database (SQLite via `modernc.org/sqlite`)
- A terminal with UTF-8 support (Windows Terminal / PowerShell is fine)

## Run (4 terminals, in this order)
```bash
# 1. gRPC catalog (seeds 31 manga from seed.json on first start)
go run ./cmd/catalog

# 2. backend
go run ./cmd/backend

# 3. TUI session A      4. TUI session B (same or another account)
go run ./cmd/tui
```
PowerShell: set variables with `$env:JWT_SECRET="..."` before `go run`.
All settings are optional environment variables (the programs do not read a `.env` file); see `.env.example` for names and defaults.

## Demo accounts
Register from the TUI login screen (Register button). The account named **`admin`**
(`ADMIN_USERNAME`) is the admin: register it first, then press `R` in the Browse screen
to release a new chapter of the selected manga.

## TUI keys
`F1` Browse | `F2` Library | `F3` Discussion | `F4` Alerts | `F5` Status/Help | `Ctrl-C` quit

- Browse: `/` search, `Enter` add to library, `R` release chapter (admin)
- Library: `Enter` edit chapter/status, `r` refresh
- Discussion: `Enter` in *Room* joins a room, `Tab` switches room/message
- Alerts: `s` subscribe, `u` unsubscribe (UDP)

## Tests
```bash
go test ./...          # all packages
go test -race ./...    # recommended (needs a C toolchain on some platforms)
```
Covers: auth validation, 401/403, per-user isolation, progress validation, concurrent
updates, TCP push isolation, UDP subscribers, WebSocket rooms, gRPC errors and
catalog-down (503), restart persistence.

## Regenerate protobuf stubs (only if `proto/catalog.proto` changes)
```bash
protoc --go_out=. --go_opt=module=mangahub --go-grpc_out=. --go-grpc_opt=module=mangahub proto/catalog.proto
```

## Known limitations
- UDP is best-effort: lost datagrams are not retried; subscriptions are in memory only.
- TCP sessions, UDP subscribers and chat rooms are in memory; they are lost on restart.
- WebSocket `CheckOrigin` accepts any origin; the JWT may be sent as `?token=` (browser clients).
- Redis cache (optional extension) is not implemented.
- JWT secret falls back to an insecure development value if `JWT_SECRET` is unset.
