# qits-events-goservice

The platform's **event bus** in Go, replacing the native Quarkus `qits-events-service` (`qits-3707`).

## Surface

Serves the exact `/events` wire contract of `qits-events-service`:

| Route | Purpose |
| --- | --- |
| `GET /events/api/events` | Budgeted paged reads (`order=desc|asc|stored`, `limit` ≤ 500, 1 MiB byte budget, `cursor`, `name`, `since`, `q`, `attr`, `environment`, `ProjectChanged` slug widening) and `?parentId=` child walks. Whole-page serialized with `Content-Length`. |
| `GET /events/api/events/names` | Distinct event names, sorted alphabetically. |
| `GET /events/api/events/{id}` | Read one event by id. |
| `POST /events/api/events` | Manual event creation (UUIDv7 id, `sender` stamped from caller `sub`). |
| `PUT /events/api/events/{id}` | Idempotent bus publish (201 created + live fan-out, 200 exact replay, 403 cross-sender, 400 mismatched UUID reuse). |
| `DELETE /events/api/events/{id}` | Delete one event. |
| `GET /events/stream` | Live WebSocket fan-out (`{"subscribe":[...]}`, `qits.bearer` subprotocol, `1013` close on overflow). |
| `GET /events/api/stream` | Live Server-Sent Events fan-out (`?names=A,B` / `*`, `: open`, 20s `: keepalive`, `id:` + `data:`). |
| `GET /events/q/health/*` | Liveness, readiness and started probes. |
| `GET /events/q/openapi` | Embedded OpenAPI document (`docs/openapi.yml`). |

## Short cutover read-merge (`QITS_EVENTS_JAVA_ORIGIN`)

During the short migration window (~15-30 minutes after cutover), `QITS_EVENTS_JAVA_ORIGIN` defaults to `http://<QITS_ENVIRONMENT>-qits-events:8080` so read routes (`GET /events/api/events`, `GET /events/api/events/{id}`, `GET /events/api/events/names`) also query the Java service and merge results (deduplicating by `id`, resolving bare `order=stored` cursors against Java if absent locally). Writes go exclusively to Go's Postgres database. Once the migration window has passed and `qits-events-service` is ready to retire, set `QITS_EVENTS_JAVA_ORIGIN=off` and remove `internal/upstream`.

## Build and test

```bash
sqlc generate
go run qits.wohlben.eu/qits-integrations-golib/openapigen generate   # after a change in docs/openapi.yml
go vet ./...
CGO_LDFLAGS=-L$HOME/.cache/pact-ffi LD_LIBRARY_PATH=$HOME/.cache/pact-ffi go test ./...
```

## Golden masters

`golden-masters/` holds this service's recorded answers, one directory per provider state. A release
publishes them as a Maven, an npm and a Go package (`.config/qits/release.yml`), and the consumers'
pact tests read them there. A version stays available only while its release tag does: a new platform
packs the Go module from that tag.
