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

## Retention

The log does not grow forever (`qits-5384`). A purge goroutine deletes events whose `created_at` (the
time this service stored them, not the publisher's `occurredAt`) is older than their retention.

| Setting | Default | Meaning |
| --- | --- | --- |
| `QITS_EVENTS_RETENTION` | `720h` (30 days) | Retention of every name neither kept nor overridden. `off` disables the purge. |
| `QITS_EVENTS_RETENTION_OVERRIDES` | empty | Comma list of `Name=duration`, a retention of its own for each name (e.g. `ReleaseRequestStepChanged=240h,TargetLeaseChanged=240h`). |
| `QITS_EVENTS_RETENTION_KEEP` | empty | Names never purged, **added** to the built-in list below; it never replaces it. |
| `QITS_EVENTS_PURGE_INTERVAL` | `1h` | Time between two runs. The first run starts one minute after start-up. |
| `QITS_EVENTS_PURGE_BATCH` | `5000` | Most rows one `DELETE` removes. |

**Kept names** are never purged, because consumers rebuild their state from their whole history (a
listener replaying from the epoch) or read them with no window (the checkout daemon): `ProjectCreated`,
`ProjectChanged`, `ProjectDeleted`, `DeploymentActive`, `SoftwareRelease`, `RepositoryRenamed`,
`TargetDeleted`, `UserDeleted`, `ReleaseRequestStateChanged`.

**The 8-day floor.** No retention, the default or an override, may be shorter than `192h`: the witness
windows of qits-workspaces waits read up to 7 days back. A shorter value, a malformed override, a name
overridden twice, or a name that is both kept and overridden refuses start-up.

**One purger.** Each run takes `pg_try_advisory_lock` on one pooled connection and skips the run when
another instance holds it (a `start-first` overlap). It deletes batch by batch, oldest first, with a
200 ms pause between batches, and logs the rows deleted per class and the run's duration. An error ends
the run and is logged.

**Space.** After a run that deleted rows it runs a plain `VACUUM (ANALYZE) event`, so new inserts reuse
the freed pages and the table stops growing. When a run deleted at least 10 % of the rows, and at most
once a day, it then rebuilds every index of `event` with `REINDEX INDEX CONCURRENTLY`, one after the
other (an invalid leftover of an interrupted rebuild is dropped concurrently). It never runs `VACUUM FULL`
or `CLUSTER` and never rewrites the table, which every service reads. A failing vacuum or rebuild (for
instance a role not allowed to run it) is logged and the purge goes on.

**Purged cursors.** A durable listener's stored-order cursor whose row was purged would otherwise answer
`400 cursor names no event in the log`. When the unknown id is a UUIDv7 older than the shortest retention
in force, the read resumes at the id's embedded time minus 5 minutes (the margin covers the gap between
the publisher minting the id and this service storing the row), so no surviving event is skipped and the
older events of kept names are not handed out again. Any other unknown id still answers 400; with
retention `off` the rule is disabled.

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
