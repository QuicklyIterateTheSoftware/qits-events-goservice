# qits-events-goservice

The platform's **event bus** in Go, replacing the native Quarkus `qits-events-service` (`qits-3707`).

## Surface

Serves the exact `/events` wire contract of `qits-events-service`:

| Route | Purpose |
| --- | --- |
| `GET /events/api/events` | Budgeted paged reads (`order=desc|asc|stored`, `limit` ≤ 500, 1 MiB byte budget, `cursor`, `name`, `since`, `q`, `attr`, `environment`, project filter below) and `?parentId=` child walks. Whole-page serialized with `Content-Length`. |
| `GET /events/api/events/names` | Distinct event names, sorted alphabetically. |
| `GET /events/api/events/{id}` | Read one event by id. |
| `POST /events/api/events` | Manual event creation (UUIDv7 id, `sender` stamped from caller `sub`). |
| `PUT /events/api/events/{id}` | Idempotent bus publish (201 created + live fan-out, 200 exact replay, 403 cross-sender, 400 mismatched UUID reuse). |
| `DELETE /events/api/events/{id}` | Delete one event. |
| `GET /events/stream` | Live WebSocket fan-out (`{"subscribe":[...]}`, `qits.bearer` subprotocol, `1013` close on overflow). |
| `GET /events/api/stream` | Live Server-Sent Events fan-out (`?names=A,B` / `*`, `: open`, 20s `: keepalive`, `id:` + `data:`). |
| `GET /events/q/health/*` | Liveness, readiness and started probes. |
| `GET /events/q/openapi` | Embedded OpenAPI document (`docs/openapi.yml`). |

## Events of a project

`attr=projectid=<slug or id>` finds the events of a project whichever way they name it and it was asked for:
`"projectId"` with its id or a slug, or `"projectSlug"` with a slug (`qits-5439`). Id and slugs come from the
stored `ProjectCreated` and `ProjectChanged` events, so those two must keep both `projectId` and `slug`. A
value they do not know is looked for as it is under both keys. A slug used again after its project was
deleted stands for both projects. Every other `attr` key, `projectslug` too, matches only its own literal key.

## Short cutover read-merge (`QITS_EVENTS_JAVA_ORIGIN`)

During the short migration window (~15-30 minutes after cutover), `QITS_EVENTS_JAVA_ORIGIN` defaults to `http://<QITS_ENVIRONMENT>-qits-events:8080` so read routes (`GET /events/api/events`, `GET /events/api/events/{id}`, `GET /events/api/events/names`) also query the Java service and merge results (deduplicating by `id`, resolving bare `order=stored` cursors against Java if absent locally). Writes go exclusively to Go's Postgres database. Once the migration window has passed and `qits-events-service` is ready to retire, set `QITS_EVENTS_JAVA_ORIGIN=off` and remove `internal/upstream`.

## What belongs on the bus, and how much

The owner's rule: **less than one event per second and service.** A service that sends more dispatches too
much. Only outcomes belong here (released, failed, deployed). Progress (a step runs, a lease moved, a usage
figure changed) belongs on the service's own live API.

Before you declare a new event, ask **who acts on it**. It is one if it says how something came out, that
somebody has to act, or that a thing others keep or follow is another now (renamed, deleted). If nobody acts on it:

| What you want to tell | Where it goes |
| --- | --- |
| a measurement: counts, tokens, CPU, memory, disk | a metric of the service, or an answer that is read where it is shown |
| a state in between: queued, starting, running, busy | the service's own live stream (package `live` of qits-integrations-golib) |
| that an open page should read again | the same live stream |

A test in each service that publishes holds its events to this, mostly `allowedevents_test.go`: it lists each event
with who acts on it, and fails for a new one that is not listed or whose name or state sounds like the table above.
Most of them use `eventrule` of qits-eventstream-golib (its README, "What may be an event").

The platform watches this itself (`qits-5566`), and refuses no publish because of it:

- `qits.events.publish.rate` is the events per second of each `publisher`: the average of the last 10
  minutes without the 2 busiest. So a burst of a minute does not count, however big.
- `qits.events.publish.rate.max` is the highest of them. The rule `publish-rate` in
  `.config/qits/observability.yml` judges it: WARN above 1, CRIT above 2, which opens a ticket.

Which service, and what it sends:

```bash
qits observe metrics --source _service/qits-events-goservice --name qits.events.publish.rate
qits events query --since 15m --limit 1000 -o json | jq -r '.events[] | .publisher + " " + .name' | sort | uniq -c | sort -rn
```

The figures are read from the log once a minute (`internal/publishrate`), so a replayed publish counts once,
a restart forgets nothing, and two processes beside each other during a deployment report the same. The
`publisher` is what the caller calls itself; a process exports at most 100 names and adds up the others as
`_other`.

## Retention

The log does not grow forever (`qits-5384`). The publisher of an event says how long it is kept
(`qits-5391`), and a purge goroutine deletes the event that long after its `created_at` (the time this
service stored it, not the publisher's `occurredAt`).

**`keep`** is required in the body of `PUT /events/api/events/{id}` and `POST /events/api/events`:
`"forever"` or whole days such as `"10d"`, from `8d` to `36500d` (100 years). Anything else answers 400,
and so does a missing, null or empty one. The floor of 8 days is there because the waits of
qits-workspaces read up to 7 days back and may name any event. An event that consumers replay from the
epoch, or read with no window, has to be kept `forever`. All events of one name should say the same.
`keep` is not part of the comparison of a replay: the first stored value stays, and a retry with another
one answers 200. An event read back shows the `keep` its publisher declared. The live stream does not
carry it.

**Undeclared events** are those stored before `keep` was required. They read back with `keep` null and
have the fallback of that time: for good for the names consumers replayed then (listed in
`migrations/V0004__event_keep_undeclared_for_good.sql`), 30 days for the others.

No setting says how long an event is kept. Two say how the purge runs:

| Setting | Default | Meaning |
| --- | --- | --- |
| `QITS_EVENTS_PURGE_INTERVAL` | `1h` | Time between two runs. The first run starts one minute after start-up. |
| `QITS_EVENTS_PURGE_BATCH` | `5000` | Most rows one `DELETE` removes. |

**Which time counts.** The purge goes name by name:

- A declared event has its own time.
- An undeclared event has the time of the newest event of its name, if that one is declared. So the stored
  events of a name follow as soon as its publisher declares, to a shorter time or to for good.
- Otherwise it has its own, the fallback it was stored with.

The end is computed, not stored: `keep_days` (null for good) and `keep_declared` are columns of `event`.

**One purger.** Each run takes `pg_try_advisory_lock` on one pooled connection and skips the run when
another instance holds it (a `start-first` overlap). It deletes batch by batch, oldest first, with a
200 ms pause between batches, and logs the rows deleted per name and the run's duration. An error ends
the run and is logged. Its statements read through the indexes, never the whole table
(`internal/store/plans_test.go`), but each run does look at every event older than 8 days that it keeps.

**Space.** After a run that deleted rows it runs a plain `VACUUM (ANALYZE) event`, so new inserts reuse
the freed pages and the table stops growing. Once at least 10 % of the rows were deleted since the last
rebuild, over however many runs, and at most once a day, it rebuilds every index of `event` with
`REINDEX INDEX CONCURRENTLY`, one after the other (an invalid leftover of an interrupted rebuild is
dropped concurrently). The count is held in memory, so a restart begins it anew. It never runs
`VACUUM FULL` or `CLUSTER` and never rewrites the table, which every service reads. A failing vacuum or
rebuild (for instance a role not allowed to run it) is logged and the purge goes on.

**Purged cursors.** A durable listener's stored-order cursor whose row was purged would otherwise answer
`400 cursor names no event in the log`. When the unknown id is a UUIDv7 older than 8 days, the shortest
time any event is kept, the read resumes at the id's embedded time minus 5 minutes (the margin covers the
gap between the publisher minting the id and this service storing the row), so no surviving event is
skipped and the older events of kept names are not handed out again. Any other unknown id still answers
400.

## Build and test

```bash
sqlc generate
go run qits.wohlben.eu/qits-integrations-golib/openapigen generate   # after a change in docs/openapi.yml
go vet ./...
CGO_LDFLAGS=-L$HOME/.cache/pact-ffi LD_LIBRARY_PATH=$HOME/.cache/pact-ffi go test ./...
```

With `QITS_GOLDEN_UPDATE=true` the tests of `internal/contracts` rewrite the recorded answers in
`golden-masters/` and the generated files in `docs/`. The recorded requests are in
`golden-masters/index.json`, which is edited by hand.

## Golden masters

`golden-masters/` holds this service's recorded answers, one directory per provider state. A release
publishes them as a Maven, an npm and a Go package (`.config/qits/release.yml`), and the consumers'
pact tests read them there. A version stays available only while its release tag does: a new platform
packs the Go module from that tag.
