# RideMatch — ride dispatch service (Go, gRPC, PostgreSQL, Redis)

A backend that matches riders to the nearest available driver and moves each trip through a strict
lifecycle. It is built around the problems that make dispatch hard in production:

- **Two riders must never get the same driver**, even when they request at the same millisecond.
- **A retried request must not create a second trip** (the rider's app timed out and tapped again).
- **A trip can only move forward in legal steps**, and only the assigned driver can move it.

```
 rider / driver apps
        │ gRPC
        ▼
 ┌──────────────────┐   GEOSEARCH / ZREM    ┌─────────────────────────┐
 │  RideMatch       │ ────────────────────▶ │ Redis                   │
 │  gRPC service    │                       │  drivers:locations (geo)│
 │                  │                       │  drivers:available (geo)│
 │                  │   trips, events       └─────────────────────────┘
 │                  │ ────────────────────▶ ┌─────────────────────────┐
 └──────────────────┘                       │ PostgreSQL              │
                                            │  trips, trip_events     │
                                            └─────────────────────────┘
```

## API (`proto/ridematch/v1/ridematch.proto`)

| RPC | What it does |
|---|---|
| `UpdateDriverLocation` | Driver app reports its position |
| `SetDriverAvailability` | Driver goes online / offline |
| `RequestTrip` | Rider asks for a trip; matched to the nearest free driver within 5 km |
| `AcceptTrip` / `StartTrip` / `CompleteTrip` | Assigned driver moves the trip forward |
| `CancelTrip` | Rider or assigned driver cancels |
| `GetTrip` | Read a trip |

## Trip state machine

```
REQUESTED ──accept──▶ ACCEPTED ──start──▶ IN_PROGRESS ──complete──▶ COMPLETED
    │                    │
    └──────cancel────────┴──────────────▶ CANCELLED
```

Anything else (e.g. `REQUESTED → COMPLETED`) returns `FAILED_PRECONDITION`. A driver who is not
assigned to the trip gets `PERMISSION_DENIED`. Repeating a call that already succeeded (e.g. `AcceptTrip`
twice after a timeout) returns the trip unchanged instead of an error.

## Demo output

`make run` in one terminal, `make demo` in another:

```
== 1. Match the nearest driver
   driver-…-0 online, 2.5 km from pickup
   driver-…-1 online, 0.4 km from pickup
   driver-…-2 online, 1.2 km from pickup
   rider-…-0 requested -> matched driver-…-1 (0.40 km away), trip 080d3225

== 2. Retry with the same idempotency key (e.g. network timeout)
   retry returned trip 080d3225, same trip: true

== 3. Trip state machine
   wrong driver accepts       -> PermissionDenied
   complete before starting   -> FailedPrecondition
   accept                     -> TRIP_STATUS_ACCEPTED
   start                      -> TRIP_STATUS_IN_PROGRESS
   complete                   -> TRIP_STATUS_COMPLETED

== 4. 30 riders request at once, 8 drivers free (5 new + the 3 from step 1)
   8 matched to 8 distinct drivers, 22 told no driver available (39ms)
```

Every status change is also written to `trip_events`:

```
   trip   | from_status |  to_status
----------+-------------+-------------
 080d3225 | -           | requested
 080d3225 | requested   | accepted
 080d3225 | accepted    | in_progress
 080d3225 | in_progress | completed
```

## Design decisions (interview notes)

**Finding nearby drivers — Redis geospatial index.** Driver positions live in a Redis geo set
(`GEOADD`); `GEOSEARCH ... BYRADIUS 5 km ASC` returns the closest available drivers in sub-millisecond
time. Locations change every few seconds, so they belong in fast in-memory storage, not in PostgreSQL.
Two sets are kept: `drivers:locations` (everyone's last position) and `drivers:available` (online and
free). Matching only searches the second one.

**No double-booking — atomic claim.** After finding candidates, the service *claims* one with `ZREM`
on `drivers:available`. Redis is single-threaded, so if two requests try to remove the same driver,
exactly one gets `1` back and the other moves to the next candidate. Test:
`TestConcurrentRidersNeverShareADriver` — 20 riders, 5 drivers, run concurrently: exactly 5 matches,
all different drivers, 15 clean "no driver" errors.

**Backstop in the database.** A partial unique index allows only one active trip per driver:
`UNIQUE (driver_id) WHERE status IN ('requested','accepted','in_progress')`. Even if a bug in the Redis
logic slipped through, PostgreSQL would reject the second trip.

**Idempotent trip requests.** The client sends an `idempotency_key` (a UUID per "Request ride" tap).
`UNIQUE (rider_id, idempotency_key)` guarantees one trip per key. Concurrent duplicates are serialised
with a transaction-scoped PostgreSQL advisory lock on the key: the first request matches a driver and
inserts; the others wait, then return the same trip without touching the driver pool. A first version
claimed a driver *before* checking the key, so 10 simultaneous retries temporarily used up 10 drivers
and some retries wrongly got "no drivers" — `TestConcurrentRetriesWithSameKeyCreateOneTrip` caught it.

**Safe state changes — optimistic concurrency.** Each transition is
`UPDATE trips SET status = $new WHERE id = $id AND status = $expected`. If two calls race (say, the
rider cancels while the driver accepts), only one matches the `WHERE`; the other gets `ABORTED` and can
re-read the trip. No locks are held between reading and writing.

**An offer belongs to one trip and one driver.** `AcceptTrip` checks that the caller is the driver the
trip was offered to. This prevents a class of bug where a driver's app acts on a stale offer and ends up
accepting the wrong job.

**Driver returns to the pool** when a trip completes or is cancelled, at their last known location.
It only happens on the call that actually made the transition — a retried `CompleteTrip` does not
re-add a driver who may already be on their next trip.

**gRPC error codes are part of the API.** `INVALID_ARGUMENT` (bad input), `NOT_FOUND`,
`PERMISSION_DENIED` (wrong driver), `FAILED_PRECONDITION` (illegal transition),
`RESOURCE_EXHAUSTED` (no drivers nearby), `ABORTED` (lost a race; retry), `INTERNAL` (details only
in the server log, never sent to the client).

## Run it

Requires Go 1.27+, Redis, and PostgreSQL 17 (`brew install redis postgresql@17`).

```bash
redis-server --daemonize yes
make db-up        # local PostgreSQL on :5433, data in ./.pgdata
make test         # unit + integration tests (race detector on)
make run          # gRPC server on :50051
make demo         # in another terminal
make db-down      # stop PostgreSQL
```

Or with Docker: `docker compose up --build` starts PostgreSQL, Redis and the server.

The server has gRPC reflection enabled, so you can explore it with
[grpcurl](https://github.com/fullstorydev/grpcurl):

```bash
grpcurl -plaintext localhost:50051 list ridematch.v1.RideMatch
```

## Project layout

```
proto/ridematch/v1/   API definition
gen/ridematch/v1/     generated Go code (make proto)
internal/trip/        Trip type and state machine rules (pure Go, unit-tested)
internal/dispatch/    Redis driver index: locations, availability, nearby search, claim
internal/store/       PostgreSQL: schema, idempotent create, conditional transitions
internal/service/     gRPC handlers tying it together + integration tests
cmd/server/           server binary
cmd/demo/             gRPC client that runs the scenarios above
```

## What I would add next

- **Offer timeouts:** if the driver does not accept within ~15 seconds, release them and offer the trip
  to the next nearest driver.
- Remove drivers whose location has not updated for a minute (app crashed, phone died).
- Streaming RPC so riders get live trip updates instead of polling `GetTrip`.
- Metrics (match latency, no-driver rate) and tracing.
- Shard the geo index by city once one Redis set gets too large.
