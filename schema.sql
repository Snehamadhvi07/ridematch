CREATE TABLE IF NOT EXISTS trips (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rider_id           TEXT NOT NULL,
    driver_id          TEXT NOT NULL,
    status             TEXT NOT NULL
                       CHECK (status IN ('requested', 'accepted', 'in_progress', 'completed', 'cancelled')),
    pickup_lat         DOUBLE PRECISION NOT NULL,
    pickup_lng         DOUBLE PRECISION NOT NULL,
    driver_distance_km DOUBLE PRECISION NOT NULL,
    idempotency_key    TEXT NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- A retried request with the same key can never create a second trip.
    UNIQUE (rider_id, idempotency_key)
);

-- Last line of defence: the database refuses a second active trip for one driver,
-- even if a bug elsewhere tried to double-book them.
CREATE UNIQUE INDEX IF NOT EXISTS trips_one_active_per_driver
    ON trips (driver_id)
    WHERE status IN ('requested', 'accepted', 'in_progress');

-- Audit log of every status change.
CREATE TABLE IF NOT EXISTS trip_events (
    id          BIGSERIAL PRIMARY KEY,
    trip_id     UUID NOT NULL REFERENCES trips (id),
    from_status TEXT,
    to_status   TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS trip_events_trip_id ON trip_events (trip_id);
