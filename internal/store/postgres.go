// Package store persists trips in PostgreSQL.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Snehamadhvi07/ridematch/internal/trip"
)

//go:embed schema.sql
var schema string

var (
	ErrNotFound = errors.New("trip not found")
	// ErrStale means the trip changed status between being read and being updated.
	ErrStale = errors.New("trip status changed concurrently")
)

const tripColumns = `id::text, rider_id, driver_id, status, pickup_lat, pickup_lng,
	driver_distance_km, idempotency_key, created_at, updated_at`

// Postgres stores trips and their status history.
type Postgres struct {
	pool *pgxpool.Pool
}

// New connects to PostgreSQL.
func New(ctx context.Context, url string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping: %w", err)
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) Close() { p.pool.Close() }

// Migrate creates tables and indexes if they do not exist.
func (p *Postgres) Migrate(ctx context.Context) error {
	if _, err := p.pool.Exec(ctx, schema); err != nil {
		return fmt.Errorf("store: migrate: %w", err)
	}
	return nil
}

func scanTrip(row pgx.Row) (trip.Trip, error) {
	var t trip.Trip
	var status string
	err := row.Scan(&t.ID, &t.RiderID, &t.DriverID, &status, &t.PickupLat, &t.PickupLng,
		&t.DriverDistanceKm, &t.IdempotencyKey, &t.CreatedAt, &t.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return trip.Trip{}, ErrNotFound
	}
	if err != nil {
		return trip.Trip{}, err
	}
	t.Status = trip.Status(status)
	return t, nil
}

// CreateIdempotent creates a trip for (riderID, key) exactly once.
//
// Requests with the same key are serialised by a transaction-scoped advisory
// lock. The first one calls build (which picks a driver) and inserts the
// trip; the others wait for it to commit, then return that trip with
// created=false and never call build. Different keys do not block each other.
//
// Errors returned by build are passed through unchanged.
func (p *Postgres) CreateIdempotent(ctx context.Context, riderID, key string,
	build func(context.Context) (trip.Trip, error)) (saved trip.Trip, created bool, err error) {

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return trip.Trip{}, false, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, riderID+"\x1f"+key); err != nil {
		return trip.Trip{}, false, fmt.Errorf("store: lock idempotency key: %w", err)
	}

	existing, err := scanTrip(tx.QueryRow(ctx,
		`SELECT `+tripColumns+` FROM trips WHERE rider_id = $1 AND idempotency_key = $2`, riderID, key))
	if err == nil {
		return existing, false, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return trip.Trip{}, false, err
	}

	t, err := build(ctx)
	if err != nil {
		return trip.Trip{}, false, err
	}

	saved, err = scanTrip(tx.QueryRow(ctx, `
		INSERT INTO trips (rider_id, driver_id, status, pickup_lat, pickup_lng, driver_distance_km, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING `+tripColumns,
		riderID, t.DriverID, trip.Requested, t.PickupLat, t.PickupLng, t.DriverDistanceKm, key))
	if err != nil {
		return trip.Trip{}, false, fmt.Errorf("store: insert trip: %w", err)
	}

	if _, err := tx.Exec(ctx, `INSERT INTO trip_events (trip_id, from_status, to_status) VALUES ($1, NULL, $2)`,
		saved.ID, trip.Requested); err != nil {
		return trip.Trip{}, false, fmt.Errorf("store: insert event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return trip.Trip{}, false, err
	}
	return saved, true, nil
}

// Get returns one trip by ID.
func (p *Postgres) Get(ctx context.Context, id string) (trip.Trip, error) {
	return scanTrip(p.pool.QueryRow(ctx, `SELECT `+tripColumns+` FROM trips WHERE id = $1`, id))
}

// GetByIdempotencyKey returns the trip a rider created with key.
func (p *Postgres) GetByIdempotencyKey(ctx context.Context, riderID, key string) (trip.Trip, error) {
	return scanTrip(p.pool.QueryRow(ctx,
		`SELECT `+tripColumns+` FROM trips WHERE rider_id = $1 AND idempotency_key = $2`, riderID, key))
}

// HasActiveTrip reports whether the driver is on a trip that is not finished.
func (p *Postgres) HasActiveTrip(ctx context.Context, driverID string) (bool, error) {
	var exists bool
	err := p.pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM trips WHERE driver_id = $1 AND status IN ('requested', 'accepted', 'in_progress'))`,
		driverID).Scan(&exists)
	return exists, err
}

// Truncate deletes all trips and events. Used by tests.
func (p *Postgres) Truncate(ctx context.Context) error {
	_, err := p.pool.Exec(ctx, `TRUNCATE trip_events, trips`)
	return err
}

// Transition moves a trip from one status to another, but only if it is still
// in the status the caller saw. If two requests race, exactly one wins and the
// other gets ErrStale. The change is recorded in trip_events.
func (p *Postgres) Transition(ctx context.Context, id string, from, to trip.Status) (trip.Trip, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return trip.Trip{}, err
	}
	defer tx.Rollback(ctx)

	updated, err := scanTrip(tx.QueryRow(ctx, `
		UPDATE trips SET status = $3, updated_at = now()
		WHERE id = $1 AND status = $2
		RETURNING `+tripColumns, id, from, to))
	if errors.Is(err, ErrNotFound) {
		return trip.Trip{}, ErrStale
	}
	if err != nil {
		return trip.Trip{}, fmt.Errorf("store: update trip: %w", err)
	}

	if _, err := tx.Exec(ctx, `INSERT INTO trip_events (trip_id, from_status, to_status) VALUES ($1, $2, $3)`,
		id, from, to); err != nil {
		return trip.Trip{}, fmt.Errorf("store: insert event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return trip.Trip{}, err
	}
	return updated, nil
}
