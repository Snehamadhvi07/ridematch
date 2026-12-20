// Package dispatch tracks driver positions in Redis and hands out drivers.
//
// Two Redis geo sets are kept:
//
//	drivers:locations  last known position of every driver
//	drivers:available  online drivers who are free to take a trip
//
// Finding a driver is a GEOSEARCH on drivers:available. Claiming one is a
// ZREM: Redis returns 1 to exactly one caller, so two riders can never be
// handed the same driver.
package dispatch

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

const (
	locationsKey = "drivers:locations"
	availableKey = "drivers:available"
)

// ErrNoLocation means a driver tried to go online before sending a location.
var ErrNoLocation = errors.New("dispatch: driver has no known location")

// Move the driver; if they are currently available, move them there too.
var updateLocationScript = redis.NewScript(`
redis.call('GEOADD', KEYS[1], ARGV[1], ARGV[2], ARGV[3])
if redis.call('ZSCORE', KEYS[2], ARGV[3]) then
  redis.call('GEOADD', KEYS[2], ARGV[1], ARGV[2], ARGV[3])
end
return 1
`)

// Copy the driver's last known position into the available set.
var makeAvailableScript = redis.NewScript(`
local pos = redis.call('GEOPOS', KEYS[1], ARGV[1])[1]
if not pos then
  return 0
end
redis.call('GEOADD', KEYS[2], pos[1], pos[2], ARGV[1])
return 1
`)

// Candidate is a nearby available driver.
type Candidate struct {
	DriverID   string
	DistanceKm float64
}

// Index is the Redis-backed driver index.
type Index struct {
	rdb *redis.Client
}

func New(rdb *redis.Client) *Index { return &Index{rdb: rdb} }

// UpdateLocation records a driver's position.
func (ix *Index) UpdateLocation(ctx context.Context, driverID string, lat, lng float64) error {
	err := updateLocationScript.Run(ctx, ix.rdb, []string{locationsKey, availableKey}, lng, lat, driverID).Err()
	if err != nil {
		return fmt.Errorf("dispatch: update location: %w", err)
	}
	return nil
}

// SetAvailable puts a driver in the pool of drivers who can be matched.
func (ix *Index) SetAvailable(ctx context.Context, driverID string) error {
	ok, err := makeAvailableScript.Run(ctx, ix.rdb, []string{locationsKey, availableKey}, driverID).Int()
	if err != nil {
		return fmt.Errorf("dispatch: set available: %w", err)
	}
	if ok == 0 {
		return ErrNoLocation
	}
	return nil
}

// SetUnavailable removes a driver from matching (offline, or on a trip).
func (ix *Index) SetUnavailable(ctx context.Context, driverID string) error {
	return ix.rdb.ZRem(ctx, availableKey, driverID).Err()
}

// Nearby returns up to limit available drivers within radiusKm, nearest first.
func (ix *Index) Nearby(ctx context.Context, lat, lng, radiusKm float64, limit int) ([]Candidate, error) {
	locs, err := ix.rdb.GeoSearchLocation(ctx, availableKey, &redis.GeoSearchLocationQuery{
		GeoSearchQuery: redis.GeoSearchQuery{
			Longitude:  lng,
			Latitude:   lat,
			Radius:     radiusKm,
			RadiusUnit: "km",
			Sort:       "ASC",
			Count:      limit,
		},
		WithDist: true,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("dispatch: geosearch: %w", err)
	}
	out := make([]Candidate, len(locs))
	for i, l := range locs {
		out[i] = Candidate{DriverID: l.Name, DistanceKm: l.Dist}
	}
	return out, nil
}

// Claim takes a driver out of the available pool. It returns true for exactly
// one caller even if many try to claim the same driver at the same moment.
func (ix *Index) Claim(ctx context.Context, driverID string) (bool, error) {
	n, err := ix.rdb.ZRem(ctx, availableKey, driverID).Result()
	if err != nil {
		return false, fmt.Errorf("dispatch: claim: %w", err)
	}
	return n == 1, nil
}

// Release puts a driver back in the pool after their trip ends.
func (ix *Index) Release(ctx context.Context, driverID string) error {
	err := ix.SetAvailable(ctx, driverID)
	if errors.Is(err, ErrNoLocation) {
		return nil
	}
	return err
}
