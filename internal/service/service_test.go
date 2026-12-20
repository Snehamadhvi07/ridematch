package service

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/Snehamadhvi07/ridematch/gen/ridematch/v1"
	"github.com/Snehamadhvi07/ridematch/internal/dispatch"
	"github.com/Snehamadhvi07/ridematch/internal/store"
)

// Bengaluru: MG Road metro station, and points a known distance east of it.
const (
	pickupLat = 12.9756
	pickupLng = 77.6066
)

// east returns a point km kilometres east of the pickup (1° lng ≈ 108.4 km at this latitude).
func east(km float64) *pb.Location {
	return &pb.Location{Lat: pickupLat, Lng: pickupLng + km/108.4}
}

func pickup() *pb.Location { return &pb.Location{Lat: pickupLat, Lng: pickupLng} }

// newTestService connects to the test database and a dedicated Redis DB,
// wiping both, or skips if either is not running.
func newTestService(t *testing.T) *Service {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://ridematch@localhost:5433/ridematch_test?sslmode=disable"
	}
	trips, err := store.New(ctx, dbURL)
	if err != nil {
		t.Skipf("postgres not available (%v); run `make db-up`", err)
	}
	t.Cleanup(trips.Close)
	if err := trips.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := trips.Truncate(ctx); err != nil {
		t.Fatal(err)
	}

	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379", DB: 15})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not available: %v", err)
	}
	t.Cleanup(func() { rdb.Close() })
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return New(trips, dispatch.New(rdb), 5, logger)
}

func goOnline(t *testing.T, s *Service, driverID string, loc *pb.Location) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.UpdateDriverLocation(ctx, &pb.UpdateDriverLocationRequest{DriverId: driverID, Location: loc}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetDriverAvailability(ctx, &pb.SetDriverAvailabilityRequest{DriverId: driverID, Online: true}); err != nil {
		t.Fatal(err)
	}
}

func requestTrip(s *Service, rider, key string) (*pb.Trip, error) {
	return s.RequestTrip(context.Background(), &pb.RequestTripRequest{RiderId: rider, Pickup: pickup(), IdempotencyKey: key})
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("error code = %v (%v), want %v", got, err, want)
	}
}

func TestRequestTripMatchesNearestDriver(t *testing.T) {
	s := newTestService(t)
	goOnline(t, s, "far", east(3))
	goOnline(t, s, "near", east(0.5))
	goOnline(t, s, "mid", east(1.5))

	tr, err := requestTrip(s, "rider-1", "k1")
	if err != nil {
		t.Fatal(err)
	}
	if tr.DriverId != "near" {
		t.Fatalf("matched %q, want nearest driver \"near\"", tr.DriverId)
	}
	if tr.Status != pb.TripStatus_TRIP_STATUS_REQUESTED {
		t.Fatalf("status = %v, want REQUESTED", tr.Status)
	}
	if tr.DriverDistanceKm < 0.4 || tr.DriverDistanceKm > 0.6 {
		t.Fatalf("driver distance = %.3f km, want about 0.5", tr.DriverDistanceKm)
	}
}

func TestRequestTripIgnoresDriversOutOfRangeOrOffline(t *testing.T) {
	s := newTestService(t)
	goOnline(t, s, "too-far", east(8)) // radius is 5 km
	goOnline(t, s, "offline", east(1))
	s.SetDriverAvailability(context.Background(), &pb.SetDriverAvailabilityRequest{DriverId: "offline", Online: false})

	_, err := requestTrip(s, "rider-1", "k1")
	wantCode(t, err, codes.ResourceExhausted)
}

func TestRequestTripIsIdempotent(t *testing.T) {
	s := newTestService(t)
	goOnline(t, s, "d1", east(1))
	goOnline(t, s, "d2", east(2))

	first, err := requestTrip(s, "rider-1", "same-key")
	if err != nil {
		t.Fatal(err)
	}
	retry, err := requestTrip(s, "rider-1", "same-key")
	if err != nil {
		t.Fatal(err)
	}
	if retry.Id != first.Id || retry.DriverId != first.DriverId {
		t.Fatalf("retry created trip %s/%s, want original %s/%s", retry.Id, retry.DriverId, first.Id, first.DriverId)
	}

	// The retry must not have used up the second driver.
	other, err := requestTrip(s, "rider-2", "k")
	if err != nil {
		t.Fatalf("second rider found no driver: %v", err)
	}
	if other.DriverId != "d2" {
		t.Fatalf("second rider got %q, want d2", other.DriverId)
	}
}

func TestConcurrentRetriesWithSameKeyCreateOneTrip(t *testing.T) {
	s := newTestService(t)
	for i := 0; i < 5; i++ {
		goOnline(t, s, fmt.Sprintf("d%d", i), east(float64(i+1)*0.3))
	}

	var wg sync.WaitGroup
	ids := make([]string, 10)
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tr, err := requestTrip(s, "rider-1", "double-tap")
			if err != nil {
				t.Error(err)
				return
			}
			ids[i] = tr.Id
		}()
	}
	wg.Wait()

	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("got different trip IDs for one idempotency key: %v", ids)
		}
	}
	// Every driver claimed by a losing retry must have been released.
	for i := 0; i < 4; i++ {
		if _, err := requestTrip(s, fmt.Sprintf("other-%d", i), "k"); err != nil {
			t.Fatalf("rider %d found no driver; a driver leaked: %v", i, err)
		}
	}
}

func TestConcurrentRidersNeverShareADriver(t *testing.T) {
	s := newTestService(t)
	const drivers, riders = 5, 20
	for i := 0; i < drivers; i++ {
		goOnline(t, s, fmt.Sprintf("d%d", i), east(float64(i+1)*0.2))
	}

	var mu sync.Mutex
	matched := map[string]string{} // driver -> rider
	var noDriver int
	var wg sync.WaitGroup
	for i := 0; i < riders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rider := fmt.Sprintf("rider-%d", i)
			tr, err := requestTrip(s, rider, "k")
			mu.Lock()
			defer mu.Unlock()
			if status.Code(err) == codes.ResourceExhausted {
				noDriver++
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			if prev, taken := matched[tr.DriverId]; taken {
				t.Errorf("driver %s given to both %s and %s", tr.DriverId, prev, rider)
			}
			matched[tr.DriverId] = rider
		}()
	}
	wg.Wait()

	if len(matched) != drivers || noDriver != riders-drivers {
		t.Fatalf("matched %d riders and %d got no driver; want %d and %d", len(matched), noDriver, drivers, riders-drivers)
	}
}

func TestTripLifecycle(t *testing.T) {
	s := newTestService(t)
	ctx := context.Background()
	goOnline(t, s, "d1", east(1))
	goOnline(t, s, "d2", east(2))

	tr, err := requestTrip(s, "rider-1", "k1")
	if err != nil {
		t.Fatal(err)
	}
	ref := &pb.DriverTripRequest{TripId: tr.Id, DriverId: "d1"}

	// Only the offered driver can accept.
	_, err = s.AcceptTrip(ctx, &pb.DriverTripRequest{TripId: tr.Id, DriverId: "d2"})
	wantCode(t, err, codes.PermissionDenied)

	// Cannot skip straight to completed.
	_, err = s.CompleteTrip(ctx, ref)
	wantCode(t, err, codes.FailedPrecondition)

	steps := []struct {
		call func(context.Context, *pb.DriverTripRequest) (*pb.Trip, error)
		want pb.TripStatus
	}{
		{s.AcceptTrip, pb.TripStatus_TRIP_STATUS_ACCEPTED},
		{s.AcceptTrip, pb.TripStatus_TRIP_STATUS_ACCEPTED}, // retry is a no-op
		{s.StartTrip, pb.TripStatus_TRIP_STATUS_IN_PROGRESS},
		{s.CompleteTrip, pb.TripStatus_TRIP_STATUS_COMPLETED},
	}
	for i, step := range steps {
		got, err := step.call(ctx, ref)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if got.Status != step.want {
			t.Fatalf("step %d: status = %v, want %v", i, got.Status, step.want)
		}
	}

	// A finished driver goes back into the pool and is matched again.
	next, err := requestTrip(s, "rider-2", "k2")
	if err != nil {
		t.Fatal(err)
	}
	if next.DriverId != "d1" {
		t.Fatalf("next trip got %q, want d1 back in the pool", next.DriverId)
	}
}

func TestCancelReleasesDriver(t *testing.T) {
	s := newTestService(t)
	ctx := context.Background()
	goOnline(t, s, "d1", east(1))

	tr, err := requestTrip(s, "rider-1", "k1")
	if err != nil {
		t.Fatal(err)
	}

	_, err = s.CancelTrip(ctx, &pb.CancelTripRequest{TripId: tr.Id, ActorId: "stranger"})
	wantCode(t, err, codes.PermissionDenied)

	got, err := s.CancelTrip(ctx, &pb.CancelTripRequest{TripId: tr.Id, ActorId: "rider-1"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != pb.TripStatus_TRIP_STATUS_CANCELLED {
		t.Fatalf("status = %v, want CANCELLED", got.Status)
	}

	if _, err := requestTrip(s, "rider-2", "k2"); err != nil {
		t.Fatalf("driver not released after cancel: %v", err)
	}
}

func TestDriverOnTripCannotGoOnline(t *testing.T) {
	s := newTestService(t)
	goOnline(t, s, "d1", east(1))
	if _, err := requestTrip(s, "rider-1", "k1"); err != nil {
		t.Fatal(err)
	}

	_, err := s.SetDriverAvailability(context.Background(), &pb.SetDriverAvailabilityRequest{DriverId: "d1", Online: true})
	wantCode(t, err, codes.FailedPrecondition)
}

func TestValidation(t *testing.T) {
	s := newTestService(t)
	ctx := context.Background()

	_, err := s.RequestTrip(ctx, &pb.RequestTripRequest{RiderId: "r", Pickup: pickup()})
	wantCode(t, err, codes.InvalidArgument) // missing idempotency key

	_, err = s.RequestTrip(ctx, &pb.RequestTripRequest{RiderId: "r", IdempotencyKey: "k", Pickup: &pb.Location{Lat: 95}})
	wantCode(t, err, codes.InvalidArgument)

	_, err = s.GetTrip(ctx, &pb.GetTripRequest{TripId: "not-a-uuid"})
	wantCode(t, err, codes.InvalidArgument)

	_, err = s.GetTrip(ctx, &pb.GetTripRequest{TripId: "00000000-0000-0000-0000-000000000000"})
	wantCode(t, err, codes.NotFound)

	_, err = s.SetDriverAvailability(ctx, &pb.SetDriverAvailabilityRequest{DriverId: "no-location", Online: true})
	wantCode(t, err, codes.FailedPrecondition)
}
