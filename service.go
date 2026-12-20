// Package service implements the RideMatch gRPC API.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/Snehamadhvi07/ridematch/gen/ridematch/v1"
	"github.com/Snehamadhvi07/ridematch/internal/dispatch"
	"github.com/Snehamadhvi07/ridematch/internal/store"
	"github.com/Snehamadhvi07/ridematch/internal/trip"
)

// candidatesPerRequest is how many nearby drivers a request will try to claim
// before giving up. Several are needed because others may claim them first.
const candidatesPerRequest = 10

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Service matches riders to drivers and drives the trip state machine.
type Service struct {
	pb.UnimplementedRideMatchServer

	trips    *store.Postgres
	drivers  *dispatch.Index
	radiusKm float64
	logger   *slog.Logger
}

func New(trips *store.Postgres, drivers *dispatch.Index, radiusKm float64, logger *slog.Logger) *Service {
	return &Service{trips: trips, drivers: drivers, radiusKm: radiusKm, logger: logger}
}

func (s *Service) UpdateDriverLocation(ctx context.Context, req *pb.UpdateDriverLocationRequest) (*pb.UpdateDriverLocationResponse, error) {
	if req.GetDriverId() == "" {
		return nil, status.Error(codes.InvalidArgument, "driver_id is required")
	}
	if err := validateLocation(req.GetLocation()); err != nil {
		return nil, err
	}
	loc := req.GetLocation()
	if err := s.drivers.UpdateLocation(ctx, req.GetDriverId(), loc.GetLat(), loc.GetLng()); err != nil {
		return nil, s.internal(err)
	}
	return &pb.UpdateDriverLocationResponse{}, nil
}

func (s *Service) SetDriverAvailability(ctx context.Context, req *pb.SetDriverAvailabilityRequest) (*pb.SetDriverAvailabilityResponse, error) {
	id := req.GetDriverId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "driver_id is required")
	}
	if !req.GetOnline() {
		if err := s.drivers.SetUnavailable(ctx, id); err != nil {
			return nil, s.internal(err)
		}
		return &pb.SetDriverAvailabilityResponse{}, nil
	}

	active, err := s.trips.HasActiveTrip(ctx, id)
	if err != nil {
		return nil, s.internal(err)
	}
	if active {
		return nil, status.Error(codes.FailedPrecondition, "driver is on an active trip")
	}
	if err := s.drivers.SetAvailable(ctx, id); err != nil {
		if errors.Is(err, dispatch.ErrNoLocation) {
			return nil, status.Error(codes.FailedPrecondition, "send a location before going online")
		}
		return nil, s.internal(err)
	}
	return &pb.SetDriverAvailabilityResponse{}, nil
}

// RequestTrip finds the nearest free driver, claims them, and creates the trip.
func (s *Service) RequestTrip(ctx context.Context, req *pb.RequestTripRequest) (*pb.Trip, error) {
	if req.GetRiderId() == "" || req.GetIdempotencyKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "rider_id and idempotency_key are required")
	}
	if err := validateLocation(req.GetPickup()); err != nil {
		return nil, err
	}

	// A retry of a request that already succeeded returns the original trip.
	existing, err := s.trips.GetByIdempotencyKey(ctx, req.GetRiderId(), req.GetIdempotencyKey())
	if err == nil {
		return toProto(existing), nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return nil, s.internal(err)
	}

	pickup := req.GetPickup()
	var chosen *dispatch.Candidate
	saved, _, err := s.trips.CreateIdempotent(ctx, req.GetRiderId(), req.GetIdempotencyKey(),
		func(ctx context.Context) (trip.Trip, error) {
			c, err := s.claimNearest(ctx, pickup.GetLat(), pickup.GetLng())
			if err != nil {
				return trip.Trip{}, err
			}
			chosen = c
			return trip.Trip{
				DriverID:         c.DriverID,
				PickupLat:        pickup.GetLat(),
				PickupLng:        pickup.GetLng(),
				DriverDistanceKm: c.DistanceKm,
			}, nil
		})
	if err != nil {
		// A driver claimed for a trip that was never saved goes back in the pool.
		if chosen != nil {
			s.release(ctx, chosen.DriverID)
		}
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, s.internal(err)
	}
	return toProto(saved), nil
}

// claimNearest takes the closest available driver out of the pool.
func (s *Service) claimNearest(ctx context.Context, lat, lng float64) (*dispatch.Candidate, error) {
	candidates, err := s.drivers.Nearby(ctx, lat, lng, s.radiusKm, candidatesPerRequest)
	if err != nil {
		return nil, s.internal(err)
	}
	for i := range candidates {
		ok, err := s.drivers.Claim(ctx, candidates[i].DriverID)
		if err != nil {
			return nil, s.internal(err)
		}
		if ok {
			return &candidates[i], nil
		}
	}
	return nil, status.Errorf(codes.ResourceExhausted, "no available drivers within %.1f km", s.radiusKm)
}

func (s *Service) AcceptTrip(ctx context.Context, req *pb.DriverTripRequest) (*pb.Trip, error) {
	t, _, err := s.advance(ctx, req.GetTripId(), req.GetDriverId(), trip.Accepted)
	return t, err
}

func (s *Service) StartTrip(ctx context.Context, req *pb.DriverTripRequest) (*pb.Trip, error) {
	t, _, err := s.advance(ctx, req.GetTripId(), req.GetDriverId(), trip.InProgress)
	return t, err
}

func (s *Service) CompleteTrip(ctx context.Context, req *pb.DriverTripRequest) (*pb.Trip, error) {
	t, changed, err := s.advance(ctx, req.GetTripId(), req.GetDriverId(), trip.Completed)
	if err == nil && changed {
		s.release(ctx, req.GetDriverId())
	}
	return t, err
}

func (s *Service) CancelTrip(ctx context.Context, req *pb.CancelTripRequest) (*pb.Trip, error) {
	t, err := s.getTrip(ctx, req.GetTripId())
	if err != nil {
		return nil, err
	}
	if req.GetActorId() != t.RiderID && req.GetActorId() != t.DriverID {
		return nil, status.Error(codes.PermissionDenied, "only the rider or the assigned driver can cancel")
	}
	if t.Status == trip.Cancelled {
		return toProto(t), nil
	}
	if !trip.CanTransition(t.Status, trip.Cancelled) {
		return nil, status.Errorf(codes.FailedPrecondition, "cannot cancel a trip that is %s", t.Status)
	}
	updated, err := s.trips.Transition(ctx, t.ID, t.Status, trip.Cancelled)
	if err != nil {
		return nil, s.transitionErr(err)
	}
	s.release(ctx, t.DriverID)
	return toProto(updated), nil
}

func (s *Service) GetTrip(ctx context.Context, req *pb.GetTripRequest) (*pb.Trip, error) {
	t, err := s.getTrip(ctx, req.GetTripId())
	if err != nil {
		return nil, err
	}
	return toProto(t), nil
}

// advance moves a trip to the next status on behalf of its driver.
// Repeating a call that already succeeded returns the trip unchanged, so a
// driver app can safely retry after a timeout. changed reports whether this
// call made the transition.
func (s *Service) advance(ctx context.Context, tripID, driverID string, to trip.Status) (*pb.Trip, bool, error) {
	if driverID == "" {
		return nil, false, status.Error(codes.InvalidArgument, "driver_id is required")
	}
	t, err := s.getTrip(ctx, tripID)
	if err != nil {
		return nil, false, err
	}
	// The offer belongs to one trip and one driver; nobody else can act on it.
	if t.DriverID != driverID {
		return nil, false, status.Error(codes.PermissionDenied, "trip is assigned to a different driver")
	}
	if t.Status == to {
		return toProto(t), false, nil
	}
	if !trip.CanTransition(t.Status, to) {
		return nil, false, status.Errorf(codes.FailedPrecondition, "cannot move trip from %s to %s", t.Status, to)
	}
	updated, err := s.trips.Transition(ctx, t.ID, t.Status, to)
	if err != nil {
		return nil, false, s.transitionErr(err)
	}
	return toProto(updated), true, nil
}

func (s *Service) getTrip(ctx context.Context, id string) (trip.Trip, error) {
	if !uuidPattern.MatchString(id) {
		return trip.Trip{}, status.Error(codes.InvalidArgument, "trip_id must be a UUID")
	}
	t, err := s.trips.Get(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return trip.Trip{}, status.Error(codes.NotFound, "trip not found")
	}
	if err != nil {
		return trip.Trip{}, s.internal(err)
	}
	return t, nil
}

func (s *Service) release(ctx context.Context, driverID string) {
	if err := s.drivers.Release(ctx, driverID); err != nil {
		s.logger.Error("failed to release driver", "driver_id", driverID, "err", err)
	}
}

func (s *Service) transitionErr(err error) error {
	if errors.Is(err, store.ErrStale) {
		return status.Error(codes.Aborted, "trip changed while processing; fetch it and retry")
	}
	return s.internal(err)
}

func (s *Service) internal(err error) error {
	s.logger.Error("internal error", "err", err)
	return status.Error(codes.Internal, "internal error")
}

// Redis geo indexes only accept latitudes within ±85.05112878.
func validateLocation(loc *pb.Location) error {
	if loc == nil {
		return status.Error(codes.InvalidArgument, "location is required")
	}
	if loc.GetLat() < -85.05112878 || loc.GetLat() > 85.05112878 || loc.GetLng() < -180 || loc.GetLng() > 180 {
		return status.Error(codes.InvalidArgument, fmt.Sprintf("invalid location (%.6f, %.6f)", loc.GetLat(), loc.GetLng()))
	}
	return nil
}

var statusToProto = map[trip.Status]pb.TripStatus{
	trip.Requested:  pb.TripStatus_TRIP_STATUS_REQUESTED,
	trip.Accepted:   pb.TripStatus_TRIP_STATUS_ACCEPTED,
	trip.InProgress: pb.TripStatus_TRIP_STATUS_IN_PROGRESS,
	trip.Completed:  pb.TripStatus_TRIP_STATUS_COMPLETED,
	trip.Cancelled:  pb.TripStatus_TRIP_STATUS_CANCELLED,
}

func toProto(t trip.Trip) *pb.Trip {
	return &pb.Trip{
		Id:               t.ID,
		RiderId:          t.RiderID,
		DriverId:         t.DriverID,
		Status:           statusToProto[t.Status],
		Pickup:           &pb.Location{Lat: t.PickupLat, Lng: t.PickupLng},
		DriverDistanceKm: t.DriverDistanceKm,
	}
}
