// Package trip defines a trip and the rules for moving it between states.
package trip

import "time"

// Status is where a trip is in its lifecycle.
type Status string

const (
	Requested  Status = "requested" // offered to one driver, waiting for accept
	Accepted   Status = "accepted"
	InProgress Status = "in_progress"
	Completed  Status = "completed"
	Cancelled  Status = "cancelled"
)

// transitions lists every legal next state. Anything not listed is rejected,
// e.g. a trip cannot jump from requested straight to completed.
var transitions = map[Status][]Status{
	Requested:  {Accepted, Cancelled},
	Accepted:   {InProgress, Cancelled},
	InProgress: {Completed},
}

// CanTransition reports whether a trip may move from one status to another.
func CanTransition(from, to Status) bool {
	for _, next := range transitions[from] {
		if next == to {
			return true
		}
	}
	return false
}

// Active reports whether the trip still occupies its driver.
func (s Status) Active() bool {
	return s == Requested || s == Accepted || s == InProgress
}

// Trip is one ride from request to completion.
type Trip struct {
	ID               string
	RiderID          string
	DriverID         string
	Status           Status
	PickupLat        float64
	PickupLng        float64
	DriverDistanceKm float64
	IdempotencyKey   string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}
