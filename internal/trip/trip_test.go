package trip

import "testing"

func TestCanTransition(t *testing.T) {
	tests := []struct {
		from, to Status
		want     bool
	}{
		{Requested, Accepted, true},
		{Requested, Cancelled, true},
		{Accepted, InProgress, true},
		{Accepted, Cancelled, true},
		{InProgress, Completed, true},

		{Requested, InProgress, false}, // must be accepted first
		{Requested, Completed, false},
		{Accepted, Completed, false}, // must start first
		{InProgress, Cancelled, false},
		{Completed, Requested, false}, // terminal states never move
		{Cancelled, Accepted, false},
		{Accepted, Accepted, false},
	}
	for _, tt := range tests {
		if got := CanTransition(tt.from, tt.to); got != tt.want {
			t.Errorf("CanTransition(%s -> %s) = %v, want %v", tt.from, tt.to, got, tt.want)
		}
	}
}

func TestActive(t *testing.T) {
	for _, s := range []Status{Requested, Accepted, InProgress} {
		if !s.Active() {
			t.Errorf("%s should be active", s)
		}
	}
	for _, s := range []Status{Completed, Cancelled} {
		if s.Active() {
			t.Errorf("%s should not be active", s)
		}
	}
}
